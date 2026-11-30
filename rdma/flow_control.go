// Copyright 2026 CloudWeGo Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//go:build linux || darwin || dragonfly || freebsd || netbsd || openbsd

package rdma

import (
	"errors"
	"math"
	"sync"
	"sync/atomic"
	"time"

	"github.com/cloudwego/netpoll"
)

type sendWindow struct {
	used    atomic.Int64
	mu      sync.Mutex
	waiters map[*RDMAConnection]struct{}
}

func (w *sendWindow) arm(c *RDMAConnection) {
	w.mu.Lock()
	if w.waiters == nil {
		w.waiters = make(map[*RDMAConnection]struct{})
	}
	w.waiters[c] = struct{}{}
	w.mu.Unlock()
}

func (w *sendWindow) disarm(c *RDMAConnection) {
	w.mu.Lock()
	delete(w.waiters, c)
	w.mu.Unlock()
}

func (w *sendWindow) reserve(c *RDMAConnection, n int, limit int64) bool {
	if n == 0 || limit == 0 {
		return true
	}
	armed := false
	for {
		old := w.used.Load()
		if int64(n) > limit-old {
			if armed {
				return false
			}
			w.arm(c)
			armed = true
			continue // Register before checking again to close the wake race.
		}
		if w.used.CompareAndSwap(old, old+int64(n)) {
			return true
		}
	}
}

func (w *sendWindow) release(n int) {
	if n == 0 {
		return
	}
	w.used.Add(-int64(n))
	w.mu.Lock()
	waiters := w.waiters
	w.waiters = nil
	w.mu.Unlock()
	for c := range waiters {
		c.signalWrite()
	}
}

type inflightSend struct {
	block       mrBlock
	windowBytes int
	signaled    bool
}

type recvReturn struct {
	block       mrBlock
	typ         MsgType
	deferCredit bool
}

type flowControl struct {
	// Protects the SQ doorbell, sequence ledger, peer credits and credit returns.
	sqMu                                    sync.Mutex
	creditWR                                [1]SendWRDesc
	sqClosed                                bool
	tx                                      []inflightSend
	retired, next                           uint64
	finSeq                                  uint64
	finDone                                 chan struct{} // pending only after the provider accepts FIN
	signaled                                int
	data, dataMax, ctrl, fin, ring, ringMax int
	pendingData, pendingCtrl, pendingRing   int
	forceCredit                             bool
	minDataForControl                       int  // peer data credits required to post a control WR on the yielding endpoint
	creditBlocked                           bool // an independently due credit failed to obtain SQ or control capacity

	rqMu     sync.Mutex
	recvDesc [64]RecvWRDesc
	rqClosed bool
	rxPosted map[BlockID]mrBlock
	refill   []recvReturn
}

func (c *RDMAConnection) initFlow() {
	c.flow.tx = make([]inflightSend, c.cfg.SQDepth)
	c.flow.creditWR[0].Opcode = WRSendWithImm
	c.flow.rxPosted = make(map[BlockID]mrBlock, c.cfg.RQDepth)
	c.flow.refill = make([]recvReturn, 0, c.cfg.RecvRefillBatch)
}

func (c *RDMAConnection) initPeerCredits() error {
	h := c.peer
	if h.InitialDataRQCredits == 0 || h.ReservedCtrlCredits != reservedCtrl || uint64(h.InitialDataRQCredits) > math.MaxInt || uint64(h.StaticRingSize) > math.MaxInt {
		return errors.New("rdma: invalid peer flow-control limits")
	}
	f := &c.flow
	f.sqMu.Lock()
	f.data, f.dataMax = int(h.InitialDataRQCredits), int(h.InitialDataRQCredits)
	f.ctrl, f.fin = reservedCtrl, reservedFin
	var yields bool
	if localData := c.cfg.RQDepth - reservedCtrl - reservedFin; localData > 0 && localData != f.dataMax {
		// The endpoint sending into the smaller window sees backpressure
		// first, independent of its QP number.
		yields = f.dataMax < localData
	} else if c.transport != nil && c.transport.qp != nil {
		local := c.transport.qp.Number
		yields = local < h.QPN
		if local == h.QPN && c.local != nil && c.remote != nil {
			yields = c.local.String() < c.remote.String()
		}
	}
	// An incoming ACK first repays outstanding control WRs. With a
	// small data window that can consume the ACK before a writer has
	// enough data credits to trigger the peer's next quarter-window ACK.
	threshold := rqAckThreshold(f.dataMax)
	f.minDataForControl = 0
	if yields && f.dataMax-reservedCtrl < threshold {
		f.minDataForControl = threshold
	}
	f.ring, f.ringMax = int(h.StaticRingSize), int(h.StaticRingSize)
	f.sqMu.Unlock()
	return nil
}

func (c *RDMAConnection) armWindowWait() {
	if c.cfg.MaxInflightBytesPerPoller > 0 {
		c.transport.poller.window.arm(c)
	}
}

func (c *RDMAConnection) sendLimits() (sqSlots, dataCredits, ringBytes, windowBytes int) {
	f := &c.flow
	f.sqMu.Lock()
	sqSlots = len(f.tx) - int(f.next-f.retired)
	dataCredits, ringBytes = f.data, f.ring
	f.sqMu.Unlock()
	windowBytes = math.MaxInt
	if limit := c.cfg.MaxInflightBytesPerPoller; limit > 0 {
		n := limit - c.transport.poller.window.used.Load()
		if n < int64(windowBytes) {
			windowBytes = int(n)
		}
	}
	return sqSlots, dataCredits, ringBytes, windowBytes
}

func lesser(a, b int) int {
	if a < b {
		return a
	}
	return b
}

func (c *RDMAConnection) applyCredits(m immediate) error {
	return c.applyRecvCredits(m, 0)
}

// Publish the incoming peer credits and the reposted control slot together.
// A writer spending the last newly available data credit must be able to
// piggyback the return of the control packet that supplied that credit.
func (c *RDMAConnection) applyRecvCredits(m immediate, repostedCtrl int) error {
	f := &c.flow
	f.sqMu.Lock()
	f.pendingCtrl += repostedCtrl
	rq := int(m.RQCredit)
	ring := int(m.RingCreditBytes) + int(m.RingCreditUnits)*64
	ctrl := lesser(rq, reservedCtrl-f.ctrl)
	if rq-ctrl > f.dataMax-f.data || ring > f.ringMax-f.ring {
		f.sqMu.Unlock()
		return errors.New("rdma: credit exceeds negotiated capacity")
	}
	f.ctrl += ctrl
	f.data += rq - ctrl
	f.ring += ring
	retry := f.creditBlocked && rq != 0 && f.ctrl > 0
	f.sqMu.Unlock()
	if m.Type == CTRL_CREDIT && c.manager != nil {
		c.manager.stats.CtrlCreditsRecv.Add(1)
	}
	if rq != 0 || ring != 0 {
		c.signalWrite()
		if retry {
			// Applying peer credit cannot initiate a credit packet. It may
			// unblock a previously submitted control send after CQ dispatch.
			c.transport.poller.table.deferCredit(c.transport.key, c.retryCredit)
		}
	}
	return nil
}

// Round a positive data window's quarter up without overflowing an int.
func rqAckThreshold(data int) int { return 1 + (data-1)/4 }

// creditDue is evaluated under sqMu. Returning the slot consumed by a credit
// packet alone never starts a second credit exchange.
func (c *RDMAConnection) creditDue(force bool) bool {
	f := &c.flow
	data := c.cfg.RQDepth - reservedCtrl - reservedFin
	return (force || f.forceCredit) && (f.pendingData > 0 || f.pendingRing > 0) ||
		f.pendingData >= rqAckThreshold(data) || f.pendingRing > 0 && f.pendingRing >= (c.cfg.StaticRingSize+1)/2
}

// withCredits computes a prospective piggyback. Debit only after verbs
// accepted the descriptor carrying it.
func (f *flowControl) withCredits(m immediate) (immediate, int, int) {
	rqMax := 0
	ring := 0
	switch m.Type {
	case DATA_SEND:
		rqMax = 1023
		m.RingCreditUnits = uint32(lesser(f.pendingRing/64, (1<<19)-1))
		ring = int(m.RingCreditUnits) * 64
	case DATA_WRITE_RING:
		rqMax = 63
	case CTRL_LEASE_REQ, CTRL_LEASE_GRANT:
		rqMax = 1023
	case DATA_WRITE_LEASE:
		rqMax = 127
	case CTRL_CREDIT:
		rqMax = 127
		ring = lesser(f.pendingRing, (1<<22)-1)
		m.RingCreditBytes = uint32(ring)
	}
	rq := lesser(f.pendingCtrl+f.pendingData, rqMax)
	m.RQCredit = uint16(rq)
	return m, rq, ring
}

func (f *flowControl) consumeReturns(rq, ring int) {
	ctrl := lesser(rq, f.pendingCtrl)
	f.pendingCtrl -= ctrl
	f.pendingData -= rq - ctrl
	f.pendingRing -= ring
	if f.pendingRing == 0 && f.pendingData == 0 {
		f.creditBlocked = false
		f.forceCredit = false
	}
}

func (c *RDMAConnection) flushCredits() error { return c.sendCredits(false) }
func (c *RDMAConnection) sendCredits(force bool) error {
	f := &c.flow
	f.sqMu.Lock()
	if force && (f.pendingData > 0 || f.pendingRing > 0) {
		f.forceCredit = true
	}
	due := !f.sqClosed && c.creditDue(false)
	f.sqMu.Unlock()
	if !due {
		return nil
	}
	err := c.postCredit()
	if errors.Is(err, ErrPoolBusy) || errors.Is(err, netpoll.ErrConnClosed) {
		return nil
	}
	return err
}

func (c *RDMAConnection) postCredit() error {
	f := &c.flow
	f.sqMu.Lock()
	_, err := c.postLocked(f.creditWR[:], nil, immediate{Type: CTRL_CREDIT}, 0, true, 0, 1)
	f.sqMu.Unlock()
	return err
}

func (c *RDMAConnection) retryCredit() bool {
	err := c.postCredit()
	if errors.Is(err, ErrPoolBusy) {
		return false
	}
	if err != nil && !errors.Is(err, netpoll.ErrConnClosed) {
		c.protocolError(err)
	}
	return true
}

// unadvertisedReturns includes both slots waiting for a batch and credits
// earned by already posted slots. Readers use this snapshot before sleeping.
func (c *RDMAConnection) unadvertisedReturns() (data, ring int) {
	f := &c.flow
	f.rqMu.Lock()
	data = len(f.refill) // Only ordinary DATA_SEND slots wait for a batch.
	f.rqMu.Unlock()
	f.sqMu.Lock()
	data += f.pendingData
	ring = f.pendingRing
	f.sqMu.Unlock()
	return data, ring
}

func (c *RDMAConnection) returnDataCredit(n int) {
	f := &c.flow
	f.sqMu.Lock()
	f.pendingData += n
	f.sqMu.Unlock()
	if err := c.flushCredits(); err != nil {
		c.protocolError(err)
	}
}

func (c *RDMAConnection) returnRingCredit(n int, spill bool) {
	if spill {
		if err := c.flushRefill(); err != nil {
			c.protocolError(err)
			return
		}
	}
	f := &c.flow
	f.sqMu.Lock()
	f.pendingRing += n
	f.sqMu.Unlock()
	if err := c.sendCredits(spill); err != nil {
		c.protocolError(err)
	}
}

func (c *RDMAConnection) tryPost(wrs []SendWRDesc, blocks []mrBlock, m immediate, payloadBytes int, forceSignal bool) (int, error) {
	if len(wrs) == 0 || len(wrs) > 128 || (len(blocks) != 0 && len(blocks) != len(wrs)) || payloadBytes < 0 {
		return 0, errors.New("rdma: invalid send chain")
	}
	firstImm, needRQ := len(wrs), 0
	dataBytes := 0
	for i, w := range wrs {
		if w.Opcode != WRWrite {
			if w.Opcode != WRSendWithImm && w.Opcode != WRWriteWithImm {
				return 0, errors.New("rdma: unsupported send opcode")
			}
			if i < firstImm {
				firstImm = i
			}
			needRQ++
		}
		if m.Type <= DATA_WRITE_RING {
			dataBytes += wrLength(w)
		}
	}
	if dataBytes != payloadBytes {
		return 0, errors.New("rdma: inconsistent send payload size")
	}
	f := &c.flow
	f.sqMu.Lock()
	defer f.sqMu.Unlock()
	return c.postLocked(wrs, blocks, m, dataBytes, forceSignal, firstImm, needRQ)
}

// tryPostFIN registers the full sequence before releasing sqMu. Even an
// immediate CQE must acquire that lock to retire the newly posted FIN.
func (c *RDMAConnection) tryPostFIN() <-chan struct{} {
	f := &c.flow
	if !f.sqMu.TryLock() {
		return nil
	}
	defer f.sqMu.Unlock()
	select {
	case <-c.transport.poller.cqFailed:
		return nil
	default:
	}
	wr := [1]SendWRDesc{{Opcode: WRSendWithImm}}
	n, _ := c.postLocked(wr[:], nil, immediate{Type: CTRL_FIN}, 0, true, 0, 1)
	if n == 0 {
		return nil
	}
	f.finSeq = f.next
	f.finDone = make(chan struct{})
	return f.finDone
}

// postLocked serializes the doorbell with sequence/credit accounting and
// CQ retirement. Only the posted prefix can consume credits or own DMA.
func (c *RDMAConnection) postLocked(wrs []SendWRDesc, blocks []mrBlock, m immediate, dataBytes int, forceSignal bool, firstImm, needRQ int) (int, error) {
	f := &c.flow
	if f.sqClosed || (c.closeBy.Load() != 0 && m.Type != CTRL_FIN) {
		return 0, netpoll.ErrConnClosed
	}
	if m.Type == CTRL_CREDIT && !c.creditDue(false) {
		f.creditBlocked = false
		return 0, nil
	}
	// In a small window, defer controls once the yielding peer has less
	// than one ACK batch left. Otherwise credit for the last data WRs
	// can all go to control debt, with too little data left to earn an ACK.
	if f.data < f.minDataForControl && (m.Type == CTRL_CREDIT || m.Type == CTRL_LEASE_GRANT) {
		if m.Type == CTRL_CREDIT {
			f.creditBlocked = true
		}
		return 0, ErrPoolBusy
	}
	avail := len(f.tx) - int(f.next-f.retired)
	if len(wrs) > avail {
		if m.Type == CTRL_CREDIT {
			f.creditBlocked = true
		}
		return 0, ErrPoolBusy
	}
	credits := &f.data
	switch m.Type {
	case CTRL_CREDIT, CTRL_LEASE_GRANT:
		credits = &f.ctrl
	case CTRL_FIN:
		credits = &f.fin
	}
	if needRQ > *credits {
		if m.Type == CTRL_CREDIT {
			f.creditBlocked = true
		}
		c.manager.stats.SendCreditWaits.Add(1)
		return 0, ErrPoolBusy
	}
	if m.Type == DATA_WRITE_RING && dataBytes > f.ring {
		c.manager.stats.RingCreditWaits.Add(1)
		return 0, ErrPoolBusy
	}
	pig, rq, ring := f.withCredits(m)
	word, err := pig.encode()
	if err != nil {
		return 0, err
	}
	base, err := m.encode()
	if err != nil {
		return 0, err
	}
	q := c.transport
	for i := range wrs {
		w := &wrs[i]
		seq := f.next + uint64(i) + 1
		id, err := encodeWRID(true, q.key.gen, q.key.idx, uint32(seq))
		if err != nil {
			return 0, err
		}
		w.WRID = id
		w.ImmData = base
		if i == firstImm {
			w.ImmData = word
		}
		// Low headroom and a bounded byte window both need a deliverable
		// completion even if this writer never submits another packet.
		w.Signaled = w.Opcode == WRWriteWithImm || (w.Opcode == WRSendWithImm && (m.Type != DATA_SEND || seq%uint64(c.cfg.SendSignalInterval) == 0)) ||
			i == len(wrs)-1 && (forceSignal || avail-len(wrs) < c.cfg.SendSignalInterval || c.cfg.MaxInflightBytesPerPoller > 0)
	}
	window := &q.poller.window
	limit := c.cfg.MaxInflightBytesPerPoller
	if !window.reserve(c, dataBytes, limit) {
		c.manager.stats.SendWindowWaits.Add(1)
		return 0, ErrPoolBusy
	}
	for i, b := range blocks {
		if b.gen != 0 && !c.pool.startDMA(b) {
			for _, prev := range blocks[:i] {
				if prev.gen != 0 {
					c.pool.finishDMA(prev)
				}
			}
			if limit > 0 {
				window.release(dataBytes)
			}
			return 0, errors.New("rdma: stale TX block")
		}
	}
	n, err := c.manager.backend.PostSendChain(q.qp, wrs)
	if n < 0 || n > len(wrs) {
		panic("rdma: invalid accepted send count")
	}
	if n < len(wrs) && err == nil {
		err = errors.New("rdma: partial send chain")
	}
	if len(blocks) != 0 {
		for _, b := range blocks[n:] {
			if b.gen != 0 {
				c.pool.finishDMA(b)
			}
		}
	}
	usedBytes, writes := 0, 0
	for i, w := range wrs[:n] {
		e := inflightSend{signaled: w.Signaled}
		if len(blocks) != 0 {
			e.block = blocks[i]
		}
		if w.Signaled {
			f.signaled++
		}
		if m.Type <= DATA_WRITE_RING {
			size := wrLength(w)
			usedBytes += size
			if limit > 0 {
				e.windowBytes = size
			}
			if w.Opcode == WRSendWithImm {
				c.manager.stats.SendPackets.Add(1)
				c.manager.stats.SendBytes.Add(uint64(size))
				if w.Inline != nil {
					c.manager.stats.SendInlinePackets.Add(1)
				}
			} else {
				writes++
			}
		}
		if w.Opcode != WRWrite {
			(*credits)--
		}
		f.tx[f.next%uint64(len(f.tx))] = e
		f.next++
	}
	if writes != 0 {
		c.manager.stats.WriteChains.Add(1)
		c.manager.stats.WriteWRsTotal.Add(uint64(writes))
		c.manager.stats.WriteBytes.Add(uint64(usedBytes))
	}
	if m.Type == DATA_WRITE_RING {
		f.ring -= usedBytes
	}
	if limit > 0 {
		window.release(dataBytes - usedBytes)
	}
	if n > firstImm {
		f.consumeReturns(rq, ring)
		switch m.Type {
		case CTRL_CREDIT:
			// A capped immediate may leave more of this same update to send.
			f.creditBlocked = c.creditDue(false)
			c.manager.stats.CtrlCreditsSent.Add(1)
		case CTRL_LEASE_REQ:
			c.manager.stats.LeaseRequests.Add(1)
		case CTRL_LEASE_GRANT:
			c.manager.stats.LeaseGrants.Add(1)
		}
	}
	return n, err
}

// retireSend requires sqMu. RC completion of a sequence fences all preceding
// successful unsignaled WRs, including sequences on the other side of wrap.
func (c *RDMAConnection) retireSend(n uint64) int {
	f := &c.flow
	finRetires := f.finDone != nil && f.finSeq-f.retired <= n
	window := 0
	for ; n > 0; n-- {
		e := &f.tx[f.retired%uint64(len(f.tx))]
		if e.block.gen != 0 {
			c.pool.finishDMA(e.block)
		}
		window += e.windowBytes
		if e.signaled {
			f.signaled--
		}
		*e = inflightSend{}
		f.retired++
	}
	if finRetires {
		close(f.finDone)
		f.finDone = nil
	}
	return window
}

func (c *RDMAConnection) finishSend(seq uint32) error {
	f := &c.flow
	f.sqMu.Lock()
	n := uint64(seq - uint32(f.retired))
	if n == 0 || n > f.next-f.retired {
		f.sqMu.Unlock()
		return errors.New("rdma: unexpected send completion sequence")
	}
	window := c.retireSend(n)
	due := !f.sqClosed && f.creditBlocked
	f.sqMu.Unlock()
	c.transport.poller.window.release(window)
	c.signalWrite()
	if due {
		return c.flushCredits()
	}
	return nil
}

func (c *RDMAConnection) prepostReceives(deadline time.Time, admission bool) error {
	f := &c.flow
	for {
		f.rqMu.Lock()
		left := c.cfg.RQDepth - len(f.rxPosted)
		closed := f.rqClosed
		f.rqMu.Unlock()
		if closed {
			return netpoll.ErrConnClosed
		}
		if left == 0 {
			return nil
		}
		var batch [64]recvReturn
		n := lesser(left, len(batch))
		for i := 0; i < n; i++ {
			b, err := c.allocBlockForSetup(c.cfg.RecvSlotSize, useRX, deadline, admission)
			if err != nil {
				for _, v := range batch[:i] {
					c.pool.release(v.block)
				}
				return err
			}
			batch[i].block = b
		}
		f.rqMu.Lock()
		_, err := c.postRecvLocked(batch[:n])
		f.rqMu.Unlock()
		if err != nil {
			return err
		}
	}
}

// postRecvLocked takes every incoming software reference. An accepted entry
// keeps both refs until its CQE. Roll back every unaccepted entry on error.
func (c *RDMAConnection) postRecvLocked(batch []recvReturn) (int, error) {
	f := &c.flow
	desc := f.recvDesc[:len(batch)]
	started, n := 0, 0
	var err error
	q := c.transport
	if f.rqClosed {
		err = netpoll.ErrConnClosed
	} else {
		for i, slot := range batch {
			v, ok := c.pool.lookup(slot.block.ID)
			if !ok || !c.pool.startDMA(slot.block) {
				err = errors.New("rdma: stale receive block")
				break
			}
			started++
			id, idErr := encodeWRID(false, q.key.gen, q.key.idx, uint32(slot.block.ID))
			if idErr != nil {
				err = idErr
				break
			}
			desc[i] = RecvWRDesc{WRID: id, Local: SGE{Addr: v.Addr, LKey: v.LKey, Length: uint32(c.cfg.RecvSlotSize)}}
		}
		if err == nil {
			n, err = c.manager.backend.PostRecvBatch(q.qp, desc)
			if n < 0 || n > len(batch) {
				panic("rdma: invalid accepted receive count")
			}
			if n < len(batch) && err == nil {
				err = errors.New("rdma: partial receive batch")
			}
		}
	}
	for i, slot := range batch {
		if i < n {
			f.rxPosted[slot.block.ID] = slot.block
			continue
		}
		if i < started {
			c.pool.finishDMA(slot.block)
		}
		c.pool.release(slot.block)
	}
	return n, err
}

func (c *RDMAConnection) takeRecv(id BlockID) (mrBlock, error) {
	f := &c.flow
	f.rqMu.Lock()
	b, ok := f.rxPosted[id]
	if ok {
		delete(f.rxPosted, id)
	}
	f.rqMu.Unlock()
	if !ok {
		return mrBlock{}, errors.New("rdma: unexpected receive completion")
	}
	c.pool.finishDMA(b)
	return b, nil
}

func (c *RDMAConnection) recycleCreditRecv(b mrBlock, m immediate) error {
	f := &c.flow
	f.rqMu.Lock()
	if f.rqClosed {
		f.rqMu.Unlock()
		c.pool.release(b)
		return nil
	}
	batch := [1]recvReturn{{block: b, typ: m.Type}}
	n, err := c.postRecvLocked(batch[:])
	f.rqMu.Unlock()
	if err != nil {
		return err
	}
	return c.applyRecvCredits(m, n)
}

func (c *RDMAConnection) recycleRecv(b mrBlock, t MsgType) error {
	return c.refillRecv(recvReturn{block: b, typ: t})
}

func (c *RDMAConnection) recycleRecvDeferred(b mrBlock, t MsgType) error {
	return c.refillRecv(recvReturn{block: b, typ: t, deferCredit: true})
}

func (c *RDMAConnection) refillRecv(slot recvReturn) error {
	f := &c.flow
	f.rqMu.Lock()
	if f.rqClosed {
		f.rqMu.Unlock()
		c.pool.release(slot.block)
		return nil
	}
	f.refill = append(f.refill, slot)
	if slot.typ == DATA_SEND && len(f.refill) < c.cfg.RecvRefillBatch {
		f.rqMu.Unlock()
		return nil
	}
	return c.repostAndUnlock(slot.typ != CTRL_LEASE_REQ)
}

func (c *RDMAConnection) flushRefill() error {
	f := &c.flow
	f.rqMu.Lock()
	if len(f.refill) == 0 {
		f.rqMu.Unlock()
		return nil
	}
	return c.repostAndUnlock(true)
}

func (c *RDMAConnection) repostAndUnlock(flush bool) error {
	f := &c.flow
	n, err := c.postRecvLocked(f.refill)
	data, ctrl := 0, 0
	for _, slot := range f.refill[:n] {
		if slot.deferCredit {
			continue
		}
		switch slot.typ {
		case CTRL_CREDIT, CTRL_LEASE_GRANT:
			ctrl++
		case CTRL_FIN:
		default:
			data++
		}
	}
	f.refill = f.refill[:0]
	f.rqMu.Unlock()
	f.sqMu.Lock()
	f.pendingCtrl += ctrl
	f.pendingData += data
	f.sqMu.Unlock()
	if err != nil || !flush {
		// LEASE_REQ's slot credit rides its GRANT. The returned GRANT
		// slot in turn rides the local WRITE_WITH_IMM.
		return err
	}
	return c.flushCredits()
}

// stopPosting runs on the CQ owner before moving the QP to ERR. If the
// last send was unsignaled and the peer is still available, append a signaled
// WR to cover that prefix. After a FIN or transport failure, the peer's QP
// can already be in ERR. The CQ sweep and DestroyQP fence the remaining DMA.
func (c *RDMAConnection) stopPosting(faulted bool) {
	f := &c.flow
	f.sqMu.Lock()
	pending := f.next - f.retired
	peerAvailable := !faulted && !c.finSeen.Load() && c.failure.Load() == nil
	if peerAvailable && !f.sqClosed && c.transport.poller.fatalErr == nil && pending > 0 && pending < uint64(len(f.tx)) &&
		!f.tx[(f.next-1)%uint64(len(f.tx))].signaled {
		// IBTA Vol. 1 §9.4.3 and C9-88: a zero-byte RC RDMA WRITE
		// has no remote R_Key check. Without immediate it consumes no RQ
		// entry and creates no remote CQE. It consumes only one local SQ WR.
		q := c.transport
		id, err := encodeWRID(true, q.key.gen, q.key.idx, uint32(f.next+1))
		if err == nil {
			wr := [1]SendWRDesc{{WRID: id, Opcode: WRWrite, Signaled: true}}
			if n, _ := c.manager.backend.PostSendChain(q.qp, wr[:]); n == 1 {
				f.tx[f.next%uint64(len(f.tx))] = inflightSend{signaled: true}
				f.next++
				f.signaled++
			}
		}
	}
	f.sqClosed = true
	f.sqMu.Unlock()
	f.rqMu.Lock()
	f.rqClosed = true
	f.rqMu.Unlock()
}

// At drain time the SQ is closed. After every signaled WR retires, a
// nonempty ledger means that the provider did not accept a covering fence.
func (c *RDMAConnection) flowHasTail() bool {
	f := &c.flow
	f.sqMu.Lock()
	defer f.sqMu.Unlock()
	return f.retired != f.next
}

func (c *RDMAConnection) flowDrained() bool {
	f := &c.flow
	f.sqMu.Lock()
	sq := f.signaled == 0
	f.sqMu.Unlock()
	f.rqMu.Lock()
	rq := len(f.rxPosted) == 0
	f.rqMu.Unlock()
	return sq && rq
}

// DestroyQP is the DMA fence for a successful unsignaled tail with no later
// CQE, and for all outstanding work if the CQ itself failed.
func (c *RDMAConnection) destroyFlow() {
	f := &c.flow
	f.sqMu.Lock()
	f.sqClosed = true
	window := c.retireSend(f.next - f.retired)
	f.sqMu.Unlock()
	c.transport.poller.window.disarm(c)
	c.transport.poller.window.release(window)
	f.rqMu.Lock()
	f.rqClosed = true
	for id, b := range f.rxPosted {
		c.pool.finishDMA(b)
		c.pool.release(b)
		delete(f.rxPosted, id)
	}
	for _, s := range f.refill {
		c.pool.release(s.block)
	}
	f.refill = nil
	f.rqMu.Unlock()
}
