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
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/cloudwego/netpoll"
)

var _ netpoll.Connection = (*RDMAConnection)(nil)

var errWriteExpired = netpoll.Exception(netpoll.ErrWriteTimeout, "RDMA write")

const deferredRQCredit uint8 = 1 << 1

const finWaitBudget = 5 * time.Millisecond

type connectionFailure struct{ err error }

type poolPulse struct{ ready chan struct{} }

func (m *Manager) waitPool() <-chan struct{} {
	for {
		if p := m.poolPulse.Load(); p != nil {
			return p.ready
		}
		p := &poolPulse{make(chan struct{})}
		if m.poolPulse.CompareAndSwap(nil, p) {
			return p.ready
		}
	}
}

type receivedLease struct {
	mrGrant
	advertised bool
}

type pendingLease struct {
	id     uint16
	bytes  uint32
	result chan leaseGrant
}

// RDMAConnection is an ordered byte stream over a single reliable connected QP.
type RDMAConnection struct {
	manager       *Manager
	transport     *managedQP
	cfg           Config
	pool          *mrPool
	peer          HelloFrame
	local, remote net.Addr
	oob           net.Conn
	flow          flowControl
	rx            *rxRing
	reader        *RDMAReader
	writer        *RDMAWriter
	events        connEvents

	setupMu                        sync.Mutex
	active, finSeen, writePoisoned atomic.Bool
	closeBy                        atomic.Uint32 // 1 local, 2 manager or transport error
	closing                        chan struct{}
	readWake, writeWake            chan struct{}

	readTimeout, writeTimeout   atomic.Int64
	readDeadline, writeDeadline atomic.Int64

	failure atomic.Pointer[connectionFailure]

	ring             mrBlock // advertised SW reference kept until the last reader releases
	ringHead         uint64  // CQ owner only
	ringReleasedTail atomic.Uint64
	// The CQ owner reuses the usual single grant and its control frame.
	leases        map[uint16]*receivedLease
	initialGrant  receivedLease
	spareGrant    *receivedLease
	grantWire     [leaseHeaderSize + MaxExtentsPerGrant*leaseExtentSize]byte
	grantWR       [1]SendWRDesc
	requestWR     [1]SendWRDesc // single writer
	request       atomic.Pointer[pendingLease]
	nextLease     uint16 // one writer
	callbacksDone chan struct{}
}

// newRDMAConnection prepares all receives in INIT. The control plane can now
// advertise localHello; connectPeer installs the remote parameters separately.
func newRDMAConnection(m *Manager, local, remote net.Addr) (*RDMAConnection, error) {
	return prepareConnection(m, local, remote, time.Now().Add(m.cfg.HandshakeTimeout), m.cfg.WriteTargetMode, false)
}

func newHandshakeConnection(m *Manager, local, remote net.Addr, deadline time.Time, target WriteTargetMode) (*RDMAConnection, error) {
	return prepareConnection(m, local, remote, deadline, target, true)
}

func prepareConnection(m *Manager, local, remote net.Addr, deadline time.Time, target WriteTargetMode, negotiating bool) (*RDMAConnection, error) {
	cfg := m.cfg
	cfg.WriteTargetMode = target
	if target == WriteTargetLease && m.autoThreshold {
		cfg.LargeWriteThreshold = 16 << 10
	}
	// Allow two descriptor windows beyond the defer-credit threshold for
	// already posted waves. Only a lease can publish 16 extents at once.
	perWave := MaxExtentsPerGrant
	if cfg.DataMode == DataModeSendOnly {
		perWave = 1
	} else if !negotiating && cfg.WriteTargetMode == WriteTargetStaticRing {
		perWave = 2 // a write may wrap at the end of the ring
	}
	if uint64(cfg.RQDepth) > (1<<31)/uint64(4*perWave) {
		return nil, errors.New("rdma: receive window exceeds descriptor index range")
	}
	need := uint64(cfg.RQDepth) * uint64(4*perWave)
	capacity := 1
	for uint64(capacity) < need {
		if capacity > math.MaxInt/2 {
			return nil, errors.New("rdma: receive window exceeds addressable memory")
		}
		capacity *= 2
	}
	rx, err := newRXRing(capacity)
	if err != nil {
		return nil, err
	}
	c := &RDMAConnection{
		manager: m, cfg: cfg, pool: m.pool, local: local, remote: remote, rx: rx,
		closing: make(chan struct{}), readWake: make(chan struct{}, 1), writeWake: make(chan struct{}, 1),
		leases: make(map[uint16]*receivedLease), callbacksDone: make(chan struct{}),
	}
	c.spareGrant = &c.initialGrant
	c.reader = newRDMAReader(c)
	c.writer = newRDMAWriter(c)
	c.initFlow()
	c.initEvents()
	c.setupMu.Lock()
	_, err = m.bindQP(pollerHandler{
		onCompletion: c.complete, notifyReadable: c.notifyReadable, onHup: c.recordFailure, deferOrderedHUP: c.deferOrderedHUP,
		beginShutdown: c.stopPosting, drained: c.flowDrained, hasUnfencedTail: c.flowHasTail, onDestroyed: c.destroyFlow,
	}, func(q *managedQP) {
		c.transport = q
		c.cfg.MaxInlineData = q.qp.inlineLimit(c.cfg.MaxInlineData)
		q.reset = true
		q.beforeClose = c.quiesce
		q.afterDestroy = c.releaseConnection
	})
	if err != nil {
		c.setupMu.Unlock()
		return nil, err
	}
	err = m.backend.ModifyQPToInit(c.transport.qp, cfg.PortNum)
	c.transport.reset = err != nil
	if err == nil && cfg.WriteTargetMode == WriteTargetStaticRing {
		c.ring, err = c.allocBlockForSetup(cfg.StaticRingSize, useStaticRing, deadline, negotiating)
	}
	if err == nil {
		err = c.prepostReceives(deadline, negotiating)
	}
	c.setupMu.Unlock()
	if err != nil {
		if errors.Is(err, netpoll.ErrWriteTimeout) {
			err = netpoll.Exception(netpoll.ErrDialTimeout, "RDMA connection setup")
		}
		return nil, errors.Join(err, c.transport.close())
	}
	return c, nil
}

func (c *RDMAConnection) localHello() HelloFrame {
	c.setupMu.Lock()
	defer c.setupMu.Unlock()
	if c.closeBy.Load() != 0 {
		return HelloFrame{}
	}
	h := HelloFrame{
		DataMode:             c.cfg.DataMode,
		WriteTargetMode:      c.cfg.WriteTargetMode,
		QPN:                  c.transport.qp.Number,
		ReservedCtrlCredits:  reservedCtrl,
		RecvSlotSize:         uint32(c.cfg.RecvSlotSize),
		InitialDataRQCredits: uint32(c.cfg.RQDepth - reservedCtrl - reservedFin),
		MaxInlineData:        uint32(c.cfg.MaxInlineData),
	}
	if c.ring.gen != 0 {
		if v, ok := c.pool.lookup(c.ring.ID); ok {
			h.StaticRingAddr = v.Addr
			h.StaticRingRKey = v.RKey
			h.StaticRingSize = uint32(c.cfg.StaticRingSize)
		}
	}
	return h
}

func (c *RDMAConnection) connectPeer(peer HelloFrame) error {
	return c.connectNegotiated(peer, c.cfg.DataMode, c.cfg.WriteTargetMode, c.cfg.GIDIndex, 0)
}

func (c *RDMAConnection) connectNegotiated(peer HelloFrame, data DataMode, target WriteTargetMode, gidIndex int, localPSN uint32) error {
	c.setupMu.Lock()
	defer c.setupMu.Unlock()
	if c.closeBy.Load() != 0 || c.active.Load() {
		return errManagerClosed
	}
	if peer.RecvSlotSize != recvBlockSize || peer.ReservedCtrlCredits != reservedCtrl || peer.InitialDataRQCredits == 0 {
		return errors.New("rdma: invalid peer receive geometry")
	}
	if target == WriteTargetStaticRing {
		size := peer.StaticRingSize
		if size < 64<<10 || size > 4<<20 || size&(size-1) != 0 || peer.StaticRingAddr > math.MaxUint64-uint64(size) {
			return errors.New("rdma: invalid remote ring")
		}
	}
	if target == WriteTargetLease && c.ring.gen != 0 {
		c.pool.release(c.ring)
		c.ring = mrBlock{}
	}
	c.cfg.DataMode = data
	c.cfg.WriteTargetMode = target
	if target == WriteTargetLease && c.manager.autoThreshold {
		c.cfg.LargeWriteThreshold = 16 << 10
	}
	c.peer = peer
	if err := c.initPeerCredits(); err != nil {
		return err
	}
	path := QPPath{QPN: peer.QPN, PSN: peer.PSN, GID: peer.GID, LID: peer.LID, MTU: peer.MTU, GIDIndex: gidIndex}
	if err := c.manager.backend.ModifyQPToRTR(c.transport.qp, path); err != nil {
		return err
	}
	if err := c.manager.backend.ModifyQPToRTS(c.transport.qp, localPSN); err != nil {
		return err
	}
	c.active.Store(true)
	return nil
}

func signal(ch chan struct{}) {
	select {
	case ch <- struct{}{}:
	default:
	}
}
func (c *RDMAConnection) signalWrite() { signal(c.writeWake) }
func (c *RDMAConnection) notifyReadable() {
	signal(c.readWake)
	c.scheduleRequest()
}

func (c *RDMAConnection) Reader() netpoll.Reader      { return c.reader }
func (c *RDMAConnection) Writer() netpoll.Writer      { return c.writer }
func (c *RDMAConnection) Read(b []byte) (int, error)  { return c.reader.Read(b) }
func (c *RDMAConnection) Write(b []byte) (int, error) { return c.writer.write(b) }
func (c *RDMAConnection) LocalAddr() net.Addr         { return c.local }
func (c *RDMAConnection) RemoteAddr() net.Addr        { return c.remote }
func (c *RDMAConnection) IsActive() bool              { return c.active.Load() && c.closeBy.Load() == 0 }
func (c *RDMAConnection) IsHealthyForReuse(ownerWaitTimeout ...time.Duration) bool {
	if !c.IsActive() || c.finSeen.Load() || c.writePoisoned.Load() {
		return false
	}
	var wait time.Duration
	if len(ownerWaitTimeout) > 0 {
		wait = ownerWaitTimeout[0]
	}
	return c.writer.idleWithin(wait) && c.IsActive() && !c.finSeen.Load() && !c.writePoisoned.Load()
}

func (c *RDMAConnection) SetIdleTimeout(d time.Duration) error {
	if d < 0 {
		return errors.New("rdma: negative idle timeout")
	}
	if tcp, ok := c.oob.(*net.TCPConn); ok {
		if err := tcp.SetKeepAlive(d > 0); err != nil {
			return err
		}
		if d > 0 {
			return tcp.SetKeepAlivePeriod(d)
		}
	}
	return nil
}

func (c *RDMAConnection) SetReadTimeout(d time.Duration) error {
	c.readTimeout.Store(int64(d))
	signal(c.readWake)
	return nil
}

func (c *RDMAConnection) SetWriteTimeout(d time.Duration) error {
	c.writeTimeout.Store(int64(d))
	c.signalWrite()
	return nil
}

func deadlineValue(d time.Time) int64 {
	if d.IsZero() {
		return 0
	}
	return d.UnixNano()
}

func (c *RDMAConnection) SetReadDeadline(d time.Time) error {
	c.readDeadline.Store(deadlineValue(d))
	signal(c.readWake)
	return nil
}

func (c *RDMAConnection) SetWriteDeadline(d time.Time) error {
	c.writeDeadline.Store(deadlineValue(d))
	c.signalWrite()
	return nil
}

func (c *RDMAConnection) SetDeadline(d time.Time) error {
	_ = c.SetReadDeadline(d)
	return c.SetWriteDeadline(d)
}

func earlier(a, b time.Time) time.Time {
	if a.IsZero() || !b.IsZero() && b.Before(a) {
		return b
	}
	return a
}

func limit(start time.Time, dur, abs int64) time.Time {
	var v time.Time
	if dur > 0 {
		v = start.Add(time.Duration(dur))
	}
	if abs != 0 {
		v = earlier(v, time.Unix(0, abs))
	}
	return v
}

func (c *RDMAConnection) readLimit(start time.Time) time.Time {
	return limit(start, c.readTimeout.Load(), c.readDeadline.Load())
}

func (c *RDMAConnection) writeLimit() time.Time {
	return limit(time.Now(), c.writeTimeout.Load(), 0)
}

func (c *RDMAConnection) effectiveWriteLimit(op time.Time) time.Time {
	if absolute := c.writeDeadline.Load(); absolute != 0 {
		return earlier(op, time.Unix(0, absolute))
	}
	return op
}

func (c *RDMAConnection) waitWrite(deadline time.Time) error {
	return c.waitResource(nil, deadline)
}

func (c *RDMAConnection) waitResource(ch <-chan struct{}, deadline time.Time) error {
	select {
	case <-c.closing:
		return c.closedError()
	default:
	}
	deadline = c.effectiveWriteLimit(deadline)
	var alarm <-chan time.Time
	if !deadline.IsZero() {
		left := time.Until(deadline)
		if left <= 0 {
			return errWriteExpired
		}
		timer := time.NewTimer(left)
		defer timer.Stop()
		alarm = timer.C
	}
	select {
	case <-c.closing:
		return c.closedError()
	case <-alarm:
		return errWriteExpired
	case <-ch:
		return nil
	case <-c.writeWake:
		return nil
	}
}

func (c *RDMAConnection) allocBlock(n int, use blockUse, deadline time.Time) (mrBlock, error) {
	return c.allocBlockForSetup(n, use, deadline, false)
}

func (c *RDMAConnection) allocBlockForSetup(n int, use blockUse, deadline time.Time, admission bool) (mrBlock, error) {
	for {
		b, err := c.pool.tryAllocBlock(n, use)
		if !errors.Is(err, ErrPoolBusy) {
			return b, err
		}
		wait := c.manager.waitPool()
		b, err = c.pool.tryAllocBlock(n, use)
		if !errors.Is(err, ErrPoolBusy) {
			return b, err
		}
		if admission && c.pool.stats.PinnedBytes.Load()+uint64(c.pool.slabSize) > uint64(c.pool.maxPinned) {
			// The last slab may be between accounting and publishing its free
			// blocks. Wait for an outstanding growth of this class, otherwise
			// make one final allocation before negotiating rejection or fallback.
			class := class4K
			if use == useStaticRing {
				class = classRing
			}
			if !c.pool.classes[class].requested.Load() {
				return c.pool.tryAllocBlock(n, use)
			}
		}
		if err = c.waitResource(wait, deadline); err != nil {
			return mrBlock{}, err
		}
	}
}

func (c *RDMAConnection) allocTX(n int, deadline time.Time) (mrBlock, error) {
	return c.allocBlock(n, useTX, deadline)
}

func (c *RDMAConnection) poisonWrite() {
	c.writePoisoned.Store(true)
	c.protocolError(errWriteExpired)
}

func (c *RDMAConnection) markClosing(by uint32) bool {
	if !c.closeBy.CompareAndSwap(0, by) {
		return false
	}
	close(c.closing)
	return true
}

func (c *RDMAConnection) recordFailure(err error) {
	if err != nil {
		c.failure.CompareAndSwap(nil, &connectionFailure{closedCause(err)})
	}
}

func (c *RDMAConnection) closedError() error {
	if reason := c.failure.Load(); reason != nil {
		return reason.err
	}
	return netpoll.Exception(netpoll.ErrConnClosed, "RDMA connection")
}

func (c *RDMAConnection) protocolError(err error) {
	c.recordFailure(err)
	if c.markClosing(2) {
		go func() { _ = c.transport.close() }()
	}
}

func (c *RDMAConnection) quiesce() {
	c.markClosing(2)
	// Join setup and the writer outside both the CQ and the posting locks.
	c.setupMu.Lock()
	wasActive := c.active.Load()
	c.setupMu.Unlock()
	c.writer.stopFlush()
	if c.closeBy.Load() != 1 || !wasActive || c.finSeen.Load() || c.writePoisoned.Load() {
		return
	}
	deadline := time.Now().Add(finWaitBudget)
	if done := c.tryPostFIN(); done != nil {
		// Give the FIN and earlier data a chance to leave the SQ before ERR
		// flushes pending work. The CQ owner remains free to retire them.
		timer := time.NewTimer(time.Until(deadline))
		defer timer.Stop()
		select {
		case <-done:
		case <-c.transport.poller.cqFailed:
		case <-timer.C:
		}
	}
}

func (c *RDMAConnection) Close() error {
	won := c.markClosing(1)
	// A callback can close its own connection. It must unwind before phase 7.
	if c.events.processing.Load() {
		if won {
			go func() { _ = c.transport.close() }()
		}
		return nil
	}
	return c.transport.close()
}

func (c *RDMAConnection) releaseConnection() {
	c.events.barrier.Lock()
	c.events.request.Store(nil)
	c.events.barrier.Unlock()
	c.reader.shutdown()
	c.writer.shutdown()
	for id, g := range c.leases {
		c.releaseGrant(g)
		delete(c.leases, id)
	}
	if c.ring.gen != 0 {
		c.pool.release(c.ring)
	}
	if c.oob != nil {
		_ = c.oob.Close()
	}
	c.dispatchDisconnect()
}

// complete runs on the sole CQ owner. A successful RQ completion transfers
// the posted block's software reference either to the reader or back to RQ.
func (c *RDMAConnection) complete(w WC) bool {
	send, _, _, low := decodeWRID(w.WRID)
	if send {
		if err := c.finishSend(low); err != nil {
			c.protocolError(err)
		}
		return false
	}
	b, err := c.takeRecv(BlockID(low))
	if err != nil {
		c.protocolError(err)
		return false
	}
	if w.Status != WCSuccess || c.closeBy.Load() != 0 {
		c.pool.release(b)
		return false
	}
	if !w.WithImm {
		c.pool.release(b)
		c.protocolError(errors.New("rdma: receive missing immediate"))
		return false
	}
	msg, err := decodeImmediate(w.ImmData)
	isWrite := msg.Type == DATA_WRITE_RING || msg.Type == DATA_WRITE_LEASE
	if err == nil && c.finSeen.Load() && msg.Type != CTRL_CREDIT {
		err = errors.New("rdma: data or handshake after FIN")
	}
	if err == nil && (c.cfg.DataMode == DataModeWriteImmOnly && msg.Type == DATA_SEND ||
		c.cfg.DataMode == DataModeSendOnly && (isWrite || msg.Type == CTRL_LEASE_REQ)) {
		err = errors.New("rdma: receive primitive violates negotiated data mode")
	}
	if err == nil && isWrite != (w.Opcode == WCRecvRDMAWithImm) {
		err = errors.New("rdma: immediate and CQ opcode disagree")
	}
	// A returned credit that enables the last available data send must
	// also make this control slot available for piggyback on that send.
	creditControl := msg.Type == CTRL_CREDIT || msg.Type == CTRL_LEASE_GRANT
	if err == nil && !creditControl {
		err = c.applyCredits(msg)
	}
	if err != nil {
		c.pool.release(b)
		c.protocolError(err)
		return false
	}
	if isWrite {
		// Leave headroom for every already-advertised credit, including 16
		// extents per lease. Hold further data credits until the worker releases
		// the wave, while reposting the consumed, untouched RQ slot immediately.
		deferCredit := c.rx.head.Load()-c.rx.tail.Load() >= uint32(len(c.rx.entries)/2)
		if deferCredit {
			err = c.recycleRecvDeferred(b, msg.Type)
		} else {
			err = c.recycleRecv(b, msg.Type)
		}
		if err == nil {
			err = c.receiveWrite(msg, deferCredit)
		}
		if err != nil {
			c.protocolError(err)
			return false
		}
		return true
	}
	if w.ByteLen > uint32(c.cfg.RecvSlotSize) {
		c.pool.release(b)
		c.protocolError(errors.New("rdma: oversized receive"))
		return false
	}
	if msg.Type == DATA_SEND {
		if w.ByteLen == 0 {
			err = c.recycleRecv(b, DATA_SEND)
		} else if c.reader.publish(rxSegment{kind: rxSegRecvSlot, blockID: uint32(b.ID), length: w.ByteLen}) {
			return true
		} else {
			c.pool.release(b)
			err = errors.New("rdma: receive descriptors exhausted")
		}
		if err != nil {
			c.protocolError(err)
		}
		return false
	}
	var req leaseRequest
	var grant leaseGrant
	switch msg.Type {
	case CTRL_LEASE_REQ, CTRL_LEASE_GRANT:
		v, ok := c.pool.lookup(b.ID)
		if !ok {
			err = errors.New("rdma: unknown control buffer")
		} else if msg.Type == CTRL_LEASE_REQ {
			req, err = decodeLeaseRequest(v.Bytes[:w.ByteLen])
		} else {
			grant, err = decodeLeaseGrant(v.Bytes[:w.ByteLen])
		}
	case CTRL_FIN, CTRL_CREDIT:
		if w.ByteLen != 0 {
			err = errors.New("rdma: unexpected control payload")
		}
	default:
		err = errors.New("rdma: unknown receive type")
	}
	if err != nil {
		c.pool.release(b)
		c.protocolError(err)
		return false
	}
	if creditControl {
		err = c.recycleCreditRecv(b, msg)
	} else {
		err = c.recycleRecv(b, msg.Type)
	}
	if err != nil {
		c.protocolError(err)
		return false
	}
	switch msg.Type {
	case CTRL_LEASE_REQ:
		err = c.receiveRequest(req)
	case CTRL_LEASE_GRANT:
		req := c.request.Load()
		if req == nil || req.id != grant.LeaseID || req.bytes != grant.TotalBytes {
			err = errors.New("rdma: unsolicited lease grant")
		} else {
			select {
			case req.result <- grant:
				c.signalWrite()
			default:
				err = errors.New("rdma: duplicate lease grant")
			}
		}
	case CTRL_FIN:
		if c.finSeen.Swap(true) || !c.reader.publish(rxSegment{kind: rxSegEOF}) {
			err = errors.New("rdma: invalid FIN")
		} else {
			return true
		}
	}
	if err != nil {
		c.protocolError(err)
	}
	return false
}

func (c *RDMAConnection) receiveWrite(m immediate, deferCredit bool) error {
	var flags uint8
	if deferCredit {
		flags = deferredRQCredit
	}
	switch m.Type {
	case DATA_WRITE_LEASE:
		g, ok := c.leases[m.LeaseID]
		if !ok || !g.advertised {
			return errors.New("rdma: unknown WRITE lease")
		}
		delete(c.leases, m.LeaseID)
		c.spareGrant = g
		for i, e := range g.Extents[:g.Count] {
			c.pool.finishDMA(e.Block)
			s := rxSegment{kind: rxSegLeaseBlock, blockID: uint32(e.Block.ID), length: uint32(e.Length)}
			if i == g.Count-1 {
				s.flags = flags
			}
			if !c.reader.publish(s) {
				c.pool.release(e.Block)
				for _, left := range g.Extents[i+1 : g.Count] {
					c.pool.finishDMA(left.Block)
					c.pool.release(left.Block)
				}
				return errors.New("rdma: lease descriptors exhausted")
			}
		}
	case DATA_WRITE_RING:
		n := uint64(m.TotalWaveWriteBytes)
		size := uint64(c.cfg.StaticRingSize)
		if c.ring.gen == 0 || n == 0 || n > size || c.ringHead-c.ringReleasedTail.Load() > size-n {
			return errors.New("rdma: WRITE exceeds advertised ring")
		}
		for n > 0 {
			offset := c.ringHead % size
			part := size - offset
			if part > n {
				part = n
			}
			s := rxSegment{kind: rxSegWriteRing, blockID: uint32(c.ring.ID), offset: uint32(offset), length: uint32(part)}
			if part == n {
				s.flags = flags
			}
			if !c.reader.publish(s) {
				return errors.New("rdma: ring descriptors exhausted")
			}
			c.ringHead += part
			n -= part
		}
	}
	return nil
}

func (c *RDMAConnection) recycleSegment(s rxSegment) {
	switch s.kind {
	case rxSegRecvSlot:
		b, ok := c.pool.blockByID(BlockID(s.blockID))
		if ok {
			if err := c.recycleRecv(b, DATA_SEND); err != nil {
				c.protocolError(err)
			}
		}
	case rxSegLeaseBlock:
		c.pool.releaseID(BlockID(s.blockID))
	case rxSegWriteRing:
		c.ringReleasedTail.Add(uint64(s.length))
		c.returnRingCredit(int(s.length), false)
	}
	if s.flags&deferredRQCredit != 0 {
		c.returnDataCredit(1)
	}
}

func (c *RDMAConnection) postControl(msg immediate, data []byte, w *[1]SendWRDesc) error {
	w[0] = SendWRDesc{Opcode: WRSendWithImm}
	var block [1]mrBlock
	var used []mrBlock
	inline := c.cfg.MaxInlineData
	if int(c.peer.MaxInlineData) < inline {
		inline = int(c.peer.MaxInlineData)
	}
	if len(data) <= inline {
		w[0].Inline = data
	} else {
		b, err := c.pool.tryAllocBlock(len(data), useTX)
		if err != nil {
			return err
		}
		defer c.pool.release(b)
		v, _ := c.pool.lookup(b.ID)
		copy(v.Bytes, data)
		w[0].Local = SGE{Addr: v.Addr, LKey: v.LKey, Length: uint32(len(data))}
		block[0] = b
		used = block[:]
	}
	_, err := c.tryPost(w[:], used, msg, 0, true)
	w[0].Inline = nil
	return err
}

func (c *RDMAConnection) releaseGrant(g *receivedLease) {
	for _, e := range g.Extents[:g.Count] {
		c.pool.finishDMA(e.Block)
		c.pool.release(e.Block)
	}
}

func (c *RDMAConnection) receiveRequest(r leaseRequest) error {
	if c.cfg.WriteTargetMode != WriteTargetLease {
		return errors.New("rdma: lease request on static connection")
	}
	if _, exists := c.leases[r.LeaseID]; exists {
		return errors.New("rdma: duplicate lease ID")
	}
	g := c.spareGrant
	if g == nil {
		g = new(receivedLease)
	}
	g.Count = 0
	g.advertised = false
	c.spareGrant = nil
	c.leases[r.LeaseID] = g
	if !c.acquireGrant(r, g) && !c.transport.poller.table.queueLease(c.transport.key, r.LeaseID, func() bool {
		return c.acquireGrant(r, g)
	}, nil) {
		return errors.New("rdma: cannot queue lease")
	}
	return nil
}

func (c *RDMAConnection) acquireGrant(r leaseRequest, g *receivedLease) bool {
	got, err := c.pool.TryAllocExtents(int(r.ReqBytes))
	if errors.Is(err, ErrPoolBusy) {
		return false
	}
	if err != nil {
		c.protocolError(err)
		return true
	}
	g.mrGrant = got
	for _, e := range g.Extents[:g.Count] {
		c.pool.startDMA(e.Block)
	}
	if !c.sendGrant(r, g) && !c.transport.poller.table.deferGrant(c.transport.key, r.LeaseID, func() bool {
		return c.sendGrant(r, g)
	}, nil) {
		c.protocolError(errors.New("rdma: cannot queue grant"))
	}
	return true
}

// Re-encode on a deferred retry: the CQ owner shares this scratch space across grants.
func (c *RDMAConnection) sendGrant(r leaseRequest, g *receivedLease) bool {
	out := leaseGrant{LeaseID: r.LeaseID, Count: uint16(g.Count), TotalBytes: r.ReqBytes}
	for i, e := range g.Extents[:g.Count] {
		v, _ := c.pool.lookup(e.Block.ID)
		out.Extents[i] = LeaseExtent{RAddr: v.Addr, RKey: v.RKey, Length: uint32(e.Length)}
	}
	n, err := out.encode(c.grantWire[:])
	if err == nil {
		err = c.postControl(immediate{Type: CTRL_LEASE_GRANT}, c.grantWire[:n], &c.grantWR)
	}
	if errors.Is(err, ErrPoolBusy) {
		return false
	}
	if err != nil {
		c.protocolError(err)
	} else {
		g.advertised = true
	}
	return true
}

func (c *RDMAConnection) requestLease(n int, deadline time.Time) (leaseGrant, error) {
	c.nextLease++
	r := &pendingLease{id: c.nextLease, bytes: uint32(n), result: make(chan leaseGrant, 1)}
	if !c.request.CompareAndSwap(nil, r) {
		return leaseGrant{}, netpoll.ErrConcurrentAccess
	}
	defer c.request.Store(nil)
	buf, err := (leaseRequest{LeaseID: r.id, ReqBytes: uint32(n)}).encode()
	if err != nil {
		return leaseGrant{}, err
	}
	deadline = earlier(deadline, time.Now().Add(c.cfg.LeaseTimeout))
	err = c.postControl(immediate{Type: CTRL_LEASE_REQ}, buf[:], &c.requestWR)
	for errors.Is(err, ErrPoolBusy) {
		pulse := c.manager.waitPool()
		err = c.postControl(immediate{Type: CTRL_LEASE_REQ}, buf[:], &c.requestWR)
		if !errors.Is(err, ErrPoolBusy) {
			break
		}
		if waitErr := c.waitResource(pulse, deadline); waitErr != nil {
			return leaseGrant{}, waitErr
		}
	}
	if err != nil {
		return leaseGrant{}, err
	}
	for {
		select {
		case grant := <-r.result:
			return grant, nil
		default:
		}
		if err = c.waitWrite(deadline); err != nil {
			return leaseGrant{}, err
		}
	}
}
