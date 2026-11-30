// Copyright 2026 CloudWeGo Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//    http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package rdma

import (
	"context"
	"os"
	"sync"
	"sync/atomic"
	"syscall"
	"unsafe"
)

// FakeVerbs models one in-process RC fabric. Endpoints share the same backend;
// work normally executes at post time. A single lock orders doorbells, DMA,
// CQ arming, async events and teardown deterministically for concurrent tests.
type FakeVerbs struct {
	mu               sync.Mutex
	devices          map[*Device]*fakeDevice
	ports            map[uint8]fakePort
	pds              map[*PD]*fakePD
	cqs              map[*CQ]*fakeCQ
	qps              map[uint32]*fakeQP
	local, remote    map[uint32]*fakeMR
	nextKey, nextQPN uint32
	rnr              atomic.Uint64
	poolFull         atomic.Bool
	poolRecoveries   map[chan struct{}]struct{}
}

var _ VerbsBackend = (*FakeVerbs)(nil)

type fakeDevice struct {
	users  int
	events []AsyncEvent
	wake   chan struct{}
}

type fakePort struct {
	attr PortAttr
	gids []GIDEntry
}

type fakePD struct {
	dev   *Device
	users int
}

type fakeMR struct {
	mr     *MR
	pd     *PD
	data   []byte
	access AccessFlags
}

type fakeCQ struct {
	handle                 *CQ
	dev                    *Device
	depth, users           int
	reader, writer         *os.File
	entries                []fakeCQE
	armed, failed          bool
	pendingEvents, unacked int
}

type fakeCQE struct {
	wc WC
	// For sends, polling this CQE reclaims the SQ through this sequence.
	sender *fakeQP
	seq    uint64
}

type fakeQPState uint8

const (
	qpReset fakeQPState = iota
	qpInit
	qpRTR
	qpRTS
	qpErr
)

type fakeQP struct {
	handle           *QP
	pd               *PD
	cq               *fakeCQ
	state            fakeQPState
	peer             uint32
	sqDepth, rqDepth int
	posted, retired  uint64
	sends            []fakeSend
	recvs            []RecvWRDesc
	delayed          bool
	fault            WCStatus
}

type fakeSend struct {
	wr  SendWRDesc
	seq uint64
}

func NewFakeVerbs() *FakeVerbs {
	return &FakeVerbs{
		devices: make(map[*Device]*fakeDevice),
		ports: map[uint8]fakePort{1: {
			attr: PortAttr{Active: true, ActiveMTU: 4, LID: 1},
			gids: []GIDEntry{{Index: 0, GID: [16]byte{10: 0xff, 11: 0xff, 12: 127, 15: 1}, RoCEv2: true}},
		}},
		pds:    make(map[*PD]*fakePD),
		cqs:    make(map[*CQ]*fakeCQ),
		qps:    make(map[uint32]*fakeQP),
		local:  make(map[uint32]*fakeMR),
		remote: make(map[uint32]*fakeMR),
	}
}

// SetPort replaces one port of the simulated fake0 device. It can be called
// before OpenDevice, or while a handle is open. GID indexes may be sparse.
func (b *FakeVerbs) SetPort(port uint8, attr PortAttr, gids []GIDEntry) error {
	if port == 0 || attr.ActiveMTU > 5 || (attr.Active && attr.ActiveMTU == 0) {
		return syscall.EINVAL
	}
	indexes := make(map[int]bool, len(gids))
	for _, gid := range gids {
		if gid.Index < 0 || indexes[gid.Index] {
			return syscall.EINVAL
		}
		indexes[gid.Index] = true
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	b.ports[port] = fakePort{attr: attr, gids: append([]GIDEntry(nil), gids...)}
	return nil
}

func (b *FakeVerbs) QueryPort(dev *Device, port uint8) (PortAttr, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	p, ok := b.ports[port]
	if b.devices[dev] == nil || !ok {
		return PortAttr{}, syscall.EINVAL
	}
	return p.attr, nil
}

func (b *FakeVerbs) QueryGIDs(dev *Device, port uint8) ([]GIDEntry, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	p, ok := b.ports[port]
	if b.devices[dev] == nil || !ok {
		return nil, syscall.EINVAL
	}
	return append([]GIDEntry(nil), p.gids...), nil
}

func (b *FakeVerbs) OpenDevice(name string) (*Device, error) {
	if name != "" && name != "fake0" {
		return nil, syscall.ENODEV
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	d := &Device{NumCompVectors: 8, MaxCQE: 32768, MaxInlineData: 256}
	b.devices[d] = &fakeDevice{wake: make(chan struct{}, 1)}
	return d, nil
}

func (b *FakeVerbs) CloseDevice(dev *Device) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	d := b.devices[dev]
	if d == nil {
		return syscall.EINVAL
	}
	if d.users != 0 {
		return syscall.EBUSY
	}
	delete(b.devices, dev)
	close(d.wake)
	return nil
}

func (b *FakeVerbs) AllocPD(dev *Device) (*PD, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	d := b.devices[dev]
	if d == nil {
		return nil, syscall.EINVAL
	}
	pd := new(PD)
	b.pds[pd] = &fakePD{dev: dev}
	d.users++
	return pd, nil
}

func (b *FakeVerbs) DeallocPD(pd *PD) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	p := b.pds[pd]
	if p == nil {
		return syscall.EINVAL
	}
	if p.users != 0 {
		return syscall.EBUSY
	}
	b.devices[p.dev].users--
	delete(b.pds, pd)
	return nil
}

func (b *FakeVerbs) RegisterMR(pd *PD, data []byte, access AccessFlags) (*MR, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	p := b.pds[pd]
	if p == nil || len(data) == 0 || access & ^(AccessRemoteWrite|AccessLocalWrite) != 0 || access == AccessRemoteWrite {
		return nil, syscall.EINVAL
	}
	// Use the actual address as a number on the wire. DMA uses checked slice
	// offsets into the registered backing store, never an integer-to-pointer cast.
	if b.nextKey >= ^uint32(0)-1 {
		return nil, syscall.ENOMEM
	}
	mr := &MR{Addr: uint64(uintptr(unsafe.Pointer(&data[0]))), LKey: b.nextKey + 1, RKey: b.nextKey + 2}
	b.nextKey += 2
	m := &fakeMR{mr, pd, data, access}
	b.local[mr.LKey] = m
	b.remote[mr.RKey] = m
	p.users++
	return mr, nil
}

func (b *FakeVerbs) DeregisterMR(mr *MR) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if mr == nil {
		return syscall.EINVAL
	}
	m := b.local[mr.LKey]
	if m == nil || m.mr != mr {
		return syscall.EINVAL
	}
	delete(b.local, mr.LKey)
	delete(b.remote, mr.RKey)
	b.pds[m.pd].users--
	return nil
}

func (b *FakeVerbs) CreateCQ(dev *Device, depth, compVector int) (*CQ, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	d := b.devices[dev]
	if d == nil || depth <= 0 || depth > dev.MaxCQE || compVector < 0 || compVector >= dev.NumCompVectors {
		return nil, syscall.EINVAL
	}
	r, w, err := os.Pipe()
	if err != nil {
		return nil, err
	}
	cq := &CQ{FD: int(r.Fd())}
	b.cqs[cq] = &fakeCQ{handle: cq, dev: dev, depth: depth, reader: r, writer: w}
	d.users++
	return cq, nil
}

func (b *FakeVerbs) DestroyCQ(cq *CQ) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	c := b.cqs[cq]
	if c == nil {
		return syscall.EINVAL
	}
	if c.users != 0 || c.unacked != 0 || c.pendingEvents != 0 {
		return syscall.EBUSY
	}
	delete(b.cqs, cq)
	b.devices[c.dev].users--
	rerr := c.reader.Close()
	werr := c.writer.Close()
	if rerr != nil {
		return rerr
	}
	return werr
}

func (b *FakeVerbs) CreateQP(pd *PD, cq *CQ, sqDepth, rqDepth int) (*QP, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	p, c := b.pds[pd], b.cqs[cq]
	if p == nil || c == nil || c.failed || p.dev != c.dev || sqDepth <= 0 || rqDepth <= 0 {
		return nil, syscall.EINVAL
	}
	if b.nextQPN == 0xffffff {
		return nil, syscall.ENOMEM
	}
	b.nextQPN++
	qp := &QP{Number: b.nextQPN}
	b.qps[qp.Number] = &fakeQP{handle: qp, pd: pd, cq: c, sqDepth: sqDepth, rqDepth: rqDepth}
	p.users++
	c.users++
	return qp, nil
}

func (b *FakeVerbs) qp(qp *QP) *fakeQP {
	if qp == nil {
		return nil
	}
	q := b.qps[qp.Number]
	if q == nil || q.handle != qp {
		return nil
	}
	return q
}

func (b *FakeVerbs) ModifyQPToInit(qp *QP, port uint8) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	q := b.qp(qp)
	_, validPort := b.ports[port]
	if q == nil || q.state != qpReset || !validPort {
		return syscall.EINVAL
	}
	q.state = qpInit
	return nil
}

func (b *FakeVerbs) ModifyQPToRTR(qp *QP, path QPPath) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	q := b.qp(qp)
	if q == nil || q.state != qpInit || path.QPN == 0 || path.QPN > 0xffffff || path.PSN > 0xffffff {
		return syscall.EINVAL
	}
	q.peer = path.QPN
	q.state = qpRTR
	return nil
}

func (b *FakeVerbs) ModifyQPToRTS(qp *QP, psn uint32) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	q := b.qp(qp)
	if q == nil || q.state != qpRTR || psn > 0xffffff {
		return syscall.EINVAL
	}
	q.state = qpRTS
	return nil
}

func (b *FakeVerbs) ModifyQPToError(qp *QP) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	q := b.qp(qp)
	if q == nil {
		return syscall.EINVAL
	}
	b.flush(q)
	return nil
}

func (b *FakeVerbs) DestroyQP(qp *QP) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	q := b.qp(qp)
	if q == nil {
		return syscall.EINVAL
	}
	if len(q.recvs) != 0 || len(q.sends) != 0 {
		return syscall.EBUSY
	}
	b.pds[q.pd].users--
	q.cq.users--
	delete(b.qps, qp.Number)
	return nil
}

func (b *FakeVerbs) PostRecvBatch(qp *QP, wrs []RecvWRDesc) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	q := b.qp(qp)
	if q == nil || q.state == qpReset || q.state == qpErr || len(wrs) > 64 {
		return 0, syscall.EINVAL
	}
	n := q.rqDepth - len(q.recvs)
	if n < len(wrs) {
		q.recvs = append(q.recvs, wrs[:n]...)
		return n, syscall.ENOMEM
	}
	q.recvs = append(q.recvs, wrs...)
	return len(wrs), nil
}

func (b *FakeVerbs) PostSendChain(qp *QP, wrs []SendWRDesc) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	q := b.qp(qp)
	if q == nil || q.state != qpRTS || len(wrs) > 128 {
		return 0, syscall.EINVAL
	}
	n := 0
	var err error
	for _, wr := range wrs {
		if q.posted-q.retired == uint64(q.sqDepth) {
			err = syscall.ENOMEM
			break
		}
		if wr.Opcode > WRWriteWithImm || len(wr.Inline) > q.cq.dev.MaxInlineData {
			err = syscall.EINVAL
			break
		}
		if wr.Inline != nil {
			wr.Inline = append([]byte{}, wr.Inline...)
		}
		q.posted++
		q.sends = append(q.sends, fakeSend{wr, q.posted})
		n++
	}
	if !q.delayed {
		b.progress(q)
	}
	return n, err
}

// registeredSlice checks protection domain, access, key lookup and the full
// byte range before forming a slice. Subtraction avoids wrapping addr+length.
func registeredSlice(m *fakeMR, pd *PD, addr uint64, length uint32, access AccessFlags) ([]byte, bool) {
	if m == nil || m.pd != pd || m.access&access != access || addr < m.mr.Addr {
		return nil, false
	}
	off := addr - m.mr.Addr
	size := uint64(len(m.data))
	if off > size || uint64(length) > size-off {
		return nil, false
	}
	return m.data[off : off+uint64(length)], true
}

func (b *FakeVerbs) localSlice(pd *PD, sge SGE, access AccessFlags) ([]byte, bool) {
	if sge.Length == 0 {
		return nil, true
	}
	return registeredSlice(b.local[sge.LKey], pd, sge.Addr, sge.Length, access)
}

func (b *FakeVerbs) progress(q *fakeQP) {
	for len(q.sends) > 0 {
		send := q.sends[0]
		q.sends[0] = fakeSend{}
		q.sends = q.sends[1:]
		status := b.transfer(q, send.wr)
		if status == RNRRetryExcErr {
			b.rnr.Add(1)
		}
		if status != WCSuccess || send.wr.Signaled {
			b.sendCQE(q, send, status)
		}
		if status != WCSuccess {
			b.flush(q)
			return
		}
	}
}

func (b *FakeVerbs) transfer(q *fakeQP, wr SendWRDesc) WCStatus {
	if q.fault != WCSuccess {
		status := q.fault
		q.fault = WCSuccess
		return status
	}
	peer := b.qps[q.peer]
	if peer == nil || (peer.state != qpRTR && peer.state != qpRTS) || peer.peer != q.handle.Number {
		return RetryExcErr
	}
	payload := wr.Inline
	if payload == nil {
		var ok bool
		payload, ok = b.localSlice(q.pd, wr.Local, 0)
		if !ok {
			return WCLocalProtectionErr
		}
	}
	needsRecv := wr.Opcode != WRWrite
	if needsRecv && len(peer.recvs) == 0 {
		return RNRRetryExcErr
	}
	var dest []byte
	// IBTA Vol. 1 C9-88 exempts zero-length RC WRITEs from the R_Key check.
	if len(payload) > 0 && (wr.Opcode == WRWrite || wr.Opcode == WRWriteWithImm) {
		var ok bool
		dest, ok = registeredSlice(b.remote[wr.RKey], peer.pd, wr.RemoteAddr, uint32(len(payload)), AccessRemoteWrite)
		if !ok {
			return WCRemoteAccessErr
		}
	}
	if !needsRecv {
		copy(dest, payload)
		return WCSuccess
	}
	recv := peer.recvs[0]
	peer.recvs = peer.recvs[1:]
	wc := WC{WRID: recv.WRID, QPN: peer.handle.Number, Opcode: WCRecv, ByteLen: uint32(len(payload))}
	if wr.Opcode == WRWriteWithImm {
		wc.Opcode = WCRecvRDMAWithImm
	} else {
		var ok bool
		dest, ok = b.localSlice(peer.pd, recv.Local, AccessLocalWrite)
		if !ok {
			wc.Status = WCLocalProtectionErr
		} else if len(payload) > len(dest) {
			wc.Status = WCLocalLengthErr
		}
		if wc.Status != WCSuccess {
			b.enqueue(peer.cq, fakeCQE{wc: wc})
			b.flush(peer)
			return WCRemoteAccessErr
		}
	}
	copy(dest, payload)
	if wr.Opcode == WRSendWithImm || wr.Opcode == WRWriteWithImm {
		wc.WithImm = true
		wc.ImmData = wr.ImmData
	}
	b.enqueue(peer.cq, fakeCQE{wc: wc})
	return WCSuccess
}

func (b *FakeVerbs) sendCQE(q *fakeQP, s fakeSend, status WCStatus) {
	op := WCSend
	if s.wr.Opcode == WRWrite || s.wr.Opcode == WRWriteWithImm {
		op = WCRDMAWrite
	}
	b.enqueue(q.cq, fakeCQE{wc: WC{WRID: s.wr.WRID, QPN: q.handle.Number, Opcode: op, Status: status}, sender: q, seq: s.seq})
}

func (b *FakeVerbs) flush(q *fakeQP) {
	q.state = qpErr
	for _, s := range q.sends {
		b.sendCQE(q, s, WRFlushErr)
	}
	for _, r := range q.recvs {
		b.enqueue(q.cq, fakeCQE{wc: WC{WRID: r.WRID, QPN: q.handle.Number, Opcode: WCRecv, Status: WRFlushErr}})
	}
	q.sends = nil
	q.recvs = nil
}

func (b *FakeVerbs) failCQ(c *fakeCQ) {
	if !c.failed {
		c.failed = true
		b.async(c.dev, AsyncEvent{Kind: EventCQErr, CQ: c.handle})
	}
}

func (b *FakeVerbs) enqueue(c *fakeCQ, e fakeCQE) {
	if c.failed {
		return
	}
	if len(c.entries) == c.depth {
		b.failCQ(c)
		return
	}
	c.entries = append(c.entries, e)
	if c.armed {
		c.armed = false
		if c.pendingEvents == 0 {
			// The pipe carries exactly one readiness byte while events await
			// draining, so repeated arms never fill it or block a producer.
			if _, err := c.writer.Write([]byte{1}); err != nil {
				b.failCQ(c)
				return
			}
		}
		c.pendingEvents++
	}
}

func (b *FakeVerbs) PollCQBatch(cq *CQ, out []WC) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	c := b.cqs[cq]
	if c == nil {
		return 0, syscall.EINVAL
	}
	n := len(c.entries)
	if n > len(out) {
		n = len(out)
	}
	for i, e := range c.entries[:n] {
		out[i] = e.wc
		if e.sender != nil {
			e.sender.retired = e.seq
		}
		c.entries[i] = fakeCQE{}
	}
	c.entries = c.entries[n:]
	if n == 0 && c.failed {
		return 0, syscall.EIO
	}
	return n, nil
}

func (b *FakeVerbs) ReqNotifyCQ(cq *CQ) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	c := b.cqs[cq]
	if c == nil {
		return syscall.EINVAL
	}
	if c.failed {
		return syscall.EIO
	}
	c.armed = true
	return nil
}

func (b *FakeVerbs) DrainCompEvents(cq *CQ) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	c := b.cqs[cq]
	if c == nil {
		return 0, syscall.EINVAL
	}
	n := c.pendingEvents
	if n == 0 {
		return 0, nil
	}
	var token [1]byte
	if _, err := c.reader.Read(token[:]); err != nil {
		return 0, err
	}
	c.pendingEvents = 0
	c.unacked += n
	return n, nil
}

func (b *FakeVerbs) AckCQEvents(cq *CQ, count int) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	c := b.cqs[cq]
	if c == nil || count < 0 || count > c.unacked {
		return syscall.EINVAL
	}
	c.unacked -= count
	return nil
}

func (b *FakeVerbs) async(dev *Device, event AsyncEvent) {
	d := b.devices[dev]
	d.events = append(d.events, event)
	select {
	case d.wake <- struct{}{}:
	default:
	}
}

// NextAsyncEvent has one consumer per device and wakes when the device closes.
func (b *FakeVerbs) NextAsyncEvent(ctx context.Context, dev *Device) (AsyncEvent, error) {
	for {
		b.mu.Lock()
		d := b.devices[dev]
		if d == nil {
			b.mu.Unlock()
			return AsyncEvent{}, syscall.ENODEV
		}
		if len(d.events) > 0 {
			ev := d.events[0]
			d.events[0] = AsyncEvent{}
			d.events = d.events[1:]
			b.mu.Unlock()
			return ev, nil
		}
		wake := d.wake
		b.mu.Unlock()
		select {
		case <-wake:
		case <-ctx.Done():
			return AsyncEvent{}, ctx.Err()
		}
	}
}

// SetCompletionDelay holds newly posted work on a QP. Clearing the switch
// executes it in SQ order. Transitioning to ERR flushes held work instead.
func (b *FakeVerbs) SetCompletionDelay(qp *QP, delay bool) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	q := b.qp(qp)
	if q == nil {
		return syscall.EINVAL
	}
	q.delayed = delay
	if !delay {
		b.progress(q)
	}
	return nil
}

// InjectSendError makes the next executed send produce an error CQE.
func (b *FakeVerbs) InjectSendError(qp *QP, status WCStatus) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	q := b.qp(qp)
	if q == nil || q.state == qpErr || (status != RetryExcErr && status != RNRRetryExcErr) {
		return syscall.EINVAL
	}
	q.fault = status
	return nil
}

func (b *FakeVerbs) InjectAsyncEvent(dev *Device, event AsyncEvent) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.devices[dev] == nil {
		return syscall.EINVAL
	}
	switch event.Kind {
	case EventQPFatal:
		q := b.qp(event.QP)
		if q == nil || q.cq.dev != dev || event.CQ != nil || event.Port != 0 {
			return syscall.EINVAL
		}
		b.flush(q)
	case EventPortErr:
		if _, ok := b.ports[event.Port]; !ok || event.QP != nil || event.CQ != nil {
			return syscall.EINVAL
		}
	case EventCQErr:
		c := b.cqs[event.CQ]
		if c == nil || c.dev != dev || event.QP != nil || event.Port != 0 {
			return syscall.EINVAL
		}
		b.failCQ(c)
		return nil
	case EventDeviceFatal:
		if event.QP != nil || event.CQ != nil || event.Port != 0 {
			return syscall.EINVAL
		}
	default:
		return syscall.EINVAL
	}
	b.async(dev, event)
	return nil
}

func (b *FakeVerbs) RNRCount() uint64 { return b.rnr.Load() }

func (b *FakeVerbs) SetPoolFull(full bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.poolFull.Swap(full) && !full {
		for ch := range b.poolRecoveries {
			select {
			case ch <- struct{}{}:
			default:
			}
		}
	}
}

// Each live MR pool can retry a queued grant when injected pressure clears,
// even when there is no other traffic on the fake device.
func (b *FakeVerbs) subscribePoolRecovery() (<-chan struct{}, func()) {
	ch := make(chan struct{}, 1)
	b.mu.Lock()
	if b.poolRecoveries == nil {
		b.poolRecoveries = make(map[chan struct{}]struct{})
	}
	b.poolRecoveries[ch] = struct{}{}
	b.mu.Unlock()
	return ch, func() {
		b.mu.Lock()
		delete(b.poolRecoveries, ch)
		b.mu.Unlock()
	}
}

func (b *FakeVerbs) PoolFull() bool { return b.poolFull.Load() }
