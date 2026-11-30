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

//go:build linux || darwin || dragonfly || freebsd || netbsd || openbsd

package rdma

import (
	"context"
	"errors"
	"fmt"
	"sync"
)

type slotKey struct{ idx, gen uint16 }

// Every hook except retire and onHup runs on the owning poller and must be nonblocking.
// onCompletion retires the posted WR, including on errors, and reports whether
// the reader has new data or EOF. drained waits for deliverable signaled SQ
// sequences and posted receives. A completed unsignaled tail cannot yield a
// CQE on shutdown. Keep its references until a covering signaled sequence or
// onDestroyed, which runs only after DestroyQP has fenced further DMA.
type pollerHandler struct {
	onCompletion    func(WC) bool
	notifyReadable  func()
	onHup           func(error)
	deferOrderedHUP func() bool
	retire          func()
	beginShutdown   func(faulted bool)
	drained         func() bool
	hasUnfencedTail func() bool
	onDestroyed     func()
}

type pollerSlot struct {
	qp          *QP
	handler     pollerHandler
	gen         uint16
	faulted     bool
	wakePending bool
	drain       chan struct{}
}

type pollerTable struct {
	// Page allocation only occurs on registration. A lookup of any 16-bit
	// index takes two array accesses, and a slot's address remains stable.
	pages                [256]*[256]pollerSlot
	next                 uint32
	free                 []uint16
	byQP                 map[*QP]slotKey // used only by the async fault/control path
	s                    *stats
	runner               func(context.Context, func())
	retirements          sync.WaitGroup
	cqLost               bool
	maxCQE               int // Device maximum; a provider may round up the requested CQ size.
	polled               uint64
	oobClosed            map[slotKey]uint64 // CQ position when the peer's TCP HUP was observed
	sweeps               map[slotKey]uint64 // post-ERR positions, only for uncovered SQ tails
	pendingLeaseQueue    retryQueue
	deferredControlSends retryQueue
}

func (t *pollerTable) init(s *stats, runner func(context.Context, func())) {
	t.s, t.runner = s, runner
	t.byQP = make(map[*QP]slotKey)
}

func (t *pollerTable) register(q *QP, h pollerHandler) (slotKey, error) {
	if t.cqLost || q == nil {
		return slotKey{}, errors.New("rdma: cannot register QP on CQ")
	}
	if _, ok := t.byQP[q]; ok {
		return slotKey{}, errors.New("rdma: QP already registered")
	}
	var i uint16
	if n := len(t.free); n != 0 {
		i = t.free[n-1]
		t.free = t.free[:n-1]
	} else {
		if t.next == 1<<16 {
			return slotKey{}, errors.New("rdma: CQ connection slots exhausted")
		}
		i = uint16(t.next)
		t.next++
	}
	page := t.pages[i>>8]
	if page == nil {
		page = new([256]pollerSlot)
		t.pages[i>>8] = page
	}
	s := &page[uint8(i)]
	if s.gen == 0 {
		s.gen = 1
	}
	s.qp, s.handler = q, h
	k := slotKey{i, s.gen}
	t.byQP[q] = k
	t.s.ActiveConns.Add(1)
	return k, nil
}

func (t *pollerTable) slot(k slotKey) *pollerSlot {
	page := t.pages[k.idx>>8]
	if page == nil {
		return nil
	}
	s := &page[uint8(k.idx)]
	if s.gen != k.gen || s.qp == nil {
		return nil
	}
	return s
}

func (t *pollerTable) handler(k slotKey) *pollerHandler {
	if s := t.slot(k); s != nil {
		return &s.handler
	}
	return nil
}

// quiesce stops new lease work while keeping the completion route and its
// drain signal live until the QP can be destroyed.
func (t *pollerTable) quiesce(k slotKey) {
	if s := t.slot(k); s != nil && !s.faulted {
		s.faulted = true
		s.handler.onHup = nil
		s.handler.retire = nil
		t.cancelPending(k)
	}
}

// remove is called by the owner only after successful DestroyQP. Invalidated
// keys can no longer cancel pending work or retire references for a reused slot.
func (t *pollerTable) remove(k slotKey) {
	s := t.slot(k)
	if s == nil {
		return
	}
	t.quiesce(k)
	if s.handler.onDestroyed != nil {
		s.handler.onDestroyed()
	}
	s.completeDrain()
	delete(t.sweeps, k)
	delete(t.oobClosed, k)
	delete(t.byQP, s.qp)
	*s = pollerSlot{gen: s.gen%maxWRGeneration + 1}
	t.free = append(t.free, k.idx)
	t.s.ActiveConns.Add(^uint64(0))
}

var drainedSlot = func() <-chan struct{} {
	done := make(chan struct{})
	close(done)
	return done
}()

func (s *pollerSlot) completeDrain() {
	if s.drain != nil {
		close(s.drain)
		s.drain = nil
	}
}

// drainReady is requested on the owner after ModifyQPToError.
func (t *pollerTable) drainReady(k slotKey) <-chan struct{} {
	s := t.slot(k)
	if s == nil || t.cqLost {
		return drainedSlot
	}
	if s.drain == nil {
		s.drain = make(chan struct{})
	}
	done := s.drain
	t.checkDrain(k, s)
	return done
}

func (t *pollerTable) checkDrain(k slotKey, s *pollerSlot) {
	if s.handler.drained != nil && !s.handler.drained() {
		return
	}
	if s.handler.hasUnfencedTail == nil || !s.handler.hasUnfencedTail() {
		s.completeDrain()
		delete(t.sweeps, k)
		return
	}
	if t.sweeps == nil {
		t.sweeps = make(map[slotKey]uint64)
	}
	if _, already := t.sweeps[k]; !already {
		t.sweeps[k] = t.polled
	}
}

// After ERR, consume the CQEs already queued for an uncovered tail. An
// empty poll proves this, as does reading a full device CQ capacity on a
// busy shared CQ. A provider may still generate a later flush; retain every
// unconfirmed DMA reference until DestroyQP succeeds.
func (t *pollerTable) sweepDrains(empty bool) {
	for k, start := range t.sweeps {
		if empty || t.maxCQE > 0 && t.polled-start >= uint64(t.maxCQE) {
			if s := t.slot(k); s != nil {
				s.completeDrain()
			}
			delete(t.sweeps, k)
		}
	}
}

// TCP HUP can overtake software dispatch of the peer's final receive CQEs.
// An empty CQ, or one physical CQ capacity of later polls, fences everything
// that was already on the CQ when the monitor observed the socket close.
func (t *pollerTable) observeOOB(k slotKey) {
	if s := t.slot(k); s == nil || s.faulted || t.cqLost {
		return
	}
	if t.oobClosed == nil {
		t.oobClosed = make(map[slotKey]uint64)
	}
	t.oobClosed[k] = t.polled
}

func (t *pollerTable) finishOOB(empty bool) {
	for k, pos := range t.oobClosed {
		if !empty && (t.maxCQE == 0 || t.polled-pos < uint64(t.maxCQE)) {
			continue
		}
		delete(t.oobClosed, k)
		s := t.slot(k)
		if s != nil && !s.faulted && (s.handler.deferOrderedHUP == nil || !s.handler.deferOrderedHUP()) {
			t.fault(k, closedCause(errors.New("OOB disconnected")))
		}
	}
}

func (t *pollerTable) fault(k slotKey, err error) {
	s := t.slot(k)
	if s == nil || s.faulted {
		return
	}
	s.faulted = true
	t.cancelPending(k)
	t.submitHup(s, err)
}

func (t *pollerTable) submitHup(s *pollerSlot, err error) {
	if retire := s.handler.retire; retire != nil {
		s.handler.retire = nil
		t.retirements.Add(1)
		go func() {
			defer t.retirements.Done()
			retire()
		}()
	}
	// The application may block its Runner or call Manager.Close from onHup.
	// Resource retirement neither uses that Runner nor joins its callbacks.
	if cb := s.handler.onHup; cb != nil {
		s.handler.onHup = nil
		err = closedCause(err)
		go t.runner(context.Background(), func() { cb(err) })
	}
}

func (t *pollerTable) faultQP(q *QP, err error) {
	if k, ok := t.byQP[q]; ok {
		t.fault(k, err)
	}
}

func (t *pollerTable) failAll(err error) {
	// Mark every slot before running rollback hooks: none may submit work to
	// another QP on the failed port. Sweep each queue once, then deliver HUPs.
	for _, k := range t.byQP {
		t.slot(k).faulted = true
	}
	t.pendingLeaseQueue.cancel(slotKey{}, true)
	t.deferredControlSends.cancel(slotKey{}, true)
	for _, k := range t.byQP {
		t.submitHup(t.slot(k), err)
	}
}

func (t *pollerTable) loseCQ(err error) {
	t.cqLost = true
	t.sweeps = nil
	t.oobClosed = nil
	t.failAll(err)
	for _, k := range t.byQP {
		t.slot(k).completeDrain()
	}
}

// waitRetirements joins manager-owned cleanup after the poller stops admission.
func (t *pollerTable) waitRetirements() { t.retirements.Wait() }

func (t *pollerTable) countWC(w WC) {
	switch w.Status {
	case WRFlushErr:
		t.s.CQEsFlushErr.Add(1)
	case WCSuccess:
		switch w.Opcode {
		case WCSend, WCRDMAWrite:
			t.s.CQEsSend.Add(1)
		case WCRecv:
			t.s.CQEsRecv.Add(1)
		case WCRecvRDMAWithImm:
			t.s.CQEsWriteImm.Add(1)
		}
	default:
		t.s.CQEsError.Add(1)
		if w.Status == RNRRetryExcErr {
			t.s.RNRErrors.Add(1)
		}
	}
}

func readableCompletion(w WC) bool {
	switch w.Opcode {
	case WCRecv:
		if !w.WithImm {
			return true
		}
		typ := MsgType(w.ImmData >> 29)
		return typ == DATA_SEND || typ == CTRL_FIN
	case WCRecvRDMAWithImm:
		typ := MsgType(w.ImmData >> 29)
		return w.WithImm && (typ == DATA_WRITE_LEASE || typ == DATA_WRITE_RING)
	default:
		return false
	}
}

// PollBatchSize is bounded at 64. Dispatch tracks only touched connections
// on the stack and only examines immediate headers, never application buffers.
func (t *pollerTable) dispatch(wcs []WC) {
	for len(wcs) > 0 {
		n := len(wcs)
		if n > 64 {
			n = 64
		}
		t.dispatchBatch(wcs[:n])
		wcs = wcs[n:]
	}
}

func (t *pollerTable) dispatchBatch(wcs []WC) {
	var wake [64]slotKey
	n := 0
	for _, w := range wcs {
		t.countWC(w)
		send, gen, idx, _ := decodeWRID(w.WRID)
		k := slotKey{idx, gen}
		s := t.slot(k)
		if s == nil || s.qp.Number != w.QPN {
			continue
		}
		// Failed WCs do not guarantee a meaningful opcode. The WRID still
		// identifies both the SQ/RQ and the particular resource to retire.
		if w.Status == WCSuccess && send != (w.Opcode == WCSend || w.Opcode == WCRDMAWrite) {
			continue
		}
		ready := false
		if s.handler.onCompletion != nil {
			ready = s.handler.onCompletion(w)
		}
		if s.drain != nil {
			t.checkDrain(k, s)
		}
		if w.Status != WCSuccess {
			// Quiescing a connection precedes its planned flush. A flush
			// observed on a still-active QP is itself evidence of failure.
			if !s.faulted {
				t.fault(k, fmt.Errorf("rdma: QP %d completion status %d", w.QPN, w.Status))
			}
			continue
		}
		if !ready || s.faulted || send || !readableCompletion(w) || s.handler.notifyReadable == nil {
			continue
		}
		if s.wakePending {
			t.s.MergedWakeups.Add(1)
			continue
		}
		s.wakePending = true
		wake[n] = k
		n++
	}
	for _, k := range wake[:n] {
		if s := t.slot(k); s != nil {
			s.wakePending = false
			if !s.faulted {
				s.handler.notifyReadable()
				t.s.BatchWakeups.Add(1)
			}
		}
	}
}

type pendingKey struct {
	slotKey
	workID uint32
}
type pendingWork struct {
	key    pendingKey
	try    func() bool
	cancel func()
}

// These owner-only queues allocate on the backpressure path. Retry examines
// each entry present at the start of the pass exactly once, in submission
// order. A busy head cannot prevent another connection from making progress.
type retryQueue struct {
	items  []pendingWork
	queued map[pendingKey]struct{}
}

func (q *retryQueue) enqueue(w pendingWork) bool {
	if _, exists := q.queued[w.key]; exists || w.try == nil {
		return false
	}
	if q.queued == nil {
		q.queued = make(map[pendingKey]struct{})
	}
	q.queued[w.key] = struct{}{}
	q.items = append(q.items, w)
	return true
}

// Work callbacks execute on the owner. They may enqueue more work; lifecycle
// mutations (fault/removal) are issued separately on the poller control path.
func (q *retryQueue) retry() {
	n := len(q.items)
	keep := 0
	for i := 0; i < n; i++ {
		w := q.items[i]
		if w.try() {
			delete(q.queued, w.key)
			continue
		}
		q.items[keep] = w
		keep++
	}
	q.compact(keep, n)
}

func (q *retryQueue) cancel(k slotKey, all bool) {
	keep := 0
	n := len(q.items)
	for i := 0; i < n; i++ {
		w := q.items[i]
		if !all && w.key.slotKey != k {
			q.items[keep] = w
			keep++
			continue
		}
		delete(q.queued, w.key)
		if w.cancel != nil {
			w.cancel()
		}
	}
	q.compact(keep, n)
}

// Keep entries enqueued by try/cancel callbacks for the next pass and release
// references in the unused suffix.
func (q *retryQueue) compact(keep, original int) {
	keep += copy(q.items[keep:], q.items[original:])
	for i := keep; i < len(q.items); i++ {
		q.items[i] = pendingWork{}
	}
	q.items = q.items[:keep]
}

func (t *pollerTable) queueLease(k slotKey, id uint16, try func() bool, cancel func()) bool {
	s := t.slot(k)
	if s == nil || s.faulted {
		return false
	}
	if !t.pendingLeaseQueue.enqueue(pendingWork{pendingKey{k, uint32(id)}, try, cancel}) {
		return false
	}
	t.s.LeaseQueued.Add(1)
	return true
}

func (t *pollerTable) deferGrant(k slotKey, id uint16, try func() bool, cancel func()) bool {
	s := t.slot(k)
	return s != nil && !s.faulted && t.deferredControlSends.enqueue(pendingWork{pendingKey{k, uint32(id)}, try, cancel})
}

// Lease IDs use all 16 bits. The wider local key gives each connection one
// distinct pending credit send in the same fair control-send queue.
func (t *pollerTable) deferCredit(k slotKey, try func() bool) {
	if s := t.slot(k); s != nil && !s.faulted {
		t.deferredControlSends.enqueue(pendingWork{key: pendingKey{k, 1 << 16}, try: try})
	}
}

func (t *pollerTable) retryPending() {
	t.pendingLeaseQueue.retry()
	t.deferredControlSends.retry()
}

func (t *pollerTable) cancelPending(k slotKey) {
	t.pendingLeaseQueue.cancel(k, false)
	t.deferredControlSends.cancel(k, false)
}
