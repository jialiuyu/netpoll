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
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"golang.org/x/sys/unix"

	"github.com/cloudwego/netpoll"
)

type topologyBackend struct {
	*FakeVerbs
	vectors []int
	failAt  int
}

func (b *topologyBackend) OpenDevice(name string) (*Device, error) {
	d, err := b.FakeVerbs.OpenDevice(name)
	if err == nil {
		d.NumCompVectors = 2
	}
	return d, err
}

func (b *topologyBackend) CreateCQ(d *Device, depth, vector int) (*CQ, error) {
	b.vectors = append(b.vectors, vector)
	if b.failAt == len(b.vectors) {
		return nil, syscall.ENOMEM
	}
	return b.FakeVerbs.CreateCQ(d, depth, vector)
}

func managerConfig(b VerbsBackend) Config {
	return Config{Backend: b, PollerNum: 1, SlabSize: 1 << 20, MaxPinnedMemory: 4 << 20}
}

func requireEmptyFabric(t *testing.T, b *FakeVerbs) {
	t.Helper()
	b.mu.Lock()
	defer b.mu.Unlock()
	if len(b.devices)+len(b.pds)+len(b.cqs)+len(b.qps)+len(b.local)+len(b.remote)+len(b.poolRecoveries) != 0 {
		t.Fatalf("resources after close: devices=%d PDs=%d CQs=%d QPs=%d MRs=%d pool subscriptions=%d", len(b.devices), len(b.pds), len(b.cqs), len(b.qps), len(b.local), len(b.poolRecoveries))
	}
}

func TestManagerTopologyAndStartupRollback(t *testing.T) {
	for _, failAt := range []int{0, 1, 3} {
		b := &topologyBackend{FakeVerbs: NewFakeVerbs(), failAt: failAt}
		cfg := managerConfig(b)
		cfg.PollerNum = 5
		m, err := NewManager(cfg)
		if failAt != 0 {
			if !errors.Is(err, syscall.ENOMEM) || m != nil {
				t.Fatalf("creation failure %d: %v", failAt, err)
			}
		} else {
			if err != nil {
				t.Fatal(err)
			}
			for i, v := range b.vectors {
				if v != i%2 {
					t.Fatalf("poller %d vector %d", i, v)
				}
			}
			var prev [5]*managedPoller
			for i := 0; i < 10; i++ {
				c, err := m.newQP(pollerHandler{})
				if err != nil {
					t.Fatal(err)
				}
				if i < 5 {
					prev[i] = c.poller
				} else if prev[i%5] != c.poller {
					t.Fatal("round robin changed")
				}
			}
			if len(b.vectors) != 5 || m.Stats().ActiveConns != 10 {
				t.Fatal(m.Stats())
			}
			if err = m.Close(); err != nil {
				t.Fatal(err)
			}
			if err = m.Close(); err != nil {
				t.Fatal(err)
			}
			if _, err = m.newQP(pollerHandler{}); !errors.Is(err, netpoll.ErrConnClosed) {
				t.Fatal(err)
			}
			if s := m.Stats(); s.ActiveConns != 0 || s.PinnedBytes != 0 {
				t.Fatal(s)
			}
		}
		requireEmptyFabric(t, b.FakeVerbs)
	}
}

// One posted RQ entry owns both a software and a DMA reference. An unusable
// CQ can suppress its CQE. Only destruction of the QP authorizes forced release.
func ownedReceive(t *testing.T, m *Manager) (*managedQP, <-chan error) {
	t.Helper()
	hup := make(chan error, 1)
	block, err := m.pool.tryAllocBlock(4096, useRX)
	if err != nil {
		t.Fatal(err)
	}
	if !m.pool.startDMA(block) {
		t.Fatal("DMA ref")
	}
	var outstanding atomic.Bool
	outstanding.Store(true)
	release := func() {
		if outstanding.Swap(false) {
			if !m.pool.finishDMA(block) || !m.pool.release(block) {
				t.Error("lost receive ownership")
			}
		}
	}
	c, err := m.newQP(pollerHandler{
		onCompletion: func(w WC) bool {
			if w.Status == WRFlushErr {
				release()
			}
			return false
		},
		drained:     func() bool { return !outstanding.Load() },
		onDestroyed: release,
		onHup:       func(err error) { hup <- err },
	})
	if err != nil {
		t.Fatal(err)
	}
	if err = m.backend.ModifyQPToInit(c.qp, m.cfg.PortNum); err != nil {
		t.Fatal(err)
	}
	id, err := encodeWRID(false, c.key.gen, c.key.idx, uint32(block.ID))
	if err != nil {
		t.Fatal(err)
	}
	if n, err := m.backend.PostRecvBatch(c.qp, []RecvWRDesc{{WRID: id}}); n != 1 || err != nil {
		t.Fatal(n, err)
	}
	return c, hup
}

func TestManagerAsyncFaultScopeAndOwnership(t *testing.T) {
	for _, kind := range []AsyncEventKind{EventQPFatal, EventCQErr, EventPortErr, EventDeviceFatal} {
		b := NewFakeVerbs()
		cfg := managerConfig(b)
		cfg.PollerNum = 2
		m, err := NewManager(cfg)
		if err != nil {
			t.Fatal(err)
		}
		c, a := ownedReceive(t, m)
		_, z := ownedReceive(t, m)
		event := AsyncEvent{Kind: kind}
		switch kind {
		case EventQPFatal:
			event.QP = c.qp
		case EventCQErr:
			event.CQ = c.poller.cq
		case EventPortErr:
			event.Port = cfg.withDefaults().PortNum
		}
		if err = b.InjectAsyncEvent(m.dev, event); err != nil {
			t.Fatal(err)
		}
		expect := func(ch <-chan error) {
			t.Helper()
			select {
			case e := <-ch:
				if !errors.Is(e, netpoll.ErrConnClosed) {
					t.Fatal(e)
				}
			case <-time.After(3 * time.Second):
				t.Fatalf("no HUP kind %d", kind)
			}
		}
		expect(a)
		if kind == EventPortErr || kind == EventDeviceFatal {
			expect(z)
		} else {
			select {
			case <-z:
				t.Fatalf("unrelated QP failed for %d", kind)
			default:
			}
		}
		if err = m.Close(); err != nil {
			t.Fatal(err)
		}
		s := m.Stats()
		if s.RXSlotsInUse != 0 || s.PinnedBytes != 0 || s.ActiveConns != 0 || s.AsyncErrors == 0 {
			t.Fatal(kind, s)
		}
		requireEmptyFabric(t, b)
	}
}

func TestManagerConcurrentCloseFlushesInBatches(t *testing.T) {
	b := NewFakeVerbs()
	cfg := managerConfig(b)
	cfg.CQDepth = 64
	cfg.RQDepth = 32
	cfg.SQDepth = 16
	m, err := NewManager(cfg)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 16; i++ {
		ownedReceive(t, m)
	}
	var wg sync.WaitGroup
	for i := 0; i < 5; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := m.Close(); err != nil {
				t.Error(err)
			}
		}()
	}
	wg.Wait()
	s := m.Stats()
	if s.CQEsFlushErr != 16 || s.AsyncErrors != 0 || s.ActiveConns != 0 || s.RXSlotsInUse != 0 || s.PinnedBytes != 0 {
		t.Fatal(s)
	}
	requireEmptyFabric(t, b)
}

func TestManagerPendingLeaseRetriesAndGrantRollback(t *testing.T) {
	b := NewFakeVerbs()
	cfg := managerConfig(b)
	m, err := NewManager(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if e := m.Close(); e != nil {
			t.Error(e)
		}
	}()
	c, err := m.newQP(pollerHandler{})
	if err != nil {
		t.Fatal(err)
	}
	b.SetPoolFull(true)
	queued, grantHeld := make(chan struct{}), make(chan struct{})
	p := c.poller
	// Enter from the CQ owner as a LEASE_REQ handler would. Waiting for pool
	// space and later SQ space must leave the same owner available for work.
	err = p.call(func() error {
		_, e := m.pool.TryAllocExtents(64 << 10)
		if !errors.Is(e, ErrPoolBusy) {
			return errors.New("fake pressure missing")
		}
		ok := p.table.queueLease(c.key, 17, func() bool {
			g, e := m.pool.TryAllocExtents(64 << 10)
			if errors.Is(e, ErrPoolBusy) {
				return false
			}
			if e != nil {
				t.Error(e)
				return true
			}
			cancel := func() {
				for _, e := range g.Extents[:g.Count] {
					m.pool.release(e.Block)
				}
			}
			if !p.table.deferGrant(c.key, 17, func() bool { return false }, cancel) {
				cancel()
				t.Error("grant enqueue failed")
			}
			close(grantHeld)
			return true
		}, nil)
		if !ok {
			return errors.New("lease enqueue failed")
		}
		if p.table.queueLease(c.key, 17, func() bool { return true }, nil) {
			return errors.New("duplicate accepted")
		}
		if !p.table.queueLease(c.key, 18, func() bool { close(queued); return true }, nil) {
			return errors.New("second lease enqueue failed")
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	select {
	case <-queued:
	case <-time.After(3 * time.Second):
		t.Fatal("busy head stalled the owner")
	}
	b.SetPoolFull(false)
	select {
	case <-grantHeld:
	case <-time.After(3 * time.Second):
		t.Fatal("pool recovery left lease queued")
	}
	if got := m.Stats().LeaseBlocksInUse; got != 1 {
		t.Fatalf("held blocks %d", got)
	}
	if err := c.close(); err != nil {
		t.Fatal(err)
	}
	if s := m.Stats(); s.LeaseQueued != 2 || s.LeaseBlocksInUse != 0 {
		t.Fatal(s)
	}
}

func TestManagerOOBRetiresOnlyWatchedQP(t *testing.T) {
	b := NewFakeVerbs()
	m, err := NewManager(managerConfig(b))
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := m.Close(); err != nil {
			t.Error(err)
		}
	}()
	c, hup := ownedReceive(t, m)
	other, _ := ownedReceive(t, m)
	fds, err := unix.Socketpair(unix.AF_UNIX, unix.SOCK_STREAM, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer unix.Close(fds[0])
	defer unix.Close(fds[1])
	if err = c.watchOOB(fds[0]); err != nil {
		t.Fatal(err)
	}
	if err = unix.Shutdown(fds[1], unix.SHUT_WR); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-hup:
		if !errors.Is(err, netpoll.ErrConnClosed) {
			t.Fatal(err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("OOB did not dispatch")
	}
	if err = c.close(); err != nil {
		t.Fatal(err)
	}
	if s := m.Stats(); s.ActiveConns != 1 || s.RXSlotsInUse != 1 {
		t.Fatal(s)
	}
	if err = other.close(); err != nil {
		t.Fatal(err)
	}
}

func TestManagerJoinsLoopsAndRetriesBusyPool(t *testing.T) {
	b := NewFakeVerbs()
	m, err := NewManager(managerConfig(b))
	if err != nil {
		t.Fatal(err)
	}
	dones := []<-chan struct{}{m.asyncDone, m.oob.done, m.pollers[0].done, m.pool.done}
	h, err := m.pool.tryAllocBlock(1, useTX)
	if err != nil {
		t.Fatal(err)
	}
	if err = m.Close(); !errors.Is(err, ErrPoolBusy) {
		t.Fatalf("held MR: %v", err)
	}
	if !m.pool.release(h) {
		t.Fatal("pinned block lost on failed close")
	}
	if err = m.Close(); err != nil {
		t.Fatal(err)
	}
	for _, done := range dones {
		select {
		case <-done:
		default:
			t.Fatal("manager returned with an active owner")
		}
	}
	requireEmptyFabric(t, b)
}

// Real drivers may reject transitions on an unusable device. Destruction is
// still the DMA fence; an unsuccessful destroy must keep all objects live.
type fatalDestroyBackend struct {
	*FakeVerbs
	denyTransition atomic.Bool
	denyDestroy    atomic.Bool
}

func (b *fatalDestroyBackend) ModifyQPToError(q *QP) error {
	if b.denyTransition.Load() {
		return syscall.EIO
	}
	return b.FakeVerbs.ModifyQPToError(q)
}

func (b *fatalDestroyBackend) DestroyQP(q *QP) error {
	if b.denyDestroy.Load() {
		return syscall.EBUSY
	}
	if b.denyTransition.Load() {
		// Simulate the driver's destroy barrier discarding work on the lost device.
		if err := b.FakeVerbs.ModifyQPToError(q); err != nil {
			return err
		}
	}
	return b.FakeVerbs.DestroyQP(q)
}

func TestManagerLostDeviceUsesSuccessfulDestroyAsFence(t *testing.T) {
	b := &fatalDestroyBackend{FakeVerbs: NewFakeVerbs()}
	m, err := NewManager(managerConfig(b))
	if err != nil {
		t.Fatal(err)
	}
	c, hup := ownedReceive(t, m)
	b.denyTransition.Store(true)
	b.denyDestroy.Store(true)
	if err = b.InjectAsyncEvent(m.dev, AsyncEvent{Kind: EventDeviceFatal}); err != nil {
		t.Fatal(err)
	}
	select {
	case <-hup:
	case <-time.After(3 * time.Second):
		t.Fatal("missing device HUP")
	}
	if err = c.close(); !errors.Is(err, syscall.EBUSY) {
		t.Fatalf("expected failed destroy: %v", err)
	}
	if s := m.Stats(); s.ActiveConns != 1 || s.RXSlotsInUse != 1 {
		t.Fatal(s)
	}
	b.denyDestroy.Store(false)
	if err = m.Close(); err != nil {
		t.Fatal(err)
	}
	requireEmptyFabric(t, b.FakeVerbs)
}

func TestManagerShutdownBurstExceedsCQDepth(t *testing.T) {
	b := NewFakeVerbs()
	cfg := managerConfig(b)
	cfg.CQDepth = 128
	cfg.SQDepth = 32
	cfg.RQDepth = 32
	m, err := NewManager(cfg)
	if err != nil {
		t.Fatal(err)
	}
	const count = 18
	for i := 0; i < count; i++ {
		var left atomic.Int32
		left.Store(32)
		c, err := m.newQP(pollerHandler{
			onCompletion: func(w WC) bool {
				if w.Status == WRFlushErr {
					left.Add(-1)
				}
				return false
			},
			drained: func() bool { return left.Load() == 0 },
		})
		if err != nil {
			t.Fatal(err)
		}
		if err = b.ModifyQPToInit(c.qp, m.cfg.PortNum); err != nil {
			t.Fatal(err)
		}
		var recvs [32]RecvWRDesc
		for j := range recvs {
			recvs[j].WRID, _ = encodeWRID(false, c.key.gen, c.key.idx, uint32(j))
		}
		if n, err := b.PostRecvBatch(c.qp, recvs[:]); err != nil || n != len(recvs) {
			t.Fatal(n, err)
		}
	}
	if err = m.Close(); err != nil {
		t.Fatal(err)
	}
	if s := m.Stats(); s.CQEsFlushErr != 32*count || s.AsyncErrors != 0 || s.ActiveConns != 0 || s.PinnedBytes != 0 {
		t.Fatal(s)
	}
	requireEmptyFabric(t, b)
}

func TestManagerRejectsCQTooSmallForOneFullQP(t *testing.T) {
	b := NewFakeVerbs()
	cfg := managerConfig(b)
	cfg.CQDepth = 16
	cfg.RQDepth = 32
	cfg.SQDepth = 16
	m, err := NewManager(cfg)
	if err == nil {
		_ = m.Close()
		t.Fatal("one QP could flush more completions than fit in its CQ")
	}
	requireEmptyFabric(t, b)
}

func TestManagerHupMayCloseManager(t *testing.T) {
	b := NewFakeVerbs()
	cfg := managerConfig(b)
	cfg.Runner = func(_ context.Context, f func()) { f() }
	m, err := NewManager(cfg)
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	c, err := m.newQP(pollerHandler{onHup: func(error) { done <- m.Close() }})
	if err != nil {
		t.Fatal(err)
	}
	if err = b.InjectAsyncEvent(m.dev, AsyncEvent{Kind: EventQPFatal, QP: c.qp}); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("onHup waited for its own dispatch")
	}
	requireEmptyFabric(t, b)
}

func TestManagerRetriesUnregisteredQPDestruction(t *testing.T) {
	b := &fatalDestroyBackend{FakeVerbs: NewFakeVerbs()}
	m, err := NewManager(managerConfig(b))
	if err != nil {
		t.Fatal(err)
	}
	p := m.pollers[0]
	if err = p.call(func() error { p.table.next = 1 << 16; return nil }); err != nil {
		t.Fatal(err)
	}
	b.denyDestroy.Store(true)
	if _, err = m.newQP(pollerHandler{}); !errors.Is(err, syscall.EBUSY) {
		t.Fatal(err)
	}
	if m.Stats().ActiveConns != 0 {
		t.Fatal("QP failed admission but has a live slot")
	}
	b.denyDestroy.Store(false)
	if err = m.Close(); err != nil {
		t.Fatal(err)
	}
	requireEmptyFabric(t, b.FakeVerbs)
}

// A successful unsignaled tail has no CQE of its own. A connection retains
// that DMA reference until a later signaled sequence or successful DestroyQP.
func TestManagerShutdownRetainsUnsignaledTailUntilDestroy(t *testing.T) {
	b := NewFakeVerbs()
	m, err := NewManager(managerConfig(b))
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := m.Close(); err != nil {
			t.Error(err)
		}
	}()
	tx, err := m.pool.tryAllocBlock(1, useTX)
	if err != nil {
		t.Fatal(err)
	}
	if !m.pool.startDMA(tx) {
		t.Fatal("initial TX DMA ref")
	}
	view, ok := m.pool.lookup(tx.ID)
	if !ok {
		t.Fatal("TX mapping")
	}
	view.Bytes[0] = 0x53
	recvBlock, err := m.pool.tryAllocBlock(1, useRX)
	if err != nil {
		t.Fatal(err)
	}
	defer m.pool.release(recvBlock)
	recvView, ok := m.pool.lookup(recvBlock.ID)
	if !ok {
		t.Fatal("RX mapping")
	}
	rx := make(chan struct{})
	var c *managedQP
	c, err = m.newQP(pollerHandler{
		onCompletion: func(w WC) bool {
			if w.Opcode == WCRecv && w.Status == WCSuccess {
				close(rx)
			} else {
				t.Errorf("unexpected CQE %+v", w)
			}
			return false
		},
		drained: func() bool {
			select {
			case <-rx:
				return true
			default:
				return false
			}
		},
		onDestroyed: func() {
			b.mu.Lock()
			alive := b.qp(c.qp) != nil
			b.mu.Unlock()
			if alive || !m.pool.finishDMA(tx) || !m.pool.release(tx) {
				t.Error("TX retired before destruction or released twice")
			}
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err = b.ModifyQPToInit(c.qp, 1); err != nil {
		t.Fatal(err)
	}
	rid, _ := encodeWRID(false, c.key.gen, c.key.idx, uint32(recvBlock.ID))
	if _, err = b.PostRecvBatch(c.qp, []RecvWRDesc{{WRID: rid, Local: SGE{Addr: recvView.Addr, LKey: recvView.LKey, Length: 1}}}); err != nil {
		t.Fatal(err)
	}
	if err = b.ModifyQPToRTR(c.qp, QPPath{QPN: c.qp.Number}); err != nil {
		t.Fatal(err)
	}
	if err = b.ModifyQPToRTS(c.qp, 0); err != nil {
		t.Fatal(err)
	}
	sid, _ := encodeWRID(true, c.key.gen, c.key.idx, 1)
	if _, err = b.PostSendChain(c.qp, []SendWRDesc{{WRID: sid, Opcode: WRSend, Local: SGE{Addr: view.Addr, LKey: view.LKey, Length: 1}}}); err != nil {
		t.Fatal(err)
	}
	select {
	case <-rx:
	case <-time.After(3 * time.Second):
		t.Fatal("unsignaled send did not arrive")
	}
	if recvView.Bytes[0] != 0x53 {
		t.Fatal("SEND payload not delivered")
	}
	if s := m.Stats(); s.TXSlotsInUse != 1 || s.CQEsSend != 0 {
		t.Fatal(s)
	}
	if err = c.close(); err != nil {
		t.Fatal(err)
	}
	if s := m.Stats(); s.TXSlotsInUse != 0 || s.CQEsSend != 0 || s.CQEsFlushErr != 0 {
		t.Fatal(s)
	}
}

// The provider still completes all RX flushes and poll/control requests while
// the test delays only the close fence WC (or refuses its submission).
type closeFenceBackend struct {
	*FakeVerbs
	qp             atomic.Pointer[QP]
	fenceID        atomic.Uint64
	reject         bool
	held           chan WC
	destroyStarted chan struct{}
	allowDestroy   chan struct{}
}

func (b *closeFenceBackend) PostSendChain(q *QP, wrs []SendWRDesc) (int, error) {
	if q == b.qp.Load() && len(wrs) == 1 && wrs[0].Opcode == WRWrite && wrs[0].Signaled && wrLength(wrs[0]) == 0 {
		b.fenceID.Store(wrs[0].WRID)
		if b.reject {
			return 0, syscall.EINVAL
		}
	}
	return b.FakeVerbs.PostSendChain(q, wrs)
}

func (b *closeFenceBackend) PollCQBatch(cq *CQ, out []WC) (int, error) {
	n, err := b.FakeVerbs.PollCQBatch(cq, out)
	kept := 0
	for _, wc := range out[:n] {
		q := b.qp.Load()
		if q != nil && q.Number == wc.QPN && !b.reject && wc.WRID != 0 && b.fenceID.CompareAndSwap(wc.WRID, 0) {
			b.held <- wc
			continue
		}
		out[kept] = wc
		kept++
	}
	return kept, err
}

func (b *closeFenceBackend) DestroyQP(q *QP) error {
	if q == b.qp.Load() {
		close(b.destroyStarted)
		<-b.allowDestroy
	}
	return b.FakeVerbs.DestroyQP(q)
}

func TestManagerDrainUnsignaledSQBeforeDestroy(t *testing.T) {
	for _, mode := range []string{"delayed-fence", "refused-fence", "queued-unsignaled-flush"} {
		t.Run(mode, func(t *testing.T) {
			backend := &closeFenceBackend{
				FakeVerbs: NewFakeVerbs(), reject: mode != "delayed-fence", held: make(chan WC, 1),
				destroyStarted: make(chan struct{}), allowDestroy: make(chan struct{}),
			}
			a, b := connectTestPair(t, Config{DataMode: DataModeSendOnly, Backend: backend})
			backend.qp.Store(a.transport.qp)
			var allow sync.Once
			unblock := func() { allow.Do(func() { close(backend.allowDestroy) }) }
			t.Cleanup(unblock)
			queued := mode == "queued-unsignaled-flush"
			if queued {
				if err := backend.SetCompletionDelay(a.transport.qp, true); err != nil {
					t.Fatal(err)
				}
			}
			payload := make([]byte, 1024)
			if _, err := a.Write(payload); err != nil {
				t.Fatal(err)
			}
			if !queued {
				if err := b.Reader().Skip(len(payload)); err != nil {
					t.Fatal(err)
				}
			}
			if s := a.manager.Stats(); s.CQEsSend != 0 || s.TXSlotsInUse != 1 {
				t.Fatal("expected a live unsignaled MR", s)
			}
			finished := make(chan error, 1)
			go func() { finished <- a.manager.Close() }() // Manager shutdown does not post an application FIN.
			if !backend.reject {
				var fence WC
				select {
				case fence = <-backend.held:
				case <-time.After(3 * time.Second):
					t.Fatal("missing close fence")
				}
				// Return a withheld CQE even if a later assertion aborts the test.
				var restore sync.Once
				deliver := func() {
					restore.Do(func() {
						backend.mu.Lock()
						backend.enqueue(backend.cqs[a.transport.poller.cq], fakeCQE{wc: fence})
						backend.mu.Unlock()
					})
				}
				t.Cleanup(deliver)
				awaitTransport(t, "all RX completions", func() bool { a.flow.rqMu.Lock(); defer a.flow.rqMu.Unlock(); return len(a.flow.rxPosted) == 0 })
				select {
				case <-backend.destroyStarted:
					t.Fatal("destroy raced an undelivered fence")
				default:
				}
				if s := a.manager.Stats(); s.TXSlotsInUse != 1 || fence.Status != WCSuccess {
					t.Fatal("released TX DMA before the fence", fence, s)
				}
				deliver()
			}
			select {
			case <-backend.destroyStarted:
			case <-time.After(3 * time.Second):
				t.Fatal("teardown did not reach DestroyQP")
			}
			if got := a.manager.Stats().TXSlotsInUse; (got == 1) != (backend.reject && !queued) {
				t.Fatal("unexpected TX references at DestroyQP entry", got)
			}
			unblock()
			select {
			case err := <-finished:
				if err != nil {
					t.Fatal(err)
				}
			case <-time.After(3 * time.Second):
				t.Fatal("manager close stuck")
			}
			if a.manager.Stats().TXSlotsInUse != 0 {
				t.Fatal("unconfirmed tail survived destruction")
			}
		})
	}
}
