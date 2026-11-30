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
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/cloudwego/netpoll"
)

func connectTestPair(t *testing.T, cfg Config, rightRQDepth ...int) (*RDMAConnection, *RDMAConnection) {
	t.Helper()
	if cfg.Backend == nil {
		cfg.Backend = NewFakeVerbs()
	}
	if cfg.PollerNum == 0 {
		cfg.PollerNum = 1
	}
	if cfg.SlabSize == 0 {
		cfg.SlabSize = 2 << 20
	}
	if cfg.MaxPinnedMemory == 0 {
		cfg.MaxPinnedMemory = 64 << 20
	}
	newEnd := func(cfg Config) *RDMAConnection {
		m, err := NewManager(cfg)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			if err := m.Close(); err != nil {
				t.Error(err)
			}
			s := m.Stats()
			if s.ActiveConns|s.PinnedBytes|s.TXSlotsInUse|s.RXSlotsInUse|s.StaticRingsInUse|s.LeaseBlocksInUse != 0 {
				t.Error("resources after close", s)
			}
		})
		c, err := newRDMAConnection(m, nil, nil)
		if err != nil {
			t.Fatal(err)
		}
		return c
	}
	a := newEnd(cfg)
	if len(rightRQDepth) > 0 {
		cfg.RQDepth = rightRQDepth[0]
	}
	b := newEnd(cfg)
	if err := a.connectPeer(b.localHello()); err != nil {
		t.Fatal(err)
	}
	if err := b.connectPeer(a.localHello()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		var wg sync.WaitGroup
		for _, c := range []*RDMAConnection{a, b} {
			wg.Add(1)
			go func(c *RDMAConnection) {
				defer wg.Done()
				if err := c.Close(); err != nil {
					t.Error(err)
				}
			}(c)
		}
		wg.Wait()
	})
	return a, b
}

var matrixPayloadSizes = []int{64, 1024, 4096, 16 << 10, 64 << 10, 256 << 10, 1 << 20, 4 << 20}

// checkDataPlaneSize checks identical stream and routing invariants on both
// the simulated QP pair and the native pair negotiated over TCP.
func checkDataPlaneSize(t *testing.T, a, b *RDMAConnection, size int) {
	t.Helper()
	before := a.manager.Stats()
	src := make([]byte, size)
	for i := range src {
		src[i] = byte(i ^ (i >> 8) ^ (i >> 16))
	}
	a.SetWriteTimeout(5 * time.Second)
	b.SetReadTimeout(5 * time.Second)
	sent := make(chan error, 1)
	go func() { _, err := a.Write(src); sent <- err }()
	data, err := b.Reader().Next(size)
	if err != nil {
		t.Fatalf("read %d: %v, sender=%+v receiver=%+v", size, err, a.manager.Stats(), b.manager.Stats())
	}
	match := bytes.Equal(data, src)
	if err = b.Reader().Release(); err != nil {
		t.Fatal(err)
	}
	if !match {
		t.Fatal("byte stream changed")
	}
	if err = <-sent; err != nil {
		t.Fatal(err)
	}
	after := a.manager.Stats()
	useSend := a.cfg.DataMode == DataModeSendOnly || a.cfg.DataMode == DataModeHybrid && size <= a.cfg.LargeWriteThreshold
	if useSend {
		if after.SendBytes-before.SendBytes != uint64(size) || after.WriteBytes != before.WriteBytes {
			t.Fatal("unexpected SEND routing", before, after)
		}
	} else if after.WriteBytes-before.WriteBytes != uint64(size) || after.SendBytes != before.SendBytes {
		t.Fatal("unexpected WRITE routing", before, after)
	}
}

func TestConnectionDataPlaneMatrix(t *testing.T) {
	for _, mode := range []DataMode{DataModeHybrid, DataModeSendOnly, DataModeWriteImmOnly} {
		for _, target := range []WriteTargetMode{WriteTargetLease, WriteTargetStaticRing} {
			t.Run(fmt.Sprintf("mode%d-target%d", mode, target), func(t *testing.T) {
				cfg := Config{DataMode: mode, WriteTargetMode: target}
				a, b := connectTestPair(t, cfg)
				for _, size := range matrixPayloadSizes {
					t.Run(fmt.Sprint(size), func(t *testing.T) { checkDataPlaneSize(t, a, b, size) })
				}
				s := a.manager.Stats()
				if mode != DataModeWriteImmOnly && s.SendPackets == 0 || mode != DataModeSendOnly && s.WriteChains == 0 {
					t.Fatal("missing wire path", s)
				}

				if a.manager.backend.(*FakeVerbs).RNRCount() != 0 || s.RNRErrors|b.manager.Stats().RNRErrors != 0 {
					t.Fatal("RNR", s)
				}
			})
		}
	}
}

func TestConnectionOrderedEOFAndReadTimeout(t *testing.T) {
	a, b := connectTestPair(t, Config{})
	b.SetReadTimeout(20 * time.Millisecond)
	if _, err := b.Reader().Next(1); !errors.Is(err, netpoll.ErrReadTimeout) || !b.IsHealthyForReuse() {
		t.Fatal(err)
	}
	b.SetReadTimeout(time.Second)
	if _, err := a.Write([]byte("tail")); err != nil {
		t.Fatal(err)
	}
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}
	if got, err := b.Reader().ReadString(4); err != nil || got != "tail" {
		t.Fatal(got, err)
	}
	if _, err := b.Reader().Next(1); !errors.Is(err, netpoll.ErrEOF) {
		t.Fatal(err)
	}
}

func awaitTransport(t *testing.T, what string, check func() bool) {
	t.Helper()
	end := time.Now().Add(4 * time.Second)
	for !check() {
		if time.Now().After(end) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(time.Millisecond)
	}
}

func TestConnectionOneWayTenThousand(t *testing.T) {
	a, b := connectTestPair(t, Config{DataMode: DataModeSendOnly})
	a.SetWriteTimeout(3 * time.Second)
	b.SetReadTimeout(3 * time.Second)
	const count = 10000
	done := make(chan error, 1)
	go func() {
		var data [4]byte
		for i := 0; i < count; i++ {
			binary.BigEndian.PutUint32(data[:], uint32(i))
			if _, err := a.Write(data[:]); err != nil {
				done <- err
				return
			}
		}
		done <- nil
	}()
	for i := 0; i < count; i++ {
		data, err := b.Reader().Next(4)
		if err != nil {
			t.Fatalf("read %d: %v", i, err)
		}
		if binary.BigEndian.Uint32(data) != uint32(i) {
			t.Fatal("out of order", i)
		}
		if err = b.Reader().Release(); err != nil {
			t.Fatal(err)
		}
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	as, bs := a.manager.Stats(), b.manager.Stats()
	if as.CtrlCreditsSent != 0 || bs.CtrlCreditsSent == 0 || bs.CtrlCreditsSent >= count/2 || as.RNRErrors|bs.RNRErrors != 0 || a.manager.backend.(*FakeVerbs).RNRCount() != 0 {
		t.Fatal(as, bs)
	}
}

type grantTrace struct {
	*FakeVerbs
	grants chan leaseGrant
}

func (b *grantTrace) PostSendChain(q *QP, wr []SendWRDesc) (int, error) {
	for _, w := range wr {
		if w.Opcode == WRSendWithImm && MsgType(w.ImmData>>29) == CTRL_LEASE_GRANT {
			if g, e := decodeLeaseGrant(w.Inline); e == nil {
				select {
				case b.grants <- g:
				default:
				}
			}
		}
	}
	return b.FakeVerbs.PostSendChain(q, wr)
}

func TestConnectionLeaseDegradesAndResumes(t *testing.T) {
	backend := &grantTrace{NewFakeVerbs(), make(chan leaseGrant, 1)}
	a, b := connectTestPair(t, Config{Backend: backend, DataMode: DataModeWriteImmOnly, SlabSize: 2 << 20, MaxPinnedMemory: 4 << 20})
	// The first slab holds the posted RQ slots. Occupy every block of the
	// remaining 2 MiB budget in the 256 KiB class before requesting 1 MiB.
	var occupied []mrBlock
	defer func() {
		for _, h := range occupied {
			b.pool.release(h)
		}
	}()
	for i := 0; i < 8; i++ {
		h, err := b.allocTX(256<<10, time.Now().Add(time.Second))
		if err != nil {
			t.Fatal(err)
		}
		occupied = append(occupied, h)
	}
	a.SetWriteTimeout(4 * time.Second)
	b.SetReadTimeout(4 * time.Second)
	dst, err := a.Writer().Malloc(1 << 20)
	if err != nil {
		t.Fatal(err)
	}
	for i := range dst {
		dst[i] = byte(i >> 7)
	}
	done := make(chan error, 1)
	go func() { done <- a.Writer().Flush() }()
	awaitTransport(t, "pending lease", func() bool { return b.manager.Stats().LeaseQueued > 0 })
	for _, h := range occupied[4:] {
		b.pool.release(h)
	}
	occupied = occupied[:4]
	got, err := b.Reader().Next(1 << 20)
	if err != nil {
		t.Fatal(err)
	}
	for i, v := range got {
		if v != byte(i>>7) {
			t.Fatalf("byte %d", i)
		}
	}
	b.Reader().Release()
	if err = <-done; err != nil {
		t.Fatal(err)
	}
	select {
	case g := <-backend.grants:
		if g.Count != 4 {
			t.Fatal(g)
		}
		for _, x := range g.Extents[:g.Count] {
			if x.Length != 256<<10 {
				t.Fatal(x)
			}
		}
	case <-time.After(time.Second):
		t.Fatal("missing lease grant")
	}
	if b.manager.Stats().LeaseDegraded == 0 || backend.RNRCount() != 0 {
		t.Fatal(b.manager.Stats())
	}
}

func TestConnectionFlushFaultAndTimeout(t *testing.T) {
	for _, cause := range []string{"QP_FATAL", "RetryExcErr", "WriteTimeout", "Close"} {
		t.Run(cause, func(t *testing.T) {
			backend := NewFakeVerbs()
			a, b := connectTestPair(t, Config{Backend: backend, DataMode: DataModeWriteImmOnly})
			a.SetWriteTimeout(3 * time.Second)
			backend.SetPoolFull(true)
			if _, err := a.Writer().Malloc(64 << 10); err != nil {
				t.Fatal(err)
			}
			done := make(chan error, 1)
			go func() { done <- a.Writer().Flush() }()
			awaitTransport(t, "queued lease", func() bool { return b.manager.Stats().LeaseQueued > 0 })
			switch cause {
			case "QP_FATAL":
				if err := backend.InjectAsyncEvent(a.manager.dev, AsyncEvent{Kind: EventQPFatal, QP: a.transport.qp}); err != nil {
					t.Fatal(err)
				}
			case "RetryExcErr":
				if err := backend.InjectSendError(a.transport.qp, RetryExcErr); err != nil {
					t.Fatal(err)
				}
				backend.SetPoolFull(false)
			case "WriteTimeout":
				a.SetWriteDeadline(time.Now().Add(15 * time.Millisecond))
			case "Close":
				go a.Close()
			}
			select {
			case err := <-done:
				if cause == "WriteTimeout" && (!errors.Is(err, netpoll.ErrWriteTimeout) || a.IsHealthyForReuse()) {
					t.Fatalf("timeout=%v reusable=%v", err, a.IsHealthyForReuse())
				}
				if cause == "QP_FATAL" || cause == "Close" {
					if !errors.Is(err, netpoll.ErrConnClosed) {
						t.Fatal(err)
					}
				}
			case <-time.After(4 * time.Second):
				t.Fatal("flush stayed blocked")
			}
			awaitTransport(t, "fault/close", func() bool { return !a.IsActive() })
			if _, err := a.Write([]byte("late")); !errors.Is(err, netpoll.ErrConnClosed) {
				t.Fatal(err)
			}
			backend.SetPoolFull(false)
		})
	}
}

func TestConnectionExtendsPendingWriteDeadline(t *testing.T) {
	backend := NewFakeVerbs()
	a, b := connectTestPair(t, Config{DataMode: DataModeWriteImmOnly, Backend: backend})
	backend.SetPoolFull(true)
	expiry := time.Now().Add(200 * time.Millisecond)
	a.SetWriteDeadline(expiry)
	done := make(chan error, 1)
	go func() { _, err := a.Write([]byte("renew")); done <- err }()
	awaitTransport(t, "lease request", func() bool { return b.manager.Stats().LeaseQueued > 0 })
	a.SetWriteDeadline(time.Time{})
	select {
	case err := <-done:
		t.Fatalf("cleared deadline terminated write: %v", err)
	case <-time.After(time.Until(expiry) + 10*time.Millisecond):
	}
	backend.SetPoolFull(false)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	b.SetReadTimeout(time.Second)
	if got, err := b.Reader().ReadString(5); err != nil || got != "renew" {
		t.Fatal(got, err)
	}
}

func TestConnectionRingSlicesReleaseInOrder(t *testing.T) {
	a, b := connectTestPair(t, Config{DataMode: DataModeWriteImmOnly, WriteTargetMode: WriteTargetStaticRing, StaticRingSize: 64 << 10})
	for _, fill := range []byte{0xab, 0xcd} {
		if _, err := a.Write(bytes.Repeat([]byte{fill}, 16<<10)); err != nil {
			t.Fatal(err)
		}
	}
	left, err := b.Reader().Slice(16 << 10)
	if err != nil {
		t.Fatal(err)
	}
	right, err := b.Reader().Slice(16 << 10)
	if err != nil {
		t.Fatal(err)
	}
	x, err := left.Next(16 << 10)
	if err != nil {
		t.Fatal(err)
	}
	y, err := right.Next(16 << 10)
	if err != nil {
		t.Fatal(err)
	}
	if err = right.Release(); err != nil {
		t.Fatal(err)
	}
	if b.ringReleasedTail.Load() != 0 || x[0] != 0xab || len(y) != 16<<10 {
		t.Fatal("out-of-order release returned an exposed ring prefix")
	}
	if err = left.Release(); err != nil {
		t.Fatal(err)
	}
	if b.ringReleasedTail.Load() != 32<<10 {
		t.Fatal("contiguous releases did not advance tail")
	}
}

// Stop a real data doorbell while the writer owns its MR and SQ ledger.
// Control messages still run, so both ends complete the normal lease exchange.
type pausedDataPost struct {
	*FakeVerbs
	entered, resume chan struct{}
	once            sync.Once
}

func (b *pausedDataPost) PostSendChain(q *QP, wrs []SendWRDesc) (int, error) {
	if wrs[len(wrs)-1].Opcode == WRWriteWithImm {
		b.once.Do(func() { close(b.entered); <-b.resume })
	}
	return b.FakeVerbs.PostSendChain(q, wrs)
}

func TestConnectionConcurrentFlushCloseAndFault(t *testing.T) {
	for _, cause := range []string{"QP_FATAL", "RetryExcErr", "WriteTimeout"} {
		t.Run(cause, func(t *testing.T) {
			fake := &pausedDataPost{FakeVerbs: NewFakeVerbs(), entered: make(chan struct{}), resume: make(chan struct{})}
			a, b := connectTestPair(t, Config{Backend: fake, DataMode: DataModeWriteImmOnly})
			var resume sync.Once
			release := func() { resume.Do(func() { close(fake.resume) }) }
			defer release()
			a.SetWriteTimeout(4 * time.Second)
			if cause == "WriteTimeout" {
				fake.SetPoolFull(true)
			}
			flushed, closed := make(chan error, 1), make(chan error, 1)
			go func() { _, err := a.Write(make([]byte, 64<<10)); flushed <- err }()
			switch cause {
			case "QP_FATAL", "RetryExcErr":
				awaitPollSignal(t, fake.entered)
				if cause == "QP_FATAL" {
					if err := fake.InjectAsyncEvent(a.manager.dev, AsyncEvent{Kind: EventQPFatal, QP: a.transport.qp}); err != nil {
						t.Fatal(err)
					}
				} else if err := fake.InjectSendError(a.transport.qp, RetryExcErr); err != nil {
					t.Fatal(err)
				}
				go func() { closed <- a.Close() }()
				awaitPollSignal(t, a.closing)
				release()
			case "WriteTimeout":
				awaitTransport(t, "queued lease", func() bool { return b.manager.Stats().LeaseQueued > 0 })
				// Hold teardown at its entry until Flush has marked the partial
				// message poisoned and the caller has joined that same teardown.
				a.transport.mu.Lock()
				a.SetWriteDeadline(time.Now())
				select {
				case <-a.closing:
				case <-time.After(3 * time.Second):
					a.transport.mu.Unlock()
					t.Fatal("timeout did not initiate close")
				}
				go func() { closed <- a.Close() }()
				a.transport.mu.Unlock()
			}
			select {
			case err := <-flushed:
				if cause == "WriteTimeout" && !errors.Is(err, netpoll.ErrWriteTimeout) {
					t.Fatal(err)
				}
				if err != nil && !errors.Is(err, netpoll.ErrConnClosed) && !errors.Is(err, netpoll.ErrWriteTimeout) {
					t.Fatal(err)
				}
			case <-time.After(4 * time.Second):
				t.Fatal("Flush hung")
			}
			select {
			case err := <-closed:
				if err != nil {
					t.Fatal(err)
				}
			case <-time.After(4 * time.Second):
				t.Fatal("Close hung")
			}
			if cause == "QP_FATAL" {
				awaitTransport(t, "async fault delivery", func() bool { return a.manager.Stats().AsyncErrors > 0 })
			} else if cause == "RetryExcErr" && a.manager.Stats().CQEsError == 0 {
				t.Fatal("retry fault did not reach CQ")
			}
			fake.SetPoolFull(false)
			if a.IsHealthyForReuse() || fake.RNRCount() != 0 {
				t.Fatal("closed stream reused or receiver not ready")
			}
		})
	}
}

func TestConnectionSetupTimeoutReleasesUnadvertisedRing(t *testing.T) {
	m, err := NewManager(Config{Backend: NewFakeVerbs(), PollerNum: 1, WriteTargetMode: WriteTargetStaticRing, StaticRingSize: 1 << 20, SlabSize: 1 << 20, MaxPinnedMemory: 1 << 20, HandshakeTimeout: 50 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := m.Close(); err != nil {
			t.Error(err)
		}
	}()
	if _, err := newRDMAConnection(m, nil, nil); !errors.Is(err, netpoll.ErrDialTimeout) {
		t.Fatalf("receive prepost timed out during setup: %v", err)
	}
	s := m.Stats()
	if s.ActiveConns|s.RXSlotsInUse|s.TXSlotsInUse|s.LeaseBlocksInUse|s.StaticRingsInUse != 0 {
		t.Fatal("incomplete connection retained resources", s)
	}
}

// Hold the first send CQE after the backend returns it but before the common
// CQ owner retires the bytes. Both QPs must use the same software window.
type pausedSendCQE struct {
	*FakeVerbs
	entered, resume chan struct{}
	once            sync.Once
}

func (b *pausedSendCQE) PollCQBatch(q *CQ, out []WC) (int, error) {
	n, err := b.FakeVerbs.PollCQBatch(q, out)
	for _, w := range out[:n] {
		if w.Opcode == WCSend && w.Status == WCSuccess {
			b.once.Do(func() { close(b.entered); <-b.resume })
		}
	}
	return n, err
}

func TestConnectionSharedWindowWakesOtherQP(t *testing.T) {
	fake := &pausedSendCQE{FakeVerbs: NewFakeVerbs(), entered: make(chan struct{}), resume: make(chan struct{})}
	a, b := connectTestPair(t, Config{Backend: fake, DataMode: DataModeSendOnly, MaxInflightBytesPerPoller: 1024})
	var once sync.Once
	resume := func() { once.Do(func() { close(fake.resume) }) }
	defer resume()
	a2, err := newRDMAConnection(a.manager, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	b2, err := newRDMAConnection(b.manager, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err = a2.connectPeer(b2.localHello()); err != nil {
		t.Fatal(err)
	}
	if err = b2.connectPeer(a2.localHello()); err != nil {
		t.Fatal(err)
	}
	data := bytes.Repeat([]byte{0xc3}, 1024)
	if _, err = a.Write(data); err != nil {
		t.Fatal(err)
	}
	awaitPollSignal(t, fake.entered)
	a2.SetWriteTimeout(3 * time.Second)
	posted := make(chan error, 1)
	go func() { _, err := a2.Write(data); posted <- err }()
	awaitTransport(t, "second QP waiting for shared byte window", func() bool { return a.manager.Stats().SendWindowWaits > 0 })
	if a2.transport.poller != a.transport.poller || a.manager.Stats().SendBytes != 1024 || a.transport.poller.window.used.Load() != 1024 {
		t.Fatal("per-poller byte window exceeded", a.manager.Stats())
	}
	resume()
	if err = <-posted; err != nil {
		t.Fatal(err)
	}
	for _, r := range []*RDMAConnection{b, b2} {
		r.SetReadTimeout(time.Second)
		got, err := r.Reader().ReadBinary(1024)
		if err != nil || !bytes.Equal(got, data) {
			t.Fatal("incorrect transfer after window release", err)
		}
	}
	if err := a2.Close(); err != nil {
		t.Fatal(err)
	}
	if err := b2.Close(); err != nil {
		t.Fatal(err)
	}
	if fake.RNRCount() != 0 {
		t.Fatal("RNR while resuming second QP")
	}
}

func TestConnectionRejectsUnnegotiatedPrimitive(t *testing.T) {
	for _, mode := range []DataMode{DataModeWriteImmOnly, DataModeSendOnly} {
		t.Run(fmt.Sprint(mode), func(t *testing.T) {
			a, b := connectTestPair(t, Config{DataMode: mode})
			if mode == DataModeWriteImmOnly {
				wr := [1]SendWRDesc{{Opcode: WRSendWithImm, Inline: []byte{1}}}
				if _, err := a.tryPost(wr[:], nil, immediate{Type: DATA_SEND}, 1, true); err != nil {
					t.Fatal(err)
				}
			} else {
				wire, err := (leaseRequest{LeaseID: 1, ReqBytes: 64}).encode()
				if err != nil {
					t.Fatal(err)
				}
				if err := a.postControl(immediate{Type: CTRL_LEASE_REQ}, wire[:], &a.requestWR); err != nil {
					t.Fatal(err)
				}
			}
			awaitTransport(t, "rejection of unnegotiated primitive", func() bool { return !b.IsActive() })
			if !errors.Is(b.closedError(), netpoll.ErrConnClosed) || b.Reader().Len() != 0 || b.manager.Stats().LeaseGrants != 0 {
				t.Fatal(b.closedError(), b.manager.Stats())
			}
		})
	}
}

// Record FIN acceptance and the ERR transition separately from the total
// Close duration, which also includes draining both queues and destroying the QP.
type finTrace struct {
	*FakeVerbs
	posted, toError chan time.Time
}

func newFINTrace() *finTrace {
	return &finTrace{NewFakeVerbs(), make(chan time.Time, 2), make(chan time.Time, 2)}
}

func (f *finTrace) PostSendChain(q *QP, wrs []SendWRDesc) (int, error) {
	n, err := f.FakeVerbs.PostSendChain(q, wrs)
	for _, wr := range wrs[:n] {
		if wr.Opcode == WRSendWithImm && MsgType(wr.ImmData>>29) == CTRL_FIN {
			f.posted <- time.Now()
		}
	}
	return n, err
}

func (f *finTrace) ModifyQPToError(q *QP) error {
	f.toError <- time.Now()
	return f.FakeVerbs.ModifyQPToError(q)
}

func TestConnectionFINCompletionDelay(t *testing.T) {
	for _, mode := range []string{"delivered", "timeout"} {
		t.Run(mode, func(t *testing.T) {
			f := newFINTrace()
			a, b := connectTestPair(t, Config{Backend: f, DataMode: DataModeSendOnly})
			if err := f.SetCompletionDelay(a.transport.qp, true); err != nil {
				t.Fatal(err)
			}
			// A non-inline SEND preceding FIN keeps its TX DMA reference live.
			payload := bytes.Repeat([]byte{0xe3}, 1024)
			if n, err := a.Write(payload); n != len(payload) || err != nil {
				t.Fatal(n, err)
			}
			if a.manager.Stats().TXSlotsInUse != 1 {
				t.Fatal("missing delayed TX block")
			}
			done := make(chan error, 1)
			started := time.Now()
			go func() { done <- a.Close() }()
			var posted time.Time
			select {
			case posted = <-f.posted:
			case <-time.After(time.Second):
				t.Fatal("active close did not post FIN")
			}
			if mode == "delivered" {
				select {
				case <-f.toError:
					t.Fatal("QP entered ERR while FIN was still queued")
				case <-time.After(250 * time.Microsecond):
				}
				if err := f.SetCompletionDelay(a.transport.qp, false); err != nil {
					t.Fatal(err)
				}
			}
			select {
			case at := <-f.toError:
				// The 5ms budget includes posting. Measure the lower bound
				// from Close entry and allow scheduler jitter at expiry.
				if mode == "timeout" && (at.Sub(started) < 5*time.Millisecond || at.Sub(posted) > 50*time.Millisecond) {
					t.Fatalf("QP entered ERR %v after Close started, %v after FIN was accepted", at.Sub(started), at.Sub(posted))
				}
			case <-time.After(time.Second):
				t.Fatal("FIN blocked ERR transition")
			}
			select {
			case err := <-done:
				if err != nil {
					t.Fatal(err)
				}
			case <-time.After(time.Second):
				t.Fatal("Close did not release the delayed QP")
			}
			s := a.manager.Stats()
			if s.TXSlotsInUse|s.RXSlotsInUse|s.LeaseBlocksInUse|s.StaticRingsInUse != 0 {
				t.Fatal("Close retained MR references", s)
			}
			if mode == "delivered" {
				b.SetReadTimeout(time.Second)
				got, err := b.Reader().ReadBinary(len(payload))
				if err != nil || !bytes.Equal(got, payload) {
					t.Fatal("tail data lost", err)
				}
				if _, err := b.Reader().ReadByte(); !errors.Is(err, netpoll.ErrEOF) {
					t.Fatal("missing ordered EOF", err)
				}
			} else if s.CQEsSend != 0 || s.CQEsFlushErr != uint64(a.cfg.RQDepth+2) {
				t.Fatal("expected queued SEND and FIN to be flushed", s)
			}
		})
	}
}

func TestConnectionPoisonedActiveCloseSkipsFIN(t *testing.T) {
	f := newFINTrace()
	a, b := connectTestPair(t, Config{Backend: f, DataMode: DataModeSendOnly, RQDepth: 10, RecvRefillBatch: 1})
	// With a single data credit the first slot reaches the peer, but the
	// remaining wave must wait. Active Close wins and interrupts that wait.
	flushed := make(chan error, 1)
	go func() { _, err := a.Write(make([]byte, 2*recvBlockSize)); flushed <- err }()
	awaitTransport(t, "writer blocked after the first slot", func() bool {
		s := a.manager.Stats()
		return s.SendBytes == recvBlockSize && s.SendCreditWaits > 0
	})
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}
	if err := <-flushed; !errors.Is(err, netpoll.ErrConnClosed) || !a.writePoisoned.Load() || a.closeBy.Load() != 1 {
		t.Fatalf("interrupted write: %v, poison=%v, closeBy=%d", err, a.writePoisoned.Load(), a.closeBy.Load())
	}
	select {
	case <-f.posted:
		t.Fatal("partial write was followed by an orderly FIN")
	default:
	}
	b.SetReadTimeout(time.Second)
	if err := b.Reader().Skip(recvBlockSize); err != nil {
		t.Fatal(err)
	}
	if b.finSeen.Load() {
		t.Fatal("peer accepted a truncated stream as complete")
	}
}
