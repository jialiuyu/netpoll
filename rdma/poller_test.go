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
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type pollingTestBackend struct {
	*FakeVerbs
	beforeArm func(*CQ)
	afterArm  func(*CQ)
	afterPoll func(*CQ, int)
	failAck   atomic.Bool
}

func (b *pollingTestBackend) ReqNotifyCQ(cq *CQ) error {
	if b.beforeArm != nil {
		b.beforeArm(cq)
	}
	err := b.FakeVerbs.ReqNotifyCQ(cq)
	if err == nil && b.afterArm != nil {
		b.afterArm(cq)
	}
	return err
}

func (b *pollingTestBackend) PollCQBatch(cq *CQ, out []WC) (int, error) {
	n, err := b.FakeVerbs.PollCQBatch(cq, out)
	if b.afterPoll != nil {
		b.afterPoll(cq, n)
	}
	return n, err
}

var errTestAck = errors.New("injected acknowledgment failure")

func (b *pollingTestBackend) AckCQEvents(cq *CQ, count int) error {
	if b.failAck.Swap(false) {
		return errTestAck
	}
	return b.FakeVerbs.AckCQEvents(cq, count)
}

func (b *pollingTestBackend) inject(cq *CQ, w WC, n int) {
	b.mu.Lock()
	defer b.mu.Unlock()
	for i := 0; i < n; i++ {
		b.enqueue(b.cqs[cq], fakeCQE{wc: w})
	}
}

func newPollingTest(t *testing.T, edit func(*Config)) (*rdmaPoller, *pollingTestBackend) {
	t.Helper()
	b := &pollingTestBackend{FakeVerbs: NewFakeVerbs()}
	d, err := b.OpenDevice("")
	if err != nil {
		t.Fatal(err)
	}
	cfg := DefaultConfig()
	cfg.Backend = b
	if edit != nil {
		edit(&cfg)
	}
	cfg, err = cfg.Resolve(d)
	if err != nil {
		t.Fatal(err)
	}
	cq, err := b.CreateCQ(d, cfg.CQDepth, 0)
	if err != nil {
		t.Fatal(err)
	}
	p, err := newRDMAPoller(cfg, cq, new(stats))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := p.stopAndWait(); err != nil {
			t.Error(err)
		}
		if err := b.DestroyCQ(cq); err != nil {
			t.Errorf("DestroyCQ after poller stop: %v", err)
		}
		if err := b.CloseDevice(d); err != nil {
			t.Error(err)
		}
	})
	return p, b
}

func pollTestWC(t *testing.T, p *rdmaPoller, h pollerHandler) WC {
	t.Helper()
	qp := &QP{Number: 123}
	k, err := p.table.register(qp, h)
	if err != nil {
		t.Fatal(err)
	}
	id, err := encodeWRID(false, k.gen, k.idx, 7)
	if err != nil {
		t.Fatal(err)
	}
	return WC{WRID: id, Opcode: WCRecv, QPN: qp.Number}
}

func awaitPollSignal(t *testing.T, c chan struct{}) {
	t.Helper()
	select {
	case <-c:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for poller")
	}
}

func TestPollerBudgetDoesNotArmOverBacklog(t *testing.T) {
	p, b := newPollingTest(t, nil)
	var completed atomic.Int64
	w := pollTestWC(t, p, pollerHandler{onCompletion: func(WC) bool { completed.Add(1); return false }})
	b.inject(p.cq, w, 2000)
	armed := make(chan struct{})
	var once sync.Once
	b.beforeArm = func(*CQ) { once.Do(func() { close(armed) }) }
	p.start()
	awaitPollSignal(t, armed)
	if n := completed.Load(); n != 2000 {
		t.Errorf("armed with %d of 2000 completions processed", n)
	}
	if n := p.stats.BudgetHitCount.Load(); n != 3 {
		t.Errorf("budget hits %d, want 3", n)
	}
}

func TestPollerOneReadableWakePerBatch(t *testing.T) {
	p, b := newPollingTest(t, nil)
	var reads, completed atomic.Int64
	w := pollTestWC(t, p, pollerHandler{onCompletion: func(WC) bool { completed.Add(1); return true }, notifyReadable: func() { reads.Add(1) }})
	b.inject(p.cq, w, 64)
	done := make(chan struct{})
	var once sync.Once
	b.beforeArm = func(*CQ) { once.Do(func() { close(done) }) }
	p.start()
	awaitPollSignal(t, done)
	if completed.Load() != 64 || reads.Load() != 1 || p.stats.MergedWakeups.Load() != 63 {
		t.Fatalf("completions %d, readable wakes %d, merged %d", completed.Load(), reads.Load(), p.stats.MergedWakeups.Load())
	}
}

func TestPollerOneShotArmWindows(t *testing.T) {
	for _, before := range []bool{true, false} {
		name := "after-empty-recheck"
		if before {
			name = "before-arm"
		}
		t.Run(name, func(t *testing.T) {
			p, b := newPollingTest(t, nil)
			window := make(chan struct{})
			resume := make(chan struct{})
			got := make(chan struct{})
			var first, release sync.Once
			unblock := func() { release.Do(func() { close(resume) }) }
			defer unblock()
			w := pollTestWC(t, p, pollerHandler{onCompletion: func(WC) bool { close(got); return false }})
			pause := func() { first.Do(func() { close(window); <-resume }) }
			if before {
				b.beforeArm = func(*CQ) { pause() }
			} else {
				armed := false
				b.afterArm = func(*CQ) { armed = true }
				b.afterPoll = func(_ *CQ, n int) {
					if armed && n == 0 {
						pause()
					}
				}
			}
			p.start()
			awaitPollSignal(t, window)
			b.inject(p.cq, w, 1)
			unblock()
			// No control wake: only the post-arm poll or the real CQ fd
			// can deliver the completion in these two windows.
			awaitPollSignal(t, got)
		})
	}
}

func TestPollerBatchesAckAndFlushesRemainder(t *testing.T) {
	p, b := newPollingTest(t, func(c *Config) { c.AckBatchThresh = 2 })
	w := pollTestWC(t, p, pollerHandler{onCompletion: func(WC) bool { return false }})
	empty := make(chan struct{}, 1)
	armed := false
	b.afterArm = func(*CQ) { armed = true }
	b.afterPoll = func(_ *CQ, n int) {
		if armed {
			armed = false
			if n == 0 {
				select {
				case empty <- struct{}{}:
				default:
				}
			}
		}
	}
	p.start()
	awaitPollSignal(t, empty)
	for i := 1; i <= 3; i++ {
		b.inject(p.cq, w, 1)
		awaitPollSignal(t, empty)
		b.mu.Lock()
		outstanding := b.cqs[p.cq].unacked
		b.mu.Unlock()
		if outstanding != i%2 {
			t.Fatalf("event %d: unacked=%d, want %d", i, outstanding, i%2)
		}
	}
	if n := p.stats.CompEvents.Load(); n != 3 {
		t.Fatalf("comp events %d", n)
	}
	if err := p.stopAndWait(); err != nil {
		t.Fatal(err)
	}
	b.mu.Lock()
	outstanding := b.cqs[p.cq].unacked
	b.mu.Unlock()
	if outstanding != 0 {
		t.Fatalf("shutdown left %d unacked", outstanding)
	}
}

func TestPollerSpinFindsWorkBeforeArming(t *testing.T) {
	p, b := newPollingTest(t, func(c *Config) { c.SpinBudget = time.Second })
	got := make(chan struct{})
	w := pollTestWC(t, p, pollerHandler{onCompletion: func(WC) bool { close(got); return false }})
	var once sync.Once
	b.afterPoll = func(cq *CQ, n int) {
		if n == 0 {
			once.Do(func() { b.inject(cq, w, 1) })
		}
	}
	p.start()
	awaitPollSignal(t, got)
	if err := p.stopAndWait(); err != nil {
		t.Fatal(err)
	}
	if p.stats.SpinHits.Load() != 1 || p.stats.ReqNotifyCalls.Load() != 0 {
		t.Fatalf("spin hits %d, arms %d", p.stats.SpinHits.Load(), p.stats.ReqNotifyCalls.Load())
	}
}

func TestPollerFailedCQStillRunsControl(t *testing.T) {
	p, b := newPollingTest(t, nil)
	failed := make(chan struct{})
	var once sync.Once
	b.afterPoll = func(*CQ, int) { once.Do(func() { close(failed) }) }
	b.mu.Lock()
	b.failCQ(b.cqs[p.cq])
	b.mu.Unlock()
	p.start()
	awaitPollSignal(t, failed)
	if err := p.call(func() error { return p.fatalErr }); err == nil {
		t.Fatal("failed CQ not quarantined")
	}
	start := p.stats.PollCQCalls.Load()
	for i := 0; i < 8; i++ {
		if err := p.call(func() error { return nil }); err != nil {
			t.Fatal(err)
		}
	}
	if n := p.stats.PollCQCalls.Load(); n != start || p.stats.ReqNotifyCalls.Load() != 0 {
		t.Fatalf("polls continued %d -> %d", start, n)
	}
	if err := p.stopAndWait(); err != nil {
		t.Fatal(err)
	}
	want := errors.New("must not execute")
	if err := p.call(func() error { return want }); err == nil || errors.Is(err, want) {
		t.Fatalf("call after shutdown: %v", err)
	}
}

func TestPollerPostArmHitsDrainGeneratedEvents(t *testing.T) {
	p, b := newPollingTest(t, func(c *Config) { c.AckBatchThresh = 2 })
	w := pollTestWC(t, p, pollerHandler{onCompletion: func(WC) bool { return false }})
	done := make(chan struct{})
	resume := make(chan struct{})
	arms := 0
	var pause sync.Once
	b.beforeArm = func(*CQ) {
		if arms == 3 {
			pause.Do(func() { close(done); <-resume })
		}
	}
	b.afterArm = func(cq *CQ) {
		arms++
		if arms <= 3 {
			b.inject(cq, w, 1)
		}
	}
	p.start()
	defer close(resume)
	awaitPollSignal(t, done)
	if n := p.stats.CompEvents.Load(); n != 3 {
		t.Fatalf("%d events collected during successive post-arm hits, want 3", n)
	}
}

func TestPollerPartialBatchAtBudgetBoundary(t *testing.T) {
	p, b := newPollingTest(t, func(c *Config) { c.MaxDrainBudget = 65 })
	w := pollTestWC(t, p, pollerHandler{onCompletion: func(WC) bool { return false }})
	b.inject(p.cq, w, 130)
	var batches []int
	done := make(chan struct{})
	var once sync.Once
	b.afterPoll = func(_ *CQ, n int) {
		if n > 0 {
			batches = append(batches, n)
		}
	}
	b.beforeArm = func(*CQ) { once.Do(func() { close(done) }) }
	p.start()
	awaitPollSignal(t, done)
	if len(batches) != 4 || batches[0] != 64 || batches[1] != 1 || batches[2] != 64 || batches[3] != 1 {
		t.Fatalf("budget=65 drained batches %v", batches)
	}
	if n := p.stats.BudgetHitCount.Load(); n != 2 {
		t.Fatal("budget hits", n)
	}
}

func TestPollerFinalAckCanRetry(t *testing.T) {
	p, b := newPollingTest(t, nil)
	w := pollTestWC(t, p, pollerHandler{onCompletion: func(WC) bool { return false }})
	armed := false
	waiting := make(chan struct{}, 1)
	b.afterArm = func(*CQ) { armed = true }
	b.afterPoll = func(_ *CQ, n int) {
		if armed {
			armed = false
			if n == 0 {
				select {
				case waiting <- struct{}{}:
				default:
				}
			}
		}
	}
	p.start()
	awaitPollSignal(t, waiting)
	b.inject(p.cq, w, 1)
	awaitPollSignal(t, waiting)
	b.failAck.Store(true)
	if err := p.stopAndWait(); !errors.Is(err, errTestAck) {
		t.Fatalf("final acknowledgment error %v", err)
	}
	select {
	case <-p.done:
		t.Fatal("sole CQ owner exited with an outstanding acknowledgment")
	default:
	}
	b.mu.Lock()
	n := b.cqs[p.cq].unacked
	b.mu.Unlock()
	if n != 1 {
		t.Fatalf("failed acknowledgment consumed %d events; want 1 outstanding", n)
	}
	if err := p.stopAndWait(); err != nil {
		t.Fatal(err)
	}
	select {
	case <-p.done:
	default:
		t.Fatal("sole CQ owner did not exit after the acknowledgment succeeded")
	}
}

func TestPollerStopRacesControlAdmission(t *testing.T) {
	p, _ := newPollingTest(t, nil)
	start := make(chan struct{})
	var wg sync.WaitGroup
	var executed, reported atomic.Int64
	for i := 0; i < 128; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			for k := 0; k < 8; k++ {
				err := p.call(func() error { executed.Add(1); return nil })
				if errors.Is(err, errPollerStopped) {
					return
				}
				if err != nil {
					t.Error(err)
					return
				}
				reported.Add(1)
			}
		}()
	}
	close(start)
	if err := p.call(func() error { return nil }); err != nil {
		t.Fatal(err)
	}
	if err := p.stopAndWait(); err != nil {
		t.Fatal(err)
	}
	all := make(chan struct{})
	go func() { wg.Wait(); close(all) }()
	awaitPollSignal(t, all)
	if executed.Load() != reported.Load() {
		t.Fatalf("executed %d calls, reported %d successes", executed.Load(), reported.Load())
	}
}
