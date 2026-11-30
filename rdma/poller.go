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
	"fmt"
	"runtime"
	"sync"
	"sync/atomic"
	"time"

	"github.com/cloudwego/netpoll"
)

type pollerCall struct {
	run   func() error
	reply chan error
}

// rdmaPoller is the sole CQ consumer and owner of the connection table.
// Control calls run on that same goroutine; their bodies must never wait.
type rdmaPoller struct {
	cfg    Config
	cq     *CQ
	stats  *stats
	table  pollerTable
	waiter *pollWaiter
	batch  [64]WC

	controls     chan pollerCall
	stop         chan struct{}
	done         chan struct{}
	startOnce    sync.Once
	admit        sync.RWMutex // only senders and shutdown use this lock
	stopOnce     sync.Once
	finalize     chan chan error // one cleanup attempt per stopAndWait caller
	wakeSequence atomic.Uint64

	unacked  int
	fatalErr error
	cqFailed chan struct{} // closes when this CQ can no longer retire sends
}

var errPollerStopped = netpoll.Exception(netpoll.ErrConnClosed, "RDMA poller stopped")

func newRDMAPoller(cfg Config, cq *CQ, s *stats) (*rdmaPoller, error) {
	if cq == nil || cfg.Backend == nil || s == nil || cfg.PollBatchSize < 1 || cfg.PollBatchSize > 64 || cfg.MaxDrainBudget < 1 || cfg.AckBatchThresh < 1 {
		return nil, errors.New("invalid RDMA poller configuration")
	}
	w, err := newPollWaiter(cq.FD)
	if err != nil {
		return nil, err
	}
	p := &rdmaPoller{
		cfg: cfg, cq: cq, stats: s, waiter: w,
		controls: make(chan pollerCall, 64), stop: make(chan struct{}),
		done: make(chan struct{}), finalize: make(chan chan error), cqFailed: make(chan struct{}),
	}
	p.table.init(s, cfg.Runner)
	return p, nil
}

func (p *rdmaPoller) start() { p.startOnce.Do(func() { go p.run() }) }

func (p *rdmaPoller) wake() {
	p.wakeSequence.Add(1)
	p.waiter.wake()
}

func (p *rdmaPoller) call(fn func() error) error {
	p.start()
	req := pollerCall{run: fn, reply: make(chan error, 1)}
	p.admit.RLock()
	select {
	case <-p.stop:
		p.admit.RUnlock()
		return errPollerStopped
	default:
	}
	p.controls <- req
	p.wake()
	p.admit.RUnlock()
	return <-req.reply
}

func (p *rdmaPoller) stopAndWait() error {
	p.stopOnce.Do(func() {
		p.admit.Lock()
		close(p.stop)
		p.admit.Unlock()
		p.wake()
		p.start() // Initialization may stop before the loop has started.
	})
	result := make(chan error, 1)
	select {
	case <-p.done:
		return nil
	case p.finalize <- result:
		return <-result
	}
}

func (p *rdmaPoller) run() {
	if p.cfg.PinPollerThread {
		runtime.LockOSThread()
		defer runtime.UnlockOSThread()
	}
	defer p.finish()

	for {
		select {
		case <-p.stop:
			return
		default:
		}
		if p.fatalErr != nil {
			// An unusable CQ may remain permanently readable. Keep control
			// available for QP teardown without spinning on its descriptor.
			select {
			case <-p.stop:
				return
			case req := <-p.controls:
				req.reply <- req.run()
			}
			continue
		}
		wake := p.wakeSequence.Load()
		// Bound control work so a burst of registrations cannot starve CQEs.
		for n := len(p.controls); n > 0; n-- {
			req := <-p.controls
			req.reply <- req.run()
		}
		if p.fatalErr != nil {
			continue
		}
		p.table.retryPending()
		p.iteration(wake)
	}
}

// finish keeps all verbs calls on the original CQ owner, including retries.
// On failure it parks until another Close requests a new drain/ack attempt.
func (p *rdmaPoller) finish() {
	// No sender can enqueue once stop is closed under the admission lock.
	for len(p.controls) > 0 {
		req := <-p.controls
		req.reply <- errPollerStopped
	}
	p.waiter.close()
	for {
		result := <-p.finalize
		err := p.collectEvents(true)
		if err == nil {
			close(p.done)
			result <- nil
			return
		}
		result <- err
	}
}

func (p *rdmaPoller) iteration(wake uint64) {
	drained := 0
	for drained < p.cfg.MaxDrainBudget {
		n := p.poll(p.cfg.MaxDrainBudget - drained)
		if n == 0 {
			break
		}
		drained += n
	}
	if p.fatalErr != nil {
		return
	}
	if drained >= p.cfg.MaxDrainBudget {
		p.stats.BudgetHitCount.Add(1)
		return // Full budget: continue on the same CQ without arming or sleeping.
	}
	if drained > 0 {
		// Completions may have freed SQ or lease resources for pending work.
		p.table.retryPending()
	}
	remaining := p.cfg.MaxDrainBudget - drained
	if p.cfg.SpinBudget > 0 {
		until := time.Now().Add(p.cfg.SpinBudget)
		for time.Now().Before(until) && p.wakeSequence.Load() == wake {
			if p.pollTail(remaining) > 0 {
				p.stats.SpinHits.Add(1)
				return
			}
			if p.fatalErr != nil {
				return
			}
		}
	}
	if p.wakeSequence.Load() != wake {
		return
	}
	p.stats.ReqNotifyCalls.Add(1)
	if err := p.cfg.Backend.ReqNotifyCQ(p.cq); err != nil {
		p.fail(err)
		return
	}
	// A CQE between the first empty poll and ReqNotifyCQ has no event.
	// One arriving after arm can produce both a hit and an event. Account
	// for that event even when the recheck skips the blocking wait.
	n := p.pollTail(remaining)
	if p.fatalErr != nil {
		return
	}
	if n == 0 {
		if err := p.waiter.wait(); err != nil {
			p.fail(err)
			return
		}
	}
	if err := p.collectEvents(false); err != nil {
		p.fail(err)
	}
}

// The spin or post-arm poll can consume the last entries in this round's
// budget. Both return to the control queue after a nonempty batch.
func (p *rdmaPoller) pollTail(remaining int) int {
	n := p.poll(remaining)
	if n == remaining {
		p.stats.BudgetHitCount.Add(1)
	}
	return n
}

func (p *rdmaPoller) poll(remaining int) int {
	limit := p.cfg.PollBatchSize
	if remaining < limit {
		limit = remaining
	}
	p.stats.PollCQCalls.Add(1)
	n, err := p.cfg.Backend.PollCQBatch(p.cq, p.batch[:limit])
	if n < 0 || n > limit {
		p.fail(fmt.Errorf("invalid PollCQBatch count %d (batch %d)", n, limit))
		return 0
	}
	if n > 0 {
		p.table.polled += uint64(n)
		p.table.dispatch(p.batch[:n])
	} else if err == nil {
		p.stats.PollCQEmpty.Add(1)
	}
	if err != nil {
		p.fail(err)
		return 0
	}
	if len(p.table.oobClosed) > 0 {
		p.table.finishOOB(n == 0)
	}
	if len(p.table.sweeps) > 0 {
		p.table.sweepDrains(n == 0)
	}
	return n
}

// fail must run on the CQ owner, including when forwarded by an async event.
func (p *rdmaPoller) fail(cause error) {
	if p.fatalErr == nil {
		p.fatalErr = closedCause(cause)
		close(p.cqFailed)
		p.table.loseCQ(p.fatalErr)
	}
}

func (p *rdmaPoller) collectEvents(final bool) error {
	n, err := p.cfg.Backend.DrainCompEvents(p.cq)
	if n > 0 {
		p.unacked += n
		p.stats.CompEvents.Add(uint64(n))
	}
	if p.unacked > 0 && (final || p.unacked >= p.cfg.AckBatchThresh) {
		if ackErr := p.cfg.Backend.AckCQEvents(p.cq, p.unacked); ackErr != nil {
			return errors.Join(err, ackErr)
		}
		p.unacked = 0
	}
	return err
}
