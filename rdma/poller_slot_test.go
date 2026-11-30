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
	"testing"
	"time"
)

func newSlotTable() *pollerTable {
	t := new(pollerTable)
	t.init(new(stats), func(_ context.Context, f func()) { f() })
	return t
}

func registerSlot(t *testing.T, table *pollerTable, n uint32, h pollerHandler) (*QP, slotKey) {
	t.Helper()
	q := &QP{Number: n}
	k, err := table.register(q, h)
	if err != nil {
		t.Fatal(err)
	}
	return q, k
}

func slotWC(t *testing.T, q *QP, k slotKey, send bool, op WCOpcode, status WCStatus) WC {
	t.Helper()
	id, err := encodeWRID(send, k.gen, k.idx, 17)
	if err != nil {
		t.Fatal(err)
	}
	return WC{WRID: id, QPN: q.Number, Opcode: op, Status: status}
}

func TestSlotBatchRoutesOnlyApplicationWakeups(t *testing.T) {
	table := newSlotTable()
	var seen, awoke, bwoke int
	a, ka := registerSlot(t, table, 1, pollerHandler{onCompletion: func(WC) bool { seen++; return true }, notifyReadable: func() { awoke++ }})
	b, kb := registerSlot(t, table, 2, pollerHandler{onCompletion: func(WC) bool { seen++; return true }, notifyReadable: func() { bwoke++ }})
	recv := slotWC(t, a, ka, false, WCRecv, WCSuccess)
	send := slotWC(t, a, ka, true, WCSend, WCSuccess)
	withImm := func(q *QP, k slotKey, op WCOpcode, typ MsgType) WC {
		w := slotWC(t, q, k, false, op, WCSuccess)
		w.WithImm = true
		w.ImmData = uint32(typ) << 29
		return w
	}
	batch := make([]WC, 64)
	for i := range batch {
		batch[i] = recv
	}
	batch[0] = send
	batch[1] = withImm(a, ka, WCRecv, CTRL_CREDIT)
	batch[2] = withImm(a, ka, WCRecv, CTRL_LEASE_REQ)
	batch[3] = withImm(a, ka, WCRecv, CTRL_LEASE_GRANT)
	batch[4] = withImm(b, kb, WCRecvRDMAWithImm, DATA_WRITE_RING)
	batch[5] = withImm(b, kb, WCRecv, CTRL_FIN)
	table.dispatch(batch)
	if seen != 64 || awoke != 1 || bwoke != 1 {
		t.Fatalf("callbacks: seen=%d wakes=%d,%d", seen, awoke, bwoke)
	}
	s := table.s.snapshot()
	if s.BatchWakeups != 2 || s.MergedWakeups != 58 || s.CQEsRecv != 62 || s.CQEsWriteImm != 1 || s.CQEsSend != 1 {
		t.Fatalf("unexpected dispatch counters: %+v", s)
	}
	if n := testing.AllocsPerRun(100, func() { table.dispatch(batch) }); n != 0 {
		t.Fatalf("allocations per batch: %v", n)
	}
}

func TestSlotGenerationAndForeignQPN(t *testing.T) {
	table := newSlotTable()
	seen := 0
	q, k := registerSlot(t, table, 1, pollerHandler{onCompletion: func(WC) bool { t.Fatal("retired handler invoked"); return false }})
	w := slotWC(t, q, k, false, WCRecv, WCSuccess)
	table.remove(k)
	next, kn := registerSlot(t, table, 2, pollerHandler{onCompletion: func(WC) bool { seen++; return false }})
	if k.idx != kn.idx || k.gen == kn.gen || k.gen == 0 {
		t.Fatal("unexpected reuse", k, kn)
	}
	table.dispatch([]WC{w})
	w.QPN = next.Number // A stale CQE can even have a recycled hardware QPN.
	table.dispatch([]WC{w})
	w = slotWC(t, q, kn, false, WCRecv, WCSuccess)
	table.dispatch([]WC{w})
	table.remove(k)
	if seen != 0 || table.handler(kn) == nil {
		t.Fatalf("stale route or retirement: %d", seen)
	}
	w.QPN = next.Number
	table.dispatch([]WC{w})
	if seen != 1 {
		t.Fatal(seen)
	}
	for i := 0; i < int(maxWRGeneration); i++ {
		prev := kn
		table.remove(kn)
		_, kn = registerSlot(t, table, 2, pollerHandler{})
		if kn.idx != prev.idx || kn.gen != prev.gen%maxWRGeneration+1 {
			t.Fatal("15-bit generation rollover", prev, kn)
		}
	}
	table.remove(kn)
	if table.s.ActiveConns.Load() != 0 {
		t.Fatal("active connections after removal")
	}
}

func TestSlotFaultDrainAndAsyncHup(t *testing.T) {
	table := newSlotTable()
	entered, release := make(chan struct{}, 1), make(chan struct{})
	returned := make(chan struct{})
	defer func() {
		select {
		case <-release:
		default:
			close(release)
		}
	}()
	inflight := 3
	wantErr := errors.New("fault")
	q, k := registerSlot(t, table, 1, pollerHandler{
		onCompletion: func(WC) bool { inflight--; return false },
		drained:      func() bool { return inflight == 0 },
		onHup:        func(err error) { entered <- struct{}{}; <-release; close(returned) },
	})
	done := table.drainReady(k)
	for _, status := range []WCStatus{RetryExcErr, WRFlushErr} {
		table.dispatch([]WC{slotWC(t, q, k, true, WCSend, status)})
	}
	table.faultQP(q, wantErr)
	table.failAll(wantErr)
	select {
	case <-done:
		t.Fatal("premature drain on port/QP fault")
	default:
	}
	select {
	case <-entered:
	case <-time.After(time.Second):
		t.Fatal("onHup did not run asynchronously")
	}
	table.dispatch([]WC{slotWC(t, q, k, false, WCRecv, WRFlushErr)})
	select {
	case <-done:
	default:
		t.Fatal("flush failed to complete drain")
	}
	close(release)
	select {
	case <-returned:
	case <-time.After(time.Second):
		t.Fatal("HUP callback did not return")
	}
	select {
	case <-entered:
		t.Fatal("duplicate hup")
	default:
	}
	s := table.s.snapshot()
	if s.CQEsError != 1 || s.CQEsFlushErr != 2 || inflight != 0 {
		t.Fatal(s, inflight)
	}
}

func TestSlotLostCQCompletesDrain(t *testing.T) {
	table := newSlotTable()
	_, k := registerSlot(t, table, 1, pollerHandler{drained: func() bool { return false }})
	done := table.drainReady(k)
	table.loseCQ(errors.New("lost CQ"))
	select {
	case <-done:
	default:
		t.Fatal("CQ loss left pending drain")
	}
	select {
	case <-table.drainReady(k):
	default:
		t.Fatal("CQ loss left new drain")
	}
	table.remove(k)
	select {
	case <-table.drainReady(k):
	default:
		t.Fatal("stale slot blocked drain")
	}
}

func TestSlotPendingPhasesRetryAndCancel(t *testing.T) {
	table := newSlotTable()
	var canceled, retired int
	_, k := registerSlot(t, table, 1, pollerHandler{onDestroyed: func() {
		if canceled != 2 {
			t.Errorf("destroyed before rollback: %d", canceled)
		}
		retired++
	}})
	ready := false
	attempts := 0
	try := func() bool { attempts++; return ready }
	cancel := func() { canceled++ }
	if !table.queueLease(k, 9, try, cancel) || table.queueLease(k, 9, try, cancel) || !table.deferGrant(k, 9, try, cancel) {
		t.Fatal("phase dedup")
	}
	late := 0
	table.queueLease(k, 10, func() bool { late++; return true }, nil)
	table.retryPending()
	if attempts != 2 || late != 1 {
		t.Fatalf("head blocked tail: attempts %d, late %d", attempts, late)
	}
	ready = true
	table.retryPending()
	table.retryPending()
	if attempts != 4 || late != 1 || canceled != 0 {
		t.Fatalf("retry completion attempts %d late %d canceled %d", attempts, late, canceled)
	}
	table.queueLease(k, 9, try, cancel)
	table.deferGrant(k, 9, try, cancel)
	table.remove(k)
	table.retryPending()
	if attempts != 4 || canceled != 2 || retired != 1 {
		t.Fatalf("rollback: attempts %d canceled %d retired %d", attempts, canceled, retired)
	}
	if table.queueLease(k, 99, try, cancel) {
		t.Fatal("stale queue accepted")
	}
}

func TestSlotRollbackCanEnqueueAnotherConnection(t *testing.T) {
	table := newSlotTable()
	_, first := registerSlot(t, table, 1, pollerHandler{})
	_, second := registerSlot(t, table, 2, pollerHandler{})
	var attempts int
	try := func() bool { attempts++; return true }
	table.queueLease(first, 1, try, func() {
		if !table.queueLease(second, 1, try, nil) {
			t.Fatal("new connection cannot enqueue")
		}
	})
	table.remove(first)
	table.retryPending()
	if attempts != 1 {
		t.Fatalf("work created by rollback ran %d times", attempts)
	}
}

func TestSlotQuiesceStopsGrantsAndStillRoutesFlush(t *testing.T) {
	table := newSlotTable()
	outstanding, rollbacks := 1, 0
	q, k := registerSlot(t, table, 1, pollerHandler{
		onCompletion: func(WC) bool { outstanding--; return false },
		drained:      func() bool { return outstanding == 0 },
		onHup:        func(error) { t.Error("graceful close triggered HUP") },
	})
	try := func() bool { t.Fatal("retried a quiesced grant"); return false }
	cancel := func() { rollbacks++ }
	table.deferGrant(k, 1, try, cancel)
	table.quiesce(k)
	if rollbacks != 1 || table.queueLease(k, 2, try, cancel) || table.deferGrant(k, 2, try, cancel) {
		t.Fatal("quiesce failed to cancel/stop pending work")
	}
	table.retryPending()
	wait := table.drainReady(k)
	select {
	case <-wait:
		t.Fatal("quiesce bypassed flush")
	default:
	}
	table.dispatch([]WC{slotWC(t, q, k, false, WCRecv, WRFlushErr)})
	select {
	case <-wait:
	default:
		t.Fatal("quiesce discarded flush")
	}
	table.loseCQ(errors.New("late CQ error"))
	table.remove(k)
	table.waitRetirements()
}

func TestSlotUnexpectedFlushRetiresAndReportsFault(t *testing.T) {
	table := newSlotTable()
	seen := 0
	hup := make(chan struct{})
	q, k := registerSlot(t, table, 1, pollerHandler{
		onCompletion: func(WC) bool { seen++; return false },
		onHup:        func(error) { close(hup) },
	})
	w := slotWC(t, q, k, false, WCRecv, WRFlushErr)
	table.dispatch([]WC{w, w})
	select {
	case <-hup:
	case <-time.After(time.Second):
		t.Fatal("unexpected flush did not report HUP")
	}
	if seen != 2 {
		t.Fatalf("unexpected flush: retired %d", seen)
	}
}

func TestSlotLastWireIndexAndCapacity(t *testing.T) {
	table := newSlotTable()
	table.next = 1<<16 - 1
	var seen int
	q, k := registerSlot(t, table, 42, pollerHandler{onCompletion: func(WC) bool { seen++; return false }})
	if k.idx != 0xffff {
		t.Fatal("last wire index", k)
	}
	if _, err := table.register(&QP{Number: 43}, pollerHandler{}); err == nil {
		t.Fatal("connIdx overflow accepted")
	}
	w := slotWC(t, q, k, true, WCSend, WCSuccess)
	table.dispatch([]WC{w})
	if seen != 1 {
		t.Fatal("last slot not routable")
	}
	table.remove(k)
	_, next := registerSlot(t, table, 43, pollerHandler{})
	if next.idx != k.idx || next.gen == k.gen {
		t.Fatal("full table could not reuse retired index")
	}
}

func TestSlotHupMayWaitForManagerResources(t *testing.T) {
	table := newSlotTable()
	entered, returned := make(chan struct{}), make(chan struct{})
	retired := make(chan struct{})
	_, k := registerSlot(t, table, 8, pollerHandler{
		retire: func() { <-entered; close(retired) },
		onHup: func(error) {
			close(entered)
			table.waitRetirements()
			close(returned)
		},
	})
	table.fault(k, errors.New("fault"))
	select {
	case <-entered:
	case <-time.After(time.Second):
		t.Fatal("no HUP")
	}
	select {
	case <-returned:
	case <-time.After(time.Second):
		t.Fatal("HUP waited for itself during shutdown")
	}
	select {
	case <-retired:
	default:
		t.Fatal("HUP returned before resource retirement")
	}
}

func TestSlotRetirementIndependentOfBlockedRunner(t *testing.T) {
	table := newSlotTable()
	entered, resume, runnerDone := make(chan struct{}), make(chan struct{}), make(chan struct{})
	table.runner = func(context.Context, func()) {
		close(entered)
		<-resume // Reject the callback after blocking submission.
		close(runnerDone)
	}
	defer func() {
		close(resume)
		select {
		case <-runnerDone:
		case <-time.After(time.Second):
			t.Error("runner did not return")
		}
	}()
	retired := make(chan struct{})
	_, k := registerSlot(t, table, 9, pollerHandler{
		retire: func() { close(retired) },
		onHup:  func(error) { t.Error("test runner dropped its task") },
	})
	table.fault(k, errors.New("fault"))
	table.failAll(errors.New("repeat"))
	done := make(chan struct{})
	go func() { table.waitRetirements(); close(done) }()
	select {
	case <-entered:
	case <-time.After(time.Second):
		t.Fatal("runner never entered")
	}
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("resource wait is blocked by the application runner")
	}
	select {
	case <-retired:
	default:
		t.Fatal("wait returned before retirement")
	}
}

func TestSlotUnfencedTailWaitsForCurrentCQ(t *testing.T) {
	for _, boundary := range []string{"empty", "capacity", "lost"} {
		t.Run(boundary, func(t *testing.T) {
			table := newSlotTable()
			table.maxCQE = 8
			_, k := registerSlot(t, table, 31, pollerHandler{drained: func() bool { return true }, hasUnfencedTail: func() bool { return true }})
			done := table.drainReady(k)
			table.polled = 7
			table.sweepDrains(false)
			select {
			case <-done:
				t.Fatal("destroy released before CQ boundary")
			default:
			}
			switch boundary {
			case "empty":
				table.sweepDrains(true)
			case "capacity":
				table.polled++
				table.sweepDrains(false)
			case "lost":
				table.loseCQ(errors.New("lost CQ"))
			}
			select {
			case <-done:
			default:
				t.Fatal("teardown stuck")
			}
		})
	}
}
