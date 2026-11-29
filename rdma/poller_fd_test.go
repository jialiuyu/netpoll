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

//go:build darwin || dragonfly || freebsd || linux || netbsd || openbsd

package rdma

import (
	"errors"
	"os"
	"runtime"
	"sync"
	"testing"
	"time"

	"golang.org/x/sys/unix"
)

func waitForFDTest[T any](t *testing.T, c <-chan T) T {
	t.Helper()
	select {
	case v := <-c:
		return v
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for fd event")
	}
	var zero T
	return zero
}

func TestPollWaiterStickyWakeAndCQOwnership(t *testing.T) {
	r, wr, err := os.Pipe()
	verbsOK(t, err)
	defer r.Close()
	defer wr.Close()
	fd := int(r.Fd())
	w, err := newPollWaiter(fd)
	verbsOK(t, err)
	defer w.close()
	for i := 0; i < 64; i++ {
		w.wake()
	}
	wait := func() <-chan error { ch := make(chan error, 1); go func() { ch <- w.wait() }(); return ch }
	verbsOK(t, waitForFDTest(t, wait()))
	_, err = wr.Write([]byte{9})
	verbsOK(t, err)
	verbsOK(t, waitForFDTest(t, wait()))
	var b [1]byte
	// A bounded readiness check keeps this assertion from hanging on regressions.
	pfd := []unix.PollFd{{Fd: int32(fd), Events: unix.POLLIN}}
	n, err := unix.Poll(pfd, 0)
	verbsOK(t, err)
	if n != 1 {
		t.Fatal("wait consumed the CQ notification")
	}
	_, err = r.Read(b[:])
	verbsOK(t, err)
	if b[0] != 9 {
		t.Fatal("damaged CQ byte")
	}
}

func TestPollWaiterConcurrentCloseAndWake(t *testing.T) {
	r, wr, err := os.Pipe()
	verbsOK(t, err)
	defer r.Close()
	defer wr.Close()
	w, err := newPollWaiter(int(r.Fd()))
	verbsOK(t, err)
	waitDone := make(chan error, 1)
	go func() {
		for {
			if err := w.wait(); err != nil {
				waitDone <- err
				return
			}
		}
	}()
	start := make(chan struct{})
	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			for j := 0; j < 3000; j++ {
				w.wake()
			}
		}()
	}
	close(start)
	w.close()
	wg.Wait()
	if err := waitForFDTest(t, waitDone); !errors.Is(err, os.ErrClosed) {
		t.Fatalf("wait on closed waiter: %v", err)
	}
	w.wake()
	w.close()
}

func TestOOBHalfCloseWithUnreadPayload(t *testing.T) {
	m, err := newOOBMonitor()
	verbsOK(t, err)
	defer m.close()
	s, err := unix.Socketpair(unix.AF_UNIX, unix.SOCK_STREAM, 0)
	verbsOK(t, err)
	defer unix.Close(s[0])
	defer unix.Close(s[1])
	calls := make(chan struct{}, 2)
	unwatch, err := m.watch(s[0], func() { calls <- struct{}{} })
	verbsOK(t, err)
	defer unwatch()
	_, err = unix.Write(s[1], []byte("data"))
	verbsOK(t, err)
	// A completed control registration is a barrier with the monitor loop.
	s2, err := unix.Socketpair(unix.AF_UNIX, unix.SOCK_STREAM, 0)
	verbsOK(t, err)
	defer unix.Close(s2[0])
	defer unix.Close(s2[1])
	remove, err := m.watch(s2[0], func() {})
	verbsOK(t, err)
	remove()
	select {
	case <-calls:
		t.Fatal("ordinary read readiness dispatched HUP")
	default:
	}
	verbsOK(t, unix.Shutdown(s[1], unix.SHUT_WR))
	waitForFDTest(t, calls)
	var b [4]byte
	n, err := unix.Read(s[0], b[:])
	verbsOK(t, err)
	if n != 4 || string(b[:]) != "data" {
		t.Fatalf("OOB monitor consumed data: %q", b[:n])
	}
	unwatch()
	select {
	case <-calls:
		t.Fatal("duplicate HUP dispatch")
	default:
	}
}

func TestOOBStaleUnwatchAfterFDReuse(t *testing.T) {
	m, err := newOOBMonitor()
	verbsOK(t, err)
	defer m.close()
	old, err := unix.Socketpair(unix.AF_UNIX, unix.SOCK_STREAM, 0)
	verbsOK(t, err)
	oldCall := make(chan struct{}, 1)
	stopOld, err := m.watch(old[0], func() { oldCall <- struct{}{} })
	verbsOK(t, err)
	stopOld()
	verbsOK(t, unix.Close(old[1]))
	verbsOK(t, unix.Close(old[0]))
	fd := old[0]
	next, err := unix.Socketpair(unix.AF_UNIX, unix.SOCK_STREAM, 0)
	verbsOK(t, err)
	if next[1] == fd {
		next[1], next[0] = next[0], next[1]
	}
	if next[0] != fd {
		// Duplicate into the first available slot at or above the previous fd.
		// Another goroutine may already own that number; never overwrite it.
		dst, err := unix.FcntlInt(uintptr(next[0]), unix.F_DUPFD_CLOEXEC, fd)
		verbsOK(t, err)
		verbsOK(t, unix.Close(next[0]))
		next[0] = dst
	}
	defer unix.Close(next[0])
	defer unix.Close(next[1])
	if next[0] != fd {
		t.Skip("old descriptor number unavailable")
	}
	calls := make(chan struct{}, 1)
	stopNext, err := m.watch(fd, func() { calls <- struct{}{} })
	verbsOK(t, err)
	defer stopNext()
	stopOld()
	verbsOK(t, unix.Shutdown(next[1], unix.SHUT_WR))
	waitForFDTest(t, calls)
	select {
	case <-oldCall:
		t.Fatal("delivered event to removed registration")
	default:
	}
	m.close()
	stopNext()
	m.close()
	if _, err := m.watch(fd, func() {}); !errors.Is(err, os.ErrClosed) {
		t.Fatalf("watch after close: %v", err)
	}
}

func TestOOBUnwatchWaitsForConcurrentClose(t *testing.T) {
	m, err := newOOBMonitor()
	verbsOK(t, err)
	s, err := unix.Socketpair(unix.AF_UNIX, unix.SOCK_STREAM, 0)
	verbsOK(t, err)
	defer unix.Close(s[0])
	defer unix.Close(s[1])
	entered, resume := make(chan struct{}), make(chan struct{})
	unwatch, err := m.watch(s[0], func() { close(entered); <-resume })
	verbsOK(t, err)
	verbsOK(t, unix.Shutdown(s[1], unix.SHUT_WR))
	waitForFDTest(t, entered)
	done := make(chan struct{})
	go func() { m.close(); close(done) }()
	deadline := time.Now().Add(3 * time.Second)
	for {
		m.mu.Lock()
		closed := m.closed
		m.mu.Unlock()
		if closed {
			break
		}
		if time.Now().After(deadline) {
			close(resume)
			t.Fatal("monitor did not start closing")
		}
		runtime.Gosched()
	}
	stopped := make(chan struct{})
	go func() { unwatch(); close(stopped) }()
	select {
	case <-stopped:
		close(resume)
		waitForFDTest(t, done)
		t.Fatal("released borrowed fd while HUP callback was in progress")
	case <-time.After(5 * time.Millisecond):
	}
	close(resume)
	waitForFDTest(t, stopped)
	waitForFDTest(t, done)
}

func TestPollWaiterWakeIndependentOfReader(t *testing.T) {
	r, wr, err := os.Pipe()
	verbsOK(t, err)
	defer r.Close()
	defer wr.Close()
	w, err := newPollWaiter(int(r.Fd()))
	verbsOK(t, err)
	defer w.close()
	// Suspend the consumer inside its critical section.
	w.mu.Lock()
	done := make(chan struct{})
	go func() { w.wake(); close(done) }()
	select {
	case <-done:
		w.mu.Unlock()
	case <-time.After(time.Second):
		w.mu.Unlock()
		t.Fatal("MR release waited for the reader's lock")
	}
	verbsOK(t, w.wait())
}

func TestPollWaiterWakeWhileClosing(t *testing.T) {
	r, wr, err := os.Pipe()
	verbsOK(t, err)
	defer r.Close()
	defer wr.Close()
	w, err := newPollWaiter(int(r.Fd()))
	verbsOK(t, err)
	w.mu.Lock()
	closed := make(chan struct{})
	go func() { w.close(); close(closed) }()
	deadline := time.Now().Add(3 * time.Second)
	for w.wakeState.Load()&1 == 0 {
		if time.Now().After(deadline) {
			w.mu.Unlock()
			t.Fatal("close did not stop admitting writers")
		}
		runtime.Gosched()
	}
	// The closer is waiting for our suspended reader. Late MR releases
	// must return immediately without touching the soon-to-be-reused fd.
	woke := make(chan struct{})
	go func() { w.wake(); close(woke) }()
	select {
	case <-woke:
		w.mu.Unlock()
	case <-time.After(time.Second):
		w.mu.Unlock()
		t.Fatal("wake waited for close")
	}
	waitForFDTest(t, closed)
}
