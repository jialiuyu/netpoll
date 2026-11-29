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
	"os"
	"sync"
	"sync/atomic"

	"golang.org/x/sys/unix"
)

type fdReady struct {
	fd  int
	hup bool
}

const maxFDEvents = 64

// fdQueue owns the kernel wait set and its control pipe. Borrowed registered
// descriptors are only polled. A single consumer reads readiness events.
type fdQueue struct {
	fd              int
	read, write     *os.File
	readFD, writeFD int
	mu              sync.Mutex // single consumer; close waits for its syscall to return
	closeOnce       sync.Once
	wakeState       atomic.Uint64 // bit 0 closes admission; upper bits count active writers
	signaled        atomic.Bool
	writersDone     chan struct{}
}

func openFDQueue() (*fdQueue, error) {
	fd, err := openKernelQueue()
	if err != nil {
		return nil, err
	}
	read, write, err := os.Pipe()
	if err != nil {
		unix.Close(fd)
		return nil, err
	}
	q := &fdQueue{fd: fd, read: read, write: write, readFD: int(read.Fd()), writeFD: int(write.Fd()), writersDone: make(chan struct{})}
	// Set nonblocking after File.Fd(), which may restore blocking mode.
	if err = unix.SetNonblock(q.readFD, true); err == nil {
		err = unix.SetNonblock(q.writeFD, true)
	}
	if err == nil {
		err = addKernelFD(fd, q.readFD, false)
	}
	if err != nil {
		unix.Close(fd)
		read.Close()
		write.Close()
		return nil, err
	}
	return q, nil
}

// The private nonblocking pipe stays open until both the consumer and
// writers admitted before close have retired. A full pipe is already readable.
func (q *fdQueue) ring() {
	for {
		_, err := unix.Write(q.writeFD, []byte{1})
		if err != unix.EINTR {
			return
		}
	}
}

// wake runs on MR release paths. It never takes a lock or waits for a reader
// or closer. Writes coalesce into one outstanding byte across all producers.
func (q *fdQueue) wake() {
	if q.signaled.Load() {
		return
	}
	for {
		state := q.wakeState.Load()
		if state&1 != 0 {
			return
		}
		if q.wakeState.CompareAndSwap(state, state+2) {
			break
		}
	}
	if q.signaled.CompareAndSwap(false, true) {
		q.ring()
	}
	if q.wakeState.Add(^uint64(1)) == 1 {
		close(q.writersDone)
	}
}

func (q *fdQueue) next(out *[maxFDEvents]fdReady) (int, error) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.wakeState.Load()&1 != 0 {
		return 0, os.ErrClosed
	}
	var n int
	var err error
	for {
		n, err = waitKernelFDs(q.fd, out)
		if err != unix.EINTR {
			break
		}
	}
	if q.wakeState.Load()&1 != 0 {
		return 0, os.ErrClosed
	}
	if err != nil {
		return 0, err
	}
	for _, ev := range out[:n] {
		if ev.fd == q.readFD {
			var token [1]byte
			for {
				_, err = unix.Read(q.readFD, token[:])
				if err != unix.EINTR {
					break
				}
			}
			if err != nil {
				return 0, err
			}
			q.signaled.Store(false)
			break
		}
	}
	return n, nil
}

func (q *fdQueue) close() {
	q.closeOnce.Do(func() {
		state := q.wakeState.Add(1)
		// A writer may be paused between claiming signaled and writing.
		// Supply our own byte to interrupt the consumer in that case too.
		q.ring()
		if state != 1 {
			<-q.writersDone
		}
		q.mu.Lock()
		defer q.mu.Unlock()
		unix.Close(q.fd)
		q.read.Close()
		q.write.Close()
	})
}

type pollWaiter struct {
	*fdQueue
	cqFD int
}

func newPollWaiter(cqFD int) (*pollWaiter, error) {
	if cqFD < 0 {
		return nil, unix.EBADF
	}
	q, err := openFDQueue()
	if err != nil {
		return nil, err
	}
	if err = addKernelFD(q.fd, cqFD, false); err != nil {
		q.close()
		return nil, err
	}
	return &pollWaiter{fdQueue: q, cqFD: cqFD}, nil
}

func (w *pollWaiter) wait() error {
	var events [maxFDEvents]fdReady
	n, err := w.next(&events)
	if err != nil {
		return err
	}
	for _, ev := range events[:n] {
		if ev.fd == w.cqFD && ev.hup {
			return unix.EIO
		}
	}
	return nil
}
