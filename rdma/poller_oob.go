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

	"golang.org/x/sys/unix"
)

type oobWatch struct {
	onHup func()
}

type oobCommand struct {
	apply  func(map[int]*oobWatch) error
	result chan error
}

// One goroutine owns all kernel registrations. It dispatches the entire
// returned batch before applying registration changes, so a stale batch can
// never look up a new owner of the same descriptor number.
type oobMonitor struct {
	q        *fdQueue
	done     chan struct{}
	mu       sync.Mutex
	closed   bool
	commands []oobCommand
}

func newOOBMonitor() (*oobMonitor, error) {
	q, err := openFDQueue()
	if err != nil {
		return nil, err
	}
	m := &oobMonitor{q: q, done: make(chan struct{})}
	go m.run()
	return m, nil
}

func (m *oobMonitor) run() {
	defer func() {
		m.mu.Lock()
		m.closed = true
		m.commands = nil
		m.mu.Unlock()
		m.q.close()
		close(m.done)
	}()
	active := make(map[int]*oobWatch)
	var events [maxFDEvents]fdReady
	for {
		n, err := m.q.next(&events)
		if err != nil {
			return
		}
		for _, ev := range events[:n] {
			if !ev.hup {
				continue
			}
			if w := active[ev.fd]; w != nil {
				_ = removeKernelFD(m.q.fd, ev.fd)
				delete(active, ev.fd)
				w.onHup()
			}
		}
		m.mu.Lock()
		cmds := m.commands
		m.commands = nil
		stop := m.closed
		m.mu.Unlock()
		if stop {
			return
		}
		for _, cmd := range cmds {
			cmd.result <- cmd.apply(active)
		}
	}
}

func (m *oobMonitor) submit(f func(map[int]*oobWatch) error) error {
	cmd := oobCommand{apply: f, result: make(chan error, 1)}
	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		<-m.done // a racing unwatch still owns its fd until dispatch is quiescent
		return os.ErrClosed
	}
	m.commands = append(m.commands, cmd)
	m.q.wake()
	m.mu.Unlock()
	select {
	case err := <-cmd.result:
		return err
	case <-m.done:
		return os.ErrClosed
	}
}

// watch borrows fd until unwatch returns. onHup runs once on the monitor
// goroutine and must only hand off work, without waiting on the monitor.
func (m *oobMonitor) watch(fd int, onHup func()) (func(), error) {
	if fd < 0 || onHup == nil {
		return nil, unix.EINVAL
	}
	w := &oobWatch{onHup: onHup}
	err := m.submit(func(active map[int]*oobWatch) error {
		if _, exists := active[fd]; exists {
			return unix.EEXIST
		}
		if err := addKernelFD(m.q.fd, fd, true); err != nil {
			return err
		}
		active[fd] = w
		return nil
	})
	if err != nil {
		return nil, err
	}
	return func() {
		_ = m.submit(func(active map[int]*oobWatch) error {
			if active[fd] != w {
				return nil
			}
			delete(active, fd)
			return removeKernelFD(m.q.fd, fd)
		})
	}, nil
}

func (m *oobMonitor) close() {
	m.mu.Lock()
	if !m.closed {
		m.closed = true
		m.q.wake()
	}
	m.mu.Unlock()
	<-m.done
}
