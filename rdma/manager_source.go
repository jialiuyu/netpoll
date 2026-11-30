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
	"time"

	"golang.org/x/sys/unix"

	"github.com/cloudwego/netpoll"
)

var (
	errDeviceUnavailable  = errors.New("rdma: device unavailable")
	errManagerWaitTimeout = netpoll.Exception(netpoll.ErrDialTimeout, "RDMA manager initialization")
)

// Each source serializes opens and retirements independently of its waiters.
// A slow provider thus occupies one goroutine even if many handshakes expire.
type managerOperation struct {
	done    chan struct{}
	err     error
	closing bool
}
type managerSource struct {
	borrowed   *Manager
	cfg        *Config
	dialScoped bool // a configured dialer has no Close method; its last user retires the manager
	mu         sync.Mutex
	owned      *Manager
	pending    *managerOperation
	closed     bool // event loop shutdown
	retiring   bool // retain ownership on teardown failure for a later retry
	refs       int
}

func newManagerSource(m *Manager, cfg *Config) *managerSource {
	return &managerSource{borrowed: m, cfg: cfg}
}

func (s *managerSource) config() Config {
	if s.borrowed != nil {
		return s.borrowed.cfg
	}
	if s.cfg != nil {
		return s.cfg.withDefaults()
	}
	return DefaultConfig()
}

var defaultSource = managerSource{cfg: &Config{}}

// DefaultManager lazily opens the process-wide manager. A later call may
// reopen it after an explicit Close or retry an unsuccessful initialization.
func DefaultManager() (*Manager, error) { return defaultSource.getUntil(time.Time{}) }

func (s *managerSource) getUntil(deadline time.Time) (*Manager, error) {
	if s.borrowed != nil {
		return s.borrowed, nil
	}
	if s.cfg == nil {
		return defaultSource.getUntil(deadline)
	}
	var alarm <-chan time.Time
	if !deadline.IsZero() {
		timer := time.NewTimer(time.Until(deadline))
		defer timer.Stop()
		alarm = timer.C
	}
	for {
		if !deadline.IsZero() && !time.Now().Before(deadline) {
			return nil, errManagerWaitTimeout
		}
		s.mu.Lock()
		if s.closed {
			s.mu.Unlock()
			return nil, errManagerClosed
		}
		op := s.pending
		if op == nil {
			switch {
			case s.owned == nil:
				op = s.openLocked()
			case s.retiring:
				op = s.retireLocked()
			default:
				m := s.owned
				// Only the process default exposes an owned manager directly
				// to callers who may Close it independently of this source.
				if s != &defaultSource {
					s.mu.Unlock()
					return m, nil
				}
				m.mu.Lock()
				closed := m.closed
				m.mu.Unlock()
				if !closed {
					s.mu.Unlock()
					return m, nil
				}
				op = s.retireLocked()
			}
		}
		s.mu.Unlock()
		select {
		case <-alarm:
			return nil, errManagerWaitTimeout
		case <-op.done:
			if op.err != nil {
				return nil, op.err
			}
		}
	}
}

// Caller holds mu. Never hold a source lock across a provider call: waiters
// must be able to register, time out and drop their references independently.
func (s *managerSource) openLocked() *managerOperation {
	op := &managerOperation{done: make(chan struct{})}
	s.pending = op
	go func() {
		m, err := NewManager(*s.cfg)
		s.mu.Lock()
		defer s.mu.Unlock()
		s.owned = m
		s.pending = nil
		op.err = err
		close(op.done)
		if m != nil && (s.closed || s.dialScoped && s.refs == 0) {
			s.retireLocked()
		}
	}()
	return op
}

func (s *managerSource) retireLocked() *managerOperation {
	op := &managerOperation{done: make(chan struct{}), closing: true}
	s.pending = op
	s.retiring = true
	m := s.owned
	go func() {
		// QP retirements may be joined by Manager.Close.
		err := m.Close()
		if errors.Is(err, unix.EBUSY) || errors.Is(err, unix.EINTR) {
			err = m.Close()
		}
		s.mu.Lock()
		defer s.mu.Unlock()
		if err == nil {
			s.owned = nil
			s.retiring = false
		}
		s.pending = nil
		op.err = err
		close(op.done)
	}()
	return op
}

func (s *managerSource) close() error {
	s.mu.Lock()
	s.closed = true
	for {
		op := s.pending
		if op == nil {
			if s.owned == nil {
				s.mu.Unlock()
				return nil
			}
			op = s.retireLocked()
		}
		s.mu.Unlock()
		<-op.done
		if op.closing {
			return op.err
		}
		s.mu.Lock()
	}
}

func (s *managerSource) releaseDial() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.refs--
	if s.refs == 0 && s.owned != nil && s.pending == nil {
		s.retireLocked()
	}
}
