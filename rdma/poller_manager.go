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
	"fmt"
	"sync"
	"sync/atomic"

	"github.com/cloudwego/netpoll"
)

func closedCause(cause error) error {
	if errors.Is(cause, netpoll.ErrConnClosed) {
		return cause
	}
	return errors.Join(netpoll.Exception(netpoll.ErrConnClosed, "RDMA transport"), cause)
}

var errManagerClosed = netpoll.Exception(netpoll.ErrConnClosed, "RDMA manager closed")

// Manager owns the device, protection domain, registered memory and one CQ
// per poller. Its control plane listens for device events and OOB disconnects.
type Manager struct {
	autoThreshold bool
	cfg           Config
	backend       VerbsBackend
	dev           *Device
	pd            *PD
	pool          *mrPool
	stats         stats
	pollers       []*managedPoller // immutable after startup; also used by the pool wake callback
	oob           *oobMonitor
	cancel        context.CancelFunc
	asyncDone     chan struct{}
	oobFaults     sync.WaitGroup

	mu           sync.Mutex // admission and the live QP registry; never taken by the CQ owner
	closed       bool
	admissionErr error
	next         int
	conns        map[*QP]*managedQP
	poolPulse    atomic.Pointer[poolPulse]
	closeMu      sync.Mutex // serializes shutdown and retries of backend teardown
}

type managedPoller struct {
	*rdmaPoller
	window      sendWindow
	flushTokens chan struct{}
	cqDestroyed bool // Close only
}

// managedQP binds a QP to its CQ for its entire lifetime. The connection
// implements the hooks for CQE ownership, quiescing posters and drain tracking.
type managedQP struct {
	manager *Manager
	poller  *managedPoller
	qp      *QP
	key     slotKey

	mu                           sync.Mutex // serializes OOB detach and teardown, never held by the poller
	unwatch                      func()
	quiesced, inError, destroyed bool
	reset                        bool   // setupMu publishes the INIT result before quiesce returns
	releaseManager               func() // dialer-owned manager reference, released after QP retirement
	beforeClose, afterDestroy    func()
}

// NewManager opens the selected device and starts its completion and control loops.
func NewManager(cfg Config) (*Manager, error) {
	b := cfg.Backend
	var err error
	if b == nil {
		b, err = DefaultVerbsBackend()
		if err != nil {
			return nil, err
		}
	}
	m := &Manager{autoThreshold: cfg.LargeWriteThreshold == 0, backend: b, conns: make(map[*QP]*managedQP)}
	m.dev, err = b.OpenDevice(cfg.DeviceName)
	if err != nil {
		return nil, errors.Join(errDeviceUnavailable, err)
	}
	cfg.Backend = b
	if err = m.open(cfg); err != nil {
		return nil, errors.Join(err, m.Close())
	}
	return m, nil
}

func (m *Manager) open(cfg Config) error {
	var err error
	m.cfg, err = cfg.Resolve(m.dev)
	if err != nil {
		return err
	}
	port, err := m.backend.QueryPort(m.dev, m.cfg.PortNum)
	if err != nil {
		return err
	}
	if !port.Active {
		return fmt.Errorf("%w: port %d is inactive", errDeviceUnavailable, m.cfg.PortNum)
	}
	// Transitioning one QP to ERR can produce a CQE for every posted WR,
	// including unsignaled sends. That burst cannot be subdivided by software.
	worstFlush := uint64(m.cfg.SQDepth) + uint64(m.cfg.RQDepth)
	if worstFlush > uint64(m.cfg.CQDepth) {
		return fmt.Errorf("rdma: CQ depth %d cannot hold one QP's %d SQ and %d RQ flush completions", m.cfg.CQDepth, m.cfg.SQDepth, m.cfg.RQDepth)
	}
	m.pd, err = m.backend.AllocPD(m.dev)
	if err != nil {
		return err
	}
	// Reserve half the CQ for normal completions while both SQ and RQ flush.
	// Divide successively so doubling worstFlush cannot overflow.
	limit := int(uint64(m.cfg.CQDepth) / worstFlush / 2)
	if limit < 1 {
		limit = 1
	}
	for i := 0; i < m.cfg.PollerNum; i++ {
		cq, err := m.backend.CreateCQ(m.dev, m.cfg.CQDepth, i%m.dev.NumCompVectors)
		if err != nil {
			return err
		}
		p, err := newRDMAPoller(m.cfg, cq, &m.stats)
		if err != nil {
			return errors.Join(err, m.backend.DestroyCQ(cq))
		}
		p.table.maxCQE = m.dev.MaxCQE
		m.pollers = append(m.pollers, &managedPoller{rdmaPoller: p, flushTokens: make(chan struct{}, limit)})
		p.start()
	}
	m.pool, err = newMRPool(m.cfg, m.pd, &m.stats, func() {
		if pulse := m.poolPulse.Swap(nil); pulse != nil {
			close(pulse.ready)
		}
		for _, p := range m.pollers {
			p.wake()
		}
	})
	if err != nil {
		return err
	}
	m.oob, err = newOOBMonitor()
	if err != nil {
		return err
	}
	ctx, cancel := context.WithCancel(context.Background())
	m.cancel, m.asyncDone = cancel, make(chan struct{})
	go m.listenAsync(ctx)
	return nil
}

// Stats returns independently sampled counters and resource gauges.
func (m *Manager) Stats() StatsSnapshot { return m.stats.snapshot() }

// newQP reserves a slot before any work can be posted. Creation and teardown
// are control-plane operations. Only the CQ owner installs or retires slots.
func (m *Manager) newQP(h pollerHandler) (*managedQP, error) { return m.bindQP(h, nil) }

func (m *Manager) bindQP(h pollerHandler, bind func(*managedQP)) (*managedQP, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed {
		return nil, errManagerClosed
	}
	if m.admissionErr != nil {
		return nil, m.admissionErr
	}
	var last error
	for range m.pollers {
		owner := m.pollers[m.next]
		m.next = (m.next + 1) % len(m.pollers)
		p := owner.rdmaPoller
		if err := p.call(func() error { return p.fatalErr }); err != nil {
			last = err
			continue
		}
		q, err := m.createQP(p.cq)
		if err != nil {
			return nil, err
		}
		c := &managedQP{manager: m, poller: owner, qp: q}
		if bind != nil {
			bind(c)
		}
		handler := h
		// Retirement is manager-owned. A notification running on the configured
		// Runner can itself close this QP or Manager.
		handler.retire = func() { _ = c.close() }
		err = p.call(func() error {
			if p.fatalErr != nil {
				return p.fatalErr
			}
			var e error
			c.key, e = p.table.register(q, handler)
			return e
		})
		if err != nil {
			if destroyErr := m.backend.DestroyQP(q); destroyErr != nil {
				// No WR can have been posted. Retain the unregistered handle
				// so Close can retry its destruction before releasing the CQ.
				m.conns[q] = c
				return nil, errors.Join(err, destroyErr)
			}
			return nil, err
		}
		m.conns[q] = c
		return c, nil
	}
	return nil, last
}

// Hardware negotiates inline capacity at QP creation. Pass the configured
// limit to providers supporting that step before preparing the wire hello.
func (m *Manager) createQP(cq *CQ) (*QP, error) {
	if b, ok := m.backend.(interface {
		createQPWithInline(*PD, *CQ, int, int, int) (*QP, error)
	}); ok {
		return b.createQPWithInline(m.pd, cq, m.cfg.SQDepth, m.cfg.RQDepth, m.cfg.MaxInlineData)
	}
	return m.backend.CreateQP(m.pd, cq, m.cfg.SQDepth, m.cfg.RQDepth)
}

// watchOOB borrows the socket until connection teardown. The shared monitor
// only observes hangup and errors. The fd owner closes it after detaching.
func (c *managedQP) watchOOB(fd int) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.watchOOBLocked(fd)
}

func (c *managedQP) watchOOBLocked(fd int) error {
	if c.quiesced || c.destroyed {
		return errManagerClosed
	}
	if c.unwatch != nil {
		return errors.New("rdma: OOB socket already registered")
	}
	m := c.manager
	unwatch, err := m.oob.watch(fd, func() {
		// The shared OS monitor must never wait for a CQ control request.
		m.oobFaults.Add(1)
		go func() {
			defer m.oobFaults.Done()
			_ = c.poller.call(func() error { c.poller.table.observeOOB(c.key); return nil })
		}()
	})
	if err == nil {
		c.unwatch = unwatch
	}
	return err
}

func (m *Manager) listenAsync(ctx context.Context) {
	defer close(m.asyncDone)
	for ctx.Err() == nil {
		ev, err := m.backend.NextAsyncEvent(ctx, m.dev)
		if ctx.Err() != nil {
			return
		}
		if err != nil {
			m.stats.AsyncErrors.Add(1)
			m.faultDevice(closedCause(err), true)
			return
		}
		m.stats.AsyncErrors.Add(1)
		switch ev.Kind {
		case EventQPFatal:
			m.mu.Lock()
			c := m.conns[ev.QP]
			m.mu.Unlock()
			if c != nil {
				_ = c.poller.call(func() error { c.poller.table.faultQP(ev.QP, closedCause(errors.New("QP fatal"))); return nil })
			}
		case EventCQErr:
			for _, p := range m.pollers {
				if p.cq == ev.CQ {
					_ = p.call(func() error { p.fail(errors.New("CQ error")); return nil })
					break
				}
			}
		case EventPortErr:
			if ev.Port == m.cfg.PortNum {
				m.faultDevice(closedCause(fmt.Errorf("RDMA port %d failed", ev.Port)), false)
			}
		case EventDeviceFatal:
			m.faultDevice(closedCause(errors.New("RDMA device fatal")), true)
		}
	}
}

func (m *Manager) faultDevice(err error, loseCQ bool) {
	m.mu.Lock()
	m.admissionErr = errors.Join(errDeviceUnavailable, err)
	m.mu.Unlock()
	for _, p := range m.pollers {
		_ = p.call(func() error {
			if loseCQ {
				p.fail(err)
			} else {
				p.table.failAll(err)
			}
			return nil
		})
	}
}

// close runs outside the CQ loop. A healthy CQ must deliver the outstanding
// completions. If the CQ is lost, DestroyQP fences DMA before onDestroyed
// releases any references whose CQEs could not be delivered.
func (c *managedQP) close() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.destroyed {
		return nil
	}
	var err error
	if c.key.gen == 0 {
		err = c.manager.backend.DestroyQP(c.qp)
	} else {
		if c.beforeClose != nil {
			c.beforeClose()
		}
		err = c.flushAndDestroy()
	}
	if err != nil {
		return err
	}
	c.destroyed = true
	if c.key.gen != 0 && c.afterDestroy != nil {
		c.afterDestroy()
	}
	c.manager.mu.Lock()
	delete(c.manager.conns, c.qp)
	c.manager.mu.Unlock()
	if c.releaseManager != nil {
		c.releaseManager()
		c.releaseManager = nil
	}
	return nil
}

func (c *managedQP) flushAndDestroy() error {
	p, m := c.poller, c.manager
	c.poller.flushTokens <- struct{}{}
	defer func() { <-c.poller.flushTokens }()
	if !c.quiesced {
		if err := p.call(func() error {
			if slot := p.table.slot(c.key); slot != nil {
				faulted := slot.faulted
				p.table.quiesce(c.key)
				if slot.handler.beginShutdown != nil {
					slot.handler.beginShutdown(faulted)
				}
			}
			return nil
		}); err != nil {
			return err
		}
		c.quiesced = true
		if c.unwatch != nil {
			c.unwatch()
			c.unwatch = nil
		}
	}
	var transitionErr error
	if !c.inError && !c.reset {
		transitionErr = m.backend.ModifyQPToError(c.qp)
		c.inError = transitionErr == nil
	}
	var ready <-chan struct{}
	if err := p.call(func() error {
		// An unusable device can reject the ERR transition itself. There
		// will be no flush delivery; successful destruction still fences DMA.
		if transitionErr != nil && p.fatalErr == nil {
			return transitionErr
		}
		ready = p.table.drainReady(c.key)
		return nil
	}); err != nil {
		return err
	}
	<-ready
	if err := m.backend.DestroyQP(c.qp); err != nil {
		return errors.Join(transitionErr, err)
	}
	return p.call(func() error { p.table.remove(c.key); return nil })
}

// Close stops admission, flushes each poller's QPs in bounded groups and joins
// the event loops. It may be retried if a resource is still in use.
func (m *Manager) Close() error {
	m.closeMu.Lock()
	defer m.closeMu.Unlock()
	m.mu.Lock()
	m.closed = true
	groups := make(map[*managedPoller][]*managedQP)
	for _, c := range m.conns {
		groups[c.poller] = append(groups[c.poller], c)
	}
	m.mu.Unlock()
	var failed error
	for p, conns := range groups {
		for len(conns) > 0 {
			n := cap(p.flushTokens)
			if n > len(conns) {
				n = len(conns)
			}
			var wg sync.WaitGroup
			errs := make([]error, n)
			for i, c := range conns[:n] {
				wg.Add(1)
				go func(i int, c *managedQP) { defer wg.Done(); errs[i] = c.close() }(i, c)
			}
			wg.Wait()
			failed = errors.Join(failed, errors.Join(errs...))
			conns = conns[n:]
		}
	}
	if failed != nil {
		return failed
	}
	if m.cancel != nil {
		m.cancel()
		<-m.asyncDone
		m.cancel = nil
	}
	if m.oob != nil {
		m.oob.close()
		m.oobFaults.Wait()
		m.oob = nil
	}
	for _, p := range m.pollers {
		p.table.waitRetirements()
		if p.cqDestroyed {
			continue
		}
		if err := p.stopAndWait(); err != nil {
			failed = errors.Join(failed, err)
			continue
		}
		if err := m.backend.DestroyCQ(p.cq); err != nil {
			failed = errors.Join(failed, err)
		} else {
			p.cqDestroyed = true
		}
	}
	if failed != nil {
		return failed
	}
	if m.pool != nil {
		if err := m.pool.Close(); err != nil {
			return err
		}
	}
	if m.pd != nil {
		if err := m.backend.DeallocPD(m.pd); err != nil {
			return err
		}
		m.pd = nil
	}
	if m.dev != nil {
		if err := m.backend.CloseDevice(m.dev); err != nil {
			return err
		}
		m.dev = nil
	}
	return nil
}
