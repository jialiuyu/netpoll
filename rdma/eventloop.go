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
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/cloudwego/netpoll"
)

// RDMAEventLoop serves a negotiated RDMA listener.
type RDMAEventLoop struct {
	opts     loopOptions
	src      *managerSource
	mu       sync.Mutex
	ln       *RDMAListener
	sessions map[*serverSession]struct{}
	stopping bool
	done     chan struct{}
	err      error
}

type serverSession struct {
	c         netpoll.Connection
	activated atomic.Bool
}

func NewEventLoop(onRequest netpoll.OnRequest, ops ...Option) (netpoll.EventLoop, error) {
	o := loopOptions{request: onRequest}
	for _, apply := range ops {
		if apply != nil {
			apply(&o)
		}
	}
	if o.readTimeout < 0 || o.writeTimeout < 0 || o.idleTimeout < 0 {
		return nil, errors.New("rdma: negative connection timeout")
	}
	return &RDMAEventLoop{opts: o, src: newManagerSource(o.manager, o.cfg), sessions: make(map[*serverSession]struct{}), done: make(chan struct{})}, nil
}

func (e *RDMAEventLoop) Serve(ln net.Listener) error {
	l, ok := ln.(*RDMAListener)
	if !ok || l == nil {
		return netpoll.Exception(netpoll.ErrUnsupported, "expected an RDMA listener")
	}
	e.mu.Lock()
	if e.stopping {
		e.mu.Unlock()
		return net.ErrClosed
	}
	if e.ln != nil {
		e.mu.Unlock()
		return netpoll.Exception(netpoll.ErrConcurrentAccess, "RDMA event loop already serving")
	}
	if err := l.start(e.src, e.publish); err != nil {
		e.mu.Unlock()
		return err
	}
	e.ln = l
	e.mu.Unlock()
	<-l.done
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.stopping {
		return nil
	}
	e.stopLocked()
	return l.err
}

func (e *RDMAEventLoop) publish(conn netpoll.Connection) {
	rdmaConn, rdmaOK := conn.(*RDMAConnection)
	var tcp *serverTCPConn
	if !rdmaOK {
		tcp = &serverTCPConn{Connection: conn}
		conn = tcp
	}
	s := &serverSession{c: conn}
	e.mu.Lock()
	e.sessions[s] = struct{}{}
	e.mu.Unlock()
	remove := func(netpoll.Connection) error {
		e.mu.Lock()
		delete(e.sessions, s)
		e.mu.Unlock()
		return nil
	}
	if rdmaOK {
		if err := conn.AddCloseCallback(remove); err != nil {
			_ = remove(conn)
			return
		}
	} else {
		// A TCP Close from inside OnPrepare may execute its close callbacks
		// synchronously. Dispatch finalization after activation releases its lock.
		_ = tcp.Connection.AddCloseCallback(func(netpoll.Connection) error {
			go tcp.finish(e.opts.disconnect, remove)
			return nil
		})
		// NewFDConnection delegates HUP cleanup to its owner if neither a
		// connect nor a request handler is installed.
		if underlying, ok := tcp.Connection.(interface {
			SetOnDisconnect(netpoll.OnDisconnect) error
		}); ok {
			_ = underlying.SetOnDisconnect(func(context.Context, netpoll.Connection) {
				if tcp.request.Load() == nil {
					go tcp.Close()
				}
			})
		}
	}
	go func() {
		defer s.activated.Store(true)
		if err := conn.SetReadTimeout(e.opts.readTimeout); err != nil {
			_ = conn.Close()
			return
		}
		if err := conn.SetWriteTimeout(e.opts.writeTimeout); err != nil {
			_ = conn.Close()
			return
		}
		if e.opts.idleTimeout != 0 {
			if err := conn.SetIdleTimeout(e.opts.idleTimeout); err != nil {
				_ = conn.Close()
				return
			}
		}
		if rdmaOK {
			rdmaConn.activateCallbacks(e.opts.prepare, e.opts.connect, e.opts.request, e.opts.disconnect)
		} else {
			tcp.activate(&e.opts)
		}
	}()
}

func (e *RDMAEventLoop) Shutdown(ctx context.Context) error {
	e.mu.Lock()
	e.stopLocked()
	e.mu.Unlock()
	select {
	case <-e.done:
		return e.err
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (e *RDMAEventLoop) stopLocked() {
	if e.stopping {
		return
	}
	e.stopping = true
	go func() {
		if e.ln != nil {
			_ = e.ln.Close()
			<-e.ln.done
		}
		e.drain()
		e.err = e.src.close()
		close(e.done)
	}()
}

// Wait for running callbacks and buffered work to finish. Each QP close joins
// the manager's per-poller destruction gate within a bounded batch.
func (e *RDMAEventLoop) drain() {
	for {
		e.mu.Lock()
		pending := make([]*serverSession, 0, len(e.sessions))
		for s := range e.sessions {
			pending = append(pending, s)
		}
		e.mu.Unlock()
		if len(pending) == 0 {
			return
		}
		const batchSize = 8
		for len(pending) > 0 {
			n := batchSize
			if len(pending) < n {
				n = len(pending)
			}
			var batch sync.WaitGroup
			for _, s := range pending[:n] {
				if s.activated.Load() {
					batch.Add(1)
					go func(s *serverSession) {
						defer batch.Done()
						s.closeIfIdle()
					}(s)
				}
			}
			batch.Wait()
			pending = pending[n:]
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func (s *serverSession) closeIfIdle() {
	switch c := s.c.(type) {
	case *RDMAConnection:
		e := &c.events
		if !e.barrier.TryLock() {
			return
		}
		idle := !e.processing.Load() && c.reader.Len() == 0 && c.writer.idleWithin(0)
		if idle {
			// Claim closing under the callback barrier, before another request starts.
			idle = c.markClosing(1)
		}
		e.barrier.Unlock()
		if idle {
			_ = c.transport.close()
		}
	case *serverTCPConn:
		c.closeIfIdle()
	}
}

// TCP fallback uses netpoll for all I/O. The adapter carries the context from
// Prepare/Connect and defers installing a per-connection request until Ready.
type serverTCPConn struct {
	netpoll.Connection
	callbacks      sync.Mutex
	ctx            context.Context
	request        atomic.Pointer[netpoll.OnRequest]
	prepared       bool
	ready          atomic.Bool
	final          sync.Once
	closeMu        sync.Mutex
	finalized      bool
	closeCallbacks []netpoll.CloseCallback
}

func (c *serverTCPConn) AddCloseCallback(cb netpoll.CloseCallback) error {
	if cb == nil {
		return nil
	}
	c.closeMu.Lock()
	defer c.closeMu.Unlock()
	if c.finalized {
		return netpoll.Exception(netpoll.ErrConnClosed, "TCP fallback already closed")
	}
	c.closeCallbacks = append(c.closeCallbacks, cb)
	return nil
}

func (c *serverTCPConn) SetOnRequest(fn netpoll.OnRequest) error {
	if fn == nil {
		return nil
	}
	c.request.Store(&fn)
	if c.ready.Load() {
		return c.Connection.SetOnRequest(c.runRequest)
	}
	return nil
}

func (c *serverTCPConn) activate(o *loopOptions) {
	c.callbacks.Lock()
	if !c.IsActive() {
		c.callbacks.Unlock()
		_ = c.Close()
		return
	}
	c.ctx = context.Background()
	c.prepared = true
	if o.request != nil {
		c.request.Store(&o.request)
	}
	if o.prepare != nil {
		c.ctx = o.prepare(c)
	}
	if o.connect != nil && c.IsActive() {
		c.ctx = o.connect(c.ctx, c)
	}
	c.ready.Store(true)
	install := c.request.Load() != nil
	c.callbacks.Unlock()
	if install && c.IsActive() {
		_ = c.Connection.SetOnRequest(c.runRequest)
	}
	if !c.IsActive() {
		_ = c.Close()
	}
}

func (c *serverTCPConn) runRequest(_ context.Context, _ netpoll.Connection) error {
	c.callbacks.Lock()
	defer c.callbacks.Unlock()
	return (*c.request.Load())(c.ctx, c)
}

func (c *serverTCPConn) closeIfIdle() {
	if !c.callbacks.TryLock() {
		return
	}
	// Keep the callback gate through Close. The transport's close callback
	// defers user notification and can safely be called synchronously here.
	defer c.callbacks.Unlock()
	if !c.IsActive() || c.Reader().Len() == 0 {
		_ = c.Close()
	}
}

func (c *serverTCPConn) finish(disconnect netpoll.OnDisconnect, remove netpoll.CloseCallback) {
	c.final.Do(func() {
		c.callbacks.Lock()
		ctx, prepared := c.ctx, c.prepared
		c.callbacks.Unlock()
		c.closeMu.Lock()
		c.finalized = true
		callbacks := c.closeCallbacks
		c.closeCallbacks = nil
		c.closeMu.Unlock()
		if disconnect != nil && prepared {
			disconnect(ctx, c)
		}
		for i := len(callbacks) - 1; i >= 0; i-- {
			_ = callbacks[i](c)
		}
		_ = remove(c)
	})
}
