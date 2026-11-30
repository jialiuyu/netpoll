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
	"sync"
	"sync/atomic"

	"github.com/cloudwego/netpoll"
)

type connEvents struct {
	acceptPending atomic.Bool // server handshake handed off, callbacks not yet activated
	orderedHUP    atomic.Bool // FIN followed by an OOB hangup behind the CQ fence
	processing    atomic.Bool
	barrier       sync.Mutex // serializes Prepare, Connect and Request with teardown
	request       atomic.Pointer[netpoll.OnRequest]
	submitRequest func()          // bound at setup; publishing a readable batch needs no closure
	ctx           context.Context // used only under barrier until finalization
	disconnect    netpoll.OnDisconnect
	mu            sync.Mutex // close callback registration
	callbacks     []netpoll.CloseCallback
	final         bool
}

// activateCallbacks is called after the control plane has made the connection
// ready. Carry each callback's returned context into the next callback.
func (c *RDMAConnection) activateCallbacks(prepare netpoll.OnPrepare, connect netpoll.OnConnect, request netpoll.OnRequest, disconnect netpoll.OnDisconnect) {
	e := &c.events
	e.barrier.Lock()
	if c.closeBy.Load() != 0 {
		e.barrier.Unlock()
		return
	}
	e.processing.Store(true)
	e.ctx = context.Background()
	e.disconnect = disconnect
	if request != nil {
		e.request.Store(&request)
	}
	if prepare != nil {
		e.ctx = prepare(c)
	}
	if connect != nil && c.IsActive() {
		e.ctx = connect(e.ctx, c)
	}
	e.processing.Store(false)
	e.barrier.Unlock()
	if e.acceptPending.Swap(false) && e.orderedHUP.Load() && e.request.Load() == nil && c.markClosing(2) {
		go func() { _ = c.transport.close() }()
	}
	c.scheduleRequest()
}

// A registered request handler owns an ordered stream until the final bytes
// are consumed. scheduleRequest then retires it on FIN. A synchronous reader
// has no such callback, so teardown detaches its unread bytes immediately.
func (c *RDMAConnection) deferOrderedHUP() bool {
	if !c.finSeen.Load() {
		return false
	}
	e := &c.events
	e.orderedHUP.Store(true)
	return e.acceptPending.Load() || e.request.Load() != nil
}

func (c *RDMAConnection) SetOnRequest(fn netpoll.OnRequest) error {
	if fn == nil {
		return nil
	}
	if c.closeBy.Load() != 0 {
		return errManagerClosed
	}
	c.events.request.Store(&fn)
	c.scheduleRequest()
	return nil
}

func (c *RDMAConnection) scheduleRequest() {
	e := &c.events
	if e.request.Load() == nil || !c.IsActive() {
		return
	}
	if c.reader.Len() == 0 {
		// A callback-managed stream has no subsequent Read to observe EOF.
		// Activation and request processing both reschedule on exit; let the
		// current callback finish before retiring an empty stream.
		if c.finSeen.Load() && !e.processing.Load() && c.markClosing(2) {
			go func() { _ = c.transport.close() }()
		}
		return
	}
	if !e.processing.CompareAndSwap(false, true) {
		return
	}
	// A user-supplied runner may execute synchronously.
	go e.submitRequest()
}

func (c *RDMAConnection) runRequests() {
	e := &c.events
	e.barrier.Lock()
	defer func() { e.processing.Store(false); e.barrier.Unlock(); c.scheduleRequest() }()
	if !c.IsActive() {
		return
	}
	if e.ctx == nil {
		e.ctx = context.Background()
	}
	for c.IsActive() && c.reader.Len() > 0 {
		fn := e.request.Load()
		if fn == nil {
			return
		}
		if err := (*fn)(e.ctx, c); err != nil {
			c.protocolError(err)
			return
		}
	}
}

// Bind both call targets once. The poller's normal notification path uses
// the stored function directly, including for a custom synchronous runner.
func (c *RDMAConnection) initEvents() {
	run := c.runRequests
	c.events.submitRequest = func() { c.cfg.Runner(context.Background(), run) }
}

func (c *RDMAConnection) AddCloseCallback(cb netpoll.CloseCallback) error {
	if cb == nil {
		return nil
	}
	e := &c.events
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.final {
		return errManagerClosed
	}
	e.callbacks = append(e.callbacks, cb)
	return nil
}

func (c *RDMAConnection) dispatchDisconnect() {
	e := &c.events
	e.mu.Lock()
	e.final = true
	callbacks := e.callbacks
	e.callbacks = nil
	e.mu.Unlock()
	// User callbacks may reenter Close or Manager.Close. Release all hardware
	// and reader ownership before handing them to the application runner.
	if e.disconnect == nil && len(callbacks) == 0 {
		close(c.callbacksDone)
		return
	}
	go c.cfg.Runner(context.Background(), func() {
		defer close(c.callbacksDone)
		ctx := e.ctx
		if ctx == nil {
			ctx = context.Background()
		}
		if e.disconnect != nil {
			e.disconnect(ctx, c)
		}
		for i := len(callbacks) - 1; i >= 0; i-- {
			_ = callbacks[i](c)
		}
	})
}
