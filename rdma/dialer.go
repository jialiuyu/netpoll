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
	"time"

	"golang.org/x/sys/unix"

	"github.com/cloudwego/netpoll"
)

// RDMADialer establishes an ordered RDMA stream over a TCP control connection.
type RDMADialer struct{ source *managerSource }

func NewDialer(ops ...DialOption) netpoll.Dialer {
	var o dialOptions
	for _, op := range ops {
		if op != nil {
			op(&o)
		}
	}
	src := newManagerSource(o.manager, o.cfg)
	src.dialScoped = src.cfg != nil && src.borrowed == nil
	return &RDMADialer{source: src}
}

func (d *RDMADialer) DialTimeout(network, address string, timeout time.Duration) (net.Conn, error) {
	return d.DialConnection(network, address, timeout)
}

func (d *RDMADialer) DialConnection(network, address string, timeout time.Duration) (netpoll.Connection, error) {
	if network != "rdma" {
		return nil, netpoll.Exception(netpoll.ErrUnsupported, network)
	}
	src := d.source
	if src == nil {
		src = newManagerSource(nil, nil)
	}
	start := time.Now()
	var dialDeadline time.Time
	if timeout > 0 {
		dialDeadline = start.Add(timeout)
	}
	nd := net.Dialer{Deadline: dialDeadline}
	raw, err := nd.Dial("tcp", address)
	if err != nil {
		var ne net.Error
		if errors.As(err, &ne) && ne.Timeout() {
			return nil, errors.Join(netpoll.Exception(netpoll.ErrDialTimeout, "RDMA TCP dial"), err)
		}
		return nil, err
	}
	tcp := raw.(*net.TCPConn)
	owned := src.dialScoped
	if owned {
		src.mu.Lock()
		src.refs++
		src.mu.Unlock()
	}
	c, err := clientHandshake(tcp, src, dialDeadline)
	if err != nil {
		_ = tcp.Close()
	}
	if owned {
		src.finishDial(c)
	}
	return c, err
}

// On a successful dial transfer the pending reference to the live QP. The
// qp lock also covers a fault arriving between READY and DialConnection.
func (s *managerSource) finishDial(c netpoll.Connection) {
	if rc, ok := c.(*RDMAConnection); ok {
		q := rc.transport
		q.mu.Lock()
		if !q.destroyed {
			q.releaseManager = s.releaseDial
			q.mu.Unlock()
			return
		}
		q.mu.Unlock()
	}
	s.releaseDial()
}

// Register the borrowed descriptor and transfer the TCP owner together. A
// concurrent QP teardown can only see both, or neither.
func (c *RDMAConnection) attachOOB(tcp *net.TCPConn) error {
	q := c.transport
	q.mu.Lock()
	defer q.mu.Unlock()
	raw, err := tcp.SyscallConn()
	if err != nil {
		return err
	}
	var watchErr error
	if err = raw.Control(func(fd uintptr) { watchErr = q.watchOOBLocked(int(fd)) }); err != nil {
		return err
	}
	if watchErr != nil {
		return watchErr
	}
	c.oob = tcp
	return nil
}

type fallbackTCP struct {
	netpoll.Connection
	local, remote net.Addr
	fdMu          sync.Mutex
	fd            int // owned by netpoll, invalidated by its close callback before the fd is freed
}

func (c *fallbackTCP) LocalAddr() net.Addr  { return c.local }
func (c *fallbackTCP) RemoteAddr() net.Addr { return c.remote }
func (c *fallbackTCP) SetOnRequest(fn netpoll.OnRequest) error {
	if fn == nil {
		return nil
	}
	return c.Connection.SetOnRequest(func(ctx context.Context, _ netpoll.Connection) error { return fn(ctx, c) })
}

func (c *fallbackTCP) AddCloseCallback(fn netpoll.CloseCallback) error {
	if fn == nil {
		return nil
	}
	return c.Connection.AddCloseCallback(func(netpoll.Connection) error { return fn(c) })
}

func (c *fallbackTCP) SetOnDisconnect(fn netpoll.OnDisconnect) error {
	return c.Connection.(interface {
		SetOnDisconnect(netpoll.OnDisconnect) error
	}).SetOnDisconnect(fn)
}

func (c *fallbackTCP) SetIdleTimeout(d time.Duration) error {
	c.fdMu.Lock()
	defer c.fdMu.Unlock()
	if c.fd < 0 || !c.IsActive() {
		return netpoll.ErrConnClosed
	}
	if d < 0 {
		return errors.New("rdma: negative idle timeout")
	}
	if d == 0 {
		return nil
	}
	return netpoll.SetKeepAlive(c.fd, int((d-1)/time.Second+1))
}

// NewFDConnection takes ownership of its descriptor, including on register
// failure. Dup keeps the Go runtime's TCP poll descriptor independently owned.
func wrapFallbackTCP(tcp *net.TCPConn) (netpoll.Connection, error) {
	raw, err := tcp.SyscallConn()
	if err != nil {
		return nil, err
	}
	var dup int
	var dupErr error
	if err = raw.Control(func(fd uintptr) { dup, dupErr = unix.FcntlInt(fd, unix.F_DUPFD_CLOEXEC, 3) }); err != nil {
		return nil, err
	}
	if dupErr != nil {
		return nil, dupErr
	}
	c, err := netpoll.NewFDConnection(dup)
	if err != nil {
		return nil, err
	}
	result := &fallbackTCP{Connection: c, local: tcp.LocalAddr(), remote: tcp.RemoteAddr(), fd: dup}
	// The root TCP implementation runs close callbacks in reverse order. This
	// callback finishes before its fd finalizer; keepalive cannot race fd reuse.
	if err = c.AddCloseCallback(func(netpoll.Connection) error {
		result.fdMu.Lock()
		result.fd = -1
		result.fdMu.Unlock()
		return nil
	}); err != nil {
		_ = c.Close()
		return nil, err
	}
	if err = tcp.Close(); err != nil {
		_ = c.Close()
		return nil, err
	}
	return result, nil
}
