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
	"net"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/cloudwego/netpoll"
)

func TestDialerRejectsTCPBeforeOpeningManager(t *testing.T) {
	d := NewDialer(WithDialConfig(Config{DeviceName: "missing", EnableTCPFallback: true}))
	if _, err := d.DialConnection("tcp", "bad-address", time.Second); !errors.Is(err, netpoll.ErrUnsupported) {
		t.Fatal(err)
	}
	if _, err := d.DialTimeout("udp", "bad-address", time.Second); !errors.Is(err, netpoll.ErrUnsupported) {
		t.Fatal(err)
	}
}

func TestDialTimeoutIncludesSilentPeer(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	done := make(chan struct{})
	go func() {
		defer close(done)
		c, err := ln.Accept()
		if err == nil {
			defer c.Close()
			b := make([]byte, 256)
			for err == nil {
				_, err = c.Read(b)
			}
		}
	}()
	cfg := Config{Backend: NewFakeVerbs(), SlabSize: 2 << 20, MaxPinnedMemory: 16 << 20, PollerNum: 1}
	m, err := NewManager(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := m.Close(); err != nil {
			t.Error(err)
		}
		if s := m.Stats(); s.ActiveConns|s.PinnedBytes|s.RXSlotsInUse != 0 {
			t.Fatal(s)
		}
	}()
	_, err = NewDialer(WithDialManager(m)).DialTimeout("rdma", ln.Addr().String(), 50*time.Millisecond)
	if !errors.Is(err, netpoll.ErrDialTimeout) {
		t.Fatal(err)
	}
	<-done
}

type rejectInitBackend struct {
	*FakeVerbs
	errorTransitions int
}

func (b *rejectInitBackend) ModifyQPToInit(*QP, uint8) error {
	return errors.New("injected INIT failure")
}

func (b *rejectInitBackend) ModifyQPToError(q *QP) error {
	b.errorTransitions++
	return b.FakeVerbs.ModifyQPToError(q)
}

func TestHandshakeInitFailureDestroysResetQP(t *testing.T) {
	b := &rejectInitBackend{FakeVerbs: NewFakeVerbs()}
	m, err := NewManager(Config{Backend: b, PollerNum: 1, SlabSize: 2 << 20, MaxPinnedMemory: 16 << 20})
	if err != nil {
		t.Fatal(err)
	}
	_, err = newHandshakeConnection(m, nil, nil, time.Now().Add(time.Second), WriteTargetLease)
	if err == nil || b.errorTransitions != 0 {
		t.Errorf("INIT failure: %v, ERR transitions: %d", err, b.errorTransitions)
	}
	if err = m.Close(); err != nil {
		t.Error(err)
	}
	if s := m.Stats(); s.ActiveConns|s.PinnedBytes|s.RXSlotsInUse != 0 {
		t.Fatal(s)
	}
}

// A configured dialer owns one manager for all live streams. The last close
// must release that device even when the application only holds netpoll.Dialer.
func TestConfiguredDialerSharesAndReleasesManager(t *testing.T) {
	f := e2eFabric(t)
	cfg := e2eConfig(f)
	server := e2eManager(t, cfg)
	addr, _ := serveE2E(t, nil, WithManager(server))
	d := NewDialer(WithDialConfig(cfg))
	var clients [2]*RDMAConnection
	for i := range clients {
		c, err := d.DialConnection("rdma", addr, time.Second)
		if err != nil {
			t.Fatal(err)
		}
		clients[i] = c.(*RDMAConnection)
		t.Cleanup(func() { _ = c.Close() })
	}
	m := clients[0].manager
	if clients[1].manager != m {
		t.Fatal("concurrent connections used different managers")
	}
	if err := clients[0].Close(); err != nil {
		t.Fatal(err)
	}
	if !clients[1].IsActive() || m.Stats().PinnedBytes == 0 {
		t.Fatal("first close released shared manager")
	}
	if err := clients[1].Close(); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(time.Second)
	for m.Stats().PinnedBytes != 0 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if s := m.Stats(); s.PinnedBytes|s.ActiveConns|s.RXSlotsInUse|s.TXSlotsInUse|s.LeaseBlocksInUse|s.StaticRingsInUse != 0 {
		t.Fatal(s)
	}
}

func TestFallbackSocketKeepAliveAndIdentity(t *testing.T) {
	ln, err := net.ListenTCP("tcp", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	client, err := net.DialTCP("tcp", nil, ln.Addr().(*net.TCPAddr))
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	tcp, err := ln.AcceptTCP()
	if err != nil {
		t.Fatal(err)
	}
	defer tcp.Close()
	c, err := wrapFallbackTCP(tcp)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if c.LocalAddr().String() != ln.Addr().String() || c.RemoteAddr().String() != client.LocalAddr().String() {
		t.Fatal(c.LocalAddr(), c.RemoteAddr())
	}
	if err := c.SetIdleTimeout(time.Second); err != nil {
		t.Fatal(err)
	}
	cb := make(chan netpoll.Connection, 1)
	if err := c.AddCloseCallback(func(v netpoll.Connection) error { cb <- v; return nil }); err != nil {
		t.Fatal(err)
	}
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	if got := waitForFDTest(t, cb); got != c {
		t.Error("callback received a different socket wrapper")
	}
	if err := c.SetIdleTimeout(time.Second); !errors.Is(err, netpoll.ErrConnClosed) {
		t.Fatalf("closed socket keepalive: %v", err)
	}
}

type busyDeregBackend struct {
	*FakeVerbs
	calls  atomic.Uint32
	failed chan struct{}
}

func (b *busyDeregBackend) DeregisterMR(m *MR) error {
	if b.calls.Add(1) == 1 {
		close(b.failed)
		return syscall.EBUSY
	}
	return b.FakeVerbs.DeregisterMR(m)
}

func TestConfiguredDialerRetriesOwnedManagerTeardown(t *testing.T) {
	fabric := e2eFabric(t)
	cfg := e2eConfig(fabric)
	cfg.DataMode = DataModeSendOnly
	server := e2eManager(t, cfg)
	addr, _ := serveE2E(t, nil, WithManager(server))
	b := &busyDeregBackend{FakeVerbs: fabric, failed: make(chan struct{})}
	cfg.Backend = b
	cfg.DataMode = DataModeWriteImmOnly
	d := NewDialer(WithDialConfig(cfg))
	dialRejected := func() {
		t.Helper()
		c, err := d.DialConnection("rdma", addr, time.Second)
		if c != nil || !errors.Is(err, netpoll.ErrUnsupported) {
			t.Fatalf("incompatible modes: %v, %v", c, err)
		}
	}
	dialRejected()
	waitForFDTest(t, b.failed)
	dialRejected()
	// Only the borrowed server still owns a device, PD and initial receive MR.
	awaitTransport(t, "all dialer-owned resources returned after transient EBUSY", func() bool {
		fabric.mu.Lock()
		defer fabric.mu.Unlock()
		return len(fabric.devices) == 1 && len(fabric.pds) == 1 && len(fabric.local) == 1
	})
}

type slowOpenBackend struct {
	*FakeVerbs
	calls                    atomic.Uint32
	started, unblock, closed chan struct{}
}

func (b *slowOpenBackend) OpenDevice(name string) (*Device, error) {
	if b.calls.Add(1) == 1 {
		close(b.started)
	}
	<-b.unblock
	return b.FakeVerbs.OpenDevice(name)
}

func (b *slowOpenBackend) CloseDevice(d *Device) error {
	err := b.FakeVerbs.CloseDevice(d)
	if err == nil {
		close(b.closed)
	}
	return err
}

func TestLazyManagerHandshakeDeadlineAndLateTeardown(t *testing.T) {
	for _, side := range []string{"dialer", "server"} {
		t.Run(side, func(t *testing.T) {
			f := e2eFabric(t)
			b := &slowOpenBackend{FakeVerbs: f, started: make(chan struct{}), unblock: make(chan struct{}), closed: make(chan struct{})}
			var resume sync.Once
			unpark := func() { resume.Do(func() { close(b.unblock) }) }
			defer unpark()
			cfg := e2eConfig(b)
			cfg.HandshakeTimeout = 60 * time.Millisecond
			const attempts = 4
			done := make(chan error, attempts)
			var src *managerSource
			if side == "dialer" {
				l, err := net.Listen("tcp4", "127.0.0.1:0")
				verbsOK(t, err)
				defer l.Close()
				d := NewDialer(WithDialConfig(cfg)).(*RDMADialer)
				src = d.source
				for i := 0; i < attempts; i++ {
					go func() { _, err := d.DialConnection("rdma", l.Addr().String(), time.Second); done <- err }()
				}
			} else {
				src = newManagerSource(nil, &cfg)
				for i := 0; i < attempts; i++ {
					_, tcp := handshakeSockets(t)
					go func() { _, err := serverHandshake(tcp, src, time.Time{}, false); done <- err }()
				}
			}
			waitForFDTest(t, b.started)
			for i := 0; i < attempts; i++ {
				select {
				case err := <-done:
					if !errors.Is(err, netpoll.ErrDialTimeout) {
						t.Fatal(err)
					}
				case <-time.After(time.Second):
					t.Fatal("handshake did not observe its deadline during OpenDevice")
				}
			}
			if b.calls.Load() != 1 {
				t.Fatalf("concurrent OpenDevice calls: %d", b.calls.Load())
			}
			var closing chan error
			if side == "server" {
				closing = make(chan error, 1)
				go func() { closing <- src.close() }()
			}
			unpark()
			if closing != nil {
				verbsOK(t, waitForFDTest(t, closing))
			}
			// OpenDevice may finish after its last waiter. Observe the close
			// itself, so an empty fabric before the late open cannot pass.
			waitForFDTest(t, b.closed)
			requireEmptyFabric(t, f)
		})
	}
}
