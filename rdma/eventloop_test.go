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
	"testing"
	"time"

	"github.com/cloudwego/netpoll"
)

func TestRDMAListenerNetworkAndClose(t *testing.T) {
	if _, err := CreateListener("tcp", "127.0.0.1:0"); !errors.Is(err, netpoll.ErrUnsupported) {
		t.Fatalf("network: %v", err)
	}
	ln, err := CreateListener("rdma", "127.0.0.1:0")
	verbsOK(t, err)
	done := make(chan error, 1)
	go func() {
		c, err := ln.Accept()
		if c != nil {
			_ = c.Close()
		}
		done <- err
	}()
	stalled, err := net.Dial("tcp", ln.Addr().String())
	verbsOK(t, err)
	defer stalled.Close()
	l := ln.(*RDMAListener)
	t.Cleanup(func() {
		_ = l.Close()
		waitForFDTest(t, l.done)
		// Stand-alone Accept may have initialized the process-wide manager on
		// a tagged Linux build. Join late initialization without opening a device.
		defaultSource.mu.Lock()
		if op := defaultSource.pending; op != nil {
			defaultSource.mu.Unlock()
			waitForFDTest(t, op.done)
			defaultSource.mu.Lock()
		}
		m := defaultSource.owned
		defaultSource.mu.Unlock()
		if m != nil {
			verbsOK(t, m.Close())
			if stats := m.Stats(); stats.ActiveConns|stats.PinnedBytes|stats.RXSlotsInUse|stats.TXSlotsInUse|stats.LeaseBlocksInUse|stats.StaticRingsInUse != 0 {
				t.Fatal(stats)
			}
		}
	})
	awaitTransport(t, "standalone RDMA handshake", func() bool {
		l.mu.Lock()
		defer l.mu.Unlock()
		return len(l.pending) == 1
	})
	select {
	case err := <-done:
		t.Fatalf("Accept returned an unnegotiated connection: %v", err)
	default:
	}
	verbsOK(t, ln.Close())
	if err := waitForFDTest(t, done); !errors.Is(err, net.ErrClosed) {
		t.Fatalf("Accept after Close: %v", err)
	}
}

func TestEventLoopGracefulRequestAndStalledHandshake(t *testing.T) {
	cfg := Config{Backend: NewFakeVerbs(), PollerNum: 1, SlabSize: 2 << 20, MaxPinnedMemory: 64 << 20}
	m, err := NewManager(cfg)
	verbsOK(t, err)
	defer m.Close()
	entered, release := make(chan struct{}), make(chan struct{})
	defer func() {
		select {
		case <-release:
		default:
			close(release)
		}
	}()
	disconnected := make(chan struct{})
	loop, err := NewEventLoop(func(_ context.Context, c netpoll.Connection) error {
		if _, err := c.Reader().Next(1); err != nil {
			return err
		}
		_ = c.Reader().Release()
		close(entered)
		<-release
		_, err := c.Write([]byte("!"))
		return err
	}, WithManager(m), WithOnDisconnect(func(context.Context, netpoll.Connection) { close(disconnected) }))
	verbsOK(t, err)
	ln, err := CreateListener("rdma", "127.0.0.1:0")
	verbsOK(t, err)
	defer ln.Close()
	served := make(chan error, 1)
	go func() { served <- loop.Serve(ln) }()
	stalled, err := net.Dial("tcp", ln.Addr().String())
	verbsOK(t, err)
	defer stalled.Close()
	client, err := NewDialer(WithDialManager(m)).DialConnection("rdma", ln.Addr().String(), 3*time.Second)
	verbsOK(t, err)
	defer client.Close()
	_, err = client.Write([]byte("?"))
	verbsOK(t, err)
	waitForFDTest(t, entered)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	if err := loop.Shutdown(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Shutdown while serving request: %v", err)
	}
	_ = stalled.SetReadDeadline(time.Now().Add(time.Second))
	var b [1]byte
	if _, err := stalled.Read(b[:]); err == nil {
		t.Fatal("stalled handshake still open")
	} else if ne, ok := err.(net.Error); ok && ne.Timeout() {
		t.Fatal("Shutdown left handshake blocked")
	}
	close(release)
	verbsOK(t, client.SetReadTimeout(time.Second))
	if _, err = client.Read(b[:]); err != nil || b[0] != '!' {
		t.Fatalf("final response: %q, %v", b, err)
	}
	ctx2, cancel2 := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel2()
	verbsOK(t, loop.Shutdown(ctx2))
	waitForFDTest(t, disconnected)
	verbsOK(t, waitForFDTest(t, served))
	verbsOK(t, client.Close())
	// The borrowed manager remains usable after its listener is gone.
	other, err := newRDMAConnection(m, nil, nil)
	verbsOK(t, err)
	verbsOK(t, other.Close())
	verbsOK(t, m.Close())
	if s := m.Stats(); s.ActiveConns|s.PinnedBytes|s.TXSlotsInUse|s.RXSlotsInUse|s.LeaseBlocksInUse|s.StaticRingsInUse != 0 {
		t.Fatal(s)
	}
}

// A callback installed during preparation overrides the loop default and gets
// the context returned by OnConnect even for an already-readable TCP stream.
func TestEventLoopFallbackRequestOverride(t *testing.T) {
	type key struct{}
	prepare := func(c netpoll.Connection) context.Context {
		_ = c.SetOnRequest(func(ctx context.Context, conn netpoll.Connection) error {
			if ctx.Value(key{}) != "connected" || conn != c {
				t.Error("fallback request lost connection or context")
			}
			b, err := conn.Reader().Next(1)
			if err != nil {
				return err
			}
			_, err = conn.Write(b)
			_ = conn.Reader().Release()
			return err
		})
		return context.WithValue(context.Background(), key{}, "prepared")
	}
	closeOrder := make(chan string, 2)
	connect := func(ctx context.Context, c netpoll.Connection) context.Context {
		_ = c.AddCloseCallback(func(got netpoll.Connection) error {
			if got != c {
				t.Error("wrong close callback connection")
			}
			closeOrder <- "close"
			return nil
		})
		if ctx.Value(key{}) != "prepared" {
			t.Error("OnConnect ran before OnPrepare")
		}
		return context.WithValue(ctx, key{}, "connected")
	}
	closed := make(chan netpoll.Connection, 1)
	disconnect := func(ctx context.Context, c netpoll.Connection) {
		if ctx.Value(key{}) != "connected" {
			t.Error("OnDisconnect lost connection context")
		}
		closeOrder <- "disconnect"
		closed <- c
	}
	cfg := Config{Backend: e2eMissingDevice{NewFakeVerbs()}, EnableTCPFallback: true}
	addr, stop := serveE2E(t, func(context.Context, netpoll.Connection) error {
		t.Error("default request overwrote per-connection handler")
		return nil
	}, WithConfig(cfg), WithOnPrepare(prepare), WithOnConnect(connect), WithOnDisconnect(disconnect), WithReadTimeout(time.Second), WithWriteTimeout(time.Second), WithIdleTimeout(time.Minute))
	defer stop()
	client, err := NewDialer(WithDialConfig(cfg)).DialConnection("rdma", addr, 3*time.Second)
	verbsOK(t, err)
	defer client.Close()
	_, err = client.Write([]byte{'x'})
	verbsOK(t, err)
	verbsOK(t, client.SetReadTimeout(time.Second))
	var data [1]byte
	_, err = client.Read(data[:])
	verbsOK(t, err)
	if data[0] != 'x' {
		t.Fatalf("fallback echo: %q", data)
	}
	verbsOK(t, client.Close())
	waitForFDTest(t, closed)
	if first, second := waitForFDTest(t, closeOrder), waitForFDTest(t, closeOrder); first != "disconnect" || second != "close" {
		t.Fatalf("fallback close callbacks: %s, %s", first, second)
	}
}

func TestEventLoopFallbackWithoutRequestReleasesOnHUP(t *testing.T) {
	accepted := make(chan netpoll.Connection, 1)
	disconnected := make(chan netpoll.Connection, 1)
	cfg := Config{Backend: e2eMissingDevice{NewFakeVerbs()}, EnableTCPFallback: true}
	addr, stop := serveE2E(t, nil, WithConfig(cfg), WithOnConnect(func(ctx context.Context, c netpoll.Connection) context.Context { accepted <- c; return ctx }), WithOnDisconnect(func(_ context.Context, c netpoll.Connection) { disconnected <- c }))
	defer stop()
	client, err := NewDialer(WithDialConfig(cfg)).DialConnection("rdma", addr, 3*time.Second)
	verbsOK(t, err)
	server := waitForFDTest(t, accepted)
	verbsOK(t, client.Close())
	if got := waitForFDTest(t, disconnected); got != server {
		t.Fatal("fallback disconnect identity changed")
	}
}
