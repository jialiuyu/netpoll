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
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/cloudwego/netpoll"
)

func e2eConfig(b VerbsBackend) Config {
	return Config{Backend: b, PollerNum: 2, SQDepth: 64, CQDepth: 2048, SlabSize: 2 << 20, MaxPinnedMemory: 192 << 20}
}

func e2eManager(t testing.TB, cfg Config) *Manager {
	t.Helper()
	m, err := NewManager(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := m.Close(); err != nil {
			t.Error(err)
		}
		s := m.Stats()
		if s.PinnedBytes|s.ActiveConns|s.RXSlotsInUse|s.TXSlotsInUse|s.LeaseBlocksInUse|s.StaticRingsInUse != 0 {
			t.Errorf("resources after manager close: %+v", s)
		}
	})
	return m
}

func e2eFabric(t *testing.T) *FakeVerbs {
	t.Helper()
	f := NewFakeVerbs()
	t.Cleanup(func() { requireEmptyFabric(t, f) })
	return f
}

func serveE2E(t *testing.T, onRequest netpoll.OnRequest, opts ...Option) (string, func()) {
	t.Helper()
	return serveE2EAt(t, "127.0.0.1", onRequest, opts...)
}

func serveE2EAt(t testing.TB, host string, onRequest netpoll.OnRequest, opts ...Option) (string, func()) {
	t.Helper()
	loop, err := NewEventLoop(onRequest, opts...)
	if err != nil {
		t.Fatal(err)
	}
	ln, err := CreateListener("rdma", net.JoinHostPort(host, "0"))
	if err != nil {
		t.Fatal(err)
	}
	serveDone := make(chan error, 1)
	go func() { serveDone <- loop.Serve(ln) }()
	var once sync.Once
	shutdown := func() {
		t.Helper()
		once.Do(func() {
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			if err := loop.Shutdown(ctx); err != nil {
				t.Errorf("Shutdown: %v", err)
			}
			select {
			case err := <-serveDone:
				if err != nil && !errors.Is(err, net.ErrClosed) {
					t.Errorf("Serve: %v", err)
				}
			case <-ctx.Done():
				t.Error("Serve still running after Shutdown")
			}
		})
	}
	t.Cleanup(shutdown)
	return ln.Addr().String(), shutdown
}

func echoRPC(_ context.Context, c netpoll.Connection) error {
	r := c.Reader()
	header, err := r.Peek(4)
	if err != nil {
		return err
	}
	size := int(binary.BigEndian.Uint32(header))
	if size < 4 || size > 1<<20 {
		return fmt.Errorf("invalid frame size %d", size)
	}
	msg, err := r.ReadBinary(size)
	if err != nil {
		return err
	}
	if err = r.Release(); err != nil {
		return err
	}
	_, err = c.Write(msg)
	return err
}

func exchangeRPC(c netpoll.Connection, size, client, round int) error {
	msg := make([]byte, size)
	binary.BigEndian.PutUint32(msg, uint32(size))
	binary.BigEndian.PutUint32(msg[4:], uint32(client))
	for i := 8; i < len(msg); i++ {
		msg[i] = byte(i + client*13 + round*31)
	}
	if n, err := c.Write(msg); err != nil || n != size {
		return fmt.Errorf("write %d/%d: %v", n, size, err)
	}
	r := c.Reader()
	got, err := r.Next(size)
	if err != nil {
		return err
	}
	match := bytes.Equal(got, msg)
	if err := r.Release(); err != nil {
		return err
	}
	if !match {
		return fmt.Errorf("echo differs from %d-byte request", size)
	}
	return nil
}

func TestE2EMixedRPCEchoAndBatchedShutdown(t *testing.T) {
	testMixedRPCEchoAndBatchedShutdown(t, "127.0.0.1", func(t *testing.T) (*Manager, *Manager) {
		f := e2eFabric(t)
		t.Cleanup(func() {
			if n := f.RNRCount(); n != 0 {
				t.Errorf("fake RNR count: %d", n)
			}
		})
		cfg := e2eConfig(f)
		return e2eManager(t, cfg), e2eManager(t, cfg)
	})
}

func testMixedRPCEchoAndBatchedShutdown(t *testing.T, host string, endpoints func(*testing.T) (*Manager, *Manager)) {
	t.Helper()
	for _, clients := range []int{64, 256} {
		t.Run(fmt.Sprintf("c=%d", clients), func(t *testing.T) {
			server, client := endpoints(t)
			addr, shutdown := serveE2EAt(t, host, echoRPC, WithManager(server), WithReadTimeout(10*time.Second), WithWriteTimeout(10*time.Second))
			dialer := NewDialer(WithDialManager(client))
			conns := make([]netpoll.Connection, clients)
			// Keep every connection alive while limiting concurrent handshake allocations.
			var wg sync.WaitGroup
			errs := make(chan error, clients)
			for worker := 0; worker < 8; worker++ {
				wg.Add(1)
				go func(start int) {
					defer wg.Done()
					for i := start; i < clients; i += 8 {
						c, err := dialer.DialConnection("rdma", addr, 5*time.Second)
						if err != nil {
							errs <- fmt.Errorf("dial %d: %w", i, err)
							return
						}
						conns[i] = c
					}
				}(worker)
			}
			wg.Wait()
			t.Cleanup(func() {
				for _, c := range conns {
					if c != nil {
						_ = c.Close()
					}
				}
			})
			select {
			case err := <-errs:
				t.Fatal(err)
			default:
			}
			start := make(chan struct{})
			for id, c := range conns {
				wg.Add(1)
				go func(id int, c netpoll.Connection) {
					defer wg.Done()
					<-start
					_ = c.SetReadTimeout(10 * time.Second)
					_ = c.SetWriteTimeout(10 * time.Second)
					for round := 0; round < 4; round++ {
						size := 64
						switch (id + 5*round) % 16 {
						case 0:
							size = 1 << 20
						case 1, 2, 3:
							size = 64 << 10
						case 4, 5, 6, 7:
							size = 4 << 10
						}
						if err := exchangeRPC(c, size, id, round); err != nil {
							errs <- fmt.Errorf("client %d round %d (%d bytes): %w", id, round, size, err)
							return
						}
					}
				}(id, c)
			}
			close(start)
			wg.Wait()
			select {
			case err := <-errs:
				t.Fatal(err)
			default:
			}
			for _, m := range []*Manager{server, client} {
				s := m.Stats()
				if s.ActiveConns != uint64(clients) || s.HandshakesOK != uint64(clients) || s.CQEsError != 0 || s.SendPackets == 0 || s.WriteBytes == 0 || s.LeaseGrants == 0 {
					t.Fatalf("expected %d established hybrid connections: %+v", clients, s)
				}
			}
			// One flush per outstanding RQ alone exceeds each CQ's capacity at c=256.
			shutdown()
			if s := server.Stats(); s.ActiveConns|s.RXSlotsInUse|s.TXSlotsInUse|s.LeaseBlocksInUse|s.StaticRingsInUse != 0 {
				t.Fatalf("Shutdown returned with live server resources: %+v", s)
			}
			for _, c := range conns {
				_ = c.Close()
			}
			for _, m := range []*Manager{server, client} {
				s := m.Stats()
				if s.ActiveConns|s.RXSlotsInUse|s.TXSlotsInUse|s.LeaseBlocksInUse|s.StaticRingsInUse|s.RNRErrors|s.CQEsError|s.AsyncErrors != 0 {
					t.Fatalf("resources or CQ/RNR errors after shutdown: %+v", s)
				}
			}
		})
	}
}

func TestE2EFirstPacketDuringPrepare(t *testing.T) {
	f := e2eFabric(t)
	cfg := e2eConfig(f)
	server, client := e2eManager(t, cfg), e2eManager(t, cfg)
	type stageKey struct{}
	prepared := make(chan netpoll.Connection, 1)
	proceed := make(chan struct{})
	var once sync.Once
	unblock := func() { once.Do(func() { close(proceed) }) }
	request := make(chan bool, 1)
	addr, _ := serveE2E(t, func(ctx context.Context, c netpoll.Connection) error {
		request <- ctx.Value(stageKey{}) == "connected"
		return echoRPC(ctx, c)
	}, WithManager(server), WithOnPrepare(func(c netpoll.Connection) context.Context {
		prepared <- c
		<-proceed
		return context.WithValue(context.Background(), stageKey{}, "prepared")
	}), WithOnConnect(func(ctx context.Context, c netpoll.Connection) context.Context {
		if ctx.Value(stageKey{}) == "prepared" {
			return context.WithValue(ctx, stageKey{}, "connected")
		}
		return ctx
	}))
	t.Cleanup(unblock)
	c, err := NewDialer(WithDialManager(client)).DialConnection("rdma", addr, 3*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { unblock(); _ = c.Close() })
	peer := waitForFDTest(t, prepared)
	frame := make([]byte, 64)
	binary.BigEndian.PutUint32(frame, uint32(len(frame)))
	if _, err := c.Write(frame); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(3 * time.Second)
	for peer.Reader().Len() != len(frame) {
		if time.Now().After(deadline) {
			t.Fatal("first packet was not buffered while OnPrepare held the callback gate")
		}
		time.Sleep(time.Millisecond)
	}
	select {
	case <-request:
		t.Fatal("OnRequest ran inside OnPrepare")
	default:
	}
	unblock()
	if !waitForFDTest(t, request) {
		t.Fatal("OnRequest missing OnPrepare -> OnConnect context")
	}
	_ = c.SetReadTimeout(3 * time.Second)
	b, err := c.Reader().Next(len(frame))
	if err != nil || !bytes.Equal(b, frame) {
		t.Fatalf("first packet lost or corrupted: %v", err)
	}
	if err := c.Reader().Release(); err != nil {
		t.Fatal(err)
	}
}

func TestE2EOOBResetEvictsConnection(t *testing.T) {
	f := e2eFabric(t)
	cfg := e2eConfig(f)
	server, client := e2eManager(t, cfg), e2eManager(t, cfg)
	connected := make(chan netpoll.Connection, 1)
	disconnected := make(chan netpoll.Connection, 1)
	addr, _ := serveE2E(t, echoRPC, WithManager(server),
		WithOnConnect(func(ctx context.Context, c netpoll.Connection) context.Context { connected <- c; return ctx }),
		WithOnDisconnect(func(_ context.Context, c netpoll.Connection) { disconnected <- c }))
	c, err := NewDialer(WithDialManager(client)).DialConnection("rdma", addr, 3*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	peer := waitForFDTest(t, connected)
	// RST on the OOB TCP socket models process loss without posting a CTRL_FIN.
	tcp := c.(*RDMAConnection).oob.(*net.TCPConn)
	if err := tcp.SetLinger(0); err != nil {
		t.Fatal(err)
	}
	if err := tcp.Close(); err != nil {
		t.Fatal(err)
	}
	if waitForFDTest(t, disconnected) != peer || peer.(*RDMAConnection).IsHealthyForReuse() {
		t.Fatal("server kept disconnected OOB peer active")
	}
	if _, err := peer.Reader().Next(1); !errors.Is(err, netpoll.ErrConnClosed) {
		t.Fatalf("read after OOB reset: %v", err)
	}
}

// e2eMissingDevice keeps the control socket available when the injected device
// cannot open, independently of the machine's native RDMA build or hardware.
type e2eMissingDevice struct{ *FakeVerbs }

func (e2eMissingDevice) OpenDevice(string) (*Device, error) {
	return nil, syscall.ENODEV
}

func TestE2ENegotiatedTCPFallback(t *testing.T) {
	for _, tc := range []struct {
		name                 string
		clientOpt, serverOpt bool
		fault                string
	}{
		{"both-disabled", false, false, "server MR full"},
		{"client-only", true, false, "server MR full"},
		{"server-only", false, true, "server MR full"},
		{"both-MR-full", true, true, "server MR full"},
		{"both-server-no-device", true, true, "server unavailable"},
		{"both-client-no-device", true, true, "client unavailable"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := e2eFabric(t)
			clientCfg, serverCfg := e2eConfig(f), e2eConfig(f)
			clientCfg.EnableTCPFallback = tc.clientOpt
			serverCfg.EnableTCPFallback = tc.serverOpt
			if tc.fault == "server MR full" {
				// The initial receive slab occupies the entire budget. No ring slab fits.
				clientCfg.WriteTargetMode = WriteTargetStaticRing
				serverCfg.WriteTargetMode = WriteTargetStaticRing
				serverCfg.MaxPinnedMemory = int64(serverCfg.SlabSize)
			}
			var client, server *Manager
			var dialOpt DialOption
			if tc.fault == "client unavailable" {
				clientCfg.Backend = e2eMissingDevice{f}
				dialOpt = WithDialConfig(clientCfg)
			} else {
				client = e2eManager(t, clientCfg)
				dialOpt = WithDialManager(client)
			}
			var opt Option
			if tc.fault == "server unavailable" {
				serverCfg.Backend = e2eMissingDevice{f}
				opt = WithConfig(serverCfg)
			} else {
				server = e2eManager(t, serverCfg)
				opt = WithManager(server)
			}
			accepted := make(chan netpoll.Connection, 1)
			addr, stop := serveE2E(t, echoRPC, opt, WithOnConnect(func(ctx context.Context, c netpoll.Connection) context.Context {
				accepted <- c
				return ctx
			}))
			c, err := NewDialer(dialOpt).DialConnection("rdma", addr, 3*time.Second)
			if !tc.clientOpt || !tc.serverOpt {
				if err == nil {
					_ = c.Close()
					t.Fatal("fallback succeeded without both endpoints opting in")
				}
				if errors.Is(err, netpoll.ErrDialTimeout) {
					t.Fatalf("resource rejection used up the handshake deadline: %v", err)
				}
				stop()
				select {
				case <-accepted:
					t.Fatal("server activated a rejected connection")
				default:
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = c.Close() })
			peer := waitForFDTest(t, accepted)
			for _, conn := range []netpoll.Connection{peer, c} {
				if _, isRDMA := conn.(*RDMAConnection); isRDMA {
					t.Fatal("negotiated fallback returned RDMA connection")
				}
			}
			_ = c.SetReadTimeout(3 * time.Second)
			_ = c.SetWriteTimeout(3 * time.Second)
			if err := exchangeRPC(c, 128<<10, 1, 2); err != nil {
				t.Fatal(err)
			}
			for _, m := range []*Manager{client, server} {
				if m == nil {
					continue
				}
				s := m.Stats()
				if s.HandshakesFallbackTCP != 1 || s.ActiveConns != 0 || s.SendBytes|s.WriteBytes != 0 {
					t.Fatalf("negotiated TCP handoff stats: %+v", s)
				}
			}
		})
	}
}

func TestE2EIncompatibleDataModesWithFallbackEnabled(t *testing.T) {
	f := e2eFabric(t)
	cfg := e2eConfig(f)
	cfg.EnableTCPFallback = true
	cfg.DataMode = DataModeSendOnly
	server := e2eManager(t, cfg)
	cfg.DataMode = DataModeWriteImmOnly
	client := e2eManager(t, cfg)
	addr, stop := serveE2E(t, echoRPC, WithManager(server))
	c, err := NewDialer(WithDialManager(client)).DialConnection("rdma", addr, 3*time.Second)
	if err == nil {
		_ = c.Close()
		t.Fatal("incompatible data modes accepted")
	}
	if !errors.Is(err, netpoll.ErrUnsupported) {
		t.Fatalf("incompatible data modes: %v", err)
	}
	stop()
	for _, m := range []*Manager{server, client} {
		if s := m.Stats(); s.HandshakesFailed != 1 || s.HandshakesFallbackTCP|s.ActiveConns != 0 {
			t.Fatalf("expected rejected negotiation: %+v", s)
		}
	}
}

func TestE2EBadMagicWithTCPFallbackEnabled(t *testing.T) {
	f := e2eFabric(t)
	cfg := e2eConfig(f)
	cfg.EnableTCPFallback = true
	server := e2eManager(t, cfg)
	prepared := make(chan struct{}, 1)
	addr, stop := serveE2E(t, echoRPC, WithManager(server), WithOnPrepare(func(netpoll.Connection) context.Context {
		prepared <- struct{}{}
		return context.Background()
	}))
	raw, err := net.DialTimeout("tcp", addr, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer raw.Close()
	if err := raw.SetDeadline(time.Now().Add(3 * time.Second)); err != nil {
		t.Fatal(err)
	}
	// An arbitrary TCP protocol must never get dispatched to OnPrepare or OnRequest.
	if _, err := raw.Write(bytes.Repeat([]byte("HTTP"), 16)); err != nil {
		t.Fatal(err)
	}
	if _, err := io.ReadAll(raw); err != nil {
		var timeout net.Error
		if errors.As(err, &timeout) && timeout.Timeout() {
			t.Fatal("server did not reject a complete frame with bad magic")
		}
	}
	stop()
	select {
	case <-prepared:
		t.Fatal("server activated a non-RDMA protocol")
	default:
	}
	if s := server.Stats(); s.HandshakesFailed != 1 || s.HandshakesFallbackTCP != 0 || s.ActiveConns != 0 {
		t.Fatalf("non-RDMA rejection stats: %+v", s)
	}
}
