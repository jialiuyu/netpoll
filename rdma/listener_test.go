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
	"io"
	"net"
	"testing"
	"time"

	"github.com/cloudwego/netpoll"
)

func TestListenerBoundedHandshakesWaitForReady(t *testing.T) {
	const workers = 32
	fabric := e2eFabric(t)
	cfg := e2eConfig(fabric)
	cfg.HandshakeTimeout = 15 * time.Second
	server, client := e2eManager(t, cfg), e2eManager(t, cfg)
	prepared := make(chan string, workers+1)
	loop, err := NewEventLoop(nil, WithManager(server), WithOnPrepare(func(c netpoll.Connection) context.Context {
		prepared <- c.RemoteAddr().String()
		return context.Background()
	}))
	verbsOK(t, err)
	ln, err := CreateListener("rdma", "127.0.0.1:0")
	verbsOK(t, err)
	listener := ln.(*RDMAListener)
	served := make(chan error, 1)
	go func() { served <- loop.Serve(ln) }()
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		verbsOK(t, loop.Shutdown(ctx))
		verbsOK(t, waitForFDTest(t, served))
	})
	openClient := func() *oobHandshake {
		t.Helper()
		raw, err := net.DialTimeout("tcp", ln.Addr().String(), 3*time.Second)
		verbsOK(t, err)
		t.Cleanup(func() { _ = raw.Close() })
		h := &oobHandshake{tcp: raw.(*net.TCPConn), manager: client, cfg: client.cfg, deadline: time.Now().Add(cfg.HandshakeTimeout)}
		verbsOK(t, h.tcp.SetDeadline(h.deadline))
		verbsOK(t, h.prepare(cfg.WriteTargetMode))
		verbsOK(t, writeHello(h.tcp, h.local))
		return h
	}
	receiveServerHello := func(h *oobHandshake) {
		t.Helper()
		peer, err := readHello(h.tcp)
		verbsOK(t, err)
		if peer.Status != HelloStatusOK {
			t.Fatalf("server status %d", peer.Status)
		}
		verbsOK(t, h.connect(peer, peer.DataMode, peer.WriteTargetMode))
	}
	var first *oobHandshake
	for i := 0; i < workers; i++ {
		h := openClient()
		receiveServerHello(h)
		if i == 0 {
			first = h
		}
	}

	queued := openClient()
	// Observe acceptance by the application, independently of the kernel listen backlog.
	awaitTransport(t, "acceptance of queued handshake", func() bool {
		listener.mu.Lock()
		defer listener.mu.Unlock()
		return len(listener.pending) == workers+1
	})
	verbsOK(t, queued.tcp.SetReadDeadline(time.Now().Add(100*time.Millisecond)))
	var firstByte [1]byte
	n, err := queued.tcp.Read(firstByte[:])
	var timeout net.Error
	if n != 0 || !errors.As(err, &timeout) || !timeout.Timeout() {
		t.Fatalf("queued handshake advanced before a worker was available: n=%d err=%v", n, err)
	}
	if s := server.Stats(); s.ActiveConns != workers || s.HandshakesOK != 0 {
		t.Fatalf("expected 32 in-progress server QPs and no completed handshakes: %+v", s)
	}
	select {
	case peer := <-prepared:
		t.Fatalf("OnPrepare(%s) before READY", peer)
	default:
	}

	finish := func(h *oobHandshake) {
		t.Helper()
		_, err := io.WriteString(h.tcp, ReadyFrame)
		verbsOK(t, err)
		if got, want := waitForFDTest(t, prepared), h.tcp.LocalAddr().String(); got != want {
			t.Fatalf("OnPrepare for %s after READY from %s", got, want)
		}
	}
	finish(first)
	verbsOK(t, queued.tcp.SetReadDeadline(time.Now().Add(3*time.Second)))
	receiveServerHello(queued)
	finish(queued)
	if s := server.Stats(); s.ActiveConns != workers+1 || s.HandshakesOK != 2 || s.HandshakesFailed != 0 {
		t.Fatalf("expected the queued connection to complete after one worker was released: %+v", s)
	}
}
