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

//go:build !(linux || darwin || dragonfly || freebsd || netbsd || openbsd)

package rdma_test

import (
	"context"
	"errors"
	"net"
	"testing"
	"time"

	"github.com/cloudwego/netpoll"
	"github.com/cloudwego/netpoll/rdma"
)

// Compile against the public API the same way a cross-platform caller does.
func TestManagerUnsupportedPlatform(t *testing.T) {
	for _, cfg := range []rdma.Config{{}, {Backend: rdma.NewFakeVerbs()}} {
		m, err := rdma.NewManager(cfg)
		if m != nil || !errors.Is(err, netpoll.ErrUnsupported) {
			t.Fatalf("NewManager returned %v, %v", m, err)
		}
	}
	var zero rdma.Manager
	if err := zero.Close(); err != nil {
		t.Fatal(err)
	}
	if got := zero.Stats(); got != (rdma.StatsSnapshot{}) {
		t.Fatalf("unexpected counters: %+v", got)
	}
}

func TestTransportUnsupportedPlatform(t *testing.T) {
	var _ net.Listener = (*rdma.RDMAListener)(nil)
	var _ netpoll.EventLoop = (*rdma.RDMAEventLoop)(nil)
	var _ netpoll.Dialer = (*rdma.RDMADialer)(nil)
	var m rdma.Manager
	cfg := rdma.Config{EnableTCPFallback: true}
	opts := []rdma.Option{
		rdma.WithManager(&m), rdma.WithConfig(cfg), rdma.WithOnPrepare(nil),
		rdma.WithOnConnect(nil), rdma.WithOnDisconnect(nil), rdma.WithReadTimeout(time.Second),
		rdma.WithWriteTimeout(time.Second), rdma.WithIdleTimeout(time.Second),
	}
	if mgr, err := rdma.DefaultManager(); mgr != nil || !errors.Is(err, netpoll.ErrUnsupported) {
		t.Fatalf("DefaultManager: %v, %v", mgr, err)
	}
	if loop, err := rdma.NewEventLoop(nil, opts...); loop != nil || !errors.Is(err, netpoll.ErrUnsupported) {
		t.Fatalf("NewEventLoop: %v, %v", loop, err)
	}
	d := rdma.NewDialer(rdma.WithDialManager(&m), rdma.WithDialConfig(cfg))
	for _, network := range []string{"rdma", "tcp"} {
		if l, err := rdma.CreateListener(network, "127.0.0.1:0"); l != nil || !errors.Is(err, netpoll.ErrUnsupported) {
			t.Fatalf("CreateListener: %v, %v", l, err)
		}
		if c, err := d.DialConnection(network, "unused", time.Second); c != nil || !errors.Is(err, netpoll.ErrUnsupported) {
			t.Fatalf("DialConnection: %v, %v", c, err)
		}
		if c, err := d.DialTimeout(network, "unused", time.Second); c != nil || !errors.Is(err, netpoll.ErrUnsupported) {
			t.Fatalf("DialTimeout: %v, %v", c, err)
		}
	}
	var loop rdma.RDMAEventLoop
	if err := loop.Shutdown(context.Background()); err != nil {
		t.Fatal(err)
	}
}
