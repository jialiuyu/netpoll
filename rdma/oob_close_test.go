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
	"testing"
	"time"

	"github.com/cloudwego/netpoll"
)

func TestOOBOrderedFINPreservesUnreadTailAfterQPDestroy(t *testing.T) {
	f := e2eFabric(t)
	client := e2eManager(t, e2eConfig(f))
	server := e2eManager(t, e2eConfig(f))
	accepted := make(chan netpoll.Connection, 1)
	disconnected := make(chan struct{})
	addr, stop := serveE2E(t, nil, WithManager(server), WithOnConnect(func(ctx context.Context, c netpoll.Connection) context.Context { accepted <- c; return ctx }), WithOnDisconnect(func(context.Context, netpoll.Connection) { close(disconnected) }))
	defer stop()
	sender, err := NewDialer(WithDialManager(client)).DialConnection("rdma", addr, 3*time.Second)
	verbsOK(t, err)
	defer sender.Close()
	receiver := waitForFDTest(t, accepted)
	want := "last frame"
	_, err = sender.Write([]byte(want))
	verbsOK(t, err)
	verbsOK(t, sender.Close())
	waitForFDTest(t, disconnected)
	if s := server.Stats(); s.ActiveConns|s.RXSlotsInUse|s.TXSlotsInUse|s.StaticRingsInUse|s.LeaseBlocksInUse != 0 {
		t.Fatalf("after OOB disconnect: %+v", s)
	}
	got, err := receiver.Reader().ReadString(len(want))
	if err != nil || got != want {
		t.Fatalf("unread tail after QP destruction: got %q, %v", got, err)
	}
	if _, err = receiver.Reader().ReadByte(); !errors.Is(err, netpoll.ErrEOF) {
		t.Fatalf("after tail: %v", err)
	}
}

// A READY peer can write and close while application setup still owns the
// callback barrier. Its final request must run once that barrier opens.
func TestOOBOrderedFINBeforeFirstRequest(t *testing.T) {
	f := e2eFabric(t)
	client := e2eManager(t, e2eConfig(f))
	server := e2eManager(t, e2eConfig(f))
	entered := make(chan *RDMAConnection, 1)
	release := make(chan struct{})
	defer func() {
		select {
		case <-release:
		default:
			close(release)
		}
	}()
	request := make(chan string, 1)
	addr, stop := serveE2E(t, func(_ context.Context, c netpoll.Connection) error {
		got, err := c.Reader().ReadString(4)
		request <- got
		return err
	}, WithManager(server), WithOnPrepare(func(c netpoll.Connection) context.Context {
		entered <- c.(*RDMAConnection)
		<-release
		return context.Background()
	}))
	sender, err := NewDialer(WithDialManager(client)).DialConnection("rdma", addr, 3*time.Second)
	verbsOK(t, err)
	defer sender.Close()
	rc := waitForFDTest(t, entered)
	_, err = sender.Write([]byte("last"))
	verbsOK(t, err)
	verbsOK(t, sender.Close())
	awaitTransport(t, "CQ fenced the OOB hangup", rc.events.orderedHUP.Load)
	close(release)
	if got := waitForFDTest(t, request); got != "last" {
		t.Fatalf("final request: %q", got)
	}
	stop()
}

func TestOOBOrderedFINDialedStreamAfterDisconnect(t *testing.T) {
	f := e2eFabric(t)
	client, server := e2eManager(t, e2eConfig(f)), e2eManager(t, e2eConfig(f))
	addr, stop := serveE2E(t, nil, WithManager(server), WithOnConnect(func(ctx context.Context, c netpoll.Connection) context.Context {
		if _, err := c.Write([]byte("tail")); err != nil {
			t.Error(err)
		}
		if err := c.Close(); err != nil {
			t.Error(err)
		}
		return ctx
	}))
	defer stop()
	c, err := NewDialer(WithDialManager(client)).DialConnection("rdma", addr, 3*time.Second)
	verbsOK(t, err)
	defer c.Close()
	waitForFDTest(t, c.(*RDMAConnection).callbacksDone)
	// All transport memory may now disappear before the first application read.
	verbsOK(t, client.Close())
	if s := client.Stats(); s.ActiveConns|s.PinnedBytes|s.RXSlotsInUse|s.TXSlotsInUse != 0 {
		t.Fatal(s)
	}
	got, err := c.Reader().ReadString(4)
	if err != nil || got != "tail" {
		t.Fatalf("tail after pool close: %q, %v", got, err)
	}
	if _, err = c.Reader().ReadByte(); !errors.Is(err, netpoll.ErrEOF) {
		t.Fatalf("stream terminator: %v", err)
	}
}

func TestOOBFenceRetiresOnEmptyOrOneFullCQ(t *testing.T) {
	for _, empty := range []bool{true, false} {
		p := pollerTable{maxCQE: 8}
		p.init(&stats{}, nil)
		k, err := p.register(&QP{Number: 1}, pollerHandler{})
		verbsOK(t, err)
		p.polled = 5
		p.observeOOB(k)
		p.polled += 7
		p.finishOOB(false)
		if p.slot(k).faulted {
			t.Fatal("TCP HUP overtook queued receive CQEs")
		}
		if !empty {
			p.polled++
		}
		p.finishOOB(empty)
		if !p.slot(k).faulted || len(p.oobClosed) != 0 {
			t.Fatal("OOB fence failed to retire")
		}
	}
}
