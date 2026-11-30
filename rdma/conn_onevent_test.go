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
	"fmt"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/cloudwego/netpoll"
)

func TestConnectionCallbackOrderAndReentrantClose(t *testing.T) {
	a, b := connectTestPair(t, Config{})
	type contextKey struct{}
	var mu sync.Mutex
	var order []string
	mark := func(name string) { mu.Lock(); order = append(order, name); mu.Unlock() }
	if err := b.AddCloseCallback(func(c netpoll.Connection) error { mark("close"); return c.Close() }); err != nil {
		t.Fatal(err)
	}
	b.activateCallbacks(func(c netpoll.Connection) context.Context {
		mark("prepare")
		return context.WithValue(context.Background(), contextKey{}, 1)
	}, func(ctx context.Context, c netpoll.Connection) context.Context {
		if ctx.Value(contextKey{}) != 1 {
			t.Error("lost prepare context")
		}
		mark("connect")
		return context.WithValue(ctx, contextKey{}, 2)
	}, func(ctx context.Context, c netpoll.Connection) error {
		if ctx.Value(contextKey{}) != 2 {
			t.Error("lost connect context")
		}
		mark("request")
		if _, err := c.Reader().ReadByte(); err != nil {
			t.Error(err)
		}
		if err := c.Close(); err != nil {
			t.Error(err)
		}
		mark("request-return")
		return nil
	}, func(ctx context.Context, c netpoll.Connection) {
		mark("disconnect")
		if c.IsActive() || ctx.Value(contextKey{}) != 2 {
			t.Error("disconnect state")
		}
	})
	if _, err := a.Write([]byte{1}); err != nil {
		t.Fatal(err)
	}
	select {
	case <-b.callbacksDone:
	case <-time.After(3 * time.Second):
		t.Fatal("close from OnRequest deadlocked")
	}
	mu.Lock()
	defer mu.Unlock()
	if !reflect.DeepEqual(order, []string{"prepare", "connect", "request", "request-return", "disconnect", "close"}) {
		t.Fatal(order)
	}
}

func TestConnectionPeerFINClosesCallbackStreamAfterLastRequest(t *testing.T) {
	for _, data := range []string{"", "last request"} {
		t.Run(fmt.Sprintf("bytes%d", len(data)), func(t *testing.T) {
			a, b := connectTestPair(t, Config{})
			var seen strings.Builder
			b.activateCallbacks(nil, nil, func(_ context.Context, c netpoll.Connection) error {
				part, err := c.Reader().ReadString(c.Reader().Len())
				seen.WriteString(part)
				return err
			}, func(context.Context, netpoll.Connection) {})
			if _, err := a.Write([]byte(data)); err != nil {
				t.Fatal(err)
			}
			if err := a.Close(); err != nil {
				t.Fatal(err)
			}
			select {
			case <-b.callbacksDone:
				if b.IsActive() || seen.String() != data {
					t.Fatal("disconnect before final request", seen.String())
				}
			case <-time.After(time.Second):
				t.Fatal("peer FIN did not disconnect callback stream")
			}
		})
	}
}

func TestConnectionOverridesDefaultOnRequest(t *testing.T) {
	for _, stage := range []string{"OnPrepare", "OnConnect"} {
		t.Run(stage, func(t *testing.T) {
			a, b := connectTestPair(t, Config{})
			if _, err := a.Write([]byte{42}); err != nil {
				t.Fatal(err)
			}
			awaitTransport(t, "payload before activation", func() bool { return b.Reader().Len() == 1 })
			called := make(chan string, 1)
			handler := func(name string) netpoll.OnRequest {
				return func(_ context.Context, c netpoll.Connection) error {
					if _, err := c.Reader().ReadByte(); err != nil {
						return err
					}
					called <- name
					return nil
				}
			}
			b.activateCallbacks(func(c netpoll.Connection) context.Context {
				if stage == "OnPrepare" {
					if err := c.SetOnRequest(handler(stage)); err != nil {
						t.Error(err)
					}
				}
				return context.Background()
			}, func(ctx context.Context, c netpoll.Connection) context.Context {
				if stage == "OnConnect" {
					if err := c.SetOnRequest(handler(stage)); err != nil {
						t.Error(err)
					}
				}
				return ctx
			}, handler("default"), nil)
			select {
			case got := <-called:
				if got != stage {
					t.Fatalf("dispatched to %s handler, want %s", got, stage)
				}
			case <-time.After(time.Second):
				t.Fatal("buffered input did not reach OnRequest")
			}
		})
	}
}

func TestConnectionNilCallbacksAreNoOps(t *testing.T) {
	a, b := connectTestPair(t, Config{})
	closeCalled := make(chan struct{})
	if err := b.AddCloseCallback(func(netpoll.Connection) error { close(closeCalled); return nil }); err != nil {
		t.Fatal(err)
	}
	b.activateCallbacks(nil, nil, func(_ context.Context, c netpoll.Connection) error {
		if _, err := c.Reader().ReadByte(); err != nil {
			return err
		}
		return c.Close()
	}, nil)
	checkNil := func() {
		t.Helper()
		if err := b.SetOnRequest(nil); err != nil {
			t.Error(err)
		}
		if err := b.AddCloseCallback(nil); err != nil {
			t.Error(err)
		}
	}
	checkNil()
	if _, err := a.Write([]byte{42}); err != nil {
		t.Fatal(err)
	}
	select {
	case <-closeCalled:
	case <-time.After(time.Second):
		t.Fatal("nil registration displaced an existing callback")
	}
	checkNil()
}

func TestConnectionFINBeforePrepareStillCallsConnect(t *testing.T) {
	a, b := connectTestPair(t, Config{})
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}
	awaitTransport(t, "FIN before activation", b.finSeen.Load)
	connected := false
	b.activateCallbacks(func(c netpoll.Connection) context.Context {
		if err := c.SetOnRequest(func(context.Context, netpoll.Connection) error { return nil }); err != nil {
			t.Error(err)
		}
		return context.Background()
	}, func(ctx context.Context, _ netpoll.Connection) context.Context {
		connected = true
		return ctx
	}, nil, nil)
	if !connected {
		t.Fatal("pending FIN interrupted callback activation")
	}
	select {
	case <-b.callbacksDone:
	case <-time.After(time.Second):
		t.Fatal("pending FIN did not retire the connection after activation")
	}
}
