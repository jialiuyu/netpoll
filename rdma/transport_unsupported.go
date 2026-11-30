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

package rdma

import (
	"context"
	"net"
	"time"

	"github.com/cloudwego/netpoll"
)

// DefaultManager requires a supported completion poller.
func DefaultManager() (*Manager, error) { return nil, errBackendUnavailable }

// RDMAListener preserves the net.Listener API on unsupported platforms.
type RDMAListener struct{}

func CreateListener(string, string) (net.Listener, error) { return nil, errBackendUnavailable }
func (*RDMAListener) Accept() (net.Conn, error)           { return nil, errBackendUnavailable }
func (*RDMAListener) Close() error                        { return nil }
func (*RDMAListener) Addr() net.Addr                      { return nil }

// RDMAEventLoop preserves the netpoll.EventLoop API on unsupported platforms.
type RDMAEventLoop struct{}

func NewEventLoop(netpoll.OnRequest, ...Option) (netpoll.EventLoop, error) {
	return nil, errBackendUnavailable
}
func (*RDMAEventLoop) Serve(net.Listener) error       { return errBackendUnavailable }
func (*RDMAEventLoop) Shutdown(context.Context) error { return nil }

// RDMADialer reports the platform error on the first dial.
type RDMADialer struct{}

func NewDialer(...DialOption) netpoll.Dialer { return &RDMADialer{} }
func (*RDMADialer) DialTimeout(string, string, time.Duration) (net.Conn, error) {
	return nil, errBackendUnavailable
}

func (*RDMADialer) DialConnection(string, string, time.Duration) (netpoll.Connection, error) {
	return nil, errBackendUnavailable
}
