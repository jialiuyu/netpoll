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

package rdma

import (
	"time"

	"github.com/cloudwego/netpoll"
)

// Option configures an RDMA event loop.
type Option func(*loopOptions)

type loopOptions struct {
	manager                                *Manager
	cfg                                    *Config
	request                                netpoll.OnRequest
	prepare                                netpoll.OnPrepare
	connect                                netpoll.OnConnect
	disconnect                             netpoll.OnDisconnect
	readTimeout, writeTimeout, idleTimeout time.Duration
}

// WithManager borrows the given manager for accepted RDMA connections.
func WithManager(m *Manager) Option { return func(o *loopOptions) { o.manager = m } }

// WithConfig configures a manager owned by the event loop when no manager is supplied.
func WithConfig(cfg Config) Option { return func(o *loopOptions) { o.cfg = &cfg } }

// WithOnPrepare installs the first callback after the server receives READY.
func WithOnPrepare(f netpoll.OnPrepare) Option { return func(o *loopOptions) { o.prepare = f } }

// WithOnConnect installs the callback invoked after OnPrepare.
func WithOnConnect(f netpoll.OnConnect) Option { return func(o *loopOptions) { o.connect = f } }

// WithOnDisconnect installs the callback invoked when the connection closes.
func WithOnDisconnect(f netpoll.OnDisconnect) Option {
	return func(o *loopOptions) { o.disconnect = f }
}

// WithReadTimeout sets the timeout for reads on accepted connections.
func WithReadTimeout(d time.Duration) Option { return func(o *loopOptions) { o.readTimeout = d } }

// WithWriteTimeout sets the timeout for writes on accepted connections.
func WithWriteTimeout(d time.Duration) Option { return func(o *loopOptions) { o.writeTimeout = d } }

// WithIdleTimeout sets TCP keepalive on the accepted connection's socket.
func WithIdleTimeout(d time.Duration) Option { return func(o *loopOptions) { o.idleTimeout = d } }

type dialOptions struct {
	manager *Manager
	cfg     *Config
}

// DialOption configures an RDMA dialer.
type DialOption func(*dialOptions)

// WithDialManager borrows m for outbound RDMA connections.
func WithDialManager(m *Manager) DialOption {
	return func(o *dialOptions) { o.manager = m; o.cfg = nil }
}

// WithDialConfig selects a lazily opened manager for outbound RDMA connections.
func WithDialConfig(cfg Config) DialOption {
	return func(o *dialOptions) { o.cfg = &cfg; o.manager = nil }
}
