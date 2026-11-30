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
	"net"
	"sync"
	"time"

	"github.com/cloudwego/netpoll"
)

// RDMAListener accepts TCP control sockets and exposes negotiated connections.
type RDMAListener struct {
	tcp *net.TCPListener

	mu      sync.Mutex
	started bool
	direct  bool
	err     error
	pending map[*net.TCPConn]struct{}
	ready   chan netpoll.Connection
	stopped chan struct{}
	done    chan struct{}
}

// CreateListener binds the TCP control endpoint for the "rdma" network.
func CreateListener(network, addr string) (net.Listener, error) {
	if network != "rdma" {
		return nil, netpoll.Exception(netpoll.ErrUnsupported, network)
	}
	tcpAddr, err := net.ResolveTCPAddr("tcp", addr)
	if err != nil {
		return nil, err
	}
	tcp, err := net.ListenTCP("tcp", tcpAddr)
	if err != nil {
		return nil, err
	}
	return &RDMAListener{tcp: tcp, pending: make(map[*net.TCPConn]struct{}), ready: make(chan netpoll.Connection), stopped: make(chan struct{}), done: make(chan struct{})}, nil
}

func (l *RDMAListener) Addr() net.Addr { return l.tcp.Addr() }

// Accept uses the shared default manager for stand-alone callers. Serve supplies
// the event loop's manager and takes exclusive ownership of this listener.
func (l *RDMAListener) Accept() (net.Conn, error) {
	if err := l.start(nil, nil); err != nil {
		return nil, err
	}
	select {
	case c := <-l.ready:
		return c, nil
	case <-l.stopped:
		l.mu.Lock()
		defer l.mu.Unlock()
		return nil, l.err
	}
}

func (l *RDMAListener) start(src *managerSource, publish func(netpoll.Connection)) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.err != nil {
		return l.err
	}
	if l.started {
		if l.direct && publish == nil {
			return nil
		}
		return netpoll.Exception(netpoll.ErrConcurrentAccess, "RDMA listener already serving")
	}
	l.started = true
	l.direct = publish == nil
	if l.direct {
		src = newManagerSource(nil, nil)
		publish = func(c netpoll.Connection) {
			select {
			case l.ready <- c:
			case <-l.stopped:
				_ = c.Close()
			}
		}
	}
	go l.run(src, publish)
	return nil
}

const (
	handshakeWorkers = 32
	handshakeBacklog = 512
)

type handshakeJob struct {
	tcp      *net.TCPConn
	deadline time.Time
}

func (l *RDMAListener) run(src *managerSource, publish func(netpoll.Connection)) {
	jobs := make(chan handshakeJob, handshakeBacklog)
	timeout := src.config().HandshakeTimeout
	var workers sync.WaitGroup
	for i := 0; i < handshakeWorkers; i++ {
		workers.Add(1)
		go func() {
			defer workers.Done()
			for job := range jobs {
				var c netpoll.Connection
				if time.Now().Before(job.deadline) {
					select {
					case <-l.stopped:
					default:
						c, _ = serverHandshake(job.tcp, src, job.deadline, !l.direct)
					}
				}
				l.mu.Lock()
				delete(l.pending, job.tcp)
				stopped := l.err != nil
				l.mu.Unlock()
				if c == nil {
					_ = job.tcp.Close()
					continue
				}
				if stopped {
					_ = c.Close()
					continue
				}
				publish(c)
			}
		}()
	}
	for {
		tcp, err := l.tcp.AcceptTCP()
		if err != nil {
			l.stop(err)
			break
		}
		job := handshakeJob{tcp: tcp, deadline: time.Now().Add(timeout)}
		l.mu.Lock()
		if l.err == nil {
			select {
			case jobs <- job:
				l.pending[tcp] = struct{}{}
				l.mu.Unlock()
				continue
			default:
			}
		}
		l.mu.Unlock()
		// Backpressure applies to new handshakes, never to the accept loop.
		_ = tcp.Close()
	}
	close(jobs)
	workers.Wait()
	close(l.done)
}

func (l *RDMAListener) Close() error { return l.stop(net.ErrClosed) }

func (l *RDMAListener) stop(reason error) error {
	l.mu.Lock()
	if l.err != nil {
		l.mu.Unlock()
		return net.ErrClosed
	}
	l.err = reason
	close(l.stopped)
	if !l.started {
		close(l.done)
	}
	pending := make([]*net.TCPConn, 0, len(l.pending))
	for tcp := range l.pending {
		pending = append(pending, tcp)
	}
	l.mu.Unlock()
	err := l.tcp.Close()
	for _, tcp := range pending {
		_ = tcp.Close()
	}
	return err
}
