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
	"fmt"
	"io"
	"net"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/cloudwego/netpoll"
)

func TestHandshakeModeMatrix(t *testing.T) {
	matrix := [3][3]DataMode{
		{DataModeHybrid, DataModeSendOnly, DataModeWriteImmOnly},
		{DataModeSendOnly, DataModeSendOnly, 255},
		{DataModeWriteImmOnly, 255, DataModeWriteImmOnly},
	}
	for i, row := range matrix {
		for j, want := range row {
			for _, localTarget := range []WriteTargetMode{WriteTargetLease, WriteTargetStaticRing} {
				for _, remoteTarget := range []WriteTargetMode{WriteTargetLease, WriteTargetStaticRing} {
					cfg := Config{DataMode: DataMode(i), WriteTargetMode: localTarget}
					peerCfg := Config{DataMode: DataMode(j), WriteTargetMode: remoteTarget}
					peer := HelloFrame{DataMode: peerCfg.DataMode, WriteTargetMode: remoteTarget, Flags: helloFlags(peerCfg)}
					got, target, err := negotiateModes(cfg, peer)
					if want == 255 {
						if !errors.Is(err, netpoll.ErrUnsupported) {
							t.Fatalf("modes (%d,%d) error = %v", i, j, err)
						}
						continue
					}
					wantTarget := WriteTargetLease
					if remoteTarget == WriteTargetStaticRing && localTarget == remoteTarget {
						wantTarget = WriteTargetStaticRing
					}
					if err != nil || got != want || target != wantTarget {
						t.Fatalf("(%d,%d) × (%d,%d) = (%d,%d), %v", i, j, localTarget, remoteTarget, got, target, err)
					}
				}
			}
		}
	}
	cfg := Config{DataMode: DataModeWriteImmOnly, WriteTargetMode: WriteTargetLease}
	peer := HelloFrame{DataMode: DataModeHybrid, WriteTargetMode: WriteTargetStaticRing, Flags: HelloFlagCapWriteRing | HelloFlagCapSend}
	if _, _, err := negotiateModes(cfg, peer); !errors.Is(err, netpoll.ErrUnsupported) {
		t.Errorf("peer cannot downgrade WRITE to Lease: %v", err)
	}
}

func TestHandshakeGIDSelection(t *testing.T) {
	mapped := func(ip string) (a [16]byte) { copy(a[:], net.ParseIP(ip).To16()); return a }
	entries := []GIDEntry{
		{Index: 1, GID: mapped("192.0.2.7")},
		{Index: 2, RoCEv2: true},
		{Index: 3, GID: mapped("2001:db8::1"), RoCEv2: true},
		{Index: 7, GID: mapped("192.0.2.7"), RoCEv2: true},
	}
	for _, tc := range []struct {
		index int
		ip    string
		want  int
	}{
		{-1, "192.0.2.7", 7}, {-1, "192.0.2.8", 3}, {-1, "2001:db8::2", 3}, {1, "192.0.2.7", 1},
	} {
		got, err := selectGID(entries, tc.index, net.ParseIP(tc.ip))
		if err != nil || got.Index != tc.want {
			t.Fatalf("index %d IP %s => %+v, %v", tc.index, tc.ip, got, err)
		}
	}
	for _, i := range []int{-1, 2, 99} {
		if _, err := selectGID(entries[:2], i, nil); err == nil {
			t.Fatalf("accepted no route, index %d", i)
		}
	}
}

func handshakeSockets(t *testing.T) (*net.TCPConn, *net.TCPConn) {
	t.Helper()
	l, err := net.ListenTCP("tcp4", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
	verbsOK(t, err)
	defer l.Close()
	a, err := net.DialTCP("tcp4", nil, l.Addr().(*net.TCPAddr))
	verbsOK(t, err)
	t.Cleanup(func() { _ = a.Close() })
	b, err := l.AcceptTCP()
	verbsOK(t, err)
	t.Cleanup(func() { _ = b.Close() })
	verbsOK(t, a.SetDeadline(time.Now().Add(3*time.Second)))
	return a, b
}

type handshaken struct {
	conn netpoll.Connection
	err  error
}

func runTestServer(t *testing.T, m *Manager, tcp *net.TCPConn) <-chan handshaken {
	t.Helper()
	done := make(chan handshaken, 1)
	go func() {
		c, err := serverHandshake(tcp, newManagerSource(m, nil), time.Time{}, false)
		if err != nil {
			_ = tcp.Close()
		}
		done <- handshaken{c, err}
	}()
	return done
}

type checkedPathBackend struct {
	*FakeVerbs
	// Both maps are populated only by the handshake path, first server then
	// client. The test reads them once both handshakes have completed.
	path map[uint32]QPPath
	psn  map[uint32]uint32
}

func (b *checkedPathBackend) ModifyQPToRTR(q *QP, path QPPath) error {
	b.mu.Lock()
	if n := len(b.qps[q.Number].recvs); n != b.qps[q.Number].rqDepth {
		b.mu.Unlock()
		return fmt.Errorf("RTR before full RQ: %d", n)
	}
	b.path[q.Number] = path
	b.mu.Unlock()
	return b.FakeVerbs.ModifyQPToRTR(q, path)
}

func (b *checkedPathBackend) ModifyQPToRTS(q *QP, psn uint32) error {
	b.mu.Lock()
	b.psn[q.Number] = psn
	b.mu.Unlock()
	return b.FakeVerbs.ModifyQPToRTS(q, psn)
}

func TestHandshakeNegotiatedPathsAndReleasedRing(t *testing.T) {
	b := &checkedPathBackend{FakeVerbs: e2eFabric(t), path: make(map[uint32]QPPath), psn: make(map[uint32]uint32)}
	cfg := e2eConfig(b)
	cfg.DataMode = DataModeWriteImmOnly
	server := e2eManager(t, cfg)
	gid := [16]byte{10: 0xff, 11: 0xff, 12: 127, 15: 1}
	verbsOK(t, b.SetPort(2, PortAttr{Active: true, ActiveMTU: 3, LID: 42}, []GIDEntry{{Index: 9, GID: gid, RoCEv2: true}}))
	cfg.PortNum = 2
	cfg.WriteTargetMode = WriteTargetStaticRing
	cfg.DataMode = DataModeHybrid
	client := e2eManager(t, cfg)
	a, s := handshakeSockets(t)
	peer := runTestServer(t, server, s)
	result, err := clientHandshake(a, newManagerSource(client, nil), time.Time{})
	verbsOK(t, err)
	defer result.Close()
	served := waitForFDTest(t, peer)
	verbsOK(t, served.err)
	defer served.conn.Close()
	for _, c := range []*RDMAConnection{result.(*RDMAConnection), served.conn.(*RDMAConnection)} {
		if c.cfg.DataMode != DataModeWriteImmOnly || c.cfg.WriteTargetMode != WriteTargetLease || c.ring.gen != 0 ||
			c.manager.Stats().StaticRingsInUse != 0 || c.manager.Stats().HandshakesOK != 1 {
			t.Fatalf("connection %d wrong modes/ring/stats: %d %d %+v", c.transport.qp.Number, c.cfg.DataMode, c.cfg.WriteTargetMode, c.manager.Stats())
		}
		path := b.path[c.transport.qp.Number]
		wantGID, wantLID := 0, uint16(42)
		if c.manager == client {
			wantGID, wantLID = 9, 1
		}
		if path.QPN != c.peer.QPN || path.MTU != 3 || path.GIDIndex != wantGID || path.LID != wantLID || path.PSN != b.psn[path.QPN] {
			t.Fatalf("invalid path: %+v peer=%+v", path, c.peer)
		}
	}
}

func TestHandshakeServerRequiresReadyAndNeverSniffsTCP(t *testing.T) {
	cfg := e2eConfig(e2eFabric(t))
	cfg.EnableTCPFallback = true
	m := e2eManager(t, cfg)
	good := HelloFrame{Flags: helloFlags(cfg), QPN: 123, PSN: 1, GID: [16]byte{15: 1}, MTU: 3, RecvSlotSize: recvBlockSize, ReservedCtrlCredits: reservedCtrl, InitialDataRQCredits: 55}
	valid, err := good.encode()
	verbsOK(t, err)
	for _, tc := range []struct {
		name            string
		invalidHeader   bool
		invalidGeometry bool
		badReady        bool
	}{
		{"bad magic", true, false, false}, {"bad QPN", false, true, false}, {"bad ready", false, false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a, s := handshakeSockets(t)
			peer := runTestServer(t, m, s)
			wire := valid
			if tc.invalidHeader {
				copy(wire[:4], "GET ")
			}
			if tc.invalidGeometry {
				wire[8] = 0xff
			}
			for _, part := range [][]byte{wire[:3], wire[3:17], wire[17:]} {
				_, err = a.Write(part)
				verbsOK(t, err)
			}
			if !tc.invalidHeader {
				reply, err := readHello(a)
				verbsOK(t, err)
				if tc.badReady {
					if reply.Status != HelloStatusOK || m.Stats().ActiveConns != 1 {
						t.Fatalf("server not ready to receive RDMA after ServerHello: %+v", reply)
					}
					// Before READY the server must keep the socket for handshake.
					select {
					case <-peer:
						t.Fatal("published before READY")
					default:
					}
					_, err := io.WriteString(a, "RDY2")
					verbsOK(t, err)
				} else if reply.Status != HelloStatusRejectUnsupported {
					t.Fatalf("bad geometry produced status %d", reply.Status)
				}
			}
			got := waitForFDTest(t, peer)
			if got.conn != nil || !errors.Is(got.err, netpoll.ErrUnsupported) {
				t.Fatalf("result %+v", got)
			}
			if stats := m.Stats(); stats.ActiveConns|stats.RXSlotsInUse|stats.HandshakesFallbackTCP != 0 {
				t.Fatal(stats)
			}
		})
	}
	if m.Stats().HandshakesFailed != 3 {
		t.Fatal(m.Stats())
	}
}

func TestHandshakeClientValidatesSelectionBeforeReady(t *testing.T) {
	fabric := e2eFabric(t)
	cfg := e2eConfig(fabric)
	cfg.EnableTCPFallback = true
	cfg.DataMode = DataModeSendOnly
	client := e2eManager(t, cfg)
	for _, tc := range []struct {
		name   string
		change func(*HelloFrame)
	}{
		{"server selected hybrid", func(h *HelloFrame) { h.DataMode = DataModeHybrid }},
		{"server raised MTU", func(h *HelloFrame) { h.MTU = 5 }},
		{"server selected ring", func(h *HelloFrame) { h.WriteTargetMode = WriteTargetStaticRing; h.StaticRingSize = 64 << 10 }},
		{"missing capability", func(h *HelloFrame) { h.Flags &^= HelloFlagCapSend }},
		{"unilateral fallback", func(h *HelloFrame) { h.Status = HelloStatusFallbackTCP; h.Flags &^= HelloFlagAllowTCPFallback }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a, s := handshakeSockets(t)
			done := make(chan error, 1)
			go func() {
				c, err := clientHandshake(a, newManagerSource(client, nil), time.Time{})
				if c != nil {
					_ = c.Close()
				}
				_ = a.Close()
				done <- err
			}()
			hello, err := readHello(s)
			verbsOK(t, err)
			fabric.mu.Lock()
			q := fabric.qps[hello.QPN]
			posted := len(q.recvs)
			state := q.state
			fabric.mu.Unlock()
			if state != qpInit || posted != client.cfg.RQDepth {
				t.Fatalf("ClientHello while state=%d receives=%d", state, posted)
			}
			tc.change(&hello)
			verbsOK(t, writeHello(s, hello))
			if err := waitForFDTest(t, done); !errors.Is(err, netpoll.ErrUnsupported) {
				t.Fatal(err)
			}
			var b [1]byte
			if n, err := s.Read(b[:]); n != 0 || err != io.EOF {
				t.Fatalf("unexpected READY: n=%d, error=%v", n, err)
			}
			if stats := client.Stats(); stats.ActiveConns|stats.RXSlotsInUse|stats.HandshakesFallbackTCP != 0 {
				t.Fatal(stats)
			}
		})
	}
}

type lostPortBackend struct {
	*FakeVerbs
	lost atomic.Bool
}

func (b *lostPortBackend) QueryPort(d *Device, port uint8) (PortAttr, error) {
	if b.lost.Load() {
		return PortAttr{}, syscall.EIO
	}
	return b.FakeVerbs.QueryPort(d, port)
}

func TestHandshakeDeviceFatalFallbackAfterPortAccessLost(t *testing.T) {
	fabric := e2eFabric(t)
	b := &lostPortBackend{FakeVerbs: fabric}
	cfg := e2eConfig(b)
	cfg.EnableTCPFallback = true
	server := e2eManager(t, cfg)
	cfg.Backend = fabric
	client := e2eManager(t, cfg)
	verbsOK(t, fabric.InjectAsyncEvent(server.dev, AsyncEvent{Kind: EventDeviceFatal}))
	awaitTransport(t, "device is unavailable", func() bool {
		server.mu.Lock()
		defer server.mu.Unlock()
		return errors.Is(server.admissionErr, errDeviceUnavailable)
	})
	b.lost.Store(true)
	a, s := handshakeSockets(t)
	done := runTestServer(t, server, s)
	c, err := clientHandshake(a, newManagerSource(client, nil), time.Time{})
	verbsOK(t, err)
	defer c.Close()
	peer := waitForFDTest(t, done)
	verbsOK(t, peer.err)
	defer peer.conn.Close()
	for _, m := range []*Manager{client, server} {
		if stats := m.Stats(); stats.HandshakesFallbackTCP != 1 || stats.ActiveConns != 0 {
			t.Fatal(stats)
		}
	}
}
