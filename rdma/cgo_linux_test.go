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

//go:build linux && rdma

package rdma

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/cloudwego/netpoll"
)

// Discover the fixture through sysfs independently of QueryGIDs. The OOB
// listener binds the same address as the selected RoCEv2 GID on this host.
type nativeTarget struct {
	device string
	port   uint8
	index  int
	ip     netip.Addr
	host   string
}

func nativeTestTarget(tb testing.TB) nativeTarget {
	tb.Helper()
	device, port, ip := os.Getenv("NETPOLL_RDMA_DEVICE"), os.Getenv("NETPOLL_RDMA_PORT"), os.Getenv("NETPOLL_RDMA_IP")
	required := os.Getenv("NETPOLL_RDMA_REQUIRED") == "1" || device != "" || port != "" || ip != ""
	if _, err := DefaultVerbsBackend(); err != nil {
		if required {
			tb.Fatal(err)
		}
		tb.Skipf("native backend unavailable: %v", err)
	}
	local, err := net.InterfaceAddrs()
	if err != nil {
		tb.Fatal(err)
	}
	localIPs := make(map[netip.Addr]bool)
	for _, addr := range local {
		if ipnet, ok := addr.(*net.IPNet); ok {
			if a, ok := netip.AddrFromSlice(ipnet.IP); ok {
				localIPs[a.Unmap()] = true
			}
		}
	}
	entries, err := filepath.Glob("/sys/class/infiniband/*/ports/*/gid_attrs/types/*")
	if err != nil {
		tb.Fatal(err)
	}
	var selected nativeTarget
	for _, entry := range entries {
		types := filepath.Dir(entry)
		portDir := filepath.Dir(filepath.Dir(types))
		name := filepath.Base(filepath.Dir(filepath.Dir(portDir)))
		number := filepath.Base(portDir)
		if device != "" && name != device || port != "" && port != number {
			continue
		}
		state, err := os.ReadFile(filepath.Join(portDir, "state"))
		if err != nil {
			tb.Fatal(err)
		}
		if !strings.HasPrefix(string(state), "4:") {
			continue
		}
		typ, err := os.ReadFile(entry)
		if err != nil || strings.TrimSpace(string(typ)) != "RoCE v2" {
			continue
		}
		slot := filepath.Base(entry)
		id, err := os.ReadFile(filepath.Join(portDir, "gids", slot))
		if err != nil {
			continue
		}
		addr, err := netip.ParseAddr(strings.TrimSpace(string(id)))
		if err != nil {
			continue
		}
		addr = addr.Unmap()
		if addr.IsUnspecified() || !localIPs[addr] {
			continue
		}
		host := addr.String()
		if addr.Is6() && addr.IsLinkLocalUnicast() {
			iface, err := os.ReadFile(filepath.Join(portDir, "gid_attrs", "ndevs", slot))
			if err != nil || len(strings.TrimSpace(string(iface))) == 0 {
				continue
			}
			host = addr.WithZone(strings.TrimSpace(string(iface))).String()
		}
		if ip != "" && ip != host && ip != addr.String() {
			continue
		}
		p, err := strconv.ParseUint(number, 10, 8)
		if err != nil {
			tb.Fatal(err)
		}
		index, err := strconv.Atoi(slot)
		if err != nil {
			tb.Fatal(err)
		}
		selected = nativeTarget{name, uint8(p), index, addr, host}
		if addr.Is4() {
			break
		}
	}
	if !selected.ip.IsValid() {
		msg := fmt.Sprintf("no active local RoCEv2 GID matches device=%q port=%q IP=%q", device, port, ip)
		if required {
			tb.Fatal(msg)
		}
		tb.Skip(msg)
	}
	tb.Logf("native RoCEv2 device=%s port=%d GID[%d]=%s", selected.device, selected.port, selected.index, selected.host)
	return selected
}

func (target nativeTarget) config(mode DataMode, dest WriteTargetMode) Config {
	cfg := e2eConfig(nil)
	cfg.DeviceName, cfg.PortNum = target.device, target.port
	cfg.DataMode, cfg.WriteTargetMode = mode, dest
	cfg = cfg.withDefaults()
	// Exercise automatic IPv4-mapped GID selection; an IPv6-only fixture
	// explicitly selects its sysfs GID, including the interface for link-local.
	if !target.ip.Is4() {
		cfg.GIDIndex = target.index
	}
	return cfg
}

func nativePair(tb testing.TB, target nativeTarget, mode DataMode, dest WriteTargetMode, onRequest netpoll.OnRequest) (*RDMAConnection, *RDMAConnection) {
	tb.Helper()
	cfg := target.config(mode, dest)
	client, server := e2eManager(tb, cfg), e2eManager(tb, cfg)
	connected := make(chan *RDMAConnection, 1)
	addr, _ := serveE2EAt(tb, target.host, onRequest, WithManager(server), WithReadTimeout(10*time.Second), WithWriteTimeout(10*time.Second), WithOnConnect(func(ctx context.Context, c netpoll.Connection) context.Context {
		rc, _ := c.(*RDMAConnection)
		connected <- rc
		return ctx
	}))
	c, err := NewDialer(WithDialManager(client)).DialConnection("rdma", addr, 5*time.Second)
	if err != nil {
		tb.Fatal(err)
	}
	tb.Cleanup(func() {
		if err := c.Close(); err != nil {
			tb.Error(err)
		}
	})
	a, ok := c.(*RDMAConnection)
	if !ok {
		tb.Fatal("client negotiated TCP instead of RDMA")
	}
	var b *RDMAConnection
	select {
	case b = <-connected:
		if b == nil {
			tb.Fatal("server negotiated TCP instead of RDMA")
		}
	case <-time.After(5 * time.Second):
		tb.Fatal("server did not finish READY")
	}
	for _, rc := range []*RDMAConnection{a, b} {
		if _, fake := rc.manager.backend.(*FakeVerbs); fake {
			tb.Fatal("native test opened FakeVerbs")
		}
		if gid := netip.AddrFrom16(rc.peer.GID).Unmap(); gid != target.ip {
			tb.Fatalf("peer advertised GID %s, want %s", gid, target.ip)
		}
		if rc.cfg.DataMode != mode || rc.cfg.WriteTargetMode != dest {
			tb.Fatalf("negotiated modes %d/%d, want %d/%d", rc.cfg.DataMode, rc.cfg.WriteTargetMode, mode, dest)
		}
		if err := rc.SetReadTimeout(10 * time.Second); err != nil {
			tb.Fatal(err)
		}
		if err := rc.SetWriteTimeout(10 * time.Second); err != nil {
			tb.Fatal(err)
		}
	}
	return a, b
}

var nativeModes = []struct {
	name string
	data DataMode
}{
	{"Hybrid", DataModeHybrid}, {"SendOnly", DataModeSendOnly}, {"WriteImmOnly", DataModeWriteImmOnly},
}

var nativeDestinations = []struct {
	name   string
	target WriteTargetMode
}{
	{"Lease", WriteTargetLease}, {"StaticRing", WriteTargetStaticRing},
}

func TestNativeDataPlaneMatrix(t *testing.T) {
	target := nativeTestTarget(t)
	for _, mode := range nativeModes {
		for _, dest := range nativeDestinations {
			t.Run(mode.name+"/"+dest.name, func(t *testing.T) {
				a, b := nativePair(t, target, mode.data, dest.target, nil)
				for _, n := range matrixPayloadSizes {
					t.Run(strconv.Itoa(n), func(t *testing.T) { checkDataPlaneSize(t, a, b, n) })
				}
				for _, rc := range []*RDMAConnection{a, b} {
					if s := rc.manager.Stats(); s.HandshakesOK != 1 || s.HandshakesFallbackTCP|s.RNRErrors|s.CQEsError|s.AsyncErrors != 0 {
						t.Fatalf("unexpected transport counters: %+v", s)
					}
				}
			})
		}
	}
}

func TestNativeMixedRPCEchoAndBatchedShutdown(t *testing.T) {
	target := nativeTestTarget(t)
	cfg := target.config(DataModeHybrid, WriteTargetLease)
	testMixedRPCEchoAndBatchedShutdown(t, target.host, func(t *testing.T) (*Manager, *Manager) {
		return e2eManager(t, cfg), e2eManager(t, cfg)
	})
}

func TestNativeReadTimeoutThenOrderedFIN(t *testing.T) {
	target := nativeTestTarget(t)
	a, b := nativePair(t, target, DataModeSendOnly, WriteTargetLease, nil)
	if err := b.SetReadTimeout(25 * time.Millisecond); err != nil {
		t.Fatal(err)
	}
	if _, err := b.Reader().Next(1); !errors.Is(err, netpoll.ErrReadTimeout) || !b.IsHealthyForReuse() {
		t.Fatalf("idle stream read: %v", err)
	}
	if err := b.SetReadTimeout(3 * time.Second); err != nil {
		t.Fatal(err)
	}
	if _, err := a.Write([]byte("tail")); err != nil {
		t.Fatal(err)
	}
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}
	if tail, err := b.Reader().ReadString(4); tail != "tail" || err != nil {
		t.Fatalf("tail %q, err %v", tail, err)
	}
	if _, err := b.Reader().Next(1); !errors.Is(err, netpoll.ErrEOF) {
		t.Fatalf("ordered FIN: %v", err)
	}
}

// The connection owner appends a zero-byte signaled WRITE to fence an
// unsignaled prefix. The peer must neither spend a receive WQE nor see a CQE.
func TestNativeZeroByteWriteFence(t *testing.T) {
	target := nativeTestTarget(t)
	a, b := nativePair(t, target, DataModeSendOnly, WriteTargetLease, nil)
	if _, err := a.Write([]byte("x")); err != nil {
		t.Fatal(err)
	}
	if got, err := b.Reader().ReadByte(); err != nil || got != 'x' {
		t.Fatalf("payload %q: %v", got, err)
	}
	f := &a.flow
	f.sqMu.Lock()
	unsignaled := f.next > f.retired && f.signaled == 0
	f.sqMu.Unlock()
	if !unsignaled {
		t.Fatal("test did not leave an unsignaled SQ prefix")
	}
	beforeA, beforeB := a.manager.Stats(), b.manager.Stats()
	if err := a.transport.poller.call(func() error { a.stopPosting(false); return nil }); err != nil {
		t.Fatal(err)
	}
	awaitTransport(t, "native zero-byte WRITE completion", func() bool {
		f.sqMu.Lock()
		defer f.sqMu.Unlock()
		return f.next == f.retired
	})
	afterA, afterB := a.manager.Stats(), b.manager.Stats()
	if afterA.CQEsSend != beforeA.CQEsSend+1 || afterA.CQEsError|afterA.CQEsFlushErr|afterA.RNRErrors != 0 ||
		afterB.CQEsRecv != beforeB.CQEsRecv || afterB.CQEsWriteImm != beforeB.CQEsWriteImm {
		t.Fatalf("zero-byte WRITE: local=%+v, remote=%+v", afterA, afterB)
	}
}

func TestNativeConcurrentCloseDevice(t *testing.T) {
	target := nativeTestTarget(t)
	b, err := DefaultVerbsBackend()
	if err != nil {
		t.Fatal(err)
	}
	dev, err := b.OpenDevice(target.device)
	if err != nil {
		t.Fatal(err)
	}
	start := make(chan struct{})
	results := make(chan error, 2)
	for i := 0; i < 2; i++ {
		go func() { <-start; results <- b.CloseDevice(dev) }()
	}
	close(start)
	one, two := waitForFDTest(t, results), waitForFDTest(t, results)
	if !(one == nil && errors.Is(two, syscall.EINVAL) || two == nil && errors.Is(one, syscall.EINVAL)) {
		t.Fatalf("concurrent device close: %v, %v", one, two)
	}
}

func TestNativeControlPlane(t *testing.T) {
	target := nativeTestTarget(t)
	b, err := DefaultVerbsBackend()
	if err != nil {
		t.Fatal(err)
	}
	dev, err := b.OpenDevice(target.device)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := b.CloseDevice(dev); err != nil {
			t.Error(err)
		}
	})
	pd, err := b.AllocPD(dev)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := b.DeallocPD(pd); err != nil {
			t.Error(err)
		}
	})
	heap := make([]byte, 4096)
	if mr, err := b.RegisterMR(pd, heap, AccessLocalWrite); err == nil {
		_ = b.DeregisterMR(mr)
		t.Fatal("registered Go heap memory")
	}
	port, err := b.QueryPort(dev, target.port)
	if err != nil || !port.Active || port.ActiveMTU == 0 {
		t.Fatalf("QueryPort: %+v, %v", port, err)
	}
	gids, err := b.QueryGIDs(dev, target.port)
	if err != nil {
		t.Fatal(err)
	}
	entry, err := selectGID(gids, target.index, nil)
	if err != nil || !entry.RoCEv2 || netip.AddrFrom16(entry.GID).Unmap() != target.ip {
		t.Fatalf("native GID differs from sysfs: %+v, %v", entry, err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	started := make(chan struct{})
	done := make(chan error, 1)
	go func() {
		close(started)
		for {
			_, err := b.NextAsyncEvent(ctx, dev)
			if err != nil {
				done <- err
				return
			}
		}
	}()
	<-started
	select {
	case err := <-done:
		t.Fatalf("async reader exited before cancellation: %v", err)
	case <-time.After(20 * time.Millisecond):
	}
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("cancelled async event wait: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("cancel did not wake async event wait")
	}
}

// Measure complete framed RPC round trips on the same RDMA device. Setup,
// warmup, payload generation and byte-for-byte validation are outside timing.
func BenchmarkNativeEcho(b *testing.B) {
	target := nativeTestTarget(b)
	for _, mode := range nativeModes {
		for _, dest := range nativeDestinations {
			for _, size := range []int{64, 64 << 10, 1 << 20} {
				b.Run(fmt.Sprintf("%s/%s/%dB", mode.name, dest.name, size), func(b *testing.B) {
					c, _ := nativePair(b, target, mode.data, dest.target, echoRPC)
					msg := make([]byte, size)
					for i := range msg {
						msg[i] = byte(i)
					}
					binary.BigEndian.PutUint32(msg, uint32(size))
					var echo []byte
					rpc := func() {
						if n, err := c.Write(msg); err != nil || n != size {
							b.Fatalf("write %d/%d: %v", n, size, err)
						}
						buf, err := c.Reader().Next(size)
						if err != nil {
							b.Fatal(err)
						}
						echo = buf
					}
					finish := func(check bool) {
						match := !check || bytes.Equal(echo, msg)
						if err := c.Reader().Release(); err != nil {
							b.Fatal(err)
						}
						if !match {
							b.Fatal("RPC response differs")
						}
					}
					rpc()
					finish(true)
					before := c.manager.Stats()
					b.SetBytes(int64(size)) // application request bytes per round trip
					b.ReportAllocs()
					b.ResetTimer()
					for i := 0; i < b.N; i++ {
						rpc()
						last := i+1 == b.N
						if last {
							b.StopTimer()
						}
						finish(last)
					}
					after := c.manager.Stats()
					b.ReportMetric(float64(after.SendPackets-before.SendPackets)/float64(b.N), "SEND/op")
					b.ReportMetric(float64(after.WriteWRsTotal-before.WriteWRsTotal)/float64(b.N), "WRITE-WR/op")
				})
			}
		}
	}
}
