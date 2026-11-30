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

//go:build linux || darwin || freebsd || netbsd || openbsd || dragonfly

package rdma

import (
	"bytes"
	"context"
	"errors"
	"syscall"
	"testing"
	"time"

	"golang.org/x/sys/unix"
)

func verbsOK(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

type fakeEndpoint struct {
	pd *PD
	cq *CQ
	qp *QP
}

type fakePair struct {
	b    *FakeVerbs
	dev  *Device
	a, z fakeEndpoint
}

func newFakePair(t *testing.T, sq, rq, cqDepth int) *fakePair {
	t.Helper()
	b := NewFakeVerbs()
	d, err := b.OpenDevice("")
	verbsOK(t, err)
	t.Cleanup(func() { verbsOK(t, b.CloseDevice(d)) })
	endpoint := func() fakeEndpoint {
		pd, err := b.AllocPD(d)
		verbsOK(t, err)
		t.Cleanup(func() { verbsOK(t, b.DeallocPD(pd)) })
		cq, err := b.CreateCQ(d, cqDepth, 0)
		verbsOK(t, err)
		t.Cleanup(func() {
			n, err := b.DrainCompEvents(cq)
			verbsOK(t, err)
			verbsOK(t, b.AckCQEvents(cq, n))
			verbsOK(t, b.DestroyCQ(cq))
		})
		qp, err := b.CreateQP(pd, cq, sq, rq)
		verbsOK(t, err)
		t.Cleanup(func() {
			verbsOK(t, b.ModifyQPToError(qp))
			verbsOK(t, b.DestroyQP(qp))
		})
		return fakeEndpoint{pd, cq, qp}
	}
	return &fakePair{b, d, endpoint(), endpoint()}
}

func (p *fakePair) ready(t *testing.T) {
	t.Helper()
	for _, e := range []fakeEndpoint{p.a, p.z} {
		verbsOK(t, p.b.ModifyQPToInit(e.qp, 1))
	}
	verbsOK(t, p.b.ModifyQPToRTR(p.a.qp, QPPath{QPN: p.z.qp.Number}))
	verbsOK(t, p.b.ModifyQPToRTR(p.z.qp, QPPath{QPN: p.a.qp.Number}))
	for _, e := range []fakeEndpoint{p.a, p.z} {
		verbsOK(t, p.b.ModifyQPToRTS(e.qp, 0))
	}
}

func (p *fakePair) region(t *testing.T, pd *PD, buf []byte, access AccessFlags) *MR {
	t.Helper()
	m, err := p.b.RegisterMR(pd, buf, access)
	verbsOK(t, err)
	t.Cleanup(func() { verbsOK(t, p.b.DeregisterMR(m)) })
	return m
}

func (p *fakePair) recv(t *testing.T, ep fakeEndpoint, wr ...RecvWRDesc) {
	t.Helper()
	n, err := p.b.PostRecvBatch(ep.qp, wr)
	verbsOK(t, err)
	if n != len(wr) {
		t.Fatalf("posted %d receives, want %d", n, len(wr))
	}
}

func (p *fakePair) send(t *testing.T, wr ...SendWRDesc) {
	t.Helper()
	n, err := p.b.PostSendChain(p.a.qp, wr)
	verbsOK(t, err)
	if n != len(wr) {
		t.Fatalf("posted %d sends, want %d", n, len(wr))
	}
}

func (p *fakePair) poll(t *testing.T, cq *CQ) []WC {
	t.Helper()
	out := make([]WC, 32)
	n, err := p.b.PollCQBatch(cq, out)
	verbsOK(t, err)
	return out[:n]
}

func wantWC(t *testing.T, wc []WC, id uint64, op WCOpcode, status WCStatus) WC {
	t.Helper()
	if len(wc) != 1 || wc[0].WRID != id || wc[0].Opcode != op || wc[0].Status != status {
		t.Fatalf("WC = %+v, want id %d op %d status %d", wc, id, op, status)
	}
	return wc[0]
}

func TestFakeQPStateAndRetries(t *testing.T) {
	p := newFakePair(t, 4, 4, 8)
	if _, err := p.b.PostRecvBatch(p.z.qp, []RecvWRDesc{{}}); err == nil {
		t.Fatal("RESET accepted receive")
	}
	if err := p.b.ModifyQPToRTS(p.a.qp, 0); err == nil {
		t.Fatal("RESET skipped to RTS")
	}
	verbsOK(t, p.b.ModifyQPToInit(p.a.qp, 1))
	verbsOK(t, p.b.ModifyQPToInit(p.z.qp, 1))
	p.recv(t, p.z, RecvWRDesc{WRID: 77})
	verbsOK(t, p.b.ModifyQPToRTR(p.a.qp, QPPath{QPN: p.z.qp.Number}))
	if _, err := p.b.PostSendChain(p.a.qp, []SendWRDesc{{}}); err == nil {
		t.Fatal("RTR accepted send")
	}
	verbsOK(t, p.b.ModifyQPToRTS(p.a.qp, 0))
	p.send(t, SendWRDesc{WRID: 1, Opcode: WRSend})
	wantWC(t, p.poll(t, p.a.cq), 1, WCSend, RetryExcErr)
	if n := p.b.RNRCount(); n != 0 {
		t.Fatalf("RNRCount=%d", n)
	}
	if _, err := p.b.PostSendChain(p.a.qp, []SendWRDesc{{}}); err == nil {
		t.Fatal("failed QP accepted send")
	}
}

func TestFakeWriteChainAndReceiveOpcodes(t *testing.T) {
	p := newFakePair(t, 8, 8, 16)
	p.ready(t)
	dst := make([]byte, 8)
	remote := p.region(t, p.z.pd, dst, AccessLocalWrite|AccessRemoteWrite)
	slot := bytes.Repeat([]byte{'?'}, 8)
	rq := p.region(t, p.z.pd, slot, AccessLocalWrite)
	source := []byte("12345678")
	src := p.region(t, p.a.pd, source, 0)
	for id := uint64(1); id <= 3; id++ {
		p.recv(t, p.z, RecvWRDesc{id, SGE{Addr: rq.Addr, LKey: rq.LKey, Length: 8}})
	}
	w := SendWRDesc{WRID: 11, Opcode: WRWrite, Local: SGE{Addr: src.Addr, LKey: src.LKey, Length: 5}, RemoteAddr: remote.Addr, RKey: remote.RKey}
	tail := SendWRDesc{WRID: 12, Opcode: WRWriteWithImm, Inline: source[5:], RemoteAddr: remote.Addr + 5, RKey: remote.RKey, ImmData: 0xdeadbeef, Signaled: true}
	p.send(t, w, tail)
	c := wantWC(t, p.poll(t, p.z.cq), 1, WCRecvRDMAWithImm, WCSuccess)
	if c.ByteLen != 3 || c.ImmData != 0xdeadbeef || !c.WithImm || string(slot) != "????????" || string(dst) != "12345678" {
		t.Fatalf("wc=%+v slot=%q dst=%q", c, slot, dst)
	}
	wantWC(t, p.poll(t, p.a.cq), 12, WCRDMAWrite, WCSuccess)
	p.send(t, SendWRDesc{Opcode: WRSend, Inline: []byte("abc")}, SendWRDesc{Opcode: WRSendWithImm, Inline: []byte("def"), ImmData: 100})
	recv := p.poll(t, p.z.cq)
	if len(recv) != 2 || recv[0].WRID != 2 || recv[0].WithImm || recv[1].WRID != 3 || !recv[1].WithImm || recv[1].ImmData != 100 || string(slot) != "def?????" {
		t.Fatalf("recv=%+v slot=%q", recv, slot)
	}
	if p.b.RNRCount() != 0 || len(p.poll(t, p.a.cq)) != 0 {
		t.Fatal("unexpected RNR or unsignaled send CQE")
	}
}

func TestFakeWriteProtection(t *testing.T) {
	for _, reason := range []string{"wrong-key", "out-of-range", "wrap", "wrong-pd", "local-only", "bad-lkey"} {
		t.Run(reason, func(t *testing.T) {
			p := newFakePair(t, 2, 2, 4)
			p.ready(t)
			buf := []byte("safe")
			pd := p.z.pd
			access := AccessLocalWrite | AccessRemoteWrite
			if reason == "wrong-pd" {
				pd = p.a.pd
			}
			if reason == "local-only" {
				access = AccessLocalWrite
			}
			mr := p.region(t, pd, buf, access)
			send := SendWRDesc{WRID: 1, Opcode: WRWrite, Inline: []byte("oops"), RKey: mr.RKey, RemoteAddr: mr.Addr}
			status := WCRemoteAccessErr
			switch reason {
			case "wrong-key":
				send.RKey = 0
			case "out-of-range":
				send.RemoteAddr++
			case "wrap":
				send.RemoteAddr = ^uint64(0)
			case "bad-lkey":
				send.Inline = nil
				send.Local = SGE{Length: 4}
				status = WCLocalProtectionErr
			}
			p.send(t, send)
			wantWC(t, p.poll(t, p.a.cq), 1, WCRDMAWrite, status)
			if string(buf) != "safe" || len(p.poll(t, p.z.cq)) != 0 {
				t.Fatal("failed write mutated receiver")
			}
		})
	}
}

func TestFakeRNR(t *testing.T) {
	for _, op := range []WROpcode{WRSend, WRSendWithImm, WRWriteWithImm} {
		p := newFakePair(t, 2, 2, 4)
		p.ready(t)
		dest := []byte{'?'}
		m := p.region(t, p.z.pd, dest, AccessLocalWrite|AccessRemoteWrite)
		p.send(t, SendWRDesc{WRID: 7, Opcode: op, RemoteAddr: m.Addr, RKey: m.RKey, Inline: []byte{'!'}})
		c := p.poll(t, p.a.cq)
		if len(c) != 1 || c[0].Status != RNRRetryExcErr || p.b.RNRCount() != 1 || dest[0] != '?' || len(p.poll(t, p.z.cq)) != 0 {
			t.Fatalf("op %v RNR wc=%v count=%d dest=%q", op, c, p.b.RNRCount(), dest)
		}
	}
}

func TestFakeSelectiveSignalingSQDepth(t *testing.T) {
	p := newFakePair(t, 2, 4, 8)
	p.ready(t)
	p.recv(t, p.z, RecvWRDesc{WRID: 1}, RecvWRDesc{WRID: 2}, RecvWRDesc{WRID: 3})
	n, err := p.b.PostSendChain(p.a.qp, []SendWRDesc{{WRID: 4}, {WRID: 5, Signaled: true}, {WRID: 6}})
	if n != 2 || !errors.Is(err, syscall.ENOMEM) {
		t.Fatalf("partial post %d %v", n, err)
	}
	if n, err = p.b.PostSendChain(p.a.qp, []SendWRDesc{{}}); n != 0 || !errors.Is(err, syscall.ENOMEM) {
		t.Fatalf("full SQ: %d, %v", n, err)
	}
	wantWC(t, p.poll(t, p.a.cq), 5, WCSend, WCSuccess)
	p.send(t, SendWRDesc{WRID: 6, Signaled: true})
	wantWC(t, p.poll(t, p.a.cq), 6, WCSend, WCSuccess)
	if len(p.poll(t, p.z.cq)) != 3 || p.b.RNRCount() != 0 {
		t.Fatal("send was duplicated or lost")
	}
}

func TestFakeDelayAndFlush(t *testing.T) {
	p := newFakePair(t, 3, 4, 16)
	p.ready(t)
	verbsOK(t, p.b.SetCompletionDelay(p.a.qp, true))
	p.recv(t, p.a, RecvWRDesc{WRID: 10}, RecvWRDesc{WRID: 11})
	p.recv(t, p.z, RecvWRDesc{WRID: 20}, RecvWRDesc{WRID: 21})
	p.send(t, SendWRDesc{WRID: 1}, SendWRDesc{WRID: 2, Signaled: true})
	if len(p.poll(t, p.z.cq)) != 0 {
		t.Fatal("delayed work already completed")
	}
	verbsOK(t, p.b.ModifyQPToError(p.a.qp))
	verbsOK(t, p.b.SetCompletionDelay(p.a.qp, false))
	out := p.poll(t, p.a.cq)
	got := map[uint64]WCOpcode{}
	for _, c := range out {
		if c.Status != WRFlushErr {
			t.Fatalf("bad CQE %+v", c)
		}
		got[c.WRID] = c.Opcode
	}
	if len(out) != 4 || len(got) != 4 || got[1] != WCSend || got[2] != WCSend || got[10] != WCRecv || got[11] != WCRecv || len(p.poll(t, p.z.cq)) != 0 {
		t.Fatalf("flush CQEs %+v", out)
	}
}

func TestFakeInlineOwnershipAndFaults(t *testing.T) {
	p := newFakePair(t, 4, 4, 8)
	p.ready(t)
	dest := []byte("wrong")
	mr := p.region(t, p.z.pd, dest, AccessLocalWrite)
	p.recv(t, p.z, RecvWRDesc{1, SGE{Addr: mr.Addr, LKey: mr.LKey, Length: 5}})
	data := []byte("right")
	verbsOK(t, p.b.SetCompletionDelay(p.a.qp, true))
	p.send(t, SendWRDesc{WRID: 2, Inline: data, Signaled: true})
	copy(data, "wrong")
	verbsOK(t, p.b.SetCompletionDelay(p.a.qp, false))
	wantWC(t, p.poll(t, p.a.cq), 2, WCSend, WCSuccess)
	if string(dest) != "right" {
		t.Fatalf("inline payload captured too late: %q", dest)
	}
	for _, status := range []WCStatus{RetryExcErr, RNRRetryExcErr} {
		e := newFakePair(t, 4, 4, 8)
		e.ready(t)
		verbsOK(t, e.b.InjectSendError(e.a.qp, status))
		e.send(t, SendWRDesc{WRID: 5}, SendWRDesc{WRID: 6})
		c := e.poll(t, e.a.cq)
		if len(c) != 2 || c[0].Status != status || c[1].Status != WRFlushErr {
			t.Fatalf("injection %d: %+v", status, c)
		}
	}
}

func TestFakeCQNotificationsAndAck(t *testing.T) {
	b := NewFakeVerbs()
	d, err := b.OpenDevice("")
	verbsOK(t, err)
	cq, err := b.CreateCQ(d, 8, 0)
	verbsOK(t, err)
	pd, err := b.AllocPD(d)
	verbsOK(t, err)
	flush := func() {
		t.Helper()
		q, err := b.CreateQP(pd, cq, 1, 1)
		verbsOK(t, err)
		verbsOK(t, b.ModifyQPToInit(q, 1))
		_, err = b.PostRecvBatch(q, []RecvWRDesc{{WRID: 1}})
		verbsOK(t, err)
		verbsOK(t, b.ModifyQPToError(q))
		verbsOK(t, b.DestroyQP(q))
	}
	readable := func(want bool) {
		t.Helper()
		fds := []unix.PollFd{{Fd: int32(cq.FD), Events: unix.POLLIN}}
		n, err := unix.Poll(fds, 0)
		verbsOK(t, err)
		if (n == 1 && fds[0].Revents&unix.POLLIN != 0) != want {
			t.Fatalf("poll=%d %v, want readable=%v", n, fds, want)
		}
	}
	flush()
	verbsOK(t, b.ReqNotifyCQ(cq))
	readable(false)
	flush()
	flush()
	readable(true)
	verbsOK(t, b.ReqNotifyCQ(cq))
	flush()
	readable(true)
	if err := b.DestroyCQ(cq); err == nil {
		t.Fatal("destroyed CQ with unread events")
	}
	n, err := b.DrainCompEvents(cq)
	verbsOK(t, err)
	if n != 2 {
		t.Fatalf("events=%d, want 2", n)
	}
	readable(false)
	verbsOK(t, b.AckCQEvents(cq, 1))
	if err := b.DestroyCQ(cq); err == nil {
		t.Fatal("destroyed CQ with unacked event")
	}
	if err := b.AckCQEvents(cq, 2); err == nil {
		t.Fatal("accepted excess ack")
	}
	verbsOK(t, b.AckCQEvents(cq, 1))
	verbsOK(t, b.DestroyCQ(cq))
	verbsOK(t, b.DeallocPD(pd))
	verbsOK(t, b.CloseDevice(d))
}

func TestFakeAsyncEventsAndOverflow(t *testing.T) {
	p := newFakePair(t, 4, 4, 1)
	p.ready(t)
	p.recv(t, p.z, RecvWRDesc{WRID: 1}, RecvWRDesc{WRID: 2})
	p.send(t, SendWRDesc{}, SendWRDesc{})
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	event, err := p.b.NextAsyncEvent(ctx, p.dev)
	verbsOK(t, err)
	if event.Kind != EventCQErr || event.CQ != p.z.cq {
		t.Fatalf("bad overflow event %+v", event)
	}
	verbsOK(t, p.b.InjectAsyncEvent(p.dev, AsyncEvent{Kind: EventQPFatal, QP: p.a.qp}))
	verbsOK(t, p.b.InjectAsyncEvent(p.dev, AsyncEvent{Kind: EventPortErr, Port: 1}))
	for _, want := range []AsyncEventKind{EventQPFatal, EventPortErr} {
		ev, err := p.b.NextAsyncEvent(ctx, p.dev)
		verbsOK(t, err)
		if ev.Kind != want {
			t.Fatalf("got %+v want %v", ev, want)
		}
	}
	if _, err := p.b.PostSendChain(p.a.qp, []SendWRDesc{{}}); err == nil {
		t.Fatal("fatal QP still accepts work")
	}
	p.b.SetPoolFull(true)
	if !p.b.PoolFull() {
		t.Fatal("pool-full injection ignored")
	}
	p.b.SetPoolFull(false)
	if p.b.PoolFull() {
		t.Fatal("pool-full injection stuck")
	}
}

func TestFakeConcurrentCompletionAndQPError(t *testing.T) {
	p := newFakePair(t, 4, 4, 8)
	p.ready(t)
	p.recv(t, p.z, RecvWRDesc{WRID: 1})
	verbsOK(t, p.b.SetCompletionDelay(p.a.qp, true))
	p.send(t, SendWRDesc{WRID: 2, Signaled: true})

	start := make(chan struct{})
	results := make(chan error, 2)
	go func() { <-start; results <- p.b.SetCompletionDelay(p.a.qp, false) }()
	go func() { <-start; results <- p.b.ModifyQPToError(p.a.qp) }()
	close(start)
	verbsOK(t, <-results)
	verbsOK(t, <-results)
	local, remote := p.poll(t, p.a.cq), p.poll(t, p.z.cq)
	if len(local) != 1 || local[0].WRID != 2 {
		t.Fatalf("send %v completed more or less than once", local)
	}
	switch local[0].Status {
	case WCSuccess:
		wantWC(t, remote, 1, WCRecv, WCSuccess)
	case WRFlushErr:
		if len(remote) != 0 {
			t.Fatalf("flushed send consumed a receive: %v", remote)
		}
	default:
		t.Fatalf("unexpected status %v", local[0])
	}
	if p.b.RNRCount() != 0 {
		t.Fatal("unexpected RNR")
	}
}

func TestFakeReceiveCapacityAndLengthError(t *testing.T) {
	p := newFakePair(t, 2, 1, 4)
	p.ready(t)
	data := []byte("ok")
	mr := p.region(t, p.z.pd, data, AccessLocalWrite)
	wrs := []RecvWRDesc{{WRID: 1, Local: SGE{Addr: mr.Addr, LKey: mr.LKey, Length: 2}}, {WRID: 2}}
	n, err := p.b.PostRecvBatch(p.z.qp, wrs)
	if n != 1 || !errors.Is(err, syscall.ENOMEM) {
		t.Fatalf("RQ partial post: n=%d err=%v", n, err)
	}
	p.send(t, SendWRDesc{WRID: 3, Inline: []byte("long")})
	wantWC(t, p.poll(t, p.z.cq), 1, WCRecv, WCLocalLengthErr)
	wantWC(t, p.poll(t, p.a.cq), 3, WCSend, WCRemoteAccessErr)
	if p.b.RNRCount() != 0 || string(data) != "ok" {
		t.Fatalf("RNRCount=%d data=%q", p.b.RNRCount(), data)
	}
}

func TestFakePortAndGIDQueries(t *testing.T) {
	b := NewFakeVerbs()
	attr := PortAttr{Active: true, ActiveMTU: 3, LID: 42}
	gid := GIDEntry{Index: 7, GID: [16]byte{15: 3}, RoCEv2: true}
	entries := []GIDEntry{{Index: 1}, gid}
	verbsOK(t, b.SetPort(2, attr, entries))
	entries[1] = GIDEntry{}
	dev, err := b.OpenDevice("")
	verbsOK(t, err)
	defer func() { verbsOK(t, b.CloseDevice(dev)) }()
	var backend VerbsBackend = b
	first, err := backend.QueryPort(dev, 1)
	verbsOK(t, err)
	second, err := backend.QueryPort(dev, 2)
	verbsOK(t, err)
	if !first.Active || first.ActiveMTU == 0 || second != attr {
		t.Fatalf("port attributes: first=%+v second=%+v", first, second)
	}
	defaultGIDs, err := backend.QueryGIDs(dev, 1)
	verbsOK(t, err)
	if len(defaultGIDs) == 0 || !defaultGIDs[0].RoCEv2 || defaultGIDs[0].GID == [16]byte{} {
		t.Fatalf("default GIDs=%+v", defaultGIDs)
	}
	table, err := backend.QueryGIDs(dev, 2)
	verbsOK(t, err)
	if len(table) != 2 || table[1] != gid {
		t.Fatalf("port 2 GIDs=%+v", table)
	}
	table[1].GID[15]++
	copyOfTable, err := backend.QueryGIDs(dev, 2)
	verbsOK(t, err)
	if copyOfTable[1] != gid {
		t.Fatalf("query mutated backend: %+v", copyOfTable)
	}
	verbsOK(t, b.SetPort(2, PortAttr{}, nil))
	down, err := backend.QueryPort(dev, 2)
	verbsOK(t, err)
	if down.Active || table[1].GID[15] != 4 {
		t.Fatal("port replacement changed an existing snapshot")
	}
}

func TestFakePortValidation(t *testing.T) {
	p := newFakePair(t, 2, 2, 8)
	attr := PortAttr{Active: true, ActiveMTU: 4}
	for _, tc := range []struct {
		port uint8
		attr PortAttr
		gids []GIDEntry
	}{
		{0, attr, nil},
		{2, PortAttr{Active: true}, nil},
		{2, PortAttr{ActiveMTU: 6}, nil},
		{2, attr, []GIDEntry{{Index: -1}}},
		{2, attr, []GIDEntry{{Index: 2}, {Index: 2}}},
	} {
		if err := p.b.SetPort(tc.port, tc.attr, tc.gids); !errors.Is(err, syscall.EINVAL) {
			t.Fatalf("SetPort(%+v)=%v", tc, err)
		}
	}
	for _, query := range []struct {
		dev  *Device
		port uint8
	}{{p.dev, 0}, {p.dev, 2}, {new(Device), 1}} {
		if _, err := p.b.QueryPort(query.dev, query.port); !errors.Is(err, syscall.EINVAL) {
			t.Fatalf("QueryPort(%+v)=%v", query, err)
		}
		if _, err := p.b.QueryGIDs(query.dev, query.port); !errors.Is(err, syscall.EINVAL) {
			t.Fatalf("QueryGIDs(%+v)=%v", query, err)
		}
	}
	if err := p.b.ModifyQPToInit(p.a.qp, 2); !errors.Is(err, syscall.EINVAL) {
		t.Fatalf("unknown port accepted: %v", err)
	}
	verbsOK(t, p.b.SetPort(2, attr, nil))
	verbsOK(t, p.b.ModifyQPToInit(p.a.qp, 2))
	verbsOK(t, p.b.InjectAsyncEvent(p.dev, AsyncEvent{Kind: EventPortErr, Port: 2}))
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	ev, err := p.b.NextAsyncEvent(ctx, p.dev)
	verbsOK(t, err)
	if ev.Kind != EventPortErr || ev.Port != 2 {
		t.Fatalf("event=%+v", ev)
	}
}

func TestFakeInjectedCQErrorMatchesOverflow(t *testing.T) {
	for _, injected := range []bool{true, false} {
		p := newFakePair(t, 4, 4, 1)
		p.ready(t)
		p.recv(t, p.z, RecvWRDesc{WRID: 1}, RecvWRDesc{WRID: 2}, RecvWRDesc{WRID: 3})
		verbsOK(t, p.b.ReqNotifyCQ(p.z.cq))
		p.send(t, SendWRDesc{})
		if injected {
			verbsOK(t, p.b.InjectAsyncEvent(p.dev, AsyncEvent{Kind: EventCQErr, CQ: p.z.cq}))
		} else {
			p.send(t, SendWRDesc{})
		}
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		ev, err := p.b.NextAsyncEvent(ctx, p.dev)
		cancel()
		verbsOK(t, err)
		if ev != (AsyncEvent{Kind: EventCQErr, CQ: p.z.cq}) {
			t.Fatalf("injected=%v event=%+v", injected, ev)
		}
		if err := p.b.ReqNotifyCQ(p.z.cq); !errors.Is(err, syscall.EIO) {
			t.Fatalf("injected=%v arm=%v", injected, err)
		}
		if _, err := p.b.CreateQP(p.z.pd, p.z.cq, 1, 1); err == nil {
			t.Fatalf("injected=%v created QP on failed CQ", injected)
		}
		wantWC(t, p.poll(t, p.z.cq), 1, WCRecv, WCSuccess)
		p.send(t, SendWRDesc{})
		if n, err := p.b.PollCQBatch(p.z.cq, make([]WC, 1)); n != 0 || !errors.Is(err, syscall.EIO) {
			t.Fatalf("injected=%v poll=(%d,%v)", injected, n, err)
		}
		n, err := p.b.DrainCompEvents(p.z.cq)
		verbsOK(t, err)
		if n != 1 {
			t.Fatalf("event count=%d", n)
		}
		verbsOK(t, p.b.AckCQEvents(p.z.cq, n))
	}
}

func TestFakeDeviceFatalAndInvalidEvents(t *testing.T) {
	p := newFakePair(t, 2, 2, 4)
	other, err := p.b.OpenDevice("")
	verbsOK(t, err)
	defer func() { verbsOK(t, p.b.CloseDevice(other)) }()
	for _, tc := range []struct {
		dev *Device
		ev  AsyncEvent
	}{
		{other, AsyncEvent{Kind: EventCQErr, CQ: p.a.cq}},
		{p.dev, AsyncEvent{Kind: EventCQErr}},
		{new(Device), AsyncEvent{Kind: EventDeviceFatal}},
		{p.dev, AsyncEvent{Kind: EventDeviceFatal, QP: p.a.qp}},
		{p.dev, AsyncEvent{Kind: EventPortErr, Port: 1, CQ: p.a.cq}},
		{p.dev, AsyncEvent{Kind: EventQPFatal, QP: p.a.qp, Port: 1}},
		{p.dev, AsyncEvent{Kind: EventPortErr, Port: 2}},
	} {
		if err := p.b.InjectAsyncEvent(tc.dev, tc.ev); !errors.Is(err, syscall.EINVAL) {
			t.Fatalf("invalid %+v: %v", tc, err)
		}
	}
	verbsOK(t, p.b.ReqNotifyCQ(p.a.cq))
	verbsOK(t, p.b.InjectAsyncEvent(p.dev, AsyncEvent{Kind: EventDeviceFatal}))
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	event, err := p.b.NextAsyncEvent(ctx, p.dev)
	verbsOK(t, err)
	if event != (AsyncEvent{Kind: EventDeviceFatal}) {
		t.Fatalf("event=%+v", event)
	}
}

func TestFakeZeroLengthWriteFence(t *testing.T) {
	p := newFakePair(t, 4, 1, 8)
	p.ready(t)
	p.send(t, SendWRDesc{Opcode: WRWrite, WRID: 37, Signaled: true})
	cq := p.poll(t, p.a.cq)
	if len(cq) != 1 || cq[0].WRID != 37 || cq[0].Status != WCSuccess || cq[0].Opcode != WCRDMAWrite {
		t.Fatal(cq)
	}
	if wc := p.poll(t, p.z.cq); len(wc) != 0 {
		t.Fatal("zero length WRITE generated a remote CQE", wc)
	}
}
