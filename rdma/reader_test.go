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
	"bytes"
	"errors"
	"testing"
	"time"

	"github.com/cloudwego/netpoll"
)

type readerFixture struct {
	r        *RDMAReader
	c        *RDMAConnection
	p        *mrPool
	wake     chan struct{}
	recycled []rxSegment
	forced   int
	deferred int
}

func newReaderFixture(t *testing.T) *readerFixture {
	t.Helper()
	p, wake := openPool(t, &poolTestBackend{FakeVerbs: NewFakeVerbs()}, 4, true)
	ring, err := newRXRing(64)
	if err != nil {
		t.Fatal(err)
	}
	cfg := DefaultConfig()
	cfg.DataMode = DataModeSendOnly
	c := &RDMAConnection{cfg: cfg, pool: p, rx: ring, manager: new(Manager), readWake: make(chan struct{}, 1), closing: make(chan struct{})}
	r := newRDMAReader(c)
	f := &readerFixture{r: r, c: c, p: p, wake: wake}
	r.stream.forceCredit = func() { f.forced++ }
	r.stream.descriptorCredit = func(n int) { f.deferred += n }
	r.stream.recycle = func(seg rxSegment) {
		f.recycled = append(f.recycled, seg)
		if seg.kind != rxSegWriteRing && !p.releaseID(BlockID(seg.blockID)) {
			t.Error("invalid receive ownership")
		}
	}
	return f
}

func (f *readerFixture) post(t *testing.T, seg rxSegment) {
	t.Helper()
	if !f.r.publish(seg) {
		t.Fatal("descriptor ring full")
	}
	select {
	case f.c.readWake <- struct{}{}:
	default:
	}
}

func (f *readerFixture) recv(t *testing.T, data string) blockView {
	t.Helper()
	b := waitBlock(t, f.p, f.wake, 4096, useRX)
	v, ok := f.p.lookup(b.ID)
	if !ok {
		t.Fatal("missing MR")
	}
	copy(v.Bytes, data)
	f.post(t, rxSegment{blockID: uint32(b.ID), kind: rxSegRecvSlot, length: uint32(len(data))})
	return v
}

func TestReaderExposureAndCrossNodeCopy(t *testing.T) {
	f := newReaderFixture(t)
	first := f.recv(t, "abc")
	f.recv(t, "def")
	buf, err := f.r.Peek(2)
	if err != nil || &buf[0] != &first.Bytes[0] || f.r.Len() != 6 {
		t.Fatal("peek", buf, err)
	}
	cross, err := f.r.Next(4)
	if err != nil || string(cross) != "abcd" || len(f.recycled) != 0 || string(buf) != "ab" {
		t.Fatal("read", string(cross), err)
	}
	_ = f.r.Release()
	if len(f.recycled) != 1 {
		t.Fatal("exposed MR not released")
	}
	p, err := f.r.ReadBinary(2)
	if err != nil || string(p) != "ef" || len(f.recycled) != 2 || f.r.Len() != 0 {
		t.Fatal(string(p), err)
	}
	f.recv(t, "123")
	f.recv(t, "45")
	p, err = f.r.Next(4)
	if err != nil || string(p) != "1234" || len(f.recycled) != 3 {
		t.Fatal("跨节点 Next 未及时释放前段", string(p), err)
	}
	b, err := f.r.ReadByte()
	if err != nil || b != '5' || len(f.recycled) != 4 {
		t.Fatal(b, err)
	}
	_ = f.r.Release()
}

func TestReaderStaticRingSliceReleaseOrder(t *testing.T) {
	f := newReaderFixture(t)
	f.c.cfg.WriteTargetMode = WriteTargetStaticRing
	ring := waitBlock(t, f.p, f.wake, 2<<20, useStaticRing)
	defer f.p.release(ring)
	v, _ := f.p.lookup(ring.ID)
	copy(v.Bytes[21:], "abcd")
	copy(v.Bytes[25:], "efgh")
	for _, off := range []int{21, 25} {
		f.post(t, rxSegment{blockID: uint32(ring.ID), kind: rxSegWriteRing, offset: uint32(off), length: 4})
	}
	a, err := f.r.Slice(4)
	if err != nil {
		t.Fatal(err)
	}
	b, err := f.r.Slice(4)
	if err != nil {
		t.Fatal(err)
	}
	ab, err := a.Next(4)
	if err != nil || &ab[0] != &v.Bytes[21] {
		t.Fatal("slice copied", err)
	}
	if err := b.Release(); err != nil || len(f.recycled) != 0 {
		t.Fatal("released later ring first", err)
	}
	s, err := b.ReadString(4)
	if s != "efgh" || err != nil {
		t.Fatal("release lost unread bytes", s, err)
	}
	if err := a.Release(); err != nil || len(f.recycled) != 2 || f.recycled[0].offset != 21 || f.recycled[1].offset != 25 {
		t.Fatal(f.recycled, err)
	}
}

func TestReaderSpillAndTimeout(t *testing.T) {
	f := newReaderFixture(t)
	f.c.cfg.RQDepth = 13 // Four usable data slots.
	guard := f.recv(t, "a")
	f.recv(t, "b")
	f.recv(t, "c")
	buf, err := f.r.Peek(1)
	if err != nil || &buf[0] != &guard.Bytes[0] {
		t.Fatal("peek", err)
	}
	deadline := time.Now().Add(50 * time.Millisecond)
	if err := f.c.SetReadDeadline(deadline); err != nil {
		t.Fatal(err)
	}
	if _, err := f.r.Next(4); !errors.Is(err, netpoll.ErrReadTimeout) {
		t.Fatal("timeout", err)
	}
	if f.r.Len() != 3 || len(f.recycled) != 2 || string(buf) != "a" || f.c.manager.stats.ReaderSpillCount.Load() == 0 || f.forced != 1 {
		t.Fatal("spill", f.r.Len(), f.recycled)
	}
	_ = f.r.Release()
	f.recv(t, "d")
	_ = f.c.SetReadDeadline(time.Time{})
	s, err := f.r.ReadString(4)
	if s != "abcd" || err != nil {
		t.Fatal(s, err)
	}
}

func TestReaderUntilEOFAndPartialRead(t *testing.T) {
	f := newReaderFixture(t)
	f.recv(t, "ab")
	f.recv(t, "c!de")
	f.recv(t, "f")
	f.post(t, rxSegment{kind: rxSegEOF})
	p, err := f.r.Until('!')
	if err != nil || string(p) != "abc!" {
		t.Fatal(string(p), err)
	}
	_ = f.r.Release()
	b := make([]byte, 1)
	if n, err := f.r.Read(b); n != 1 || err != nil || b[0] != 'd' {
		t.Fatal(b, n, err)
	}
	p, err = f.r.Until('!')
	if string(p) != "ef" || !errors.Is(err, netpoll.ErrEOF) {
		t.Fatal(string(p), err)
	}
	_ = f.r.Release()
	if b, err := f.r.Next(1); b != nil || !errors.Is(err, netpoll.ErrEOF) {
		t.Fatal(b, err)
	}
}

func TestReaderShutdownWaitsExposedAndSlice(t *testing.T) {
	f := newReaderFixture(t)
	f.recv(t, "abc")
	f.recv(t, "def")
	f.recv(t, "g")
	child, err := f.r.Slice(3)
	if err != nil {
		t.Fatal(err)
	}
	b, err := f.r.Next(3)
	if err != nil {
		t.Fatal(err)
	}
	close(f.c.closing)
	done := make(chan struct{})
	go func() { f.r.shutdown(); close(done) }()
	_ = child.Release()
	select {
	case <-done:
		t.Fatal("unmapped an exposed root view")
	default:
	}
	if !bytes.Equal(b, []byte("def")) {
		t.Fatal("lost view during shutdown")
	}
	_ = f.r.Release()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("shutdown stuck after release")
	}
	if len(f.recycled) != 3 || f.r.Len() != 0 {
		t.Fatal(f.recycled, f.r.Len())
	}
}

func TestReaderRingSpillPreservesExposedPrefix(t *testing.T) {
	f := newReaderFixture(t)
	f.c.cfg.WriteTargetMode = WriteTargetStaticRing
	f.c.cfg.StaticRingSize = 64 << 10
	ring := waitBlock(t, f.p, f.wake, 2<<20, useStaticRing)
	defer f.p.release(ring)
	v, _ := f.p.lookup(ring.ID)
	data := v.Bytes[:52<<10]
	for i := range data {
		data[i] = byte(i)
	}
	for _, r := range [][2]int{{0, 2 << 10}, {2 << 10, 42 << 10}, {42 << 10, 52 << 10}} {
		f.post(t, rxSegment{kind: rxSegWriteRing, blockID: uint32(ring.ID), offset: uint32(r[0]), length: uint32(r[1] - r[0])})
	}
	p, err := f.r.Next(2 << 10)
	if err != nil || &p[0] != &data[0] {
		t.Fatal("expected exposed prefix")
	}
	if err := f.c.SetReadDeadline(time.Now().Add(-time.Second)); err != nil {
		t.Fatal(err)
	}
	if _, err := f.r.Peek(60 << 10); !errors.Is(err, netpoll.ErrReadTimeout) {
		t.Fatal(err)
	}
	if f.c.manager.stats.ReaderSpillCount.Load() != 2 || len(f.recycled) != 0 || f.forced != 0 {
		t.Fatal("out of order credit", f.recycled)
	}
	if !bytes.Equal(p, data[:2<<10]) {
		t.Fatal("damaged prefix")
	}
	if err := f.r.Release(); err != nil || len(f.recycled) != 3 || f.forced != 1 {
		t.Fatal("FIFO prefix did not advance", err, f.recycled)
	}
	expected := append([]byte(nil), data[2<<10:]...)
	for i := range data {
		data[i] = 0xee
	}
	got, err := f.r.ReadBinary(len(expected))
	if err != nil || !bytes.Equal(got, expected) {
		t.Fatal("spilled data aliases reusable ring", err)
	}
}

func TestReaderDeadlineUpdateAndConcurrentLen(t *testing.T) {
	f := newReaderFixture(t)
	f.recv(t, "x")
	done := make(chan error, 1)
	go func() { _, err := f.r.Next(2); done <- err }()
	length := make(chan int, 1)
	go func() { length <- f.r.Len() }()
	select {
	case n := <-length:
		if n != 1 {
			t.Fatal(n)
		}
	case <-time.After(time.Second):
		t.Fatal("blocked Len")
	}
	if err := f.c.SetReadDeadline(time.Now().Add(-time.Second)); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-done:
		if !errors.Is(err, netpoll.ErrReadTimeout) {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("read ignored changed deadline")
	}
	if err := f.c.SetReadDeadline(time.Time{}); err != nil {
		t.Fatal(err)
	}
	f.recv(t, "y")
	if s, err := f.r.ReadString(2); s != "xy" || err != nil {
		t.Fatal(s, err)
	}
}

// Small WRITE waves can exhaust the descriptor window while occupying only a
// few bytes in the static ring. Consuming their descriptors lets the sender
// finish a large blocking Next without advancing the ring's byte window.
func TestReaderDescriptorWindowDuringLongNext(t *testing.T) {
	f := newReaderFixture(t)
	f.c.cfg.WriteTargetMode = WriteTargetStaticRing
	f.c.cfg.StaticRingSize = 64 << 10
	block := waitBlock(t, f.p, f.wake, 2<<20, useStaticRing)
	defer f.p.release(block)
	v, _ := f.p.lookup(block.ID)
	copy(v.Bytes, "abcdef")
	advance := make(chan struct{}, 1)
	f.r.stream.descriptorCredit = func(n int) { f.deferred += n; advance <- struct{}{} }
	f.post(t, rxSegment{kind: rxSegWriteRing, blockID: uint32(block.ID), length: 3, flags: deferredRQCredit})
	type result struct {
		b   []byte
		err error
	}
	done := make(chan result, 1)
	go func() { b, err := f.r.Next(6); done <- result{b, err} }()
	select {
	case <-advance:
	case <-time.After(time.Second):
		t.Fatal("worker retained popped descriptor credit")
	}
	f.post(t, rxSegment{kind: rxSegWriteRing, blockID: uint32(block.ID), offset: 3, length: 3})
	select {
	case got := <-done:
		if string(got.b) != "abcdef" || got.err != nil {
			t.Fatal(string(got.b), got.err)
		}
	case <-time.After(time.Second):
		t.Fatal("long Next did not resume")
	}
	if len(f.recycled) != 2 || f.deferred != 1 || f.recycled[0].flags&deferredRQCredit != 0 || f.forced != 0 {
		t.Fatal(f.recycled, f.deferred, f.forced)
	}
	_ = f.r.Release()
}

func TestReaderCrossNodePeekRecyclesPrefix(t *testing.T) {
	f := newReaderFixture(t)
	one := f.recv(t, "abc")
	f.recv(t, "def")
	v, err := f.r.Peek(4)
	if err != nil || string(v) != "abcd" || f.r.Len() != 6 {
		t.Fatal(string(v), err, f.r.Len())
	}
	if len(f.recycled) != 1 {
		t.Fatal("fully copied MR remained pinned", f.recycled)
	}
	copy(one.Bytes, "xxx")
	if err := f.r.Release(); err != nil {
		t.Fatal(err)
	}
	p, err := f.r.Next(4)
	if err != nil || string(p) != "abcd" {
		t.Fatal(string(p), err)
	}
	_ = f.r.Release()
	if s, err := f.r.ReadString(2); err != nil || s != "ef" {
		t.Fatal(s, err)
	}
	if len(f.recycled) != 2 {
		t.Fatal(f.recycled)
	}
}

func TestReaderLongNextAfterSmallWriteBackpressure(t *testing.T) {
	a, b := connectTestPair(t, Config{DataMode: DataModeWriteImmOnly, WriteTargetMode: WriteTargetStaticRing})
	if err := a.SetWriteTimeout(5 * time.Second); err != nil {
		t.Fatal(err)
	}
	if err := b.SetReadTimeout(5 * time.Second); err != nil {
		t.Fatal(err)
	}
	half := len(b.rx.entries) / 2
	count := half + 2*b.cfg.RQDepth
	finished := make(chan error, 1)
	go func() {
		var one [1]byte
		for i := 0; i < count; i++ {
			one[0] = byte(i)
			if _, err := a.Write(one[:]); err != nil {
				finished <- err
				return
			}
		}
		finished <- nil
	}()
	awaitTransport(t, "deferred WRITE descriptor", func() bool { return b.rx.head.Load() > uint32(half) })
	got, err := b.Reader().Next(count)
	if err != nil {
		t.Fatal(err)
	}
	defer b.Reader().Release()
	for i, v := range got {
		if v != byte(i) {
			t.Fatalf("byte %d changed to %d", i, v)
		}
	}
	if err := <-finished; err != nil {
		t.Fatal(err)
	}
	if n := b.manager.Stats().ReaderSpillCount; n != 0 {
		t.Fatalf("%d unexpected small-WR byte spills", n)
	}
}

func TestReaderFlushesStrandedCreditOnWait(t *testing.T) {
	for _, tc := range []struct {
		name                string
		cfg                 Config
		packets, size, skip int
	}{
		{"send-refill", Config{DataMode: DataModeSendOnly}, 55, 1, 14},
		{"ring-byte-credit", Config{DataMode: DataModeWriteImmOnly, WriteTargetMode: WriteTargetStaticRing, StaticRingSize: 64 << 10}, 16, 4 << 10, 20 << 10},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a, b := connectTestPair(t, tc.cfg)
			a.SetWriteTimeout(2 * time.Second)
			b.SetReadTimeout(time.Second)
			repeated := bytes.Repeat([]byte{0xaa}, tc.size)
			for i := 0; i < tc.packets; i++ {
				if _, err := a.Write(repeated); err != nil {
					t.Fatal(err)
				}
			}
			capacity := tc.packets * tc.size
			awaitTransport(t, "full receive window", func() bool { return b.Reader().Len() == capacity })
			if err := b.Reader().Skip(tc.skip); err != nil {
				t.Fatal(err)
			}
			remain := capacity - tc.skip
			done := make(chan error, 1)
			go func() { _, err := a.Write([]byte{0xbb}); done <- err }()
			got, err := b.Reader().ReadBinary(remain + 1)
			if err != nil {
				t.Fatalf("blocked on unadvertised credits: %v, unread=%d", err, b.Reader().Len())
			}
			if !bytes.Equal(got[:remain], bytes.Repeat([]byte{0xaa}, remain)) || got[remain] != 0xbb {
				t.Fatal("data changed")
			}
			if err := <-done; err != nil {
				t.Fatal(err)
			}
			if n := b.manager.Stats().ReaderSpillCount; n != 0 {
				t.Fatal("unnecessarily copied unread data", n)
			}
			if n := a.manager.Stats().CtrlCreditsSent; n != 0 {
				t.Fatal("credit triggered a credit reply", n)
			}
		})
	}
}
