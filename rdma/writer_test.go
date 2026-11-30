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

//go:build linux || darwin || dragonfly || freebsd || netbsd || openbsd

package rdma

import (
	"bytes"
	"errors"
	"testing"
	"time"
	"unsafe"

	"github.com/cloudwego/netpoll"
)

func TestRDMAWriterAssembly(t *testing.T) {
	a, b := connectTestPair(t, Config{})
	w := a.Writer()
	first, err := w.Malloc(4)
	verbsOK(t, err)
	copy(first, "ABCD")
	second, err := w.Malloc(2)
	verbsOK(t, err)
	copy(second, "EF")
	if uintptr(unsafe.Pointer(&second[0])) != uintptr(unsafe.Pointer(&first[0]))+4 {
		t.Fatal("adjacent small Malloc calls did not reuse the registered TX block")
	}
	verbsOK(t, w.WriteDirect([]byte("--"), 4))
	first[3] = 'd' // WriteDirect preserves the original writable slice.
	verbsOK(t, w.MallocAck(7))
	if err := w.MallocAck(8); err == nil {
		t.Fatal("invalid ack succeeded")
	}
	verbsOK(t, w.WriteByte('!'))
	if got := w.MallocLen(); got != 8 {
		t.Fatalf("MallocLen=%d", got)
	}
	verbsOK(t, w.Flush())
	want := []byte("AB--CdE!")
	p, err := b.Reader().Next(len(want))
	verbsOK(t, err)
	if !bytes.Equal(p, want) {
		t.Fatalf("reader got %q, want %q", p, want)
	}
	verbsOK(t, b.Reader().Release())
}

func TestRDMAWriterAppend(t *testing.T) {
	a, b := connectTestPair(t, Config{})
	w := a.Writer().(*RDMAWriter)
	owned := newRDMAWriter(a)
	defer owned.shutdown()
	data, err := owned.Malloc(3)
	verbsOK(t, err)
	copy(data, "abc")
	verbsOK(t, w.Append(owned))
	if owned.MallocLen() != 0 {
		t.Fatal("source writer still owns appended buffers")
	}
	// The source MR remains the same allocation after transferring ownership.
	data[2] = 'C'
	lb := netpoll.NewLinkBuffer()
	_, err = lb.WriteString("de")
	verbsOK(t, err)
	verbsOK(t, lb.Flush())
	_, err = lb.WriteString("fg")
	verbsOK(t, err)
	verbsOK(t, w.Append(lb))
	if lb.MallocLen() != 0 || lb.Len() != 0 {
		t.Fatal("LinkBuffer retained appended bytes")
	}
	if err = w.Append(w); err == nil {
		t.Fatal("self-append succeeded")
	}
	verbsOK(t, w.Flush())
	payload, err := b.Reader().Next(7)
	verbsOK(t, err)
	if string(payload) != "abCdefg" {
		t.Fatalf("payload=%q", payload)
	}
	verbsOK(t, b.Reader().Release())
}

func TestRDMAWriterLargeMallocDeferredTX(t *testing.T) {
	cfg := DefaultConfig()
	cfg.DataMode = DataModeWriteImmOnly
	a, b := connectTestPair(t, cfg)
	w := a.Writer()
	before := a.manager.Stats()
	n := (2 << 20) + 513
	payload, err := w.Malloc(n)
	verbsOK(t, err)
	for i := range payload {
		payload[i] = byte(i * 13)
	}
	expected := append([]byte(nil), payload...)
	if got := a.manager.Stats().TXSlotsInUse; got != before.TXSlotsInUse {
		t.Fatalf("large Malloc allocated TX MRs before Flush: %d vs %d", got, before.TXSlotsInUse)
	}
	verbsOK(t, w.Flush())
	got, err := b.Reader().Next(n)
	verbsOK(t, err)
	if !bytes.Equal(got, expected) {
		t.Fatal("large write byte stream mismatch")
	}
	verbsOK(t, b.Reader().Release())
	stats := a.manager.Stats()
	if stats.WriteBytes-before.WriteBytes != uint64(n) || stats.WriteWRsTotal-before.WriteWRsTotal < 33 {
		t.Fatalf("write segmentation %+v", stats)
	}
}

func TestRDMAWriterConcurrentUse(t *testing.T) {
	a, _ := connectTestPair(t, Config{})
	w := a.Writer().(*RDMAWriter)
	w.mu.Lock()
	_, allocErr := w.Malloc(1)
	flushErr := w.Flush()
	w.mu.Unlock()
	if !errors.Is(allocErr, netpoll.ErrConcurrentAccess) || !errors.Is(flushErr, netpoll.ErrConcurrentAccess) {
		t.Fatalf("overlap: %v %v", allocErr, flushErr)
	}
}

func TestRDMAWriterTimeoutBeforeAndAfterProgress(t *testing.T) {
	a, _ := connectTestPair(t, Config{DataMode: DataModeSendOnly, RQDepth: 10, RecvRefillBatch: 1})
	verbsOK(t, a.SetWriteDeadline(time.Now().Add(-time.Second)))
	n, err := a.Write([]byte("not sent"))
	if n != 0 || !errors.Is(err, netpoll.ErrWriteTimeout) || !a.IsHealthyForReuse() {
		t.Fatalf("no-progress write n=%d err=%v healthy=%v", n, err, a.IsHealthyForReuse())
	}
	// One data RQ credit lets the first slot reach the unread peer.
	// With no reader returning it, the second slot times out.
	verbsOK(t, a.SetWriteDeadline(time.Now().Add(150*time.Millisecond)))
	n, err = a.Write(make([]byte, 2*recvBlockSize))
	if n != recvBlockSize || !errors.Is(err, netpoll.ErrWriteTimeout) || a.IsHealthyForReuse() {
		t.Fatalf("partial write n=%d err=%v healthy=%v", n, err, a.IsHealthyForReuse())
	}
	if _, err = a.Write([]byte("retry")); !errors.Is(err, netpoll.ErrConnClosed) {
		t.Fatalf("poisoned writer error %v", err)
	}
}

func TestRDMAWriterOwnerWait(t *testing.T) {
	a, _ := connectTestPair(t, Config{})
	w := a.Writer().(*RDMAWriter)
	w.mu.Lock()
	if w.idleWithin(0) || w.idleWithin(time.Millisecond) {
		w.mu.Unlock()
		t.Fatal("busy writer reported idle")
	}
	w.mu.Unlock()
	if !w.idleWithin(0) {
		t.Fatal("idle writer reported busy")
	}
}

var errInjectedPost = errors.New("injected post failure")

type failingPost struct {
	*FakeVerbs
	msg    MsgType
	accept int
}

func (b *failingPost) PostSendChain(qp *QP, wrs []SendWRDesc) (int, error) {
	if wrs[0].Opcode != WRSendWithImm || MsgType(wrs[0].ImmData>>29) != b.msg || len(wrs) <= b.accept {
		return b.FakeVerbs.PostSendChain(qp, wrs)
	}
	if b.accept > 0 {
		n, err := b.FakeVerbs.PostSendChain(qp, wrs[:b.accept])
		if err != nil {
			return n, err
		}
	}
	return b.accept, errInjectedPost
}

func TestRDMAWriterPartialPost(t *testing.T) {
	backend := &failingPost{FakeVerbs: NewFakeVerbs(), msg: DATA_SEND, accept: 1}
	a, _ := connectTestPair(t, Config{Backend: backend, DataMode: DataModeSendOnly})
	n, err := a.Write(make([]byte, 2*recvBlockSize))
	if n != recvBlockSize || !errors.Is(err, errInjectedPost) || !errors.Is(err, netpoll.ErrConnClosed) || a.IsHealthyForReuse() {
		t.Fatalf("partial provider result n=%d err=%v healthy=%v", n, err, a.IsHealthyForReuse())
	}
}

func TestRDMAWriterFailedDataAndControlPost(t *testing.T) {
	for _, test := range []struct {
		name string
		mode DataMode
		msg  MsgType
	}{
		{"send", DataModeSendOnly, DATA_SEND}, {"lease-request", DataModeWriteImmOnly, CTRL_LEASE_REQ},
	} {
		t.Run(test.name, func(t *testing.T) {
			backend := &failingPost{FakeVerbs: NewFakeVerbs(), msg: test.msg}
			a, _ := connectTestPair(t, Config{Backend: backend, DataMode: test.mode})
			n, err := a.Write([]byte{1})
			if n != 0 || !errors.Is(err, errInjectedPost) || !errors.Is(err, netpoll.ErrConnClosed) || a.IsHealthyForReuse() {
				t.Fatalf("rejected post n=%d err=%v healthy=%v", n, err, a.IsHealthyForReuse())
			}
		})
	}
}

func holdAvailableTX(t *testing.T, pool *mrPool) []mrBlock {
	t.Helper()
	var held []mrBlock
	for {
		block, err := pool.tryAllocBlock(1024, useTX)
		if errors.Is(err, ErrPoolBusy) {
			return held
		}
		verbsOK(t, err)
		held = append(held, block)
	}
}

func TestRDMAWriterLastTXBlockSignals(t *testing.T) {
	cfg := Config{DataMode: DataModeSendOnly, SlabSize: 1 << 20, MaxPinnedMemory: 1 << 20}
	a, b := connectTestPair(t, cfg)
	// Reserve all but one of the 4 KiB TX blocks. A second 1 KiB Write
	// cannot allocate until the first DMA reference is retired by a CQE.
	held := holdAvailableTX(t, a.pool)
	defer func() {
		for _, block := range held {
			a.pool.release(block)
		}
	}()
	if len(held) == 0 {
		t.Fatal("no TX blocks available")
	}
	a.pool.release(held[len(held)-1])
	held = held[:len(held)-1]
	verbsOK(t, a.SetWriteTimeout(time.Second))
	data := bytes.Repeat([]byte{0x65}, 1024)
	for i := 0; i < 2; i++ {
		n, err := a.Write(data)
		if err != nil || n != len(data) {
			t.Fatalf("write %d n=%d err=%v", i, n, err)
		}
	}
	got, err := b.Reader().Next(2 * len(data))
	verbsOK(t, err)
	if !bytes.Equal(got, bytes.Repeat(data, 2)) {
		t.Fatal("unexpected payload")
	}
	verbsOK(t, b.Reader().Release())
}

func TestRDMAWriterLargeMallocOneTXBlock(t *testing.T) {
	// The preposted RQ occupies the first slab, leaving room for exactly
	// one 1 MiB TX block (or one lease block on the receiving manager).
	cfg := Config{DataMode: DataModeWriteImmOnly, SlabSize: 1 << 20, MaxPinnedMemory: 2 << 20}
	a, b := connectTestPair(t, cfg)
	verbsOK(t, a.SetWriteTimeout(2*time.Second))
	verbsOK(t, b.SetReadTimeout(2*time.Second))
	w := a.Writer()
	payload, err := w.Malloc(3 << 20)
	verbsOK(t, err)
	for i := range payload {
		payload[i] = byte(i >> 20)
	}
	sent := make(chan error, 1)
	go func() { sent <- w.Flush() }()
	for i := 0; i < 3; i++ {
		chunk, err := b.Reader().Next(1 << 20)
		verbsOK(t, err)
		if !bytes.Equal(chunk, bytes.Repeat([]byte{byte(i)}, len(chunk))) {
			t.Fatal("one-block wave corrupted")
		}
		verbsOK(t, b.Reader().Release())
	}
	verbsOK(t, <-sent)
	if s := a.manager.Stats(); s.WriteBytes != 3<<20 || s.WriteChains != 3 || s.WriteWRsTotal != 48 {
		t.Fatal("unexpected 1 MiB waves", s)
	}
}

func TestRDMAWriterAppendAcrossBusyPools(t *testing.T) {
	a, b := connectTestPair(t, Config{SlabSize: 1 << 20, MaxPinnedMemory: 1 << 20})
	src, err := b.Writer().Malloc(1024)
	verbsOK(t, err)
	want := bytes.Repeat([]byte{0x6a}, len(src))
	copy(src, want)
	held := holdAvailableTX(t, a.pool)
	defer func() {
		for _, block := range held {
			a.pool.release(block)
		}
	}()
	// The source connection has its own independent lifetime. Append must
	// release its writer without waiting for the destination's local MR.
	verbsOK(t, a.SetWriteTimeout(100*time.Millisecond))
	verbsOK(t, a.Writer().Append(b.Writer()))
	if b.Writer().MallocLen() != 0 || a.Writer().MallocLen() != len(want) {
		t.Fatal("source ownership not transferred")
	}
	for _, block := range held {
		a.pool.release(block)
	}
	held = nil
	verbsOK(t, a.Writer().Flush())
	got, err := b.Reader().Next(len(want))
	verbsOK(t, err)
	if !bytes.Equal(got, want) {
		t.Fatal("cross-pool payload changed")
	}
	verbsOK(t, b.Reader().Release())
}

func TestRDMAWriterUnregisteredPrefixWithLastTXBlock(t *testing.T) {
	cfg := Config{DataMode: DataModeWriteImmOnly, WriteTargetMode: WriteTargetStaticRing, StaticRingSize: 64 << 10, SlabSize: 1 << 20, MaxPinnedMemory: 2 << 20}
	a, b := connectTestPair(t, cfg)
	held := holdAvailableTX(t, a.pool)
	defer func() {
		for _, block := range held {
			a.pool.release(block)
		}
	}()
	if len(held) == 0 {
		t.Fatal("expected a 4 KiB TX slot")
	}
	a.pool.release(held[len(held)-1])
	held = held[:len(held)-1]
	w := a.Writer()
	body, err := w.Malloc(recvBlockSize)
	verbsOK(t, err)
	for i := range body {
		body[i] = byte(i)
	}
	want := append([]byte{'h'}, body...)
	verbsOK(t, w.WriteDirect(want[:1], len(body)))
	verbsOK(t, a.SetWriteTimeout(time.Second))
	verbsOK(t, w.Flush())
	got, err := b.Reader().Next(len(want))
	verbsOK(t, err)
	if !bytes.Equal(got, want) {
		t.Fatal("staged prefix or suffix changed under MR pressure")
	}
	verbsOK(t, b.Reader().Release())
}
