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

//go:build linux || darwin || freebsd || netbsd || openbsd || dragonfly

package rdma

import (
	"bytes"
	"testing"
)

// Exercise the handoff between the pool's registered mapping, the wire grant,
// and the fake device's protection checks with a real multi-WR transfer.
func TestMRPoolWireGrantAndWriteCompletion(t *testing.T) {
	p := newFakePair(t, 4, 4, 8)
	p.ready(t)
	st := new(stats)
	wake := make(chan struct{}, 1)
	signal := func() {
		select {
		case wake <- struct{}{}:
		default:
		}
	}
	cfg := Config{Backend: p.b, SlabSize: 1 << 20, MaxPinnedMemory: 2 << 20}
	pool, err := newMRPool(cfg, p.z.pd, st, signal)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		s := st.snapshot()
		if s.RXSlotsInUse|s.TXSlotsInUse|s.LeaseBlocksInUse|s.StaticRingsInUse != 0 {
			t.Errorf("blocks in use: %+v", s)
		}
		if err := pool.Close(); err != nil {
			t.Error(err)
		}
	})

	const total = 64 << 10
	warm := waitBlock(t, pool, wake, total, useTX)
	pool.release(warm)
	grant, err := pool.TryAllocExtents(total)
	if err != nil {
		t.Fatal(err)
	}
	if grant.Count != 1 {
		t.Fatalf("want a single 64 KiB block, got %d", grant.Count)
	}
	extent := grant.Extents[0]
	dest, ok := pool.lookup(extent.Block.ID)
	if !ok {
		t.Fatal("missing grant mapping")
	}
	outgoing := leaseGrant{LeaseID: 42, Count: 1, TotalBytes: total}
	outgoing.Extents[0] = LeaseExtent{RAddr: dest.Addr, RKey: dest.RKey, Length: uint32(extent.Length)}
	var buf [32]byte
	n, err := outgoing.encode(buf[:])
	if err != nil {
		t.Fatal(err)
	}
	incoming, err := decodeLeaseGrant(buf[:n])
	if err != nil {
		t.Fatal(err)
	}

	slot := waitBlock(t, pool, wake, 4096, useRX)
	if !pool.startDMAID(slot.ID) {
		t.Fatal("could not pin the posted receive slot")
	}
	recvMem, _ := pool.lookup(slot.ID)
	recvMem.Bytes[0] = 0xa5
	recvID, err := encodeWRID(false, 17, 3, uint32(slot.ID))
	if err != nil {
		t.Fatal(err)
	}
	p.recv(t, p.z, RecvWRDesc{WRID: recvID, Local: SGE{Addr: recvMem.Addr, LKey: recvMem.LKey, Length: 4096}})
	payload := make([]byte, total)
	for i := range payload {
		payload[i] = byte(i % 251)
	}
	src := p.region(t, p.a.pd, payload, 0)
	remote := incoming.Extents[0]
	imm, err := (immediate{Type: DATA_WRITE_LEASE, LeaseID: incoming.LeaseID}).encode()
	if err != nil {
		t.Fatal(err)
	}
	const tail = 37
	p.send(t, SendWRDesc{Opcode: WRWrite, Local: SGE{Addr: src.Addr, LKey: src.LKey, Length: total - tail}, RemoteAddr: remote.RAddr, RKey: remote.RKey},
		SendWRDesc{
			WRID: 9, Opcode: WRWriteWithImm, Signaled: true, Local: SGE{Addr: src.Addr + total - tail, LKey: src.LKey, Length: tail},
			RemoteAddr: remote.RAddr + total - tail, RKey: remote.RKey, ImmData: imm,
		})
	wantWC(t, p.poll(t, p.a.cq), 9, WCRDMAWrite, WCSuccess)
	wc := wantWC(t, p.poll(t, p.z.cq), recvID, WCRecvRDMAWithImm, WCSuccess)
	got, err := decodeImmediate(wc.ImmData)
	if err != nil {
		t.Fatal(err)
	}
	if !wc.WithImm || got.Type != DATA_WRITE_LEASE || got.LeaseID != 42 || wc.ByteLen != tail || recvMem.Bytes[0] != 0xa5 ||
		!bytes.Equal(dest.Bytes[:remote.Length], payload) || p.b.RNRCount() != 0 {
		t.Fatalf("incorrect registered WRITE: wc=%+v imm=%+v slot=%x RNR=%d", wc, got, recvMem.Bytes[0], p.b.RNRCount())
	}

	// The poller gets the receive slot from the CQE, without a local mrBlock handle.
	_, _, _, low := decodeWRID(wc.WRID)
	slotID := BlockID(low)
	var cache mrBlockCache
	if !pool.finishDMAID(slotID) || !pool.releaseRXID(slotID, &cache) || cache.n != 1 {
		t.Fatal("could not complete and recycle the receive slot from its wr_id")
	}
	pool.flushCache(&cache)

	// The grant transfers its existing software reference through the SPSC ring.
	ring, err := newRXRing(1)
	if err != nil {
		t.Fatal(err)
	}
	if !ring.push(rxSegment{kind: rxSegLeaseBlock, blockID: uint32(extent.Block.ID), length: uint32(extent.Length)}) {
		t.Fatal("could not publish lease block")
	}
	seg, ok := ring.pop()
	if !ok {
		t.Fatal("missing lease block")
	}
	id := BlockID(seg.blockID)
	if !pool.retainID(id) || !pool.releaseID(id) {
		t.Fatal("reader could not transfer its reference to a slice")
	}
	view, ok := pool.lookup(id)
	if !ok || !bytes.Equal(view.Bytes[:seg.length], payload) || !pool.releaseID(id) {
		t.Fatal("slice lost its backing block")
	}
}

func TestMRPoolBlockIDOwnership(t *testing.T) {
	p, wake := openPool(t, &poolTestBackend{FakeVerbs: NewFakeVerbs()}, 1, false)
	old := waitBlock(t, p, wake, 4096, useRX)
	if !p.startDMAID(old.ID) || !p.release(old) {
		t.Fatal("DMA handoff failed")
	}
	if p.retainID(old.ID) || p.startDMAID(old.ID) || p.releaseID(old.ID) {
		t.Fatal("operation resurrected a block with only DMA ownership")
	}
	if !p.finishDMAID(old.ID) || p.finishDMAID(old.ID) {
		t.Fatal("DMA completion must recycle the block exactly once")
	}
	next := waitBlock(t, p, wake, 4096, useRX)
	defer p.release(next)
	if old.ID != next.ID || old.gen == next.gen {
		t.Fatal("expected reuse")
	}
	if !p.startDMA(next) {
		t.Fatal("could not start DMA on the next allocation")
	}
	if p.release(old) || p.retain(old) || p.startDMA(old) || p.finishDMA(old) {
		t.Fatal("stale local handle changed the new allocation")
	}
	if !p.finishDMA(next) {
		t.Fatal("new allocation lost its DMA reference")
	}

	var cache mrBlockCache
	for _, id := range []BlockID{next.ID ^ (1 << 29), next.ID | blockIndexMask, 511 << 20} {
		if p.retainID(id) || p.startDMAID(id) || p.releaseID(id) || p.releaseRXID(id, &cache) || p.finishDMAID(id) {
			t.Fatalf("invalid ID %#x modified a block", id)
		}
	}
}
