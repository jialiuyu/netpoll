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
	"bytes"
	"encoding/hex"
	"testing"
)

func wireBytes(t *testing.T, s string) []byte {
	t.Helper()
	b, err := hex.DecodeString(s)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func TestHelloFrameWireImage(t *testing.T) {
	f := HelloFrame{
		Status: HelloStatusRejectNoResource, WriteTargetMode: WriteTargetStaticRing, DataMode: DataModeSendOnly,
		Flags: HelloFlagCapSend | HelloFlagCapWriteLease | HelloFlagCapInline | HelloFlagAllowTCPFallback,
		QPN:   0x123456, PSN: 0xfedcba, GID: [16]byte{0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15},
		LID: 0xcafe, MTU: 4, ReservedCtrlCredits: 8, RecvSlotSize: 4096, InitialDataRQCredits: 55,
		MaxInlineData: 256, StaticRingAddr: 0x0123456789abcdef, StaticRingRKey: 0xa1b2c3d4, StaticRingSize: 2 << 20,
	}
	want := wireBytes(t, "4e5052440102111b0012345600fedcba000102030405060708090a0b0c0d0e0fcafe04080000100000000037000001000123456789abcdefa1b2c3d400200000")
	b, err := f.encode()
	if err != nil || !bytes.Equal(b[:], want) {
		t.Fatalf("encode = %x, %v", b, err)
	}
	got, err := decodeHelloFrame(want)
	if err != nil || got != f {
		t.Fatalf("decode = %+v, %v", got, err)
	}

	for _, idx := range []int{0, 4, 6} {
		bad := append([]byte(nil), want...)
		bad[idx] = 0xff
		if _, err := decodeHelloFrame(bad); err == nil {
			t.Errorf("invalid field at offset %d accepted", idx)
		}
	}
	for _, size := range []int{0, 63, 65} {
		if _, err := decodeHelloFrame(make([]byte, size)); err == nil {
			t.Errorf("accepted hello size %d", size)
		}
	}
	f.WriteTargetMode = 16
	if _, err := f.encode(); err == nil {
		t.Fatal("invalid write target accepted")
	}
}

func TestHelloStatusAndFlags(t *testing.T) {
	for i, status := range []HelloStatus{HelloStatusOK, HelloStatusRejectUnsupported, HelloStatusRejectNoResource, HelloStatusFallbackTCP} {
		if int(status) != i {
			t.Fatalf("status %d encoded as %d", i, status)
		}
	}
	for i, flag := range []HelloFlags{HelloFlagCapSend, HelloFlagCapWriteLease, HelloFlagCapWriteRing, HelloFlagCapInline, HelloFlagAllowTCPFallback} {
		if flag != 1<<i {
			t.Fatalf("flag bit %d encoded as %#x", i, flag)
		}
	}
	// Derive every vector from fixed v1 bytes, including invalid values.
	template := [64]byte{'N', 'P', 'R', 'D', 1}
	for _, tc := range []struct {
		offset int
		max    int
	}{
		{5, 3}, {7, 0x1f},
	} {
		for n := 0; n <= 255; n++ {
			wire := template
			wire[tc.offset] = byte(n)
			frame := HelloFrame{}
			if tc.offset == 5 {
				frame.Status = HelloStatus(n)
			} else {
				frame.Flags = HelloFlags(n)
			}
			encoded, encErr := frame.encode()
			decoded, decErr := decodeHelloFrame(wire[:])
			wantOK := n <= tc.max
			if (encErr == nil) != wantOK || (decErr == nil) != wantOK {
				t.Fatalf("offset %d value %#x: encode %v, decode %v", tc.offset, n, encErr, decErr)
			}
			if wantOK && (decoded != frame || encoded != wire) {
				t.Fatalf("offset %d value %#x did not survive encoding", tc.offset, n)
			}
		}
	}
}

func TestReadyFrame(t *testing.T) {
	if ReadyFrame != "RDY1" {
		t.Fatalf("ReadyFrame = %q", ReadyFrame)
	}
	if err := decodeReadyFrame([]byte("RDY1")); err != nil {
		t.Fatal(err)
	}
	for _, bad := range []string{"", "RDY", "RDY0", "RDY1x"} {
		if err := decodeReadyFrame([]byte(bad)); err == nil {
			t.Errorf("accepted %q", bad)
		}
	}
}

func TestImmediateBitLayout(t *testing.T) {
	for _, tt := range []struct {
		f    immediate
		word uint32
	}{
		{immediate{Type: DATA_SEND, RQCredit: 0x3ff, RingCreditUnits: 0x7ffff}, 0x1fffffff},
		{immediate{Type: DATA_WRITE_LEASE, RQCredit: 0x42, Flags: 0x15, LeaseID: 0xcafe}, 0x3095cafe},
		{immediate{Type: DATA_WRITE_RING, RQCredit: 1, TotalWaveWriteBytes: 0x7fffff}, 0x40ffffff},
		{immediate{Type: CTRL_LEASE_REQ, RQCredit: 1}, 0x60080000},
		{immediate{Type: CTRL_LEASE_GRANT, RQCredit: 0x3ff}, 0x9ff80000},
		{immediate{Type: CTRL_CREDIT, RQCredit: 0x7f, RingCreditBytes: 0x3fffff}, 0xbfffffff},
		{immediate{Type: CTRL_FIN}, 0xc0000000},
	} {
		word, err := tt.f.encode()
		if err != nil || word != tt.word {
			t.Errorf("encode(%+v) = %#x, %v", tt.f, word, err)
		}
		f, err := decodeImmediate(tt.word)
		if err != nil || f != tt.f {
			t.Errorf("decode(%#x) = %+v, %v", tt.word, f, err)
		}
	}
}

func TestImmediateRejectInvalid(t *testing.T) {
	for _, bad := range []immediate{
		{Type: DATA_SEND, RQCredit: 1 << 10},
		{Type: DATA_SEND, RingCreditUnits: 1 << 19},
		{Type: DATA_WRITE_LEASE, RQCredit: 1 << 7},
		{Type: DATA_WRITE_LEASE, Flags: 1 << 6},
		{Type: DATA_WRITE_RING, RQCredit: 1 << 6},
		{Type: DATA_WRITE_RING, TotalWaveWriteBytes: 1 << 23},
		{Type: CTRL_LEASE_REQ, RQCredit: 1 << 10},
		{Type: CTRL_LEASE_GRANT, RQCredit: 1 << 10},
		{Type: CTRL_CREDIT, RQCredit: 1 << 7},
		{Type: CTRL_CREDIT, RingCreditBytes: 1 << 22},
		{Type: CTRL_FIN, RQCredit: 1},
		{Type: 7},
	} {
		if _, err := bad.encode(); err == nil {
			t.Errorf("accepted %+v", bad)
		}
	}
	for _, word := range []uint32{0x60000001, 0x8007ffff, 0xc0000001, 0xffffffff} {
		if _, err := decodeImmediate(word); err == nil {
			t.Errorf("accepted %#x", word)
		}
	}
}

func TestLeaseRequestWireImage(t *testing.T) {
	req := leaseRequest{LeaseID: 0x1234, ReqBytes: 0x010203, Flags: 0xddeeff11}
	want := wireBytes(t, "1234000000010203ddeeff1100000000")
	b, err := req.encode()
	if err != nil || !bytes.Equal(b[:], want) {
		t.Fatalf("encode = %x, %v", b, err)
	}
	got, err := decodeLeaseRequest(want)
	if err != nil || got != req {
		t.Fatalf("decode = %+v, %v", got, err)
	}
	for _, idx := range []int{2, 14} {
		bad := append([]byte(nil), want...)
		bad[idx] = 1
		if _, err := decodeLeaseRequest(bad); err == nil {
			t.Errorf("accepted reserved field at %d", idx)
		}
	}
	for _, n := range []uint32{0, 16<<20 + 1} {
		req.ReqBytes = n
		if _, err := req.encode(); err == nil {
			t.Errorf("accepted request size %d", n)
		}
	}
	for _, size := range []int{0, 15, 17} {
		if _, err := decodeLeaseRequest(make([]byte, size)); err == nil {
			t.Errorf("accepted request size %d", size)
		}
	}
}

func TestLeaseGrantWireImage(t *testing.T) {
	g := leaseGrant{LeaseID: 0xabcd, Count: 2, TotalBytes: 0x10004}
	g.Extents[0] = LeaseExtent{0x0123456789abcdef, 0xcafebabe, 0x10000}
	g.Extents[1] = LeaseExtent{0x23456789abcdef01, 0xfedcba98, 4}
	want := wireBytes(t, "abcd0002000100040000000000000000"+"0123456789abcdefcafebabe00010000"+"23456789abcdef01fedcba9800000004")
	buf := make([]byte, 128)
	n, err := g.encode(buf)
	if err != nil || n != len(want) || !bytes.Equal(buf[:n], want) {
		t.Fatalf("encode = %x (%d), %v", buf, n, err)
	}
	got, err := decodeLeaseGrant(want)
	if err != nil || got != g {
		t.Fatalf("decode = %+v, %v", got, err)
	}
	if _, err := g.encode(buf[:47]); err == nil {
		t.Error("accepted a short output buffer")
	}
	for _, idx := range []int{3, 7, 11, 31} {
		bad := append([]byte(nil), want...)
		bad[idx] ^= 1
		if _, err := decodeLeaseGrant(bad); err == nil {
			t.Errorf("accepted invalid field at %d", idx)
		}
	}
	for _, size := range []int{0, 15, 16, 32, 47, 49} {
		bad := append(append([]byte(nil), want...), 0)[:size]
		if _, err := decodeLeaseGrant(bad); err == nil {
			t.Errorf("accepted grant size %d", size)
		}
	}
}

func TestLeaseGrantLimits(t *testing.T) {
	g := leaseGrant{Count: MaxExtentsPerGrant, TotalBytes: 16 << 20}
	for i := range g.Extents {
		g.Extents[i] = LeaseExtent{RAddr: uint64(i) << 20, RKey: 1, Length: 1 << 20}
	}
	buf := make([]byte, 272)
	n, err := g.encode(buf)
	if err != nil || n != 272 {
		t.Fatalf("largest grant = %d, %v", n, err)
	}
	if got, err := decodeLeaseGrant(buf); err != nil || got != g {
		t.Fatalf("largest decoded = %+v, %v", got, err)
	}
	for _, tt := range []struct {
		name string
		edit func(*leaseGrant)
	}{
		{"empty", func(g *leaseGrant) { g.Count = 0 }},
		{"too many", func(g *leaseGrant) { g.Count++ }},
		{"zero length", func(g *leaseGrant) { g.Extents[0].Length = 0 }},
		{"oversized extent", func(g *leaseGrant) { g.Extents[0].Length++ }},
		{"address wraps", func(g *leaseGrant) { g.Extents[0].RAddr = ^uint64(0) }},
		{"total mismatch", func(g *leaseGrant) { g.TotalBytes-- }},
	} {
		t.Run(tt.name, func(t *testing.T) {
			bad := g
			tt.edit(&bad)
			if _, err := bad.encode(buf); err == nil {
				t.Fatal("invalid grant accepted")
			}
		})
	}
}
