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

package rdma

import (
	"math"
	"runtime"
	"testing"
	"unsafe"
)

func TestRXRingWrapAndFull(t *testing.T) {
	if unsafe.Sizeof(rxSegment{}) != 16 {
		t.Fatal("rxSegment must fit in 16 bytes")
	}
	for _, bad := range []int{0, -1, 3} {
		if _, err := newRXRing(bad); err == nil {
			t.Fatalf("accepted capacity %d", bad)
		}
	}
	r, err := newRXRing(4)
	if err != nil {
		t.Fatal(err)
	}
	r.head.Store(math.MaxUint32 - 2)
	r.tail.Store(math.MaxUint32 - 2)
	for i, kind := range []rxSegmentKind{rxSegRecvSlot, rxSegLeaseBlock, rxSegWriteRing, rxSegEOF} {
		if !r.push(rxSegment{kind: kind, blockID: uint32(i), length: 1, flags: flagReadExposed}) {
			t.Fatal("early full")
		}
	}
	if r.push(rxSegment{}) {
		t.Fatal("overwrote a live segment")
	}
	for i := 0; i < 4; i++ {
		s, ok := r.pop()
		if !ok || s.kind != rxSegmentKind(i) || s.blockID != uint32(i) || s.length != 1 || s.flags != flagReadExposed {
			t.Fatal(i, s, ok)
		}
	}
	if _, ok := r.pop(); ok {
		t.Fatal("expected empty")
	}
	if allocs := testing.AllocsPerRun(100, func() { r.push(rxSegment{}); r.pop() }); allocs != 0 {
		t.Fatal(allocs)
	}
}

func TestRXRingConcurrentFIFO(t *testing.T) {
	r, err := newRXRing(32)
	if err != nil {
		t.Fatal(err)
	}
	const n = 50000
	done := make(chan struct{})
	go func() {
		defer close(done)
		for i := uint32(0); i < n; i++ {
			for !r.push(rxSegment{offset: i, length: ^i}) {
				runtime.Gosched()
			}
		}
	}()
	for i := uint32(0); i < n; i++ {
		s, ok := r.pop()
		for !ok {
			runtime.Gosched()
			s, ok = r.pop()
		}
		if s.offset != i || s.length != ^i {
			t.Fatalf("segment %d: %+v", i, s)
		}
	}
	<-done
}
