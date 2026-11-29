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
	"fmt"
	"sync/atomic"
)

type rxSegmentKind uint8

const (
	rxSegRecvSlot rxSegmentKind = iota
	rxSegLeaseBlock
	rxSegWriteRing
	rxSegEOF
)

const flagReadExposed uint8 = 1

// rxSegment describes a range within a block without retaining a Go pointer.
type rxSegment struct {
	blockID uint32
	offset  uint32
	length  uint32
	kind    rxSegmentKind
	flags   uint8
}

// One poller owns head and one reader owns tail. Publishing head makes the
// segment visible; publishing tail lets the producer reuse that slot.
type rxRing struct {
	head    atomic.Uint32
	tail    atomic.Uint32
	mask    uint32
	entries []rxSegment
}

func newRXRing(capacity int) (*rxRing, error) {
	if capacity <= 0 || capacity&(capacity-1) != 0 || uint64(capacity) > 1<<31 {
		return nil, fmt.Errorf("rdma: invalid rx ring capacity %d", capacity)
	}
	return &rxRing{entries: make([]rxSegment, capacity), mask: uint32(capacity - 1)}, nil
}

func (r *rxRing) push(s rxSegment) bool {
	head := r.head.Load()
	if head-r.tail.Load() == uint32(len(r.entries)) {
		return false
	}
	r.entries[head&r.mask] = s
	r.head.Store(head + 1)
	return true
}

func (r *rxRing) pop() (rxSegment, bool) {
	tail := r.tail.Load()
	if tail == r.head.Load() {
		return rxSegment{}, false
	}
	s := r.entries[tail&r.mask]
	r.tail.Store(tail + 1)
	return s, true
}
