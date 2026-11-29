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

import "testing"

func TestWRIDLayout(t *testing.T) {
	for _, tt := range []struct {
		send      bool
		gen, conn uint16
		tag       uint32
		id        uint64
	}{
		{false, 0, 0, 0, 0},
		{false, 0x1234, 0x5678, 0x9abcdef0, 0x123456789abcdef0},
		{true, 0x1234, 0x5678, 0x9abcdef0, 0x923456789abcdef0},
		{true, 0x7fff, 0xffff, 0xffffffff, 0xffffffffffffffff},
	} {
		id, err := encodeWRID(tt.send, tt.gen, tt.conn, tt.tag)
		if err != nil || id != tt.id {
			t.Fatalf("encode(%+v) = %#x, %v", tt, id, err)
		}
		send, gen, conn, tag := decodeWRID(tt.id)
		if send != tt.send || gen != tt.gen || conn != tt.conn || tag != tt.tag {
			t.Fatalf("decode(%#x) = %t %#x %#x %#x", tt.id, send, gen, conn, tag)
		}
	}
	if _, err := encodeWRID(false, 0x8000, 0, 0); err == nil {
		t.Fatal("generation overflow accepted")
	}
}
