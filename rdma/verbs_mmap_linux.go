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

//go:build linux && rdma && cgo

package rdma

import "sync"

// Only the slab allocator knows the provenance of an anonymous mapping. A
// []byte alone cannot distinguish mmap memory from a pointer into the Go heap.
// Publish the exact mapping only for the duration of the registration call.
var registeringSlabs sync.Map // *byte -> length

func registerMappedSlab(b VerbsBackend, pd *PD, data []byte, access AccessFlags) (*MR, error) {
	base := &data[0]
	registeringSlabs.Store(base, len(data))
	defer registeringSlabs.Delete(base)
	return b.RegisterMR(pd, data, access)
}

func isPoolMapping(data []byte) bool {
	if len(data) == 0 {
		return false
	}
	size, ok := registeringSlabs.Load(&data[0])
	return ok && size.(int) == len(data)
}
