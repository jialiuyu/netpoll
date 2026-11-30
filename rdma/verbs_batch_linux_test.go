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

import (
	"bytes"
	"os/exec"
	"path/filepath"
	"testing"
	"unsafe"
)

// Verify the cgo boundary against the installed libibverbs headers, including
// cases that depend on how a provider fills bad_wr and failed completions.
func TestNativeBatchProviderABI(t *testing.T) {
	cc, err := exec.Command("go", "env", "CC").Output()
	if err != nil {
		t.Fatal(err)
	}
	compiler := bytes.Fields(cc)
	if len(compiler) == 0 {
		t.Fatal("go env CC returned an empty compiler")
	}
	var args []string
	for _, arg := range compiler[1:] {
		args = append(args, string(arg))
	}
	bin := filepath.Join(t.TempDir(), "verbs_batch_abi")
	args = append(args, "-std=gnu11", "-Wall", "-Wextra", "-Werror", "testdata/verbs_batch_abi.c", "-libverbs", "-o", bin)
	if out, err := exec.Command(string(compiler[0]), args...).CombinedOutput(); err != nil {
		t.Fatalf("compile verbs ABI test: %v\n%s", err, out)
	}
	if out, err := exec.Command(bin).CombinedOutput(); err != nil {
		t.Fatalf("run verbs ABI test: %v\n%s", err, out)
	}
}

func TestNativePackInline(t *testing.T) {
	s := newNativeSendBatch(3)
	src := []byte{1, 2, 3}
	wrs := []SendWRDesc{
		{WRID: 2, Inline: src, Signaled: true, Opcode: WRSendWithImm, ImmData: 0x76543210},
		{WRID: 3, Inline: []byte{4, 5, 6}},
		{WRID: 4, Inline: []byte{7, 8, 9, 10}},
	}
	n, err := s.pack(wrs)
	if n != 2 || err == nil {
		t.Fatalf("invalid inline prefix %d %v", n, err)
	}
	src[0] = 0
	payload := unsafe.Slice((*byte)(unsafe.Pointer(&s.words[0])), len(s.words)*8)[nativeSendTableBytes:]
	if !bytes.Equal(payload[:6], []byte{1, 2, 3, 4, 5, 6}) {
		t.Fatal(payload[:6])
	}
	if allocs := testing.AllocsPerRun(100, func() { _, _ = s.pack(wrs[:2]) }); allocs != 0 {
		t.Fatalf("inline packing allocated %g", allocs)
	}
}
