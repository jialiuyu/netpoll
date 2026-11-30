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

//go:build linux && rdma

package rdma

/*
#include "verbs_cgo.h"
*/
import "C"

import (
	"sync"
	"syscall"
	"unsafe"
)

const nativeSendTableBytes = C.NP_RDMA_MAX_SEND * C.sizeof_np_rdma_send_desc

// PostRecvBatch borrows the caller's pointer-free descriptors for one cgo call.
// These checks also apply to 32-bit Linux builds.
var (
	_ [unsafe.Sizeof(RecvWRDesc{})]byte         = [C.sizeof_np_rdma_recv_desc]byte{}
	_ [unsafe.Offsetof(RecvWRDesc{}.Local)]byte = [8]byte{}
	_ [unsafe.Offsetof(SGE{}.LKey)]byte         = [8]byte{}
	_ [unsafe.Offsetof(SGE{}.Length)]byte       = [12]byte{}
)

type nativeCQBatch struct {
	completions [C.NP_RDMA_MAX_POLL]C.np_rdma_wc
	unacked     C.uint
}

type nativeSendBatch struct {
	mu          sync.Mutex
	inlineLimit int
	// The descriptor table and inline payload share one aligned, pointer-free
	// allocation. C only borrows it synchronously for ibv_post_send. All DMA
	// references retained by verbs refer instead to the registered MR slabs.
	words []uint64
}

func newNativeSendBatch(maxInline int) *nativeSendBatch {
	n := nativeSendTableBytes + C.NP_RDMA_MAX_SEND*maxInline
	return &nativeSendBatch{inlineLimit: maxInline, words: make([]uint64, (n+7)/8)}
}

// pack returns the valid prefix. If a later WR is invalid, PostSendChain
// can still submit this prefix and report exactly which descriptors it owns.
func (s *nativeSendBatch) pack(wrs []SendWRDesc) (int, error) {
	table := (*[C.NP_RDMA_MAX_SEND]C.np_rdma_send_desc)(unsafe.Pointer(&s.words[0]))
	buf := unsafe.Slice((*byte)(unsafe.Pointer(&s.words[0])), len(s.words)*8)
	tail := nativeSendTableBytes
	for i, wr := range wrs {
		if wr.Opcode > WRWriteWithImm || len(wr.Inline) > s.inlineLimit {
			return i, syscall.EINVAL
		}
		d := C.np_rdma_send_desc{
			wr_id: C.uint64_t(wr.WRID), opcode: C.uint8_t(wr.Opcode),
			addr: C.uint64_t(wr.Local.Addr), length: C.uint32_t(wr.Local.Length), lkey: C.uint32_t(wr.Local.LKey),
			remote_addr: C.uint64_t(wr.RemoteAddr), rkey: C.uint32_t(wr.RKey), imm_data: C.uint32_t(wr.ImmData),
		}
		if wr.Signaled {
			d.flags |= C.NP_WR_SIGNALED
		}
		if wr.Inline != nil {
			d.flags |= C.NP_WR_INLINE
			d.addr = C.uint64_t(tail)
			d.length = C.uint32_t(len(wr.Inline))
			d.lkey = 0
			tail += copy(buf[tail:], wr.Inline)
		}
		table[i] = d
	}
	return len(wrs), nil
}

func batchResult(r C.np_rdma_result) (int, error) {
	if r.error_code != 0 {
		return int(r.count), syscall.Errno(r.error_code)
	}
	return int(r.count), nil
}

func (*nativeVerbs) PostSendChain(qp *QP, wrs []SendWRDesc) (int, error) {
	if qp == nil || qp.native == nil || qp.batch == nil || len(wrs) > C.NP_RDMA_MAX_SEND {
		return 0, syscall.EINVAL
	}
	if len(wrs) == 0 {
		return 0, nil
	}
	s := qp.batch
	s.mu.Lock()
	defer s.mu.Unlock()
	n, packErr := s.pack(wrs)
	if n == 0 {
		return 0, packErr
	}
	desc := (*C.np_rdma_send_desc)(unsafe.Pointer(&s.words[0]))
	accepted, err := batchResult(C.np_rdma_post_send_chain((*C.struct_ibv_qp)(qp.native), desc, C.int(n)))
	if err != nil {
		return accepted, err
	}
	return accepted, packErr
}

func (*nativeVerbs) PostRecvBatch(qp *QP, wrs []RecvWRDesc) (int, error) {
	if qp == nil || qp.native == nil || len(wrs) > C.NP_RDMA_MAX_RECV {
		return 0, syscall.EINVAL
	}
	if len(wrs) == 0 {
		return 0, nil
	}
	desc := (*C.np_rdma_recv_desc)(unsafe.Pointer(&wrs[0]))
	return batchResult(C.np_rdma_post_recv_batch((*C.struct_ibv_qp)(qp.native), desc, C.int(len(wrs))))
}

func (*nativeVerbs) PollCQBatch(cq *CQ, out []WC) (int, error) {
	if cq == nil || cq.native == nil || cq.batch == nil {
		return 0, syscall.EINVAL
	}
	s := cq.batch
	limit := len(out)
	if limit > len(s.completions) {
		limit = len(s.completions)
	}
	if limit == 0 {
		return 0, nil
	}
	n := int(C.np_rdma_poll_cq_batch((*C.struct_ibv_cq)(cq.native), &s.completions[0], C.int(limit)))
	if n < 0 {
		return 0, syscall.Errno(-n)
	}
	for i := 0; i < n; i++ {
		v := &s.completions[i]
		out[i] = WC{
			WRID: uint64(v.wr_id), QPN: uint32(v.qp_num), ByteLen: uint32(v.byte_len), ImmData: uint32(v.imm_data),
			Opcode: WCOpcode(v.opcode), Status: WCStatus(v.status), WithImm: v.with_imm != 0,
		}
	}
	return n, nil
}

func (*nativeVerbs) ReqNotifyCQ(cq *CQ) error {
	if cq == nil || cq.native == nil {
		return syscall.EINVAL
	}
	if rc := C.np_rdma_req_notify_cq((*C.struct_ibv_cq)(cq.native)); rc != 0 {
		return syscall.Errno(rc)
	}
	return nil
}

func (*nativeVerbs) DrainCompEvents(cq *CQ) (int, error) {
	if cq == nil || cq.native == nil || cq.nativeChannel == nil || cq.batch == nil {
		return 0, syscall.EINVAL
	}
	// rdmaPoller owns AckBatchThresh and final acknowledgment on shutdown.
	// Passing zero keeps native and Go counts in step across partial drains.
	return batchResult(C.np_rdma_drain_comp_events((*C.struct_ibv_comp_channel)(cq.nativeChannel),
		(*C.struct_ibv_cq)(cq.native), 0, &cq.batch.unacked))
}

func (*nativeVerbs) AckCQEvents(cq *CQ, count int) error {
	if cq == nil || cq.native == nil || cq.batch == nil || count < 0 || uint64(count) > uint64(cq.batch.unacked) {
		return syscall.EINVAL
	}
	C.np_rdma_ack_cq_events((*C.struct_ibv_cq)(cq.native), C.uint(count))
	cq.batch.unacked -= C.uint(count)
	return nil
}
