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

#ifndef NETPOLL_RDMA_VERBS_CGO_H
#define NETPOLL_RDMA_VERBS_CGO_H

#include <infiniband/verbs.h>
#include <stdint.h>

enum { NP_RDMA_MAX_RECV = 64, NP_RDMA_MAX_SEND = 128, NP_RDMA_MAX_POLL = 64 };

enum np_rdma_wc_opcode { NP_WC_SEND, NP_WC_WRITE, NP_WC_RECV, NP_WC_RECV_WRITE_IMM };
enum np_rdma_wc_status {
    NP_WC_SUCCESS, NP_WC_LOCAL_LENGTH, NP_WC_LOCAL_PROT, NP_WC_REMOTE_ACCESS,
    NP_WC_RETRY_EXCEEDED, NP_WC_RNR_EXCEEDED, NP_WC_FLUSHED, NP_WC_PROVIDER_ERROR = 255
};
enum np_rdma_wr_opcode { NP_WR_SEND, NP_WR_SEND_IMM, NP_WR_WRITE, NP_WR_WRITE_IMM };
enum { NP_WR_SIGNALED = 1, NP_WR_INLINE = 2 };

typedef struct {
    uint64_t wr_id;
    uint32_t qp_num, byte_len, imm_data;
    uint8_t opcode, status, with_imm;
    uint8_t reserved[9];
} np_rdma_wc;

// Go guarantees four-byte alignment for a caller's RecvWRDesc on 32-bit
// systems. Preserve the shared offsets while allowing that alignment in C.
typedef struct __attribute__((packed, aligned(4))) {
    uint64_t wr_id, addr;
    uint32_t lkey, length;
} np_rdma_recv_desc;

typedef struct {
    uint64_t wr_id, addr, remote_addr;
    uint32_t lkey, length, rkey, imm_data;
    uint8_t opcode, flags;
    uint8_t reserved[6];
} np_rdma_send_desc;

// Both values are needed when verbs has already accepted a prefix of a chain.
typedef struct {
    int count;
    int error_code;
} np_rdma_result;

int np_rdma_poll_cq_batch(struct ibv_cq *cq, np_rdma_wc *out, int max_n);
np_rdma_result np_rdma_post_recv_batch(struct ibv_qp *qp, const np_rdma_recv_desc *descs, int count);
// An inline descriptor's addr is a byte offset from descs to its synchronous payload.
np_rdma_result np_rdma_post_send_chain(struct ibv_qp *qp, const np_rdma_send_desc *descs, int count);
int np_rdma_req_notify_cq(struct ibv_cq *cq);
np_rdma_result np_rdma_drain_comp_events(struct ibv_comp_channel *channel, struct ibv_cq *cq,
                                          unsigned ack_batch_thresh, unsigned *unacked);
void np_rdma_ack_cq_events(struct ibv_cq *cq, unsigned count);
#endif
