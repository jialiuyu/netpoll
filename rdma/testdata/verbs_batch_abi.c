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

#include "../verbs_cgo.h"
#include <arpa/inet.h>
#include <assert.h>
#include <errno.h>
#include <stdlib.h>
#include <string.h>

static struct ibv_qp qp;
static struct ibv_cq cq;
static struct ibv_comp_channel ch;
static int sends, recvs, polls, send_count, recv_count, bad_index;
static int events, acked;

static int check_send(struct ibv_qp *q, struct ibv_send_wr *wr, struct ibv_send_wr **bad)
{
    assert(q == &qp);
    static const enum ibv_wr_opcode ops[] = {
        IBV_WR_SEND, IBV_WR_SEND_WITH_IMM, IBV_WR_RDMA_WRITE, IBV_WR_RDMA_WRITE_WITH_IMM
    };
    ++sends;
    for (int i = 0; i < send_count; ++i, wr = wr->next) {
        assert(wr && wr->wr_id == (unsigned)i);
        assert(wr->opcode == ops[i % 4]);
        assert(!!(wr->send_flags & IBV_SEND_SIGNALED) == (i % 2));
        if (i % 2) assert(wr->imm_data == htonl(0x12345678));
        if (i % 4 >= 2) assert(wr->wr.rdma.remote_addr == 123 && wr->wr.rdma.rkey == 456);
        if (i == 0 || i == 1 || i == 2 || i == 3) {
            // Empty SEND, CREDIT/FIN, close fence, empty WRITE_WITH_IMM.
            assert(wr->num_sge == 0 && wr->sg_list == NULL);
        } else if (i == 4) {
            assert(wr->send_flags & IBV_SEND_INLINE);
            assert(wr->num_sge == 1 && wr->sg_list->length == 3);
            assert(memcmp((const void *)(uintptr_t)wr->sg_list->addr, "abc", 3) == 0);
        } else {
            assert(wr->num_sge == 1 && wr->sg_list->length == 19);
            assert(wr->sg_list->addr == 300 && wr->sg_list->lkey == 400);
        }
        if (i == bad_index) {
            *bad = wr;
            return ENOMEM;
        }
    }
    assert(!wr);
    return 0;
}

static int check_recv(struct ibv_qp *q, struct ibv_recv_wr *wr, struct ibv_recv_wr **bad)
{
    assert(q == &qp);
    ++recvs;
    for (int i = 0; i < recv_count; ++i, wr = wr->next) {
        assert(wr && wr->wr_id == (unsigned)i);
        assert(wr->num_sge == 1 && wr->sg_list->length == 4096);
        assert(wr->sg_list->addr == 300 && wr->sg_list->lkey == 400);
        if (i == bad_index) {
            *bad = wr;
            return ENOMEM;
        }
    }
    assert(!wr);
    return 0;
}

static int check_poll(struct ibv_cq *q, int n, struct ibv_wc *wc)
{
    assert(q == &cq && n == 64);
    ++polls;
    // All fields except wr_id, status, qp_num and vendor_err are undefined on failure.
    memset(wc, 0xff, sizeof(*wc) * n);
    const enum ibv_wc_status failures[] = {
        IBV_WC_LOC_LEN_ERR, IBV_WC_LOC_PROT_ERR, IBV_WC_REM_ACCESS_ERR,
        IBV_WC_RETRY_EXC_ERR, IBV_WC_RNR_RETRY_EXC_ERR, IBV_WC_WR_FLUSH_ERR,
        IBV_WC_GENERAL_ERR
    };
    const enum ibv_wc_opcode ops[] = {IBV_WC_SEND,IBV_WC_RDMA_WRITE,IBV_WC_RECV,IBV_WC_RECV_RDMA_WITH_IMM};
    for (int i = 0; i < 11; ++i) {
        wc[i].qp_num = 123;
        wc[i].wr_id = 1000 + i;
        if (i < 4) {
            wc[i].status = IBV_WC_SUCCESS;
            wc[i].opcode = ops[i];
            wc[i].wc_flags = i == 3 ? IBV_WC_WITH_IMM : 0;
            wc[i].imm_data = htonl(0x78563412);
            wc[i].byte_len = 19;
        } else {
            wc[i].status = failures[i - 4];
        }
    }
    return 11;
}

static int check_event(struct ibv_comp_channel *c, struct ibv_cq **q, void **context)
{
    assert(c == &ch);
    if (!events) { errno = EAGAIN; return -1; }
    --events;
    *q = &cq;
    *context = NULL;
    return 0;
}
static void check_ack(struct ibv_cq *q, unsigned n) { assert(q == &cq); acked += n; }
static int check_notify(struct ibv_cq *q, int solicited) { assert(q == &cq && !solicited); return 0; }

// Interpose only provider entry points. Everything on the Go-facing side of
// the six C batch functions is the implementation used in the native build.
#define ibv_post_send check_send
#define ibv_post_recv check_recv
#define ibv_poll_cq check_poll
#define ibv_get_cq_event check_event
#define ibv_ack_cq_events check_ack
#define ibv_req_notify_cq check_notify
#include "../verbs_cgo.c"

int main(void)
{
    struct {
        np_rdma_send_desc desc[128];
        char data[3];
    } send = { .data = {'a','b','c'} };
    np_rdma_recv_desc recv[64];
    np_rdma_wc wc[64];
    for (int i = 0; i < 128; ++i) {
        send.desc[i] = (np_rdma_send_desc){
            .wr_id = i, .opcode = i % 4, .addr = 300, .lkey = 400,
            .remote_addr = 123, .rkey = 456, .imm_data = 0x12345678,
            .flags = i % 2 ? NP_WR_SIGNALED : 0, .length = i < 4 ? 0 : 19
        };
    }
    send.desc[4].flags |= NP_WR_INLINE;
    send.desc[4].addr = sizeof(send.desc);
    send.desc[4].length = 3;
    for (int i = 0; i < 64; ++i)
        recv[i] = (np_rdma_recv_desc){.wr_id = i, .addr = 300, .lkey = 400, .length = 4096};
    send_count = 128; recv_count = 64;
    bad_index = -1;
    np_rdma_result r = np_rdma_post_send_chain(&qp, send.desc, send_count);
    assert(!r.error_code && r.count == 128 && sends == 1);
    r = np_rdma_post_recv_batch(&qp, recv, recv_count);
    assert(!r.error_code && r.count == 64 && recvs == 1);
    bad_index = 7;
    r = np_rdma_post_send_chain(&qp, send.desc, send_count);
    assert(r.error_code == ENOMEM && r.count == bad_index && sends == 2);
    r = np_rdma_post_recv_batch(&qp, recv, recv_count);
    assert(r.error_code == ENOMEM && r.count == bad_index && recvs == 2);
    r = np_rdma_post_recv_batch(&qp, recv, 65);
    assert(r.error_code == EINVAL && r.count == 0 && recvs == 2);
    r = np_rdma_post_send_chain(&qp, send.desc, 129);
    assert(r.error_code == EINVAL && r.count == 0 && sends == 2);

    // A []RecvWRDesc embedded after a uint32 in a Go/ARM32 struct can
    // start four bytes from an eight-byte boundary.
    _Alignas(8) unsigned char recv_bytes[sizeof(recv) + 4];
    memcpy(recv_bytes + 4, recv, sizeof(recv));
    bad_index = -1;
    r = np_rdma_post_recv_batch(&qp, (const void *)(recv_bytes + 4), recv_count);
    assert(!r.error_code && r.count == 64 && recvs == 3);

    assert(np_rdma_poll_cq_batch(&cq, wc, 64) == 11 && polls == 1);
    const uint8_t status[] = {0,0,0,0,1,2,3,4,5,6,255};
    for (int i = 0; i < 11; ++i) {
        assert(wc[i].wr_id == 1000u + i && wc[i].qp_num == 123 && wc[i].status == status[i]);
        assert(wc[i].opcode == (i < 4 ? i : 0));
        assert(wc[i].with_imm == (i == 3));
        assert(wc[i].imm_data == (i == 3 ? 0x78563412u : 0));
        assert(wc[i].byte_len == (i == 2 || i == 3 ? 19u : 0));
    }
    assert(!np_rdma_req_notify_cq(&cq));
    unsigned unacked = 0;
    events = 5;
    r = np_rdma_drain_comp_events(&ch, &cq, 0, &unacked);
    assert(r.count == 5 && !r.error_code && unacked == 5 && !acked);
    np_rdma_ack_cq_events(&cq, unacked);
    assert(acked == 5);
    unacked = 0; events = 5;
    r = np_rdma_drain_comp_events(&ch, &cq, 3, &unacked);
    assert(r.count == 5 && !r.error_code && unacked == 2 && acked == 8);
    return 0;
}
