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

#include "verbs_cgo.h"

#include <arpa/inet.h>
#include <errno.h>
#include <limits.h>
#include <stddef.h>

_Static_assert(sizeof(np_rdma_wc) == 32, "completion ABI");
_Static_assert(sizeof(np_rdma_recv_desc) == 24, "receive descriptor ABI");
_Static_assert(_Alignof(np_rdma_recv_desc) == 4, "Go receive descriptor alignment");
_Static_assert(sizeof(np_rdma_send_desc) == 48, "send descriptor ABI");

// Posting returns a positive errno. A few providers use -errno or -1/errno.
static int verbs_error(int rc)
{
    if (rc == -1)
        return errno ? errno : EIO;
    return rc < 0 ? -rc : rc;
}

static uint8_t wc_status(enum ibv_wc_status status)
{
    switch (status) {
    case IBV_WC_SUCCESS:          return NP_WC_SUCCESS;
    case IBV_WC_LOC_LEN_ERR:      return NP_WC_LOCAL_LENGTH;
    case IBV_WC_LOC_PROT_ERR:     return NP_WC_LOCAL_PROT;
    case IBV_WC_REM_ACCESS_ERR:   return NP_WC_REMOTE_ACCESS;
    case IBV_WC_RETRY_EXC_ERR:    return NP_WC_RETRY_EXCEEDED;
    case IBV_WC_RNR_RETRY_EXC_ERR:return NP_WC_RNR_EXCEEDED;
    case IBV_WC_WR_FLUSH_ERR:     return NP_WC_FLUSHED;
    default:                      return NP_WC_PROVIDER_ERROR;
    }
}

int np_rdma_poll_cq_batch(struct ibv_cq *cq, np_rdma_wc *out, int max_n)
{
    struct ibv_wc batch[NP_RDMA_MAX_POLL];
    if (max_n < 0 || max_n > NP_RDMA_MAX_POLL || !cq || (max_n && !out))
        return -EINVAL;
    if (!max_n)
        return 0;
    errno = 0;
    int n = ibv_poll_cq(cq, max_n, batch);
    if (n < 0)
        return -verbs_error(n);
    for (int i = 0; i < n; ++i) {
        const struct ibv_wc *wc = &batch[i];
        np_rdma_wc value = {
            .wr_id = wc->wr_id,
            .qp_num = wc->qp_num,
            .status = wc_status(wc->status)
        };
        // On error only wr_id, status, qp_num and vendor_err are valid.
        if (wc->status == IBV_WC_SUCCESS) {
            switch (wc->opcode) {
            case IBV_WC_SEND:               value.opcode = NP_WC_SEND; break;
            case IBV_WC_RDMA_WRITE:         value.opcode = NP_WC_WRITE; break;
            case IBV_WC_RECV:               value.opcode = NP_WC_RECV; break;
            case IBV_WC_RECV_RDMA_WITH_IMM: value.opcode = NP_WC_RECV_WRITE_IMM; break;
            default:                        value.status = NP_WC_PROVIDER_ERROR; break;
            }
            if (value.opcode == NP_WC_RECV || value.opcode == NP_WC_RECV_WRITE_IMM) {
                value.byte_len = wc->byte_len;
                if (wc->wc_flags & IBV_WC_WITH_IMM) {
                    value.with_imm = 1;
                    value.imm_data = ntohl(wc->imm_data);
                }
            }
        }
        out[i] = value;
    }
    return n;
}

np_rdma_result np_rdma_post_recv_batch(struct ibv_qp *qp, const np_rdma_recv_desc *descs, int count)
{
    if (count < 0 || count > NP_RDMA_MAX_RECV || !qp || (count && !descs))
        return (np_rdma_result){0, EINVAL};
    if (!count)
        return (np_rdma_result){0, 0};

    struct ibv_recv_wr wr[NP_RDMA_MAX_RECV];
    struct ibv_sge sge[NP_RDMA_MAX_RECV];
    for (int i = 0; i < count; ++i) {
        const np_rdma_recv_desc *d = &descs[i];
        wr[i] = (struct ibv_recv_wr){
            .wr_id = d->wr_id, .next = i + 1 < count ? &wr[i + 1] : NULL,
            .sg_list = d->length ? &sge[i] : NULL, .num_sge = d->length ? 1 : 0
        };
        if (d->length)
            sge[i] = (struct ibv_sge){.addr = d->addr, .length = d->length, .lkey = d->lkey};
    }
    struct ibv_recv_wr *bad = NULL;
    errno = 0;
    int rc = ibv_post_recv(qp, wr, &bad);
    return rc ? (np_rdma_result){bad ? (int)(bad - wr) : 0, verbs_error(rc)}
              : (np_rdma_result){count, 0};
}

np_rdma_result np_rdma_post_send_chain(struct ibv_qp *qp, const np_rdma_send_desc *descs, int count)
{
    if (count < 0 || count > NP_RDMA_MAX_SEND || !qp || (count && !descs))
        return (np_rdma_result){0, EINVAL};
    if (!count)
        return (np_rdma_result){0, 0};

    struct ibv_send_wr wr[NP_RDMA_MAX_SEND];
    struct ibv_sge sge[NP_RDMA_MAX_SEND];
    for (int i = 0; i < count; ++i) {
        const np_rdma_send_desc *d = &descs[i];
        wr[i] = (struct ibv_send_wr){
            .wr_id = d->wr_id, .next = i + 1 < count ? &wr[i + 1] : NULL,
            .send_flags = (d->flags & NP_WR_INLINE ? IBV_SEND_INLINE : 0) |
                          (d->flags & NP_WR_SIGNALED ? IBV_SEND_SIGNALED : 0),
            // A zero-length SGE is not an empty message. FIN, credit updates
            // and the zero-byte RDMA WRITE fence must have no SGE at all.
            .num_sge = d->length ? 1 : 0, .sg_list = d->length ? &sge[i] : NULL
        };
        if (d->length) {
            uint64_t addr = d->flags & NP_WR_INLINE
                ? (uintptr_t)((const uint8_t *)descs + d->addr) : d->addr;
            sge[i] = (struct ibv_sge){.addr = addr, .length = d->length, .lkey = d->lkey};
        }
        switch (d->opcode) {
        case NP_WR_SEND:      wr[i].opcode = IBV_WR_SEND; break;
        case NP_WR_SEND_IMM:  wr[i].opcode = IBV_WR_SEND_WITH_IMM; break;
        case NP_WR_WRITE:     wr[i].opcode = IBV_WR_RDMA_WRITE; break;
        case NP_WR_WRITE_IMM: wr[i].opcode = IBV_WR_RDMA_WRITE_WITH_IMM; break;
        default: return (np_rdma_result){0, EINVAL};
        }
        if (d->opcode == NP_WR_SEND_IMM || d->opcode == NP_WR_WRITE_IMM)
            wr[i].imm_data = htonl(d->imm_data);
        if (d->opcode == NP_WR_WRITE || d->opcode == NP_WR_WRITE_IMM) {
            wr[i].wr.rdma.remote_addr = d->remote_addr;
            wr[i].wr.rdma.rkey = d->rkey;
        }
    }
    struct ibv_send_wr *bad = NULL;
    errno = 0;
    int rc = ibv_post_send(qp, wr, &bad);
    return rc ? (np_rdma_result){bad ? (int)(bad - wr) : 0, verbs_error(rc)}
              : (np_rdma_result){count, 0};
}

int np_rdma_req_notify_cq(struct ibv_cq *cq)
{
    errno = 0;
    return verbs_error(ibv_req_notify_cq(cq, 0));
}

np_rdma_result np_rdma_drain_comp_events(struct ibv_comp_channel *channel, struct ibv_cq *cq,
                                          unsigned ack_batch_thresh, unsigned *unacked)
{
    int n = 0;
    while (n < INT_MAX && *unacked < UINT_MAX) {
        struct ibv_cq *event_cq;
        void *context;
        if (ibv_get_cq_event(channel, &event_cq, &context)) {
            if (errno == EINTR)
                continue;
            if (errno == EAGAIN || errno == EWOULDBLOCK)
                return (np_rdma_result){n, 0};
            return (np_rdma_result){n, errno ? errno : EIO};
        }
        if (event_cq != cq) {
            // The transport allocates a dedicated channel per CQ.
            ibv_ack_cq_events(event_cq, 1);
            return (np_rdma_result){n, EPROTO};
        }
        ++*unacked;
        ++n;
        if (ack_batch_thresh && *unacked >= ack_batch_thresh) {
            ibv_ack_cq_events(cq, *unacked);
            *unacked = 0;
        }
    }
    return (np_rdma_result){n, 0};
}

void np_rdma_ack_cq_events(struct ibv_cq *cq, unsigned count)
{
    if (count)
        ibv_ack_cq_events(cq, count);
}
