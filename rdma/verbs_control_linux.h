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

#ifndef NETPOLL_RDMA_VERBS_CONTROL_H
#define NETPOLL_RDMA_VERBS_CONTROL_H

#include <dlfcn.h>
#include <errno.h>
#include <infiniband/verbs.h>
#include <stdint.h>
#include <string.h>
#include <sys/types.h>

// The strings in the ibv_device array are owned by libibverbs. Opening a
// context retains its device after the list has been freed.
static inline struct ibv_context *np_open_device(const char *name) {
    int n;
    struct ibv_device **list = ibv_get_device_list(&n);
    if (!list)
        return NULL;
    struct ibv_context *ctx = NULL;
    int err = ENODEV;
    for (int i = 0; i < n; i++) {
        if (*name && strcmp(name, ibv_get_device_name(list[i])) != 0)
            continue;
        ctx = ibv_open_device(list[i]);
        if (ctx || *name) {
            err = errno;
            break;
        }
        err = errno;
    }
    ibv_free_device_list(list);
    errno = err;
    return ctx;
}

static inline int np_query_port(struct ibv_context *ctx, uint8_t port,
                                struct ibv_port_attr *out) {
    return ibv_query_port(ctx, port, out);
}

static inline int np_query_gid(struct ibv_context *ctx, uint8_t port, int index,
                               uint8_t out[16]) {
    union ibv_gid gid;
    int rc = ibv_query_gid(ctx, port, index, &gid);
    if (!rc)
        memcpy(out, gid.raw, sizeof(gid.raw));
    return rc;
}

// _ibv_query_gid_table is the versioned libibverbs entry behind the inline
// ibv_query_gid_table API. It takes the record size for ABI extension. A
// runtime lookup avoids an ELF version dependency on IBVERBS_1.11 when
// using the legacy enumerator on older installations.
struct ibv_gid_entry;
typedef ssize_t (*np_query_table_fn)(struct ibv_context *, struct ibv_gid_entry *,
                                     size_t, uint32_t, size_t);
struct np_gid_record {
    uint8_t gid[16];
    uint32_t index, port, type, ifindex;
};
_Static_assert(sizeof(struct np_gid_record) == 32, "ibv GID record size");
static inline ssize_t np_gid_table(struct ibv_context *ctx, struct np_gid_record *out,
                                   size_t count) {
    np_query_table_fn query = (np_query_table_fn)dlsym(RTLD_DEFAULT, "_ibv_query_gid_table");
    if (!query)
        return -ENOSYS;
    return query(ctx, (struct ibv_gid_entry *)out, count, 0, sizeof(*out));
}

static inline struct ibv_mr *np_register_slab(struct ibv_pd *pd, void *base,
                                               size_t bytes, int access) {
    // Both supported access flags use the original registration ABI.
    // Avoid the modern macro redirect to the optional ibv_reg_mr_iova2.
    return (ibv_reg_mr)(pd, base, bytes, access);
}

static inline struct ibv_cq *np_create_cq(struct ibv_context *ctx, int depth,
                                          struct ibv_comp_channel *ch, int vector) {
    // Modern headers include verbs_api.h. The v12-v17 release headers
    // already have the extended CQ flags and define RAW_SCATTER_FCS.
    // A vendor fork with a partial backport can force the legacy API.
#if !defined(NP_RDMA_LEGACY_CQ) && (defined(VERBS_API_H) || defined(IBV_DEVICE_RAW_SCATTER_FCS))
    struct ibv_cq_init_attr_ex init = {};
    init.cqe = depth;
    init.channel = ch;
    init.comp_vector = vector;
    init.wc_flags = IBV_WC_STANDARD_FLAGS;
    init.comp_mask = IBV_CQ_INIT_ATTR_MASK_FLAGS;
    init.flags = IBV_CREATE_CQ_ATTR_SINGLE_THREADED;
    struct ibv_cq_ex *ex = ibv_create_cq_ex(ctx, &init);
    if (ex)
        return ibv_cq_ex_to_cq(ex);
    if (errno != EOPNOTSUPP && errno != EINVAL && errno != ENOSYS)
        return NULL;
#endif
    return ibv_create_cq(ctx, depth, NULL, ch, vector);
}

static inline struct ibv_qp *np_create_qp(struct ibv_pd *pd, struct ibv_cq *cq,
                                           int sq, int rq, uint32_t *inline_size) {
    // There is no device-wide max_inline_data verb. The provider returns the
    // effective value in the QP caps, and can reject a request that's too big.
    uint32_t requested = *inline_size;
    for (;;) {
        struct ibv_qp_init_attr init = {};
        init.qp_type = IBV_QPT_RC;
        init.send_cq = init.recv_cq = cq;
        init.cap.max_send_wr = sq;
        init.cap.max_recv_wr = rq;
        init.cap.max_send_sge = init.cap.max_recv_sge = 1;
        init.cap.max_inline_data = requested;
        struct ibv_qp *qp = ibv_create_qp(pd, &init);
        if (qp) {
            *inline_size = init.cap.max_inline_data < requested ?
                           init.cap.max_inline_data : requested;
            return qp;
        }
        if (!requested || (errno != EINVAL && errno != ENOMEM && errno != EOPNOTSUPP))
            return NULL;
        requested /= 2;
    }
}

static inline int np_qp_init(struct ibv_qp *qp, uint8_t port) {
    struct ibv_qp_attr attr = {};
    attr.qp_state = IBV_QPS_INIT;
    attr.pkey_index = 0;
    attr.port_num = port;
    attr.qp_access_flags = IBV_ACCESS_REMOTE_WRITE;
    return ibv_modify_qp(qp, &attr, IBV_QP_STATE | IBV_QP_PKEY_INDEX |
                         IBV_QP_PORT | IBV_QP_ACCESS_FLAGS);
}

static inline int np_qp_rtr(struct ibv_qp *qp, uint8_t port, uint8_t mtu,
                            uint32_t qpn, uint32_t psn, uint16_t lid,
                            uint8_t sgid, const uint8_t dgid[16]) {
    struct ibv_qp_attr attr = {};
    attr.qp_state = IBV_QPS_RTR;
    attr.path_mtu = (enum ibv_mtu)mtu;
    attr.dest_qp_num = qpn;
    attr.rq_psn = psn;
    // This transport posts only SEND and WRITE. It needs no responder
    // resources for remote READ or ATOMIC operations.
    attr.max_dest_rd_atomic = 0;
    attr.min_rnr_timer = 12;
    attr.ah_attr.port_num = port;
    attr.ah_attr.is_global = 1;
    attr.ah_attr.dlid = lid;
    attr.ah_attr.grh.sgid_index = sgid;
    attr.ah_attr.grh.hop_limit = 64;
    memcpy(attr.ah_attr.grh.dgid.raw, dgid, 16);
    return ibv_modify_qp(qp, &attr, IBV_QP_STATE | IBV_QP_AV | IBV_QP_PATH_MTU |
                         IBV_QP_DEST_QPN | IBV_QP_RQ_PSN | IBV_QP_MAX_DEST_RD_ATOMIC |
                         IBV_QP_MIN_RNR_TIMER);
}

static inline int np_qp_rts(struct ibv_qp *qp, uint32_t psn) {
    struct ibv_qp_attr attr = {};
    attr.qp_state = IBV_QPS_RTS;
    attr.sq_psn = psn;
    attr.timeout = 14;
    attr.retry_cnt = 7;
    attr.rnr_retry = 7;
    attr.max_rd_atomic = 0;
    return ibv_modify_qp(qp, &attr, IBV_QP_STATE | IBV_QP_SQ_PSN |
                         IBV_QP_TIMEOUT | IBV_QP_RETRY_CNT | IBV_QP_RNR_RETRY |
                         IBV_QP_MAX_QP_RD_ATOMIC);
}

static inline int np_qp_err(struct ibv_qp *qp) {
    struct ibv_qp_attr attr = {};
    attr.qp_state = IBV_QPS_ERR;
    return ibv_modify_qp(qp, &attr, IBV_QP_STATE);
}

static inline void *np_event_object(const struct ibv_async_event *event) {
    if (event->event_type == IBV_EVENT_QP_FATAL)
        return event->element.qp;
    if (event->event_type == IBV_EVENT_CQ_ERR)
        return event->element.cq;
    return NULL;
}

static inline int np_event_port(const struct ibv_async_event *event) {
    return event->element.port_num;
}

#endif
