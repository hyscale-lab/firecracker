// SPDX-License-Identifier: Apache-2.0
/*
 * The verbs calls that verbs.h defines inline or as macros, or that take its
 * structures, behind plain arguments: Rust keeps no copy of a libibverbs
 * layout. Functions return 0 or an error number unless they say otherwise.
 */
#include <errno.h>
#include <string.h>

#include <infiniband/verbs.h>

/*
 * Opens the device called name, or returns NULL with errno set. This file is
 * compiled with RDMA_STATIC_PROVIDERS, so ibv_get_device_list here is the
 * macro that first registers the statically linked provider.
 */
struct ibv_context *vortex_rdma_open(const char *name)
{
	struct ibv_device **list = ibv_get_device_list(NULL);
	struct ibv_context *ctx = NULL;
	int err = ENODEV;

	if (!list)
		return NULL;
	for (struct ibv_device **dev = list; *dev; dev++) {
		if (strcmp(ibv_get_device_name(*dev), name))
			continue;
		ctx = ibv_open_device(*dev);
		err = errno;
		break;
	}
	ibv_free_device_list(list);
	errno = err;
	return ctx;
}

/* Registers a window: local operations, and the peer's RDMA writes. */
struct ibv_mr *vortex_rdma_reg(struct ibv_pd *pd, void *addr, size_t len)
{
	return ibv_reg_mr(pd, addr, len,
			  IBV_ACCESS_LOCAL_WRITE | IBV_ACCESS_REMOTE_WRITE);
}

uint32_t vortex_rdma_rkey(const struct ibv_mr *mr)
{
	return mr->rkey;
}

int vortex_rdma_fd(const struct ibv_comp_channel *channel)
{
	return channel->fd;
}

/* Asks for one event on the CQ's channel at the next completion. */
int vortex_rdma_notify(struct ibv_cq *cq)
{
	return ibv_req_notify_cq(cq, 0);
}

/* A reliable-connection QP with room for depth sends and depth receives. */
struct ibv_qp *vortex_rdma_qp(struct ibv_pd *pd, struct ibv_cq *cq,
			      uint32_t depth)
{
	struct ibv_qp_init_attr attr = {
		.send_cq = cq,
		.recv_cq = cq,
		.qp_type = IBV_QPT_RC,
		.cap = {
			.max_send_wr = depth,
			.max_recv_wr = depth,
			.max_send_sge = 1,
			.max_recv_sge = 1,
		},
	};

	return ibv_create_qp(pd, &attr);
}

uint32_t vortex_rdma_qpn(const struct ibv_qp *qp)
{
	return qp->qp_num;
}

/*
 * Takes a new QP to ready-to-send against the peer's QP, over the RoCE GID
 * at gid_index of port. The peer may write into the window and no more.
 */
int vortex_rdma_connect(struct ibv_qp *qp, uint8_t port, uint8_t gid_index,
			uint32_t psn, uint32_t peer_qpn, uint32_t peer_psn,
			const uint8_t peer_gid[16])
{
	struct ibv_port_attr port_attr;
	struct ibv_qp_attr attr = {
		.qp_state = IBV_QPS_INIT,
		.port_num = port,
		.qp_access_flags = IBV_ACCESS_REMOTE_WRITE,
	};
	int err;

	err = ibv_modify_qp(qp, &attr, IBV_QP_STATE | IBV_QP_PKEY_INDEX |
			    IBV_QP_PORT | IBV_QP_ACCESS_FLAGS);
	if (err)
		return err;
	/* Both ends are on one link, so the port's MTU is the path's. */
	err = ibv_query_port(qp->context, port, &port_attr);
	if (err)
		return err;

	attr = (struct ibv_qp_attr){
		.qp_state = IBV_QPS_RTR,
		.path_mtu = port_attr.active_mtu,
		.dest_qp_num = peer_qpn,
		.rq_psn = peer_psn,
		.max_dest_rd_atomic = 1,
		.min_rnr_timer = 12,
		.ah_attr = {
			.is_global = 1,
			.port_num = port,
			.grh = { .sgid_index = gid_index, .hop_limit = 64 },
		},
	};
	memcpy(&attr.ah_attr.grh.dgid, peer_gid, 16);
	err = ibv_modify_qp(qp, &attr, IBV_QP_STATE | IBV_QP_AV |
			    IBV_QP_PATH_MTU | IBV_QP_DEST_QPN | IBV_QP_RQ_PSN |
			    IBV_QP_MAX_DEST_RD_ATOMIC | IBV_QP_MIN_RNR_TIMER);
	if (err)
		return err;

	/*
	 * A peer that does not acknowledge fails a request after 7 tries of
	 * 67 ms (4.096 us << 14). A peer without a posted receive is retried
	 * without end (7 means that): the caller's deadline ends the wait.
	 */
	attr = (struct ibv_qp_attr){
		.qp_state = IBV_QPS_RTS,
		.sq_psn = psn,
		.timeout = 14,
		.retry_cnt = 7,
		.rnr_retry = 7,
		.max_rd_atomic = 1,
	};
	return ibv_modify_qp(qp, &attr, IBV_QP_STATE | IBV_QP_SQ_PSN |
			     IBV_QP_TIMEOUT | IBV_QP_RETRY_CNT |
			     IBV_QP_RNR_RETRY | IBV_QP_MAX_QP_RD_ATOMIC);
}

/*
 * Posts a send (remote is NULL) or an RDMA write to the address *remote
 * under rkey, of len bytes at addr, which the caller has checked to lie in
 * the region of mr. An empty range has no element: some providers read a
 * length of 0 as 2 GiB. With imm, a write carries immediate data and uses
 * up a receive of the peer: what vortex_rdma_poll refuses.
 */
int vortex_rdma_post_send(struct ibv_qp *qp, uint64_t id,
			  const struct ibv_mr *mr, void *addr, uint32_t len,
			  const uint64_t *remote, uint32_t rkey, int imm)
{
	struct ibv_sge sge = {
		.addr = (uintptr_t)addr,
		.length = len,
		.lkey = mr->lkey,
	};
	struct ibv_send_wr *bad, wr = {
		.wr_id = id,
		.sg_list = &sge,
		.num_sge = len != 0,
		.opcode = remote ? IBV_WR_RDMA_WRITE : IBV_WR_SEND,
		.send_flags = IBV_SEND_SIGNALED,
	};

	if (remote) {
		wr.wr.rdma.remote_addr = *remote;
		wr.wr.rdma.rkey = rkey;
		if (imm)
			wr.opcode = IBV_WR_RDMA_WRITE_WITH_IMM;
	}
	return ibv_post_send(qp, &wr, &bad);
}

/* Posts a receive of one message into len bytes at addr, as above. */
int vortex_rdma_post_recv(struct ibv_qp *qp, uint64_t id,
			  const struct ibv_mr *mr, void *addr, uint32_t len)
{
	struct ibv_sge sge = {
		.addr = (uintptr_t)addr,
		.length = len,
		.lkey = mr->lkey,
	};
	struct ibv_recv_wr *bad, wr = {
		.wr_id = id,
		.sg_list = &sge,
		.num_sge = len != 0,
	};

	return ibv_post_recv(qp, &wr, &bad);
}

/*
 * Takes one completion off the CQ. Returns 1 with the work request's id, its
 * ibv_wc_status (0 is success) and, for a receive, the bytes of the message;
 * 0 if the CQ is empty; a negative number if the CQ failed.
 *
 * A peer's RDMA write with immediate data uses up a receive without putting
 * a message into it: the NIC completes the receive as a success, with the
 * length of the write. No end of ours sends one, so it is reported as a
 * failure, IBV_WC_REM_INV_REQ_ERR: the status of a request that the other
 * end has no place for, which here is the peer's. The caller then ends the
 * connection as after any failed completion.
 *
 * The irdma provider gives such a receive the opcode of a message on a RoCE
 * queue pair, and only the flag of immediate data tells it apart. So the
 * flag is refused too, and with it a message that carries immediate data,
 * which no end of ours sends either.
 */
int vortex_rdma_poll(struct ibv_cq *cq, uint64_t *id, uint32_t *status,
		     uint32_t *len)
{
	struct ibv_wc wc;
	int n = ibv_poll_cq(cq, 1, &wc);

	if (n > 0) {
		*id = wc.wr_id;
		*status = wc.status;
		*len = wc.byte_len;
		/* The opcode means something only in a success. */
		if (wc.status == IBV_WC_SUCCESS &&
		    (wc.opcode == IBV_WC_RECV_RDMA_WITH_IMM ||
		     (wc.wc_flags & IBV_WC_WITH_IMM)))
			*status = IBV_WC_REM_INV_REQ_ERR;
	}
	return n;
}
