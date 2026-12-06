// SPDX-License-Identifier: Apache-2.0

//! The calls into libibverbs and into `shim.c`. The objects are opaque
//! here: only C looks inside them.

use libc::{c_char, c_int, c_uint, c_void};

macro_rules! opaque {
    ($($name:ident),*) => {$(
        #[repr(C)]
        pub(crate) struct $name {
            _opaque: [u8; 0],
        }
    )*};
}
opaque!(Context, Pd, Mr, Channel, Cq, Qp);

unsafe extern "C" {
    // libibverbs. Pointers are null on failure, with errno set; integers
    // are 0 or an error number, but -1 with errno set for the two noted.
    pub(crate) fn ibv_close_device(ctx: *mut Context) -> c_int;
    pub(crate) fn ibv_alloc_pd(ctx: *mut Context) -> *mut Pd;
    pub(crate) fn ibv_dealloc_pd(pd: *mut Pd) -> c_int;
    pub(crate) fn ibv_dereg_mr(mr: *mut Mr) -> c_int;
    pub(crate) fn ibv_create_comp_channel(ctx: *mut Context) -> *mut Channel;
    pub(crate) fn ibv_destroy_comp_channel(channel: *mut Channel) -> c_int;
    pub(crate) fn ibv_create_cq(
        ctx: *mut Context,
        entries: c_int,
        cq_context: *mut c_void,
        channel: *mut Channel,
        comp_vector: c_int,
    ) -> *mut Cq;
    pub(crate) fn ibv_destroy_cq(cq: *mut Cq) -> c_int;
    /// -1 with errno set.
    pub(crate) fn ibv_get_cq_event(
        channel: *mut Channel,
        cq: *mut *mut Cq,
        cq_context: *mut *mut c_void,
    ) -> c_int;
    pub(crate) fn ibv_ack_cq_events(cq: *mut Cq, events: c_uint);
    pub(crate) fn ibv_destroy_qp(qp: *mut Qp) -> c_int;
    /// -1 with errno set.
    pub(crate) fn ibv_query_gid(
        ctx: *mut Context,
        port: u8,
        index: c_int,
        gid: *mut [u8; 16],
    ) -> c_int;

    // shim.c, which says what each does.
    pub(crate) fn vortex_rdma_open(name: *const c_char) -> *mut Context;
    pub(crate) fn vortex_rdma_reg(pd: *mut Pd, addr: *mut c_void, len: usize) -> *mut Mr;
    pub(crate) fn vortex_rdma_rkey(mr: *const Mr) -> u32;
    pub(crate) fn vortex_rdma_fd(channel: *const Channel) -> c_int;
    pub(crate) fn vortex_rdma_notify(cq: *mut Cq) -> c_int;
    pub(crate) fn vortex_rdma_qp(pd: *mut Pd, cq: *mut Cq, depth: u32) -> *mut Qp;
    pub(crate) fn vortex_rdma_qpn(qp: *const Qp) -> u32;
    pub(crate) fn vortex_rdma_connect(
        qp: *mut Qp,
        port: u8,
        gid_index: u8,
        psn: u32,
        peer_qpn: u32,
        peer_psn: u32,
        peer_gid: *const [u8; 16],
    ) -> c_int;
    pub(crate) fn vortex_rdma_post_send(
        qp: *mut Qp,
        id: u64,
        mr: *const Mr,
        addr: *mut c_void,
        len: u32,
        remote: *const u64,
        rkey: u32,
        imm: c_int,
    ) -> c_int;
    pub(crate) fn vortex_rdma_post_recv(
        qp: *mut Qp,
        id: u64,
        mr: *const Mr,
        addr: *mut c_void,
        len: u32,
    ) -> c_int;
    pub(crate) fn vortex_rdma_poll(
        cq: *mut Cq,
        id: *mut u64,
        status: *mut u32,
        len: *mut u32,
    ) -> c_int;
}
