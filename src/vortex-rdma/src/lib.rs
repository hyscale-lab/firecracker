// SPDX-License-Identifier: Apache-2.0

//! RDMA for the Vortex relay and for its test peer: reliable-connection
//! verbs on one device, around one registered region, the window.
//!
//! Two ends connect without the RDMA connection manager, which cannot
//! resolve an address from a NAT network namespace. Each makes a queue pair
//! and sends the other a [`Hello`] over a TCP connection: the number and the
//! first packet number of the queue pair, the GID of its port, and the
//! address, key and capacity of its window. After [`Device::connect`] each
//! may send messages, post receives for them, and write into the other's
//! window.
//!
//! A [`Device`] has one protection domain, one window and at most one queue
//! pair at a time. Completions come through one queue, whose descriptor
//! ([`Device::fd`]) is readable when there is something to poll.
//!
//! libibverbs and the irdma provider are linked statically (`build.rs`).
//! Every `unsafe` of the RDMA path is in this crate: `ffi` declares the
//! calls, and `shim.c` holds those that are inline in verbs.h or take its
//! structures.

mod ffi;

use std::ffi::CString;
use std::io;
use std::os::fd::RawFd;
use std::ptr::null_mut;
use std::time::{SystemTime, UNIX_EPOCH};

use libc::c_void;

/// Bytes of an encoded [`Hello`].
pub const HELLO_LEN: usize = 44;

/// A packet sequence number has 24 bits.
const PSN_MASK: u32 = 0xff_ffff;

/// What each end tells the other before the queue pairs are connected.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Hello {
    /// Number of the sender's queue pair.
    pub qpn: u32,
    /// Sequence number of the first packet the sender will send.
    pub psn: u32,
    /// Key of the sender's window, for RDMA writes into it.
    pub rkey: u32,
    /// GID of the sender's port: the address of its queue pair on RoCE.
    pub gid: [u8; 16],
    /// Address of the window in the sender's process.
    pub addr: u64,
    /// Bytes of the window.
    pub capacity: u64,
}

impl Hello {
    /// Little-endian, in the order of the fields.
    pub fn encode(&self) -> [u8; HELLO_LEN] {
        let mut bytes = [0; HELLO_LEN];
        bytes[0..4].copy_from_slice(&self.qpn.to_le_bytes());
        bytes[4..8].copy_from_slice(&self.psn.to_le_bytes());
        bytes[8..12].copy_from_slice(&self.rkey.to_le_bytes());
        bytes[12..28].copy_from_slice(&self.gid);
        bytes[28..36].copy_from_slice(&self.addr.to_le_bytes());
        bytes[36..44].copy_from_slice(&self.capacity.to_le_bytes());
        bytes
    }

    /// Every value is a `Hello`: [`Device::connect`] checks what it must.
    pub fn decode(bytes: &[u8; HELLO_LEN]) -> Self {
        let word = |at: usize| u32::from_le_bytes([0, 1, 2, 3].map(|i| bytes[at + i]));
        let long = |at: usize| u64::from(word(at)) | u64::from(word(at + 4)) << 32;
        let mut gid = [0; 16];
        gid.copy_from_slice(&bytes[12..28]);
        Self {
            qpn: word(0),
            psn: word(4),
            rkey: word(8),
            gid,
            addr: long(28),
            capacity: long(36),
        }
    }
}

/// How a work request ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Completion {
    /// The id it was posted with.
    pub id: u64,
    /// Zero if it succeeded, else the NIC's `ibv_wc_status`, after which the
    /// queue pair does no more work. A receive that the peer used up
    /// without sending a message has failed too (`shim.c`).
    pub status: u32,
    /// Bytes of the message, of a receive that succeeded.
    pub len: u32,
}

/// An open RDMA device with a window registered on it.
#[derive(Debug)]
pub struct Device {
    ctx: *mut ffi::Context,
    pd: *mut ffi::Pd,
    mr: *mut ffi::Mr,
    channel: *mut ffi::Channel,
    cq: *mut ffi::Cq,
    /// Null while there is no queue pair.
    qp: *mut ffi::Qp,
    window: *mut u8,
    len: usize,
    port: u8,
    gid_index: u8,
    gid: [u8; 16],
    /// Of the queue pair, see [`Hello::psn`].
    psn: u32,
    /// The peer's half, once connected: where `write` writes.
    peer: Option<Hello>,
}

// SAFETY: verbs objects are not tied to the thread that made them, and the
// window is memory that the caller of `open` keeps for the device.
unsafe impl Send for Device {}

impl Device {
    /// Opens the device called `name` and registers the `len` bytes at
    /// `window` with it. Operations use the RoCE GID at `gid_index` of
    /// `port`. The completion queue holds `completions` entries: the caller
    /// keeps no more work requests posted and completions unpolled together.
    ///
    /// # Safety
    ///
    /// The `len` bytes at `window` are mapped writable, and stay so until
    /// the `Device` is dropped: the NIC reads and writes them at any time,
    /// as its peer and the posted work requests ask.
    pub unsafe fn open(
        name: &str,
        port: u8,
        gid_index: u8,
        window: *mut u8,
        len: usize,
        completions: u32,
    ) -> io::Result<Self> {
        let c_name = CString::new(name)
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "device name with a NUL"))?;
        // SAFETY: `c_name` is a NUL-terminated string for the whole call.
        let ctx = made(
            unsafe { ffi::vortex_rdma_open(c_name.as_ptr()) },
            "open",
            name,
        )?;
        // From here `dev` owns what is made: an early return drops it, and
        // `drop` frees what is not null.
        let mut dev = Self {
            ctx,
            pd: null_mut(),
            mr: null_mut(),
            channel: null_mut(),
            cq: null_mut(),
            qp: null_mut(),
            window,
            len,
            port,
            gid_index,
            gid: [0; 16],
            psn: 0,
            peer: None,
        };
        // SAFETY: `ctx` is the open device.
        if unsafe { ffi::ibv_query_gid(ctx, port, gid_index.into(), &mut dev.gid) } != 0 {
            return Err(failed("read the GID", name));
        }
        if dev.gid == [0; 16] {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("RDMA device {name}: port {port} has no GID at index {gid_index}"),
            ));
        }
        // SAFETY: as above.
        dev.pd = made(
            unsafe { ffi::ibv_alloc_pd(ctx) },
            "allocate a protection domain",
            name,
        )?;
        // SAFETY: `pd` is live, and the caller vouches for the window.
        dev.mr = made(
            unsafe { ffi::vortex_rdma_reg(dev.pd, window.cast(), len) },
            "register the window",
            name,
        )?;
        // SAFETY: `ctx` is the open device.
        dev.channel = made(
            unsafe { ffi::ibv_create_comp_channel(ctx) },
            "create a completion channel",
            name,
        )?;
        // The descriptor must never block its reader, which is an event loop.
        let on: libc::c_int = 1;
        // SAFETY: FIONBIO reads one int, which `on` is for the whole call.
        if unsafe { libc::ioctl(dev.fd(), libc::FIONBIO, &on) } != 0 {
            return Err(failed("make the completion channel non-blocking", name));
        }
        let entries = i32::try_from(completions).unwrap_or(i32::MAX);
        // SAFETY: `ctx` and `channel` are live. No context pointer is used.
        dev.cq = made(
            unsafe { ffi::ibv_create_cq(ctx, entries, null_mut(), dev.channel, 0) },
            "create a completion queue",
            name,
        )?;
        // SAFETY: `cq` is live.
        code(unsafe { ffi::vortex_rdma_notify(dev.cq) })?;
        Ok(dev)
    }

    /// The GID that operations use.
    pub fn gid(&self) -> [u8; 16] {
        self.gid
    }

    /// The key of the window, as the peer is told it.
    pub fn rkey(&self) -> u32 {
        // SAFETY: `mr` is live for as long as `self`.
        unsafe { ffi::vortex_rdma_rkey(self.mr) }
    }

    /// Readable when a completion has arrived since the last [`Self::rearm`].
    /// It does not block.
    pub fn fd(&self) -> RawFd {
        // SAFETY: `channel` is live for as long as `self`.
        unsafe { ffi::vortex_rdma_fd(self.channel) }
    }

    /// Makes the queue pair, with room for `depth` sends and `depth`
    /// receives, and returns what the peer needs to connect to it.
    pub fn create_qp(&mut self, depth: u32) -> io::Result<Hello> {
        if !self.qp.is_null() {
            return Err(io::Error::from_raw_os_error(libc::EBUSY));
        }
        // SAFETY: `pd` and `cq` are live.
        let qp = unsafe { ffi::vortex_rdma_qp(self.pd, self.cq, depth) };
        if qp.is_null() {
            return Err(io::Error::last_os_error());
        }
        self.qp = qp;
        // Any number does. One that changes keeps a late packet of an
        // earlier connection from fitting a queue pair number used again.
        let now = SystemTime::now().duration_since(UNIX_EPOCH);
        self.psn = now.map_or(0, |now| now.subsec_nanos()) & PSN_MASK;
        Ok(Hello {
            // SAFETY: `qp` was made just now.
            qpn: unsafe { ffi::vortex_rdma_qpn(qp) },
            psn: self.psn,
            rkey: self.rkey(),
            gid: self.gid,
            addr: self.window as u64,
            capacity: self.len as u64,
        })
    }

    /// Connects the queue pair to the peer's. Nothing waits for the peer's
    /// program here: a peer that is not there fails the first operation.
    /// But the kernel finds the link address of the peer's GID before it
    /// returns, and for a GID that does not answer it waits up to a second.
    /// A caller that must not wait checks the GID first.
    pub fn connect(&mut self, peer: Hello) -> io::Result<()> {
        // Check on peer data: a window that wraps around the address space
        // is refused, so `write` can add an offset to its address. The rest
        // of a Hello goes to the NIC as it is: a wrong number or key fails
        // our own operations and reaches nothing of ours.
        if peer.addr.checked_add(peer.capacity).is_none() {
            return Err(io::Error::from_raw_os_error(libc::EPROTO));
        }
        let qp = self.qp()?;
        // SAFETY: `qp` is live, and the GID is 16 readable bytes.
        code(unsafe {
            ffi::vortex_rdma_connect(
                qp,
                self.port,
                self.gid_index,
                self.psn,
                peer.qpn,
                peer.psn & PSN_MASK,
                &peer.gid,
            )
        })?;
        self.peer = Some(peer);
        Ok(())
    }

    /// Bytes of the peer's window, if connected.
    pub fn peer_capacity(&self) -> Option<u64> {
        self.peer.map(|peer| peer.capacity)
    }

    /// Destroys the queue pair, if there is one. Its work requests that
    /// have not completed are dropped: the caller ends them itself.
    pub fn close_qp(&mut self) {
        if !self.qp.is_null() {
            // SAFETY: `qp` is live and is not used after this. A failure
            // leaves nothing to do.
            unsafe { ffi::ibv_destroy_qp(self.qp) };
            self.qp = null_mut();
            self.peer = None;
        }
    }

    /// Posts a send of the `len` bytes of the window at `offset`, as one
    /// message. Its completion carries `id`.
    pub fn send(&self, id: u64, offset: u64, len: u32) -> io::Result<()> {
        let (qp, addr) = (self.qp()?, self.at(offset, len)?);
        // SAFETY: `qp` and `mr` are live, and `at` checked the range. No
        // remote address makes it a send.
        code(unsafe {
            ffi::vortex_rdma_post_send(qp, id, self.mr, addr, len, std::ptr::null(), 0, 0)
        })
    }

    /// Posts a receive of one message into the `len` bytes of the window at
    /// `offset`.
    pub fn receive(&self, id: u64, offset: u64, len: u32) -> io::Result<()> {
        let (qp, addr) = (self.qp()?, self.at(offset, len)?);
        // SAFETY: `qp` and `mr` are live, and `at` checked the range.
        code(unsafe { ffi::vortex_rdma_post_recv(qp, id, self.mr, addr, len) })
    }

    /// Posts an RDMA write of the `len` bytes of the window at `offset` into
    /// the peer's window at `remote`.
    pub fn write(&self, id: u64, offset: u64, len: u32, remote: u64) -> io::Result<()> {
        self.post_write(id, offset, len, remote, false)
    }

    /// A write with immediate data, which uses up a receive of the peer
    /// without a message. A peer must refuse it, as [`Self::poll`] does: it
    /// is here for the test peer that plays a hostile one.
    pub fn write_imm(&self, id: u64, offset: u64, len: u32, remote: u64) -> io::Result<()> {
        self.post_write(id, offset, len, remote, true)
    }

    fn post_write(&self, id: u64, offset: u64, len: u32, remote: u64, imm: bool) -> io::Result<()> {
        let (qp, addr) = (self.qp()?, self.at(offset, len)?);
        let peer = self.peer.ok_or_else(not_connected)?;
        // Check on the caller's data against the peer's: the range must lie
        // in the window the peer advertised. `connect` checked that the
        // window does not wrap, so neither sum does.
        if remote
            .checked_add(len.into())
            .is_none_or(|end| end > peer.capacity)
        {
            return Err(outside());
        }
        let remote = peer.addr + remote;
        // SAFETY: `qp` and `mr` are live, `at` checked the range, and
        // `remote` is one readable u64 for the call.
        code(unsafe {
            let imm = imm.into();
            ffi::vortex_rdma_post_send(qp, id, self.mr, addr, len, &remote, peer.rkey, imm)
        })
    }

    /// Takes the events off [`Self::fd`] and asks for the next one. Call it
    /// when the descriptor is readable, and then [`Self::poll`] until it is
    /// empty. In that order no completion waits unseen: one that comes after
    /// this raises a new event, and one from before is found by the poll.
    pub fn rearm(&self) -> io::Result<()> {
        self.drain();
        // SAFETY: `cq` is live.
        code(unsafe { ffi::vortex_rdma_notify(self.cq) })
    }

    /// The next completion, if there is one. It makes no system call.
    pub fn poll(&self) -> io::Result<Option<Completion>> {
        let (mut id, mut status, mut len) = (0, 0, 0);
        // SAFETY: `cq` is live, and the three pointers are to locals.
        match unsafe { ffi::vortex_rdma_poll(self.cq, &mut id, &mut status, &mut len) } {
            0 => Ok(None),
            n if n > 0 => Ok(Some(Completion { id, status, len })),
            _ => Err(io::Error::other("the completion queue failed")),
        }
    }

    fn qp(&self) -> io::Result<*mut ffi::Qp> {
        if self.qp.is_null() {
            return Err(not_connected());
        }
        Ok(self.qp)
    }

    /// The address of `len` bytes of the window at `offset`. Invariant: a
    /// work request names only memory inside the window. The check is here,
    /// whatever the caller has checked, so that posting is safe to call.
    fn at(&self, offset: u64, len: u32) -> io::Result<*mut c_void> {
        let start = usize::try_from(offset).map_err(|_| outside())?;
        if start
            .checked_add(len as usize)
            .is_none_or(|end| end > self.len)
        {
            return Err(outside());
        }
        // SAFETY: `start` is at most `len`, so inside the window or one
        // past its end.
        Ok(unsafe { self.window.add(start) }.cast())
    }

    /// Takes and acknowledges the events on the channel.
    fn drain(&self) {
        let (mut cq, mut context) = (null_mut(), null_mut());
        let mut events = 0;
        // SAFETY: `channel` is live and the two pointers are to locals. The
        // descriptor does not block: the call fails when it is empty.
        while unsafe { ffi::ibv_get_cq_event(self.channel, &mut cq, &mut context) } == 0 {
            events += 1;
        }
        // SAFETY: `cq` is live. It is the only queue on the channel, so
        // every event taken was its own.
        unsafe { ffi::ibv_ack_cq_events(self.cq, events) };
    }
}

impl Drop for Device {
    fn drop(&mut self) {
        self.close_qp();
        // SAFETY: each pointer is null or an object that `open` made and
        // that nothing else frees. They go in the reverse order of their
        // making. The queue is destroyed with no event left on the channel,
        // which libibverbs would wait for: no queue pair is left to raise
        // one. A failure leaves nothing to do.
        unsafe {
            if !self.cq.is_null() {
                self.drain();
                ffi::ibv_destroy_cq(self.cq);
            }
            if !self.channel.is_null() {
                ffi::ibv_destroy_comp_channel(self.channel);
            }
            if !self.mr.is_null() {
                ffi::ibv_dereg_mr(self.mr);
            }
            if !self.pd.is_null() {
                ffi::ibv_dealloc_pd(self.pd);
            }
            ffi::ibv_close_device(self.ctx);
        }
    }
}

/// A pointer from libibverbs: null is a failure, with errno set.
fn made<T>(ptr: *mut T, what: &str, name: &str) -> io::Result<*mut T> {
    if ptr.is_null() {
        return Err(failed(what, name));
    }
    Ok(ptr)
}

fn failed(what: &str, name: &str) -> io::Error {
    let err = io::Error::last_os_error();
    io::Error::new(
        err.kind(),
        format!("RDMA device {name}: cannot {what}: {err}"),
    )
}

/// A result from libibverbs: zero, or an error number.
fn code(err: libc::c_int) -> io::Result<()> {
    match err {
        0 => Ok(()),
        err => Err(io::Error::from_raw_os_error(err)),
    }
}

fn not_connected() -> io::Error {
    io::Error::from_raw_os_error(libc::ENOTCONN)
}

fn outside() -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, "range outside the window")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hello_survives_the_wire() {
        let mut gid = [0; 16];
        gid.iter_mut().zip(1..).for_each(|(byte, i)| *byte = i);
        let hello = Hello {
            qpn: 0x0102_0304,
            psn: 0x00a1_b2c3,
            rkey: 0xdead_beef,
            gid,
            addr: 0x7f12_3456_789a_bcde,
            capacity: 1 << 40,
        };
        let bytes = hello.encode();
        assert_eq!(Hello::decode(&bytes), hello);
        // Little-endian whatever the host is, and nothing overlaps.
        assert_eq!(bytes[0..4], [4, 3, 2, 1]);
        assert_eq!(bytes[12..28], gid);
        assert_eq!(bytes[43], 0);
    }
}
