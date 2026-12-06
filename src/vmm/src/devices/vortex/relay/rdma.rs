// SPDX-License-Identifier: Apache-2.0

//! The relay's RDMA side: one connection at a time, of messages and of
//! writes into the peer's window (`vortex_rdma`).
//!
//! The device is opened and the wire buffer registered when the relay is
//! created. The wire buffer is the relay's window and the only memory the
//! NIC is given, so every range of an operation lies in it, and the peer can
//! write nowhere else.
//!
//! A Connect makes the queue pair and a TCP connection to the peer, over
//! which the two ends tell each other what they need (`lifeline`).
//!
//! A posted work request cannot be taken back. So whatever ends one
//! operation early, its deadline or a failure on the NIC, ends the
//! connection: the queue pair is destroyed and the relay itself answers
//! what was posted.

use std::io;
use std::net::Ipv6Addr;
use std::time::Instant;

use slab::Slab;
use vortex_channel::relay::Status;
use vortex_channel::{Region, chunk_range};
use vortex_rdma::Device;

use super::ops::{consume, os_failure};
use super::uring::Dir;
use super::{Outcome, Relay};
use crate::logger::{error, info};
use crate::rate_limiter::TokenType;
use crate::vmm_config::vortex::VortexRdmaConfig;

/// Where the RDMA connection is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum State {
    /// There is none: before a Connect, and after a Close or a Connect that
    /// failed.
    Idle,
    /// The exchange of a Connect is under way, in this slot of the table.
    Connecting(u32),
    /// Connected. The lifeline in this slot has a receive in flight, which
    /// ends when the peer closes.
    Up(u32),
    /// Ended by the peer, a failure or a deadline. Operations get `Closed`
    /// until the guest's Close.
    Down,
}

/// An operation of the guest that waits for a completion of the NIC.
#[derive(Debug)]
struct Posted {
    tag: u64,
    deadline: Instant,
    /// `In` for a ReceiveMessage, `Out` for a SendMessage or a Write.
    dir: Dir,
    len: u32,
}

#[derive(Debug)]
pub(super) struct Rdma {
    pub dev: Device,
    pub state: State,
    /// By the low half of the id of their work request.
    posted: Slab<Posted>,
    /// How many of `posted` are receives and how many are not, by `Dir`.
    /// Invariant: neither is more than `depth`, the room of the queue pair
    /// in each direction, and the completion queue holds twice that.
    count: [u32; 2],
    pub depth: u32,
    /// Counts connections, and is the high half of the id of a work
    /// request: a completion left from an earlier connection names nothing.
    epoch: u32,
}

impl Rdma {
    /// Opens the device and registers the wire buffer with it. `ring_len`
    /// is the most operations an honest guest has unanswered.
    pub fn new(config: &VortexRdmaConfig, wire: &Region, ring_len: u32) -> io::Result<Self> {
        // SAFETY: the wire buffer is mapped writable for as long as the
        // relay, which drops this device before the mapping.
        let dev = unsafe {
            Device::open(
                &config.device,
                config.port,
                config.gid_index,
                wire.as_ptr(),
                wire.size(),
                ring_len.saturating_mul(2),
            )
        }?;
        info!(
            "vortex relay: RDMA device {} is open: port {}, GID index {}, GID {}",
            config.device,
            config.port,
            config.gid_index,
            Ipv6Addr::from(dev.gid())
        );
        info!(
            "vortex relay: wire buffer of {} bytes is registered with {}, key {:#x}",
            wire.size(),
            config.device,
            dev.rkey()
        );
        Ok(Self {
            dev,
            state: State::Idle,
            posted: Slab::with_capacity(2 * ring_len as usize),
            count: [0; 2],
            depth: ring_len,
            epoch: 0,
        })
    }

    /// Readable when the NIC has completed something, see [`Self::rearm`].
    pub fn fd(&self) -> i32 {
        self.dev.fd()
    }

    /// Clears [`Self::fd`]. The caller then polls, which `Relay::run` does.
    pub fn rearm(&self) {
        if let Err(err) = self.dev.rearm() {
            error!("vortex relay: cannot ask for RDMA completions: {err}");
        }
    }

    /// The earliest deadline of a posted operation.
    pub fn deadline(&self) -> Option<Instant> {
        self.posted.iter().map(|(_, posted)| posted.deadline).min()
    }
}

impl Relay {
    /// Starts a ReceiveMessage (`Dir::In`), a SendMessage, or with `remote`
    /// a Write. False if the rate limiter refused it.
    pub(super) fn rdma_post(
        &mut self,
        dir: Dir,
        tag: u64,
        deadline: Instant,
        (offset, len): (u64, u32),
        remote: Option<u64>,
    ) -> bool {
        let refused = match &self.rdma {
            None => Some(Status::BadOp),
            // Check on guest data: the range must lie inside the wire
            // buffer, which is all that is registered. An empty receive is
            // refused, as on TCP.
            Some(_)
                if chunk_range(offset, len, self.wire.size())
                    .is_none_or(|range| dir == Dir::In && range.is_empty()) =>
            {
                Some(Status::BadRange)
            }
            Some(rdma) => match rdma.state {
                State::Idle | State::Connecting(_) => Some(Status::BadConn),
                State::Down => Some(Status::Closed),
                // Check on guest data against the peer's: a Write must lie
                // inside the window that the peer advertised.
                State::Up(_) if remote.is_some_and(|remote| !rdma.reaches(remote, len)) => {
                    Some(Status::BadRange)
                }
                // Invariant of `count`. An honest guest stays below it.
                State::Up(_) if rdma.count[dir as usize] >= rdma.depth => Some(Status::Busy),
                State::Up(_) => None,
            },
        };
        if let Some(status) = refused {
            self.answer(tag, Err((status, 0)));
            return true;
        }
        // As on TCP: a receive is charged for all it asks, and `unreceived`
        // returns what did not arrive.
        if !consume(&mut self.limiters[dir as usize], len) {
            return false;
        }
        let Some(rdma) = &mut self.rdma else {
            return true;
        };
        let entry = rdma.posted.vacant_entry();
        let id = u64::from(rdma.epoch) << 32 | entry.key() as u64;
        let posted = match (dir, remote) {
            (Dir::In, _) => rdma.dev.receive(id, offset, len),
            (Dir::Out, None) => rdma.dev.send(id, offset, len),
            (Dir::Out, Some(remote)) => rdma.dev.write(id, offset, len, remote),
        };
        match posted {
            Ok(()) => {
                entry.insert(Posted {
                    tag,
                    deadline,
                    dir,
                    len,
                });
                rdma.count[dir as usize] += 1;
            }
            Err(err) => self.answer(tag, Err(os_failure(&err))),
        }
        true
    }

    pub(super) fn rdma_close(&mut self) -> Outcome {
        match &self.rdma {
            None => Err((Status::BadOp, 0)),
            Some(rdma) if rdma.state == State::Idle => Err((Status::BadConn, 0)),
            Some(_) => {
                self.rdma_end(State::Idle);
                Ok(0)
            }
        }
    }

    /// Handles what the NIC has completed.
    pub(super) fn rdma_reap(&mut self) {
        let mut failed = false;
        while let Some(rdma) = &mut self.rdma {
            let done = match rdma.dev.poll() {
                Ok(Some(done)) => done,
                Ok(None) => break,
                Err(err) => {
                    error!("vortex relay: cannot poll the RDMA device: {err}");
                    break;
                }
            };
            let (epoch, key) = (done.id >> 32, done.id & u64::from(u32::MAX));
            let posted = usize::try_from(key)
                .ok()
                .filter(|_| epoch == u64::from(rdma.epoch))
                .and_then(|key| rdma.posted.try_remove(key));
            // Not of this connection: its operation was answered already.
            let Some(posted) = posted else {
                continue;
            };
            rdma.count[posted.dir as usize] -= 1;
            if done.status == 0 {
                let count = match posted.dir {
                    // Check on peer data: a message is at most the range.
                    Dir::In => done.len.min(posted.len),
                    Dir::Out => posted.len,
                };
                self.unreceived(&posted, count);
                self.answer(posted.tag, Ok(count));
            } else {
                // The NIC's status goes to the guest in place of an errno.
                let status = i32::try_from(done.status).unwrap_or(i32::MAX);
                self.unreceived(&posted, 0);
                self.answer(posted.tag, Err((Status::Closed, status)));
                failed = true;
            }
        }
        // The queue pair does no more work after a failure, so the
        // connection ends. But only now that the queue is empty: what had
        // completed, before the failure or behind it, is answered as
        // completed and not by `rdma_end`.
        if failed {
            self.rdma_end(State::Down);
        }
    }

    /// Ends the connection if the deadline of a posted operation has passed.
    pub(super) fn rdma_expire(&mut self, now: Instant) {
        let expired = |rdma: &Rdma| rdma.deadline().is_some_and(|deadline| deadline <= now);
        if self.rdma.as_ref().is_some_and(expired) {
            self.rdma_end(State::Down);
        }
    }

    /// Ends the RDMA connection, if there is one, and leaves `then`. The
    /// queue pair is destroyed, so nothing that was posted completes any
    /// more: it is answered here, `Timeout` if its deadline has passed and
    /// `Closed` if not. The lifeline is shut down, which tells the peer.
    pub(super) fn rdma_end(&mut self, then: State) {
        let Some(rdma) = &mut self.rdma else {
            return;
        };
        let state = std::mem::replace(&mut rdma.state, then);
        rdma.dev.close_qp();
        rdma.epoch = rdma.epoch.wrapping_add(1);
        rdma.count = [0; 2];
        let mut posted = std::mem::take(&mut rdma.posted);
        if let State::Connecting(slot) | State::Up(slot) = state {
            if let Some(conn) = self.conns.slot(slot) {
                conn.closed = true;
                conn.shutdown();
            }
            self.release(slot);
        }
        let now = Instant::now();
        for posted in posted.drain() {
            let timed_out = posted.deadline <= now;
            let status = if timed_out {
                Status::Timeout
            } else {
                Status::Closed
            };
            self.unreceived(&posted, 0);
            self.answer(posted.tag, Err((status, 0)));
        }
        // Back in place, empty and with its room.
        if let Some(rdma) = &mut self.rdma {
            rdma.posted = posted;
        }
    }

    /// Returns to the rate limiter what a receive was charged for and did
    /// not get.
    fn unreceived(&mut self, posted: &Posted, count: u32) {
        if posted.dir == Dir::In {
            let unused = u64::from(posted.len - count);
            self.limiters[Dir::In as usize].manual_replenish(unused, TokenType::Bytes);
        }
    }
}

impl Rdma {
    /// Whether `len` bytes at `remote` lie inside the peer's window.
    fn reaches(&self, remote: u64, len: u32) -> bool {
        let capacity = self.dev.peer_capacity().unwrap_or(0);
        chunk_range(remote, len, usize::try_from(capacity).unwrap_or(usize::MAX)).is_some()
    }
}
