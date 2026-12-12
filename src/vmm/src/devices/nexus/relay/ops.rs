// SPDX-License-Identifier: Apache-2.0

//! How the relay starts the guest's operations. Every value from the guest
//! is checked here before it is used: a number against the table, a range
//! against the wire buffer.

use std::io;
use std::net::{Ipv4Addr, SocketAddrV4, TcpListener};
use std::ops::Range;
use std::os::fd::{AsRawFd, OwnedFd};
use std::time::Instant;

use nexus_channel::chunk_range;
use nexus_channel::relay::{Op, Request, Status};

use super::conns::{Conn, Kind, Waiting, sockaddr, tcp_socket};
use super::uring::Dir;
use super::{Failure, Outcome, Relay};
use crate::io_uring::IoUringError;
use crate::logger::error;
use crate::rate_limiter::{RateLimiter, TokenType};

/// A validated header just posted in this drain. No CQE can be reaped
/// before the next request is admitted or this candidate is discarded.
pub(super) struct Header {
    id: u32,
    tag: u64,
    range: Range<usize>,
}

impl Header {
    fn matches(&self, id: u32, tag: u64, range: &Range<usize>) -> bool {
        self.id == id
            && self.tag.checked_add(1) == Some(tag)
            && (self.range.end <= range.start || range.end <= self.range.start)
    }
}

impl Relay {
    /// Gives `sock` a number: a free slot of the table, and the same slot of
    /// io_uring's fixed files.
    pub(super) fn open(&mut self, sock: OwnedFd, kind: Kind) -> Outcome {
        let slot = self.conns.free().ok_or((Status::Limit, 0))?;
        self.sockets
            .set(slot, sock.as_raw_fd())
            .map_err(|err| ring_failure("register a socket", &err))?;
        self.conns.set(slot, Some(Conn::new(sock, kind)));
        Ok(slot)
    }

    /// Frees `slot` if the guest is done with it and io_uring is too.
    pub(super) fn release(&mut self, slot: u32) {
        if self
            .conns
            .slot(slot)
            .is_some_and(|conn| conn.closed && conn.in_flight == 0)
        {
            // The fixed file first: it is the last use of the socket.
            if let Err(err) = self.sockets.set(slot, -1) {
                error!("nexus relay: cannot unregister a socket: {err}");
            }
            self.conns.set(slot, None);
        }
    }

    pub(super) fn connect(
        &mut self,
        tag: u64,
        deadline: Instant,
        addr: Ipv4Addr,
        port: u16,
    ) -> Result<(), Failure> {
        let sock = tcp_socket().map_err(|err| os_failure(&err))?;
        let slot = self.open(sock, Kind::Connecting(Box::new(sockaddr(addr, port))))?;
        let Some(conn) = self.conns.slot(slot) else {
            return Ok(());
        };
        let Kind::Connecting(addr) = &conn.kind else {
            return Ok(());
        };
        match self.sockets.connect(slot, addr) {
            Ok(()) => {
                conn.in_flight = 1;
                conn.waiting[Dir::Out as usize] = Some(Waiting {
                    tag,
                    deadline,
                    len: 0,
                    expired: false,
                });
                Ok(())
            }
            Err(err) => {
                conn.closed = true;
                self.release(slot);
                Err(ring_failure("push a connect", &err))
            }
        }
    }

    pub(super) fn listen(&mut self, port: u16) -> Outcome {
        // On every address of the namespace this process is in.
        let listener = TcpListener::bind(SocketAddrV4::new(Ipv4Addr::UNSPECIFIED, port))
            .map_err(|err| os_failure(&err))?;
        self.open(listener.into(), Kind::Listener { parked: None })
    }

    /// `None` if the Accept now waits for a connection.
    pub(super) fn accept(&mut self, tag: u64, deadline: Instant, id: u32) -> Option<Outcome> {
        // Check on guest data: the number must name a listener.
        let Some(conn) = self.conns.get(id) else {
            return Some(Err((Status::BadConn, 0)));
        };
        let Kind::Listener { parked } = &mut conn.kind else {
            return Some(Err((Status::BadConn, 0)));
        };
        if let Some(parked) = parked.take() {
            if let Some(conn) = self.conns.slot(parked) {
                conn.hidden = false;
            }
            return Some(Ok(parked));
        }
        if conn.waiting[Dir::In as usize].is_some() {
            return Some(Err((Status::Busy, 0)));
        }
        // One accept in flight serves every Accept in turn: the accept of an
        // Accept that timed out is still there.
        if conn.in_flight == 0 {
            if let Err(err) = self.sockets.accept(id) {
                return Some(Err(ring_failure("push an accept", &err)));
            }
            conn.in_flight = 1;
        }
        conn.waiting[Dir::In as usize] = Some(Waiting {
            tag,
            deadline,
            len: 0,
            expired: false,
        });
        None
    }

    /// Starts a Send or a Receive. False if the rate limiter refused it.
    pub(super) fn transfer(
        &mut self,
        dir: Dir,
        request: Request,
        deadline: Instant,
        (id, offset, len): (u32, u64, u32),
        header: &mut Option<Header>,
    ) -> bool {
        let previous = header.take();
        let tag = request.tag;
        // Check on guest data: the range must lie inside the wire buffer. An
        // empty Receive is refused, so that a count of zero is never success.
        let range = chunk_range(offset, len, self.wire.size())
            .filter(|range| dir == Dir::Out || !range.is_empty());
        // Check on guest data: the number must name a connected socket.
        let conn = self
            .conns
            .get(id)
            .filter(|conn| matches!(conn.kind, Kind::Stream));
        let (range, conn) = match (range, conn) {
            (Some(range), Some(conn)) if conn.waiting[dir as usize].is_none() => (range, conn),
            (range, conn) => {
                let status = match (range, conn) {
                    (None, _) => Status::BadRange,
                    (_, None) => Status::BadConn,
                    _ => Status::Busy,
                };
                self.answer(tag, Err((status, 0)));
                return true;
            }
        };
        // The rate limiter sits where a send or a receive goes to io_uring.
        // A Receive is charged for all it asks; `transferred` returns what
        // did not arrive.
        if !consume(&mut self.limiters[dir as usize], len) {
            return false;
        }
        let addr = self.wire.as_ptr() as usize + range.start;
        match self.sockets.transfer(id, dir, addr, len) {
            Ok(()) => {
                if matches!(request.op, Op::SendPaired { .. }) {
                    *header = Some(Header { id, tag, range });
                } else if dir == Dir::In {
                    conn.paired = previous.is_some_and(|h| h.matches(id, tag, &range));
                }
                conn.in_flight += 1;
                conn.waiting[dir as usize] = Some(Waiting {
                    tag,
                    deadline,
                    len,
                    expired: false,
                });
            }
            Err(err) => self.answer(tag, Err(ring_failure("push a transfer", &err))),
        }
        true
    }

    pub(super) fn close(&mut self, id: u32) -> Outcome {
        // Check on guest data: the number must name something open.
        let conn = self.conns.get(id).ok_or((Status::BadConn, 0))?;
        conn.closed = true;
        // What is in flight ends now, and its operations are answered.
        conn.shutdown();
        let parked = match &mut conn.kind {
            Kind::Listener { parked } => parked.take(),
            _ => None,
        };
        // The guest never had the number of a parked connection.
        for slot in parked.into_iter().chain([id]) {
            if let Some(conn) = self.conns.slot(slot) {
                conn.closed = true;
            }
            self.release(slot);
        }
        Ok(0)
    }
}

pub(super) fn os_failure(err: &io::Error) -> Failure {
    (Status::Io, err.raw_os_error().unwrap_or(libc::EIO))
}

/// A failure of our own io_uring, which the guest cannot cause: the ring
/// holds two entries per connection and each has at most two operations.
pub(super) fn ring_failure(what: &str, err: &IoUringError) -> Failure {
    error!("nexus relay: cannot {what}: {err}");
    (Status::Io, libc::EIO)
}

/// Takes one operation of `len` bytes from a rate limiter, or nothing.
pub(super) fn consume(limiter: &mut RateLimiter, len: u32) -> bool {
    if !limiter.consume(1, TokenType::Ops) {
        return false;
    }
    if !limiter.consume(len.into(), TokenType::Bytes) {
        limiter.manual_replenish(1, TokenType::Ops);
        return false;
    }
    true
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn header_requires_same_stream_next_tag_and_disjoint_ranges() {
        let mut h = Header { id: 2, tag: 9, range: 32..48 };
        assert!(h.matches(2, 10, &(0..32)));
        assert!(h.matches(2, 10, &(48..90)));
        assert!(!h.matches(2, 10, &(0..33)));
        assert!(!h.matches(3, 10, &(0..32)));
        assert!(!h.matches(2, 9, &(0..32)));
        assert!(!h.matches(2, 11, &(0..32)));
        h.tag = u64::MAX;
        assert!(!h.matches(2, 0, &(0..32)));
    }
}
