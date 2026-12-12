// SPDX-License-Identifier: Apache-2.0

//! How the guest's operations on sockets end: io_uring completes them, or
//! their deadline passes. Those on the NIC end in [`super::rdma`].

use std::os::fd::{FromRawFd, OwnedFd, RawFd};
use std::time::{Duration, Instant};

use nexus_channel::relay::{Reply, Status};

use super::Relay;
use super::conns::{Conn, Kind, Waiting, tcp_nodelay};
use super::rdma::Rdma;
use super::uring::Dir;
use crate::logger::error;
use crate::rate_limiter::TokenType;

/// Only the first CQE can share the other operation's wake. In particular
/// after a Receive-first completion the guest may already have reparked.
fn quiet_send(conn: &mut Conn, dir: Dir, result: Result<u32, i32>, waiting: &Waiting) -> bool {
    if !std::mem::take(&mut conn.paired)
        || dir != Dir::Out
        || conn.closed
        || result != Ok(waiting.len)
        || waiting.expired
    {
        return false;
    }
    let now = Instant::now();
    waiting.deadline > now
        && conn.waiting[Dir::In as usize]
            .as_ref()
            .is_some_and(|recv| !recv.expired && recv.deadline > now)
}

impl Relay {
    /// Handles the operations that io_uring has completed.
    pub(super) fn reap(&mut self) {
        loop {
            let (token, result) = match self.sockets.pop() {
                Ok(Some(completed)) => completed,
                Ok(None) => return,
                Err(err) => return error!("nexus relay: cannot read io_uring: {err}"),
            };
            let Some(conn) = self.conns.slot(token.slot) else {
                continue;
            };
            conn.in_flight = conn.in_flight.saturating_sub(1);
            let waiting = conn.waiting[token.dir as usize].take();
            let closed = conn.closed;
            match conn.kind {
                Kind::Listener { .. } => self.accepted(token.slot, result, waiting, closed),
                Kind::Rdma(_) => self.lifeline(token.slot, result, waiting, closed),
                Kind::Connecting(_) => {
                    if let Some(waiting) = waiting {
                        let done = match result {
                            Ok(_) if !closed => {
                                conn.kind = Kind::Stream;
                                Ok(token.slot)
                            }
                            // The connection never was: its number is free.
                            _ => {
                                conn.closed = true;
                                Err(match result {
                                    _ if waiting.expired => (Status::Timeout, 0),
                                    Err(errno) if !closed => (Status::Io, errno),
                                    _ => (Status::Closed, 0),
                                })
                            }
                        };
                        self.answer(waiting.tag, done);
                    }
                }
                Kind::Stream => {
                    if let Some(waiting) = waiting {
                        let quiet = quiet_send(conn, token.dir, result, &waiting);
                        self.transferred(token.dir, result, &waiting, quiet);
                    }
                }
            }
            self.release(token.slot);
        }
    }

    /// An accept completed on the listener in `slot`, with a new socket.
    pub(super) fn accepted(
        &mut self,
        slot: u32,
        result: Result<u32, i32>,
        waiting: Option<Waiting>,
        closed: bool,
    ) {
        let mut done = result
            .map_err(|errno| (Status::Io, errno))
            .and_then(|fd| RawFd::try_from(fd).map_err(|_| (Status::Io, libc::EBADF)))
            .and_then(|fd| {
                // SAFETY: the accept returned this descriptor as new and
                // open, and nothing else owns it.
                let sock = unsafe { OwnedFd::from_raw_fd(fd) };
                tcp_nodelay(&sock).map_err(|err| super::ops::os_failure(&err))?;
                // Without a free number the socket is dropped: closed.
                self.open(sock, Kind::Stream)
            });
        if closed {
            // The listener was closed under the accept.
            if let Ok(id) = done {
                if let Some(conn) = self.conns.slot(id) {
                    conn.closed = true;
                }
                self.release(id);
            }
            done = Err((Status::Closed, 0));
        }
        match (waiting, done) {
            (Some(waiting), done) => self.answer(waiting.tag, done),
            // Parked: the number is not the guest's until an Accept
            // returns it.
            (None, Ok(id)) => {
                if let Some(conn) = self.conns.slot(id) {
                    conn.hidden = true;
                }
                if let Some(Kind::Listener { parked }) =
                    self.conns.slot(slot).map(|conn| &mut conn.kind)
                {
                    *parked = Some(id);
                }
            }
            // Nobody waits for an accept that failed.
            (None, Err(_)) => {}
        }
    }

    /// A send or a receive completed.
    fn transferred(&mut self, dir: Dir, result: Result<u32, i32>, waiting: &Waiting, quiet: bool) {
        let count = result.unwrap_or(0).min(waiting.len);
        if dir == Dir::In {
            let unused = u64::from(waiting.len - count);
            self.limiters[dir as usize].manual_replenish(unused, TokenType::Bytes);
        }
        let complete = count == waiting.len || (dir == Dir::In && count > 0);
        let (status, errno) = match result {
            Ok(_) if complete => (Status::Ok, 0),
            _ if waiting.expired => (Status::Timeout, 0),
            // A receive of nothing is the end of the stream. A send that
            // stopped short met a socket that was shut down.
            Ok(_) | Err(libc::EPIPE | libc::ECONNRESET) => (Status::Closed, 0),
            Err(errno) => (Status::Io, errno.unsigned_abs()),
        };
        let reply = Reply {
            tag: waiting.tag,
            status,
            value: count,
            errno,
        };
        if quiet {
            self.rings.complete_paired_send(reply.encode());
        } else {
            self.reply(reply);
        }
    }

    /// Ends the operations whose deadline has passed. A connection is shut
    /// down for it: its operation is answered `Timeout` when io_uring
    /// returns it, and every later one `Closed`. A listener is not: its
    /// Accept is answered now, and the accept stays in flight for the next.
    pub(super) fn expire(&mut self) {
        let now = Instant::now();
        for slot in 0..self.conns.len() {
            let Some(conn) = self.conns.slot(slot) else {
                continue;
            };
            let listener = matches!(conn.kind, Kind::Listener { .. });
            let (mut shut, mut timed_out) = (false, None);
            for waiting in &mut conn.waiting {
                if waiting
                    .as_ref()
                    .is_some_and(|w| !w.expired && w.deadline <= now)
                {
                    if listener {
                        timed_out = waiting.take().map(|w| w.tag);
                    } else if let Some(waiting) = waiting {
                        waiting.expired = true;
                        shut = true;
                    }
                }
            }
            if shut {
                conn.shutdown();
            }
            if let Some(tag) = timed_out {
                self.answer(tag, Err((Status::Timeout, 0)));
            }
        }
        self.rdma_expire(now);
    }

    /// Arms the timer for the earliest deadline, if that changed.
    pub(super) fn arm(&mut self) {
        let next = self
            .conns
            .iter()
            .flat_map(|conn| conn.waiting.iter().flatten())
            .filter(|waiting| !waiting.expired)
            .map(|waiting| waiting.deadline)
            // The operation that a rate limiter holds: `drain` ends it.
            .chain(self.stalled.map(|(_, deadline)| deadline))
            .chain(self.rdma.as_ref().and_then(Rdma::deadline))
            .min();
        if next != self.armed {
            if let Some(deadline) = next {
                let left = deadline.saturating_duration_since(Instant::now());
                // Not zero, which would disarm the timer.
                self.timer.arm(left.max(Duration::from_nanos(1)), None);
            }
            // With no deadline left the timer may still fire once, for
            // nothing.
            self.armed = next;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn waiting() -> Waiting {
        Waiting {
            tag: 1,
            deadline: Instant::now() + Duration::from_secs(20),
            len: 16,
            expired: false,
        }
    }

    #[test]
    fn only_a_full_send_first_can_share_the_receive_wake() {
        let fd = std::fs::File::open("/dev/null").unwrap();
        let mut conn = Conn::new(fd.into(), Kind::Stream);
        conn.waiting[Dir::In as usize] = Some(waiting());
        assert!(!quiet_send(&mut conn, Dir::Out, Ok(16), &waiting()));
        conn.paired = true;
        assert!(quiet_send(&mut conn, Dir::Out, Ok(16), &waiting()));
        assert!(!quiet_send(&mut conn, Dir::In, Ok(4), &waiting()));
        conn.paired = true;
        assert!(!quiet_send(&mut conn, Dir::In, Ok(4), &waiting()));
        assert!(!quiet_send(&mut conn, Dir::Out, Ok(16), &waiting()));
        for result in [Err(libc::EPIPE), Ok(0), Ok(15)] {
            conn.paired = true;
            assert!(!quiet_send(&mut conn, Dir::Out, result, &waiting()));
            assert!(!conn.paired);
        }
        for recv in [
            None,
            Some(Waiting { expired: true, ..waiting() }),
            Some(Waiting { deadline: Instant::now(), ..waiting() }),
        ] {
            conn.waiting[Dir::In as usize] = recv;
            conn.paired = true;
            assert!(!quiet_send(&mut conn, Dir::Out, Ok(16), &waiting()));
        }
        conn.waiting[Dir::In as usize] = Some(waiting());
        conn.paired = true;
        conn.closed = true;
        assert!(!quiet_send(&mut conn, Dir::Out, Ok(16), &waiting()));
    }
}
