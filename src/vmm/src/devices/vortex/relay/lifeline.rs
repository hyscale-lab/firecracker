// SPDX-License-Identifier: Apache-2.0

//! How the relay's RDMA connection is made and kept: a TCP connection to
//! the peer, the lifeline.
//!
//! A Connect makes a queue pair and exchanges a `Hello` with the peer over
//! TCP. That socket goes through io_uring like every socket of the relay,
//! in a slot of the table that the guest cannot name, so the VMM thread
//! never waits for the peer: the Connect's deadline bounds the exchange as
//! it bounds a TCP Connect. The socket then stays open: an RDMA connection
//! made this way has no close of its own, so either end closes the TCP
//! connection to end it.
//!
//! One call can still wait: connecting the queue pair, where the kernel
//! finds the link address of the peer's GID. The relay takes only the GID of
//! the address that the TCP connection reached, which the host knows. If
//! the host has lost that entry in between, the kernel waits for an answer
//! for at most a second.

use std::net::Ipv4Addr;
use std::time::Instant;

use vortex_channel::relay::Status;
use vortex_rdma::{HELLO_LEN, Hello};

use super::conns::{Kind, Waiting, sockaddr, tcp_socket};
use super::ops::{os_failure, ring_failure};
use super::rdma::State;
use super::uring::Dir;
use super::{Failure, Relay};
use crate::logger::error;

/// The TCP connection of the RDMA connection: `Kind::Rdma` in the table.
#[derive(Debug)]
pub(super) struct Lifeline {
    /// Where the Connect goes. io_uring reads it when the connect is
    /// submitted.
    addr: libc::sockaddr_in,
    /// Our Hello on its way out, then the peer's on its way in.
    hello: [u8; HELLO_LEN],
    /// Bytes of the peer's Hello that have arrived.
    got: usize,
    /// What the operation in flight is.
    stage: Stage,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Stage {
    Connect,
    Send,
    Receive,
    /// The exchange is done. The receive in flight waits for the peer's
    /// close: the peer sends nothing more.
    Up,
}

impl Relay {
    pub(super) fn rdma_connect(
        &mut self,
        tag: u64,
        deadline: Instant,
        addr: Ipv4Addr,
        port: u16,
    ) -> Result<(), Failure> {
        let Some(rdma) = &mut self.rdma else {
            return Err((Status::BadOp, 0));
        };
        if rdma.state != State::Idle {
            return Err((Status::Busy, 0));
        }
        let hello = rdma
            .dev
            .create_qp(rdma.depth)
            .map_err(|err| os_failure(&err))?;
        let line = Lifeline {
            addr: sockaddr(addr, port),
            hello: hello.encode(),
            got: 0,
            stage: Stage::Connect,
        };
        let dialed = self.dial(tag, deadline, line);
        if dialed.is_err() {
            self.rdma_end(State::Idle);
        }
        dialed
    }

    /// Starts the TCP connection of a Connect.
    fn dial(&mut self, tag: u64, deadline: Instant, line: Lifeline) -> Result<(), Failure> {
        let sock = tcp_socket().map_err(|err| os_failure(&err))?;
        let slot = self.open(sock, Kind::Rdma(Box::new(line)))?;
        if let Some(rdma) = &mut self.rdma {
            rdma.state = State::Connecting(slot);
        }
        let Some(conn) = self.conns.slot(slot) else {
            return Ok(());
        };
        // The slot is the relay's own: no number of the guest names it.
        conn.hidden = true;
        let Kind::Rdma(line) = &conn.kind else {
            return Ok(());
        };
        self.sockets
            .connect(slot, &line.addr)
            .map_err(|err| ring_failure("push a connect", &err))?;
        conn.in_flight = 1;
        conn.waiting[Dir::Out as usize] = Some(Waiting {
            tag,
            deadline,
            len: 0,
            expired: false,
        });
        Ok(())
    }

    /// An operation on the lifeline in `slot` has ended. `waiting` is the
    /// Connect, while the exchange goes on.
    pub(super) fn lifeline(
        &mut self,
        slot: u32,
        result: Result<u32, i32>,
        waiting: Option<Waiting>,
        closed: bool,
    ) {
        // `rdma_end` closed it, and has done everything else.
        if closed {
            if let Some(waiting) = waiting {
                self.answer(waiting.tag, Err((Status::Closed, 0)));
            }
            return;
        }
        let (Some(rdma), Some(conn)) = (&mut self.rdma, self.conns.slot(slot)) else {
            return;
        };
        let Kind::Rdma(line) = &mut conn.kind else {
            return;
        };
        // The next operation, on bytes `from..to` of the Hello.
        let next = match (line.stage, result) {
            // Whatever the receive returned, the peer is done: it sends
            // nothing after its Hello and closes to end the connection.
            (Stage::Up, _) => return self.rdma_end(State::Down),
            (Stage::Connect, Ok(_)) => {
                line.stage = Stage::Send;
                Ok((Dir::Out, 0, HELLO_LEN))
            }
            // A send returns all of it or an error.
            (Stage::Send, Ok(_)) => {
                line.stage = Stage::Receive;
                Ok((Dir::In, 0, HELLO_LEN))
            }
            // Check on peer data: the count is that of bytes it sent, and
            // never more than was asked for.
            (Stage::Receive, Ok(count)) if count > 0 => {
                line.got = (line.got + count as usize).min(HELLO_LEN);
                if line.got < HELLO_LEN {
                    Ok((Dir::In, line.got, HELLO_LEN))
                } else {
                    let hello = Hello::decode(&line.hello);
                    // Check on peer data: the GID must be the address that
                    // the TCP connection has just reached. Connecting makes
                    // the kernel find the GID's link address, and for one
                    // that does not answer it waits up to a second, on this
                    // thread and whatever the deadline. The host has just
                    // exchanged packets with this one. It also keeps a peer
                    // from aiming our queue pair at a third host.
                    if !reached(&line.addr, &hello.gid) {
                        Err((Status::Io, libc::EPROTO))
                    } else {
                        match rdma.dev.connect(hello) {
                            Ok(()) => {
                                line.stage = Stage::Up;
                                Ok((Dir::In, 0, 1))
                            }
                            Err(err) => Err(os_failure(&err)),
                        }
                    }
                }
            }
            // The peer closed before it had sent a Hello.
            (Stage::Receive, Ok(_)) => Err((Status::Closed, 0)),
            (_, Err(errno)) => Err((Status::Io, errno)),
        };
        let pushed = next.and_then(|(dir, from, to)| {
            let bytes = &mut line.hello[from..to];
            // At most a Hello long.
            let len = u32::try_from(bytes.len()).unwrap_or(u32::MAX);
            self.sockets
                .transfer(slot, dir, bytes.as_mut_ptr() as usize, len)
                .map_err(|err| ring_failure("push a transfer", &err))?;
            Ok(dir)
        });
        match pushed {
            Ok(dir) => {
                conn.in_flight += 1;
                // Connected: the Connect is answered. Else it waits on.
                let connected = if line.stage == Stage::Up {
                    rdma.state = State::Up(slot);
                    // The guest is told a capacity that a reply can hold.
                    let capacity = rdma.dev.peer_capacity().unwrap_or(0);
                    waiting.map(|w| (w.tag, u32::try_from(capacity).unwrap_or(u32::MAX)))
                } else {
                    conn.waiting[dir as usize] = waiting;
                    None
                };
                // This turn's submit has passed.
                if let Err(err) = self.sockets.submit() {
                    error!("vortex relay: cannot submit to io_uring: {err}");
                }
                if let Some((tag, capacity)) = connected {
                    self.answer(tag, Ok(capacity));
                }
            }
            // There is no connection. A deadline shuts the socket down,
            // which ends the exchange with an error.
            Err(failure) => {
                self.rdma_end(State::Idle);
                if let Some(waiting) = waiting {
                    let timeout = (Status::Timeout, 0);
                    self.answer(
                        waiting.tag,
                        Err(if waiting.expired { timeout } else { failure }),
                    );
                }
            }
        }
    }
}

/// Whether `gid` is the RoCE v2 GID of the IPv4 address in `addr`: the
/// address mapped into IPv6, `::ffff:a.b.c.d`.
fn reached(addr: &libc::sockaddr_in, gid: &[u8; 16]) -> bool {
    let mut mapped = [0; 16];
    mapped[10..12].copy_from_slice(&[0xff; 2]);
    // The address is kept in network order, which is the GID's.
    mapped[12..].copy_from_slice(&addr.sin_addr.s_addr.to_ne_bytes());
    *gid == mapped
}
