// SPDX-License-Identifier: Apache-2.0

//! The Nexus relay: opens TCP sockets and an RDMA connection for a backend
//! VM, which has no network device, and moves bytes between them and the
//! wire buffer.
//!
//! The guest drives it over channel 2 (`nexus_channel::relay`): the relay
//! is the peer of the guest's `c2` endpoint, on the same five objects,
//! crosswise. It is not a device of the guest and not in a snapshot;
//! `PUT /nexus-relay` creates it in a process that runs a VM.
//!
//! It lives on the VMM thread, as a subscriber of the event loop, and never
//! blocks there and never spins. Sockets wait inside io_uring ([`uring`]),
//! and the NIC's completions come through a descriptor of that loop.
//! When the guest's ring is empty the relay sets its sleeping flag and
//! returns to the loop, and the guest's doorbell, a KVM ioeventfd, wakes it.
//!
//! The guest is not trusted. Every submission is copied out of its ring
//! once; ranges are checked against the wire buffer and numbers against the
//! table ([`ops`]). A guest that breaks the ring rules is no longer served.
//!
//! This file is the ring: taking submissions and publishing completions.
//! [`ops`] starts the operations on sockets and [`done`] ends them; [`rdma`]
//! does both for those on the NIC.

mod conns;
mod done;
mod lifeline;
mod ops;
mod rdma;
mod uring;

use std::fs::File;
use std::io;
use std::os::fd::AsRawFd;
use std::time::{Duration, Instant};

use conns::Table;
use event_manager::{EventOps, Events, MutEventSubscriber};
use nexus_channel::relay::{Op, Reply, Request, Status};
use nexus_channel::{Region, Ring, Rings, Wake, ring_eventfd};
use rdma::{Rdma, State};
use uring::{Dir, Sockets};
use utils::time::TimerFd;
use vmm_sys_util::epoll::EventSet;
use vmm_sys_util::eventfd::EventFd;

use super::{NexusError, Objects};
use crate::io_uring::IoUringError;
use crate::logger::{error, info};
use crate::rate_limiter::RateLimiter;
use crate::vmm_config::nexus::NexusRelayConfig;

/// The most connections a relay may be created for. It keeps the io_uring,
/// which holds two entries per connection, far below the kernel's limit.
pub const MAX_CONNECTIONS: u32 = 1024;

/// Errors of creating the relay.
#[derive(Debug, thiserror::Error, displaydoc::Display)]
pub enum RelayError {
    /// This process already has a relay
    Exists,
    /// The number of connections must be between 1 and 1024
    Connections,
    /// {0}
    Objects(#[from] NexusError),
    /// Cannot map the {0}: {1}
    Map(&'static str, io::Error),
    /// The control regions do not hold the rings: {0}
    Rings(io::Error),
    /// Cannot create the completion event: {0}
    Event(io::Error),
    /// Cannot create the io_uring: {0}
    IoUring(IoUringError),
    /// {0}
    Rdma(io::Error),
}

/// The relay of one backend VM.
#[derive(Debug)]
pub struct Relay {
    rings: Rings,
    /// The NIC, if the relay was created with one. Invariant: declared
    /// before `wire`, so that the memory is unregistered before it is
    /// unmapped.
    rdma: Option<Rdma>,
    wire: Region,
    /// The guest's doorbell: it wakes us. `rings` clears it.
    wakeup: EventFd,
    /// Wakes the guest. Kept open for `rings`, which rings it when the
    /// guest's sleeping flag asks.
    _doorbell: EventFd,
    sockets: Sockets,
    conns: Table,
    /// Of receives and of sends, by `Dir`.
    limiters: [RateLimiter; 2],
    /// Fires at the earliest deadline of a waiting operation.
    timer: TimerFd,
    /// The deadline `timer` is armed for.
    armed: Option<Instant>,
    /// A submission that was taken and then refused by a rate limiter, with
    /// its deadline. Invariant: while there is one, no other is taken, so
    /// an empty bucket holds back the guest's ring in order.
    stalled: Option<(Request, Instant)>,
    /// The guest broke the ring rules. Nothing more is taken from it.
    dead: bool,
}

impl Relay {
    /// Receives the five objects as an endpoint does, in the same order,
    /// and maps the three memory objects whole.
    pub fn new(config: &NexusRelayConfig) -> Result<Self, RelayError> {
        if !(1..=MAX_CONNECTIONS).contains(&config.connections) {
            return Err(RelayError::Connections);
        }
        let objects = Objects::receive_from(&config.socket_path)?;
        let map = |name, file: &File, writable| {
            let len = file.metadata().map(|meta| meta.len());
            len.and_then(|len| {
                let len = usize::try_from(len).map_err(io::Error::other)?;
                Region::map(file.as_raw_fd(), 0, len, writable)
            })
            .map_err(|err| RelayError::Map(name, err))
        };
        let wake = Wake {
            wait_fd: objects.wakeup.as_raw_fd(),
            doorbell_fd: objects.doorbell.as_raw_fd(),
            ring: ring_eventfd,
        };
        // No spin: the relay never waits in `rings`.
        let rings = Rings::new(
            map("relay's control region", &objects.own, true)?,
            map("guest's control region", &objects.peer, false)?,
            config.ring_len,
            Duration::ZERO,
            wake,
        )
        .map_err(RelayError::Rings)?;
        let wire = map("wire buffer", &objects.shared, true)?;
        info!(
            "nexus relay: rings of {} descriptors, wire buffer of {} bytes, {} connections",
            config.ring_len,
            wire.size(),
            config.connections
        );
        // Now and not at the first Connect: a device that cannot be opened,
        // or that does not take the wire buffer, fails the relay's creation.
        let rdma = config
            .rdma
            .as_ref()
            .map(|rdma| Rdma::new(rdma, &wire, config.ring_len));
        Ok(Self {
            rings,
            rdma: rdma.transpose().map_err(RelayError::Rdma)?,
            wire,
            wakeup: objects.wakeup,
            _doorbell: objects.doorbell,
            sockets: Sockets::new(config.connections)?,
            conns: Table::new(config.connections),
            limiters: [
                config.receive_rate_limiter.unwrap_or_default().into(),
                config.send_rate_limiter.unwrap_or_default().into(),
            ],
            timer: TimerFd::new(),
            armed: None,
            stalled: None,
            dead: false,
        })
    }

    /// One turn on the event loop. It looks at everything, whichever event
    /// came: one rarely comes alone, and a look that finds nothing is cheap.
    fn run(&mut self) {
        // Awake while we work, so the guest rings no doorbell meanwhile.
        if let Err(err) = self.rings.unpark() {
            error!("nexus relay: {err}");
        }
        // First: what the NIC has completed is answered as completed, even
        // if a deadline or the peer's close ends the connection in this turn.
        self.rdma_reap();
        self.expire();
        self.drain();
        if let Err(err) = self.sockets.submit() {
            // What was pushed stays in the ring for the next turn.
            error!("nexus relay: cannot submit to io_uring: {err}");
        }
        self.reap();
        self.arm();
    }

    /// Takes the guest's submissions and starts them, until the ring is
    /// empty or a rate limiter refuses one.
    fn drain(&mut self) {
        // Bounded, so that a guest which publishes as fast as it is answered
        // cannot keep the VMM thread here.
        // Only contiguous admissions in this turn can share a wake. A
        // limiter stall or split drain leaves normal notifications intact.
        let mut header = None;
        for _ in 0..self.rings.ring_len() {
            if self.dead {
                return;
            }
            let (request, deadline) = match self.stalled.take() {
                // No endpoint waits past its deadline, a rate limiter's hold
                // included. Nothing of the operation was started, so its
                // connection is as it was.
                Some((request, deadline)) if deadline <= Instant::now() => {
                    self.answer(request.tag, Err((Status::Timeout, 0)));
                    continue;
                }
                Some(stalled) => stalled,
                None => match self.rings.take(Ring::Sub) {
                    // Check on guest data: an opcode that is none of ours.
                    Ok(Some(desc)) => match Request::decode(&desc) {
                        Ok(request) => {
                            let wait = Duration::from_millis(request.timeout_ms.into());
                            (request, Instant::now() + wait)
                        }
                        Err(tag) => {
                            header = None;
                            self.answer(tag, Err((Status::BadOp, 0)));
                            continue;
                        }
                    },
                    // Sleeping-flag protocol: flag, recheck, then back to
                    // the event loop, where the guest's doorbell finds us.
                    Ok(None) => {
                        if self.rings.park(Ring::Sub) {
                            return;
                        }
                        continue;
                    }
                    // Check on guest data: a submission tail outside the ring.
                    Err(err) => return self.stop(&err),
                },
            };
            if !matches!(request.op, Op::Receive { .. }) {
                header = None;
            }
            if !self.start(request, deadline, &mut header) {
                // Not asleep: the limiter's timer brings us back, not the guest.
                self.stalled = Some((request, deadline));
                return;
            }
        }
        // There may be more. Come back for it after the other events.
        if let Err(err) = self.wakeup.write(1) {
            error!("nexus relay: cannot wake itself: {err}");
        }
    }

    /// Starts one operation. False if a rate limiter refused it: nothing was
    /// done, and it must be started again later.
    fn start(
        &mut self,
        request: Request,
        deadline: Instant,
        header: &mut Option<ops::Header>,
    ) -> bool {
        let tag = request.tag;
        match request.op {
            Op::Connect { addr, port } => {
                let done = self.connect(tag, deadline, addr, port);
                // A Connect that began is answered when it ends.
                if let Err(failure) = done {
                    self.answer(tag, Err(failure));
                }
            }
            Op::Listen { port } => {
                let done = self.listen(port);
                self.answer(tag, done);
            }
            Op::Accept { listener } => {
                if let Some(done) = self.accept(tag, deadline, listener) {
                    self.answer(tag, done);
                }
            }
            Op::Send { conn, offset, len } | Op::SendPaired { conn, offset, len } => {
                return self.transfer(Dir::Out, request, deadline, (conn, offset, len), header);
            }
            Op::Receive { conn, offset, len } => {
                return self.transfer(Dir::In, request, deadline, (conn, offset, len), header);
            }
            Op::Close { conn } => {
                let done = self.close(conn);
                self.answer(tag, done);
            }
            Op::RdmaConnect { addr, port } => {
                // As a Connect: answered when it ends, if it began.
                if let Err(failure) = self.rdma_connect(tag, deadline, addr, port) {
                    self.answer(tag, Err(failure));
                }
            }
            Op::SendMessage { offset, len } => {
                return self.rdma_post(Dir::Out, tag, deadline, (offset, len), None);
            }
            Op::ReceiveMessage { offset, len } => {
                return self.rdma_post(Dir::In, tag, deadline, (offset, len), None);
            }
            Op::Write {
                offset,
                len,
                remote,
            } => {
                return self.rdma_post(Dir::Out, tag, deadline, (offset, len), Some(remote));
            }
            Op::RdmaClose => {
                let done = self.rdma_close();
                self.answer(tag, done);
            }
        }
        true
    }

    /// Publishes the completion of the guest's operation `tag`.
    fn answer(&mut self, tag: u64, done: Outcome) {
        let (status, value, errno) = match done {
            Ok(value) => (Status::Ok, value, 0),
            Err((status, errno)) => (status, 0, errno.unsigned_abs()),
        };
        self.reply(Reply {
            tag,
            status,
            value,
            errno,
        });
    }

    fn reply(&mut self, reply: Reply) {
        // Only the doorbell can fail, after the completion is published.
        if let Err(err) = self.rings.complete(reply.encode()) {
            error!("nexus relay: {err}");
        }
    }

    /// The guest broke the ring rules, so its rings say nothing reliable any
    /// more: nothing further is taken from them and every connection is
    /// closed. The VM and this process go on.
    fn stop(&mut self, err: &io::Error) {
        error!("nexus relay: {err}; closing all connections and serving no further operation");
        self.dead = true;
        for slot in 0..self.conns.len() {
            if let Some(conn) = self.conns.slot(slot) {
                conn.closed = true;
                conn.shutdown();
            }
            self.release(slot);
        }
        self.rdma_end(State::Down);
    }
}

impl MutEventSubscriber for Relay {
    fn init(&mut self, ops: &mut EventOps) {
        let fds = [
            self.wakeup.as_raw_fd(),
            self.sockets.completion.as_raw_fd(),
            self.timer.as_raw_fd(),
            self.limiters[0].as_raw_fd(),
            self.limiters[1].as_raw_fd(),
        ];
        // And the NIC's completion channel, which needs no thread of its
        // own for it.
        for fd in fds.into_iter().chain(self.rdma.as_ref().map(Rdma::fd)) {
            if let Err(err) = ops.add(Events::new_raw(fd, EventSet::IN)) {
                error!("nexus relay: cannot register an event: {err}");
            }
        }
        // The first turn finds an empty ring and sets the sleeping flag.
        // Without it the guest's first submission would ring no doorbell.
        self.run();
    }

    fn process(&mut self, event: Events, _: &mut EventOps) {
        // Clear the source; `run` clears the wakeup event itself.
        let fd = event.fd();
        if fd == self.timer.as_raw_fd() {
            self.timer.read();
            self.armed = None;
        } else if fd == self.sockets.completion.as_raw_fd() {
            // A failure means that it was cleared already.
            let _ = self.sockets.completion.read();
        } else if let Some(limiter) = self.limiters.iter_mut().find(|l| l.as_raw_fd() == fd) {
            // An error means the limiter was not blocked: nothing to resume.
            let _ = limiter.event_handler();
        } else if let Some(rdma) = self.rdma.as_ref().filter(|rdma| rdma.fd() == fd) {
            rdma.rearm();
        }
        self.run();
    }
}

/// A status other than `Ok`, and the host's error number if it is `Io`.
type Failure = (Status, i32);
/// How an operation ended: the value of its reply, or why it failed.
type Outcome = Result<u32, Failure>;
