// SPDX-License-Identifier: Apache-2.0

//! The rings of one endpoint, a descriptor at a time: publish, consume,
//! sleep and wake. [`Endpoint`](crate::Endpoint) sends bodies over them, and
//! channel 2 carries one operation per descriptor (see [`crate::relay`]).
//!
//! Ring rules. Every submission gets exactly one completion, and an endpoint
//! keeps at most `ring_len` submissions without a consumed completion. That
//! one bound keeps both rings from overflowing, so no ring needs a shared
//! consumer index: a head is private to its consumer. The bound does not
//! need the completions to come in the order of the submissions: a
//! submission is consumed before it is completed, so the peer has consumed at
//! least as many submissions as we have consumed completions.

use std::io;
use std::os::fd::RawFd;
use std::sync::atomic::Ordering::SeqCst;
use std::time::{Duration, Instant};

use crate::layout::{Desc, Ring, ring_count};
use crate::map::{Control, Region};

/// How an endpoint sleeps and how it wakes its peer. Between host processes
/// both descriptors are eventfds and `ring` is [`ring_eventfd`]. In a guest
/// both are the channel device, see [`Device::open`](crate::Device::open).
#[derive(Debug, Clone, Copy)]
pub struct Wake {
    /// Readable once the peer has rung its doorbell. A read of 8 bytes
    /// returns how often it rang and clears it, and does not block.
    pub wait_fd: RawFd,
    /// Passed to `ring`.
    pub doorbell_fd: RawFd,
    /// Rings the doorbell that makes the peer's `wait_fd` readable.
    pub ring: fn(RawFd) -> io::Result<()>,
}

/// Rings an eventfd doorbell.
pub fn ring_eventfd(fd: RawFd) -> io::Result<()> {
    let one = 1u64.to_ne_bytes();
    // SAFETY: `one` is 8 readable bytes for the whole call.
    if unsafe { libc::write(fd, one.as_ptr().cast(), one.len()) } < 0 {
        return Err(context("ring the doorbell", io::Error::last_os_error()));
    }
    Ok(())
}

/// Wakeup counters of an endpoint.
#[derive(Debug, Clone, Copy, Default)]
pub struct Stats {
    /// Times the sleeping flag was set.
    pub sleeps: u64,
    /// Of those, times the recheck found nothing and the endpoint blocked.
    pub blocks: u64,
    /// Wakeups that found nothing to do.
    pub spurious: u64,
    /// Doorbells rung. Never more than the peer's `sleeps`.
    pub doorbells: u64,
    /// Doorbells received: the sum of the counts read from `Wake::wait_fd`.
    pub wakeups: u64,
}

/// The four rings of a channel, from one end.
#[derive(Debug)]
pub struct Rings {
    own: Control,
    peer: Control,
    wake: Wake,
    spin: Duration,
    /// Our published index of each ring, indexed by `Ring`. Kept here so
    /// that nothing we rely on is read back from shared memory.
    tail: [u32; 2],
    /// How far we have consumed each of the peer's rings.
    head: [u32; 2],
    /// Value of our sleeping flag in our latest sleep.
    sleep_seq: u32,
    /// Value of the peer's sleeping flag when we last rang its doorbell.
    rung: u32,
    /// Wakeup counters.
    pub stats: Stats,
}

impl Rings {
    /// `own` is this endpoint's control region, mapped writable; `peer` is
    /// the other endpoint's, mapped read-only. A wait spins for `spin`
    /// before it sleeps.
    pub fn new(
        own: Region,
        peer: Region,
        ring_len: u32,
        spin: Duration,
        wake: Wake,
    ) -> io::Result<Self> {
        Ok(Self {
            own: Control::new(own, ring_len)?,
            peer: Control::new(peer, ring_len)?,
            wake,
            spin,
            tail: [0; 2],
            head: [0; 2],
            sleep_seq: 0,
            rung: 0,
            stats: Stats::default(),
        })
    }

    /// Descriptors per ring.
    pub fn ring_len(&self) -> u32 {
        self.own.ring_len()
    }

    /// Our submissions that have no consumed completion. Invariant: never
    /// more than `ring_len`, which bounds both rings.
    pub fn pending(&self) -> u32 {
        self.tail[Ring::Sub as usize].wrapping_sub(self.head[Ring::Comp as usize])
    }

    /// Publishes a submission. Fails while `pending()` is `ring_len`: take a
    /// completion first.
    pub fn submit(&mut self, desc: Desc) -> io::Result<()> {
        self.check_submit_room(1)?;
        self.push(Ring::Sub, desc)
    }

    /// Publishes two submissions with one tail store and one wake check.
    /// A full or nearly full ring leaves both descriptors untouched.
    pub fn submit_pair(&mut self, first: Desc, second: Desc) -> io::Result<()> {
        self.check_submit_room(2)?;
        let tail = &mut self.tail[Ring::Sub as usize];
        self.own.write(Ring::Sub, *tail, first);
        *tail = tail.wrapping_add(1);
        self.push(Ring::Sub, second)
    }

    fn check_submit_room(&self, count: u32) -> io::Result<()> {
        if self.ring_len().saturating_sub(self.pending()) < count {
            return Err(io::Error::new(
                io::ErrorKind::WouldBlock,
                "insufficient submission slots until completions are consumed",
            ));
        }
        Ok(())
    }

    /// Publish a consumed descriptor's completion before the submission.
    /// Notify once, whether the peer waits for credit or the next request.
    pub(crate) fn submit_after_completion(&mut self, credit: u32, sub: Desc) -> io::Result<()> {
        self.check_submit_room(1)?;
        self.publish(Ring::Comp, Desc { credit, ..Desc::ZERO });
        self.push(Ring::Sub, sub)
    }

    /// Publishes the completion of a submission that was taken. The ring has
    /// room: we publish one completion per submission, and an honest peer
    /// keeps at most `ring_len` of those unconsumed. A peer that does not
    /// loses only its own completions; the write stays inside our ring.
    pub fn complete(&mut self, desc: Desc) -> io::Result<()> {
        self.push(Ring::Comp, desc)
    }

    /// Publish a successful paired Send without consuming the sleep sequence.
    /// The caller must complete its pending Receive with normal notification,
    /// even when that Receive fails or times out.
    pub fn complete_paired_send(&mut self, desc: Desc) {
        self.publish(Ring::Comp, desc);
    }

    /// Copies out the descriptor at our head of the peer's `ring`, or `None`
    /// if the peer has published nothing new, and leaves it there: the next
    /// call reads the slot again. The caller validates the copy and then
    /// calls [`Self::consume`], so a descriptor that it refuses stays
    /// unconsumed.
    pub fn peek(&self, ring: Ring) -> io::Result<Option<Desc>> {
        let head = self.head[ring as usize];
        let tail = self.peer.header().tail(ring).load(SeqCst);
        // The most entries the peer may have published past our head: a
        // full ring of submissions, and no more completions than we have
        // submissions pending.
        let limit = match ring {
            Ring::Sub => self.ring_len(),
            Ring::Comp => self.pending(),
        };
        // Check on peer data: the tail is used only through this count, and
        // the slot index is masked, so no value of it reaches other memory.
        match ring_count(head, tail, limit) {
            None => Err(invalid(format!(
                "peer {} tail {tail} is outside the ring: head {head}, at most {limit} entries",
                match ring {
                    Ring::Sub => "submission",
                    Ring::Comp => "completion",
                }
            ))),
            Some(0) => Ok(None),
            Some(_) => Ok(Some(self.peer.read(ring, head))),
        }
    }

    /// Moves our head of the peer's `ring` past the descriptor that
    /// [`Self::peek`] returned.
    pub fn consume(&mut self, ring: Ring) {
        self.head[ring as usize] = self.head[ring as usize].wrapping_add(1);
    }

    /// [`Self::peek`] and [`Self::consume`] in one, for a consumer that
    /// answers a descriptor whatever it holds.
    pub fn take(&mut self, ring: Ring) -> io::Result<Option<Desc>> {
        let desc = self.peek(ring)?;
        if desc.is_some() {
            self.consume(ring);
        }
        Ok(desc)
    }

    /// Publishes `desc` on our `ring`, then rings the peer's doorbell if the
    /// peer sleeps.
    fn push(&mut self, ring: Ring, desc: Desc) -> io::Result<()> {
        self.publish(ring, desc);
        let seq = self.peer.header().sleeping.load(SeqCst);
        // One doorbell per sleep of the peer: its flag changes value on
        // every sleep, and a doorbell already rung for this value is still
        // pending in its wait descriptor.
        if seq != 0 && seq != self.rung {
            self.rung = seq;
            self.stats.doorbells += 1;
            (self.wake.ring)(self.wake.doorbell_fd)?;
        }
        Ok(())
    }

    fn publish(&mut self, ring: Ring, desc: Desc) {
        let tail = &mut self.tail[ring as usize];
        self.own.write(ring, *tail, desc);
        *tail = tail.wrapping_add(1);
        // The producer publishes before reading the peer's sleeping flag.
        // The waiter sets its flag before reading the tail. SeqCst ensures
        // at least one side sees the other's store, avoiding a lost wake.
        self.own.header().tail(ring).store(*tail, SeqCst);
    }

    /// Whether the peer has published on its `ring` past our head.
    fn ready(&self, ring: Ring) -> bool {
        self.peer.header().tail(ring).load(SeqCst) != self.head[ring as usize]
    }

    /// Waits until the peer has published on its `ring` past our head: spins
    /// for `spin`, then sleeps until the doorbell or `deadline`.
    pub fn wait(&mut self, ring: Ring, deadline: Instant) -> io::Result<()> {
        // Check on peer data: `ready` reads the peer's tail, and the peer may
        // set it back before the caller looks. A caller that is woken for
        // nothing every time must still end at its deadline, so the deadline
        // comes before the tail.
        if Instant::now() >= deadline {
            return Err(timed_out());
        }
        let spin_end = deadline.min(Instant::now() + self.spin);
        while Instant::now() < spin_end {
            if self.ready(ring) {
                return Ok(());
            }
            std::hint::spin_loop();
        }
        loop {
            if !self.park(ring) {
                return Ok(());
            }
            if !poll_until(self.wake.wait_fd, deadline)? {
                self.own.header().sleeping.store(0, SeqCst);
                return Err(timed_out());
            }
            self.unpark()?;
            if self.ready(ring) {
                return Ok(());
            }
            self.stats.spurious += 1;
        }
    }

    /// The first half of a sleep, for an endpoint that sleeps in an event
    /// loop of its own instead of in [`Self::wait`]. Sets the sleeping flag
    /// and rechecks the peer's `ring`. True: nothing is there and the flag
    /// stays set, so the peer's next publish makes `Wake::wait_fd` readable;
    /// the caller sleeps on it and then calls [`Self::unpark`]. False: the
    /// peer has published, the flag is clear again, and the caller goes on.
    pub fn park(&mut self, ring: Ring) -> bool {
        // Sleeping-flag protocol, waiter side: set the flag, recheck the
        // ring, then block. See `push` for why both stores are SeqCst. The
        // flag is never zero while set and changes on every sleep.
        self.sleep_seq = self.sleep_seq.wrapping_add(1).max(1);
        self.own.header().sleeping.store(self.sleep_seq, SeqCst);
        self.stats.sleeps += 1;
        if self.ready(ring) {
            self.own.header().sleeping.store(0, SeqCst);
            return false;
        }
        self.stats.blocks += 1;
        true
    }

    /// The second half of a sleep: clears the sleeping flag and the wait
    /// descriptor. Invariant: the caller rechecks the ring after this. A
    /// peer that published while it still saw this sleep's flag rings no
    /// second doorbell, and the read here may have taken a doorbell meant
    /// for that publish.
    pub fn unpark(&mut self) -> io::Result<()> {
        self.own.header().sleeping.store(0, SeqCst);
        self.stats.wakeups += clear(self.wake.wait_fd)?;
        Ok(())
    }
}

/// Blocks until `fd` is readable. Returns false if `deadline` passes first.
fn poll_until(fd: RawFd, deadline: Instant) -> io::Result<bool> {
    loop {
        let left = deadline.saturating_duration_since(Instant::now());
        // Checked before the descriptor: a peer that keeps it readable must
        // not keep us past the deadline.
        if left.is_zero() {
            return Ok(false);
        }
        // Rounded up, so that poll does not return just before the deadline.
        let ms = i32::try_from(left.as_nanos().div_ceil(1_000_000)).unwrap_or(i32::MAX);
        let mut pfd = libc::pollfd {
            fd,
            events: libc::POLLIN,
            revents: 0,
        };
        // SAFETY: `pfd` is one valid pollfd for the whole call.
        match unsafe { libc::poll(&mut pfd, 1, ms) } {
            0 => {}
            n if n > 0 => return Ok(true),
            _ => {
                let err = io::Error::last_os_error();
                if err.kind() != io::ErrorKind::Interrupted {
                    return Err(context("poll the wait descriptor", err));
                }
            }
        }
    }
}

/// Clears a wait descriptor and returns the count it held.
fn clear(fd: RawFd) -> io::Result<u64> {
    let mut count = [0u8; 8];
    // SAFETY: `count` is 8 writable bytes for the whole call.
    if unsafe { libc::read(fd, count.as_mut_ptr().cast(), count.len()) } < 0 {
        let err = io::Error::last_os_error();
        // A non-blocking descriptor that was already cleared.
        if err.kind() != io::ErrorKind::WouldBlock {
            return Err(context("clear the wait descriptor", err));
        }
    }
    Ok(u64::from_ne_bytes(count))
}

pub(crate) fn timed_out() -> io::Error {
    io::Error::new(
        io::ErrorKind::TimedOut,
        "peer did not answer before the deadline",
    )
}

pub(crate) fn invalid(msg: String) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, msg)
}

fn context(what: &str, err: io::Error) -> io::Error {
    io::Error::new(err.kind(), format!("{what}: {err}"))
}
