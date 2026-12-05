// SPDX-License-Identifier: Apache-2.0

//! One end of a channel: sends and receives bodies as chunks of the data
//! area, with credit, a sleeping flag, a bounded spin and deadlines.
//!
//! Ring rules. Every submission gets exactly one completion, and an endpoint
//! keeps at most `ring_len` submissions without a consumed completion. That
//! one bound keeps both rings from overflowing, so no ring needs a shared
//! consumer index: a head is private to its consumer.

use std::io;
use std::os::fd::RawFd;
use std::sync::atomic::Ordering::SeqCst;
use std::time::{Duration, Instant};

use crate::layout::{DESC_MORE, Desc, PAYLOAD_LEN, Ring, chunk_range, ring_count};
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

/// One end of a channel.
#[derive(Debug)]
pub struct Endpoint {
    own: Control,
    peer: Control,
    data: Region,
    wake: Wake,
    chunk: usize,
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

impl Endpoint {
    /// `own` is this endpoint's control region, mapped writable; `peer` is
    /// the other endpoint's, mapped read-only. A chunk is at most `chunk`
    /// bytes. A wait spins for `spin` before it sleeps.
    pub fn new(
        own: Region,
        peer: Region,
        data: Region,
        ring_len: u32,
        chunk: u32,
        spin: Duration,
        wake: Wake,
    ) -> io::Result<Self> {
        if chunk == 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "chunk size is zero",
            ));
        }
        Ok(Self {
            own: Control::new(own, ring_len)?,
            peer: Control::new(peer, ring_len)?,
            data,
            wake,
            chunk: chunk as usize,
            spin,
            tail: [0; 2],
            head: [0; 2],
            sleep_seq: 0,
            rung: 0,
            stats: Stats::default(),
        })
    }

    /// Sends `body` as chunks, each submission carrying `payload`. Returns
    /// once the peer has completed every chunk, so the data area is free for
    /// the next body in either direction. After an error, do not send again:
    /// completions of this body may still arrive.
    pub fn send_body(
        &mut self,
        payload: &[u8; PAYLOAD_LEN],
        body: &[u8],
        deadline: Instant,
    ) -> io::Result<()> {
        let area = self.data.size();
        // Body bytes submitted, and body bytes the peer has returned as
        // credit. Chunks are laid end to end around the data area and credit
        // returns in order, so the bytes in flight are [credited, sent)
        // modulo `area`.
        let (mut sent, mut credited) = (0, 0);
        let mut more = true; // false once the body's last chunk is submitted
        loop {
            // Invariant: `pending` submissions have no consumed completion.
            // It never exceeds `ring_len`, which bounds both rings.
            let pending =
                self.tail[Ring::Sub as usize].wrapping_sub(self.head[Ring::Comp as usize]);
            // The peer cannot have completed more than is pending.
            if let Some(done) = self.peek(Ring::Comp, pending)? {
                // Check on peer data: credit beyond what is in flight would
                // break the byte accounting that places the next chunk.
                let credit = done.credit as usize;
                if credit > sent - credited {
                    return Err(invalid(format!(
                        "peer returned more credit than is in flight: {credit} of {} bytes",
                        sent - credited
                    )));
                }
                credited += credit;
                self.head[Ring::Comp as usize] = self.head[Ring::Comp as usize].wrapping_add(1);
                continue;
            }
            if !more && pending == 0 {
                return Ok(());
            }
            let offset = sent % area;
            // A chunk is contiguous: it stops at the end of the data area.
            let len = (body.len() - sent).min(self.chunk).min(area - offset);
            if more && pending < self.own.ring_len() && len <= area - (sent - credited) {
                self.data.write(offset, &body[sent..sent + len]);
                sent += len;
                more = sent < body.len();
                self.push(
                    Ring::Sub,
                    Desc {
                        offset: offset as u64,
                        len: u32::try_from(len).expect("a chunk is at most `chunk`, a u32"),
                        flags: if more { DESC_MORE } else { 0 },
                        payload: *payload,
                        ..Desc::ZERO
                    },
                )?;
            } else {
                self.wait(Ring::Comp, deadline)?;
            }
        }
    }

    /// Receives one body into `body` and returns the payload of its last
    /// submission. Fails if the body would exceed `limit` bytes. An error
    /// leaves the offending submission unconsumed and uncompleted.
    pub fn recv_body(
        &mut self,
        body: &mut Vec<u8>,
        limit: usize,
        deadline: Instant,
    ) -> io::Result<[u8; PAYLOAD_LEN]> {
        body.clear();
        loop {
            // Check on peer data: a peer that always has a submission ready
            // keeps us out of `wait`, so the deadline is checked per chunk.
            if Instant::now() >= deadline {
                return Err(timed_out());
            }
            let Some(desc) = self.peek(Ring::Sub, self.own.ring_len())? else {
                self.wait(Ring::Sub, deadline)?;
                continue;
            };
            // `desc` is our copy. Every check and use below is on the copy,
            // so the peer cannot change a value after we checked it.
            // Check on peer data: the chunk must lie inside the data area.
            let Some(range) = chunk_range(desc.offset, desc.len, self.data.size()) else {
                return Err(invalid(format!(
                    "peer chunk at offset {} of {} bytes is outside the data area of {} bytes",
                    desc.offset,
                    desc.len,
                    self.data.size()
                )));
            };
            // Check on peer data: the peer decides when a body ends, so the
            // caller bounds how much memory it can make us allocate.
            if range.len() > limit - body.len() {
                return Err(invalid(format!(
                    "peer body exceeds the limit of {limit} bytes"
                )));
            }
            let start = body.len();
            body.resize(start + range.len(), 0);
            self.data.read(range.start, &mut body[start..]);
            self.head[Ring::Sub as usize] = self.head[Ring::Sub as usize].wrapping_add(1);
            // The completion ring has room: we publish one completion per
            // submission, and an honest peer keeps at most `ring_len` of
            // those unconsumed. A peer that does not loses only its own
            // completions; the write stays inside our ring.
            self.push(
                Ring::Comp,
                Desc {
                    credit: desc.len,
                    ..Desc::ZERO
                },
            )?;
            if desc.flags & DESC_MORE == 0 {
                return Ok(desc.payload);
            }
        }
    }

    /// Copies out the descriptor at our head of the peer's `ring`, or `None`
    /// if the peer has published nothing new. `limit` is the most entries
    /// the peer may have published past our head.
    fn peek(&self, ring: Ring, limit: u32) -> io::Result<Option<Desc>> {
        let head = self.head[ring as usize];
        let tail = self.peer.header().tail(ring).load(SeqCst);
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

    /// Publishes `desc` on our `ring`, then rings the peer's doorbell if the
    /// peer sleeps.
    fn push(&mut self, ring: Ring, desc: Desc) -> io::Result<()> {
        let tail = &mut self.tail[ring as usize];
        self.own.write(ring, *tail, desc);
        *tail = tail.wrapping_add(1);
        // Sleeping-flag protocol, producer side: publish, then read the
        // peer's flag. The waiter sets its flag, then reads our tail. Both
        // are a store followed by a load of the other side's word, so both
        // need a full barrier (SeqCst) between them: then at least one side
        // sees the other's store, and a waiter that misses our tail is seen
        // sleeping here.
        self.own.header().tail(ring).store(*tail, SeqCst);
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

    /// Waits until the peer has published on its `ring` past our head: spins
    /// for `spin`, then sleeps until the doorbell or `deadline`.
    fn wait(&mut self, ring: Ring, deadline: Instant) -> io::Result<()> {
        // Check on peer data: `ready` reads the peer's tail, and the peer may
        // set it back before the caller looks. A caller that is woken for
        // nothing every time must still end at its deadline, so the deadline
        // comes before the tail.
        if Instant::now() >= deadline {
            return Err(timed_out());
        }
        let ready = |ep: &Self| ep.peer.header().tail(ring).load(SeqCst) != ep.head[ring as usize];
        let spin_end = deadline.min(Instant::now() + self.spin);
        while Instant::now() < spin_end {
            if ready(self) {
                return Ok(());
            }
            std::hint::spin_loop();
        }
        loop {
            // Sleeping-flag protocol, waiter side: set the flag, recheck the
            // ring, then block. See `push` for why both stores are SeqCst.
            // The flag is never zero while set and changes on every sleep.
            self.sleep_seq = self.sleep_seq.wrapping_add(1).max(1);
            self.own.header().sleeping.store(self.sleep_seq, SeqCst);
            self.stats.sleeps += 1;
            let ready_now = ready(self);
            let woken = ready_now || {
                self.stats.blocks += 1;
                poll_until(self.wake.wait_fd, deadline)?
            };
            self.own.header().sleeping.store(0, SeqCst);
            if ready_now {
                return Ok(());
            }
            if !woken {
                return Err(timed_out());
            }
            self.stats.wakeups += clear(self.wake.wait_fd)?;
            // Invariant: the ring is rechecked after the flag and the wait
            // descriptor are cleared. A peer that published while it still
            // saw this sleep's flag rings no second doorbell, and the read
            // above may have taken a doorbell meant for that publish.
            if ready(self) {
                return Ok(());
            }
            self.stats.spurious += 1;
        }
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

/// Clears a readable wait descriptor and returns the count it held.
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

fn timed_out() -> io::Error {
    io::Error::new(
        io::ErrorKind::TimedOut,
        "peer did not answer before the deadline",
    )
}

fn invalid(msg: String) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, msg)
}

fn context(what: &str, err: io::Error) -> io::Error {
    io::Error::new(err.kind(), format!("{what}: {err}"))
}
