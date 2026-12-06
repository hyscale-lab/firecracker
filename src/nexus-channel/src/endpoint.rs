// SPDX-License-Identifier: Apache-2.0

//! One end of a channel that carries bodies: sends and receives them as
//! chunks of the data area, with credit and deadlines, over [`Rings`].

use std::io;
use std::time::{Duration, Instant};

use crate::layout::{DESC_MORE, Desc, PAYLOAD_LEN, Ring, chunk_range};
use crate::map::Region;
use crate::rings::{Rings, Stats, Wake, invalid, timed_out};

/// One end of a channel.
#[derive(Debug)]
pub struct Endpoint {
    rings: Rings,
    data: Region,
    chunk: usize,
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
            rings: Rings::new(own, peer, ring_len, spin, wake)?,
            data,
            chunk: chunk as usize,
        })
    }

    /// Wakeup counters.
    pub fn stats(&self) -> Stats {
        self.rings.stats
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
            if let Some(done) = self.rings.peek(Ring::Comp)? {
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
                self.rings.consume(Ring::Comp);
                continue;
            }
            let pending = self.rings.pending();
            if !more && pending == 0 {
                return Ok(());
            }
            let offset = sent % area;
            // A chunk is contiguous: it stops at the end of the data area.
            let len = (body.len() - sent).min(self.chunk).min(area - offset);
            if more && pending < self.rings.ring_len() && len <= area - (sent - credited) {
                self.data.write(offset, &body[sent..sent + len]);
                sent += len;
                more = sent < body.len();
                self.rings.submit(Desc {
                    offset: offset as u64,
                    len: u32::try_from(len).expect("a chunk is at most `chunk`, a u32"),
                    flags: if more { DESC_MORE } else { 0 },
                    payload: *payload,
                    ..Desc::ZERO
                })?;
            } else {
                self.rings.wait(Ring::Comp, deadline)?;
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
            let Some(desc) = self.rings.peek(Ring::Sub)? else {
                self.rings.wait(Ring::Sub, deadline)?;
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
            self.rings.consume(Ring::Sub);
            self.rings.complete(Desc {
                credit: desc.len,
                ..Desc::ZERO
            })?;
            if desc.flags & DESC_MORE == 0 {
                return Ok(desc.payload);
            }
        }
    }
}
