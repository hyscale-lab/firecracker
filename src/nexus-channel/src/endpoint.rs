// SPDX-License-Identifier: Apache-2.0

//! One end of a channel that carries bodies: sends and receives them as
//! chunks of the data area, with credit and deadlines, over [`Rings`].

use std::io;
use std::time::{Duration, Instant};

use crate::layout::{DESC_MORE, Desc, PAYLOAD_LEN, Ring, chunk_range};
use crate::map::Region;
use crate::rings::{Rings, Stats, Wake, invalid, timed_out};

#[path = "sender.rs"]
mod sender;
pub use sender::Sender;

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

    /// Begins a body of exactly `total` bytes. Finish it before starting
    /// another body in either direction. After an error or unfinished sender,
    /// discard the channel: some submissions may still be in flight.
    pub fn send_stream(
        &mut self,
        payload: &[u8; PAYLOAD_LEN],
        total: usize,
        deadline: Instant,
    ) -> Sender<'_> {
        Sender::new(self, *payload, total, deadline)
    }

    /// Sends a body and waits until every chunk has been completed.
    /// After an error, discard the channel: completions may still arrive.
    pub fn send_body(
        &mut self,
        payload: &[u8; PAYLOAD_LEN],
        body: &[u8],
        deadline: Instant,
    ) -> io::Result<()> {
        let mut sender = self.send_stream(payload, body.len(), deadline);
        sender.send_piece(body)?;
        sender.finish()
    }

    /// Submit an empty request and wait for a nonempty response. The peer
    /// must complete the empty request before publishing the reply. Drain
    /// that zero credit before returning so the next send starts clean.
    /// Discard the endpoint after an error.
    pub fn request_empty_into(
        &mut self,
        payload: &[u8; PAYLOAD_LEN],
        body: &mut [u8],
        deadline: Instant,
    ) -> io::Result<[u8; PAYLOAD_LEN]> {
        self.empty_requests().request_into(payload, body, deadline, false)
    }

    /// Borrow this endpoint for sequential empty requests. Flush before
    /// idling or switching protocols. Discard the endpoint after an error.
    pub fn empty_requests(&mut self) -> EmptyRequests<'_> {
        EmptyRequests { endpoint: self, credit: None, deferred: 0 }
    }

    fn request(
        &mut self,
        payload: &[u8; PAYLOAD_LEN],
        body: &mut [u8],
        deadline: Instant,
        credit: &mut Option<u32>,
        defer: bool,
    ) -> io::Result<[u8; PAYLOAD_LEN]> {
        if body.is_empty() || self.rings.pending() != 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "empty request needs a nonempty response and no outstanding send",
            ));
        }
        if Instant::now() >= deadline {
            return Err(timed_out());
        }
        // With no pending submissions, any advertised completion is invalid.
        let _ = self.rings.peek(Ring::Comp)?;
        let request = Desc {
            payload: *payload,
            ..Desc::ZERO
        };
        // With no pending sends a slot is guaranteed. After publication
        // even a failed doorbell must never cause a second credit return.
        match credit.take() {
            Some(n) => self.rings.submit_after_completion(n, request)?,
            None => self.rings.submit(request)?,
        }
        let reply = if defer {
            let (reply, n) = self.recv_exact(body, deadline)?;
            *credit = Some(n);
            reply
        } else {
            self.recv_body_into(body, deadline)?
        };
        let completion = self.rings.peek(Ring::Comp)?;
        if completion != Some(Desc::ZERO) {
            return Err(invalid(
                "empty request needs a zero-credit completion".into(),
            ));
        }
        self.rings.consume(Ring::Comp);
        Ok(reply)
    }

    /// Receives one copied, validated descriptor without returning its credit.
    /// `limit` bounds the remaining body bytes. An error leaves the offending
    /// submission unconsumed. Complete the chunk after using its bytes.
    pub fn recv_chunk(&mut self, limit: usize, deadline: Instant) -> io::Result<ReceivedChunk<'_>> {
        loop {
            if Instant::now() >= deadline {
                return Err(timed_out());
            }
            let Some(desc) = self.rings.peek(Ring::Sub)? else {
                self.rings.wait(Ring::Sub, deadline)?;
                continue;
            };
            // Only this private copy is used after validation, even if the
            // peer rewrites the descriptor in its control region.
            let Some(range) = chunk_range(desc.offset, desc.len, self.data.size()) else {
                return Err(invalid(format!(
                    "peer chunk at offset {} of {} bytes is outside the data area of {} bytes",
                    desc.offset,
                    desc.len,
                    self.data.size()
                )));
            };
            if range.len() > limit {
                return Err(invalid(format!(
                    "peer body exceeds the limit of {limit} remaining bytes"
                )));
            }
            return Ok(ReceivedChunk {
                endpoint: self,
                desc,
                offset: range.start,
            });
        }
    }

    /// Receives a body into an existing private buffer, requiring its exact
    /// length. Each byte is copied once, without per-chunk initialization.
    pub fn recv_body_into(
        &mut self,
        body: &mut [u8],
        deadline: Instant,
    ) -> io::Result<[u8; PAYLOAD_LEN]> {
        let (payload, credit) = self.recv_exact(body, deadline)?;
        self.rings.complete(Desc { credit, ..Desc::ZERO })?;
        Ok(payload)
    }

    // Consume the entire body, returning just its final credit to the caller.
    fn recv_exact(
        &mut self,
        body: &mut [u8],
        deadline: Instant,
    ) -> io::Result<([u8; PAYLOAD_LEN], u32)> {
        let mut received = 0;
        loop {
            let chunk = self.recv_chunk(body.len() - received, deadline)?;
            let end = received + chunk.len();
            if !chunk.more() && end != body.len() {
                return Err(invalid(format!(
                    "peer body ended at {end}, expected {} bytes",
                    body.len()
                )));
            }
            chunk.read_into(&mut body[received..end])?;
            if !chunk.more() {
                let result = (chunk.payload(), chunk.desc.len);
                self.rings.consume(Ring::Sub);
                return Ok(result);
            }
            chunk.complete()?;
            received = end;
        }
    }

    /// Receives one body, bounded by `limit`, and returns its last payload.
    /// An error leaves the offending submission unconsumed and uncompleted.
    pub fn recv_body(
        &mut self,
        body: &mut Vec<u8>,
        limit: usize,
        deadline: Instant,
    ) -> io::Result<[u8; PAYLOAD_LEN]> {
        body.clear();
        loop {
            let chunk = self.recv_chunk(limit - body.len(), deadline)?;
            let start = body.len();
            body.resize(start + chunk.len(), 0);
            chunk.read_into(&mut body[start..])?;
            let (more, payload) = (chunk.more(), chunk.payload());
            chunk.complete()?;
            if !more {
                return Ok(payload);
            }
        }
    }
}

/// A session can hold one copied final response credit. It never holds
/// shared data or permits another send while that credit is outstanding.
#[derive(Debug)]
pub struct EmptyRequests<'a> {
    endpoint: &'a mut Endpoint,
    credit: Option<u32>,
    deferred: usize,
}

impl EmptyRequests<'_> {
    /// Set `defer` only if the next call will follow promptly. The next
    /// request publishes the previous final credit before its descriptor.
    /// All intermediate chunks still return credit immediately.
    pub fn request_into(
        &mut self,
        payload: &[u8; PAYLOAD_LEN],
        body: &mut [u8],
        deadline: Instant,
        defer: bool,
    ) -> io::Result<[u8; PAYLOAD_LEN]> {
        let result = self.endpoint.request(payload, body, deadline, &mut self.credit, defer);
        if result.is_err() {
            let _ = self.flush();
        } else if self.credit.is_some() {
            self.deferred += 1;
        }
        result
    }

    /// Successful calls that withheld their final credit.
    pub fn deferred_count(&self) -> usize {
        self.deferred
    }

    /// Report notification errors on normal exit. Drop is best effort.
    pub fn flush(&mut self) -> io::Result<()> {
        if let Some(credit) = self.credit.take() {
            self.endpoint.rings.complete(Desc { credit, ..Desc::ZERO })?;
        }
        Ok(())
    }
}

impl Drop for EmptyRequests<'_> {
    fn drop(&mut self) {
        let _ = self.flush();
    }
}

/// A received chunk holds its credit until [`Self::complete`]. Shared bytes
/// are copied, never borrowed. Dropping it leaves the submission unconsumed.
#[derive(Debug)]
pub struct ReceivedChunk<'a> {
    endpoint: &'a mut Endpoint,
    desc: Desc,
    offset: usize,
}

impl<'a> ReceivedChunk<'a> {
    /// Bytes in this chunk.
    pub fn len(&self) -> usize {
        self.desc.len as usize
    }
    /// Whether this chunk carries no bytes.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
    /// Whether more chunks follow in this body.
    pub fn more(&self) -> bool {
        self.desc.flags & DESC_MORE != 0
    }
    /// The payload of the copied descriptor.
    pub fn payload(&self) -> [u8; PAYLOAD_LEN] {
        self.desc.payload
    }

    /// Copies the complete chunk into private memory of exactly its length.
    pub fn read_into(&self, out: &mut [u8]) -> io::Result<()> {
        if out.len() != self.len() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "buffer length differs from chunk length",
            ));
        }
        self.endpoint.data.read(self.offset, out);
        Ok(())
    }

    /// Copies the chunk directly to another shared region.
    pub fn copy_to(&self, destination: &Region, offset: usize) -> io::Result<()> {
        self.copy_range_to(0, destination, offset, self.len())
    }

    /// Copies part of the chunk when a downstream range is smaller than it.
    pub fn copy_range_to(
        &self,
        start: usize,
        destination: &Region,
        offset: usize,
        len: usize,
    ) -> io::Result<()> {
        if start > self.len() || len > self.len() - start {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "copy is outside the received chunk",
            ));
        }
        self.endpoint
            .data
            .copy_to(self.offset + start, destination, offset, len)
    }

    /// Returns credit only after the caller has finished using the chunk.
    pub fn complete(self) -> io::Result<()> {
        self.endpoint.rings.consume(Ring::Sub);
        self.endpoint.rings.complete(Desc {
            credit: self.desc.len,
            ..Desc::ZERO
        })
    }

    /// Consume a whole empty request and include its completion in the first
    /// publication of a nonempty reply. An abandoned reply before its first
    /// chunk leaves the peer waiting until its deadline. Discard the local
    /// endpoint if the reply fails or is abandoned.
    pub fn reply_stream(
        self,
        payload: &[u8; PAYLOAD_LEN],
        total: usize,
        deadline: Instant,
    ) -> io::Result<Sender<'a>> {
        if !self.is_empty() || self.more() || total == 0 || self.endpoint.rings.pending() != 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "coalesced reply needs a whole empty request, a nonempty response and no outstanding send",
            ));
        }
        self.endpoint.rings.consume(Ring::Sub);
        Ok(Sender::new(self.endpoint, *payload, total, deadline).replying_to_empty_request())
    }
}

#[cfg(test)]
#[path = "endpoint_tests.rs"]
mod tests;
