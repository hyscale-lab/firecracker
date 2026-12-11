// SPDX-License-Identifier: Apache-2.0

use super::*;

/// A body sent in pieces. Bytes in flight never exceed the data area, and
/// outstanding descriptors never exceed the ring length. Pieces fill a chunk
/// in the data area before it is published; a chunk ends at the configured
/// chunk size, area boundary, or body end, independently of piece boundaries.
#[derive(Debug)]
pub struct Sender<'a> {
    endpoint: &'a mut Endpoint,
    payload: [u8; PAYLOAD_LEN],
    total: usize,
    sent: usize, // Published bytes; buffered bytes cannot receive credit.
    buffered: usize,
    credited: usize,
    deadline: Instant,
    complete_empty_request: bool,
}

impl<'a> Sender<'a> {
    pub(super) fn new(
        endpoint: &'a mut Endpoint,
        payload: [u8; PAYLOAD_LEN],
        total: usize,
        deadline: Instant,
    ) -> Self {
        Self {
            endpoint,
            payload,
            total,
            sent: 0,
            buffered: 0,
            credited: 0,
            deadline,
            complete_empty_request: false,
        }
    }

    pub(super) fn replying_to_empty_request(mut self) -> Self {
        self.complete_empty_request = true;
        self
    }

    /// Copies a private piece into the data area, publishing filled chunks.
    /// A partial chunk waits for the next piece; its bytes are already copied.
    pub fn send_piece(&mut self, piece: &[u8]) -> io::Result<()> {
        self.send(piece.len(), |data, offset, start, len| {
            data.write(offset, &piece[start..start + len]);
            Ok(())
        })
    }

    /// Copies a piece directly from another shared region.
    pub fn send_region(&mut self, source: &Region, offset: usize, len: usize) -> io::Result<()> {
        if offset > source.size() || len > source.size() - offset {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "piece is outside the source region",
            ));
        }
        self.send(len, |data, target, start, count| {
            source.copy_to(offset + start, data, target, count)
        })
    }

    fn send(
        &mut self,
        len: usize,
        mut copy: impl FnMut(&Region, usize, usize, usize) -> io::Result<()>,
    ) -> io::Result<()> {
        if len > self.total - self.sent - self.buffered {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "piece exceeds the declared body length",
            ));
        }
        let mut start = 0;
        while start < len {
            let area = self.endpoint.data.size();
            let offset = self.sent % area;
            let chunk = (self.total - self.sent)
                .min(self.endpoint.chunk)
                .min(area - offset);
            let count = (len - start).min(chunk - self.buffered);
            // Reserve the whole chunk, including any bytes buffered earlier.
            self.room(chunk)?;
            copy(&self.endpoint.data, offset + self.buffered, start, count)?;
            self.buffered += count;
            start += count;
            if self.buffered != chunk {
                continue;
            }
            self.sent += chunk;
            self.buffered = 0;
            let desc = Desc {
                offset: offset as u64,
                len: u32::try_from(chunk).expect("chunk length is bounded by a u32"),
                flags: if self.sent < self.total { DESC_MORE } else { 0 },
                payload: self.payload,
                ..Desc::ZERO
            };
            if std::mem::take(&mut self.complete_empty_request) {
                self.endpoint.rings.submit_after_empty_completion(desc)?;
            } else {
                self.endpoint.rings.submit(desc)?;
            }
        }
        Ok(())
    }

    // Credit is ordered: [credited, sent) modulo the area is still in use.
    fn room(&mut self, len: usize) -> io::Result<()> {
        loop {
            if Instant::now() >= self.deadline {
                return Err(timed_out());
            }
            if let Some(done) = self.endpoint.rings.peek(Ring::Comp)? {
                let credit = done.credit as usize;
                if credit > self.sent - self.credited {
                    return Err(invalid(format!(
                        "peer returned more credit than is in flight: {credit} of {} bytes",
                        self.sent - self.credited
                    )));
                }
                self.credited += credit;
                self.endpoint.rings.consume(Ring::Comp);
                continue;
            }
            if self.endpoint.rings.pending() < self.endpoint.rings.ring_len()
                && len <= self.endpoint.data.size() - (self.sent - self.credited)
            {
                return Ok(());
            }
            self.endpoint.rings.wait(Ring::Comp, self.deadline)?;
        }
    }

    /// Requires all declared bytes to have been sent, then drains completions.
    pub fn finish(mut self) -> io::Result<()> {
        if self.sent != self.total {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "body ended before its declared length",
            ));
        }
        if self.total == 0 {
            self.room(0)?;
            self.endpoint.rings.submit(Desc {
                payload: self.payload,
                ..Desc::ZERO
            })?;
        }
        while self.endpoint.rings.pending() != 0 {
            self.room(0)?;
            if self.endpoint.rings.pending() != 0 {
                self.endpoint.rings.wait(Ring::Comp, self.deadline)?;
            }
        }
        if self.credited != self.sent {
            return Err(invalid(
                "peer completed the body without returning all credit".into(),
            ));
        }
        Ok(())
    }
}
