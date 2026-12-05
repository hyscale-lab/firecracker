// SPDX-License-Identifier: Apache-2.0

//! Channel layout: the Rust side of `resources/patch/vortex/vortex_channel.h`.
//! Both files assert the same sizes and offsets; change them together.
//!
//! A control region is a [`Ctrl`] header, then at [`RING_OFFSET`] the owner's
//! submission ring and after it the owner's completion ring, each `ring_len`
//! descriptors. `ring_len` is a power of two and a parameter of the channel.

use std::mem::{offset_of, size_of};
use std::ops::Range;
use std::sync::atomic::AtomicU32;

/// Size of a descriptor in bytes.
pub const DESC_SIZE: usize = 64;
/// Bytes of a descriptor that the channel carries without reading.
pub const PAYLOAD_LEN: usize = 40;
/// Offset of the rings in a control region.
pub const RING_OFFSET: usize = 64;
/// Descriptor flag: the body continues in the next submission.
pub const DESC_MORE: u32 = 1;

/// A ring entry. A submission names a chunk of the data area; a completion
/// returns credit for one.
#[repr(C)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Desc {
    /// Submission: where the chunk starts in the data area.
    pub offset: u64,
    /// Submission: length of the chunk.
    pub len: u32,
    /// Completion: bytes of the data area the submitter may reuse.
    pub credit: u32,
    /// Submission: [`DESC_MORE`]. Other bits are ignored.
    pub flags: u32,
    /// Keeps the payload 8-byte aligned. Ignored.
    pub pad: u32,
    /// Opaque to the channel.
    pub payload: [u8; PAYLOAD_LEN],
}

impl Desc {
    /// The all-zero descriptor.
    pub const ZERO: Desc = Desc {
        offset: 0,
        len: 0,
        credit: 0,
        flags: 0,
        pad: 0,
        payload: [0; PAYLOAD_LEN],
    };
}

/// Header of a control region. Only the owner writes it.
#[repr(C)]
#[derive(Debug)]
pub struct Ctrl {
    /// Submissions the owner has published. Free-running, wraps at 2^32.
    pub sub_tail: AtomicU32,
    /// Completions the owner has published. Free-running, wraps at 2^32.
    pub comp_tail: AtomicU32,
    /// Zero while the owner is awake. Otherwise the owner is blocked or about
    /// to block, and the value differs from that of its previous sleep.
    pub sleeping: AtomicU32,
}

const _: () = {
    assert!(size_of::<Desc>() == DESC_SIZE);
    assert!(offset_of!(Desc, offset) == 0);
    assert!(offset_of!(Desc, len) == 8);
    assert!(offset_of!(Desc, credit) == 12);
    assert!(offset_of!(Desc, flags) == 16);
    assert!(offset_of!(Desc, payload) == 24);
    assert!(offset_of!(Ctrl, sub_tail) == 0);
    assert!(offset_of!(Ctrl, comp_tail) == 4);
    assert!(offset_of!(Ctrl, sleeping) == 8);
    assert!(size_of::<Ctrl>() <= RING_OFFSET);
};

/// One of the two rings an endpoint produces in its control region.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Ring {
    /// The owner's submissions.
    Sub,
    /// The owner's completions of the peer's submissions.
    Comp,
}

impl Ctrl {
    /// The published index of `ring`.
    pub fn tail(&self, ring: Ring) -> &AtomicU32 {
        match ring {
            Ring::Sub => &self.sub_tail,
            Ring::Comp => &self.comp_tail,
        }
    }
}

/// Bytes a control region needs for rings of `ring_len` descriptors.
pub const fn ctrl_len(ring_len: u32) -> usize {
    RING_OFFSET + 2 * ring_len as usize * DESC_SIZE
}

/// Entries published and not yet consumed, given the consumer's `head` and
/// the producer's `tail`. Indices are free-running, so the count is their
/// wrapping difference. `None` if it exceeds `limit`, the most the producer
/// may have outstanding: a peer's tail that jumped ahead or moved back.
pub fn ring_count(head: u32, tail: u32, limit: u32) -> Option<u32> {
    let count = tail.wrapping_sub(head);
    (count <= limit).then_some(count)
}

/// The bytes a chunk names, or `None` unless all of them lie inside a region
/// of `region_len` bytes.
pub fn chunk_range(offset: u64, len: u32, region_len: usize) -> Option<Range<usize>> {
    let start = usize::try_from(offset).ok()?;
    let end = start.checked_add(usize::try_from(len).ok()?)?;
    (end <= region_len).then_some(start..end)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ring_count_empty_and_full() {
        assert_eq!(ring_count(5, 5, 16), Some(0));
        assert_eq!(ring_count(5, 21, 16), Some(16));
        assert_eq!(ring_count(5, 22, 16), None);
    }

    #[test]
    fn ring_count_wraps() {
        assert_eq!(ring_count(u32::MAX - 1, 1, 16), Some(3));
        assert_eq!(ring_count(u32::MAX - 15, 0, 16), Some(16));
        assert_eq!(ring_count(u32::MAX - 16, 0, 16), None);
    }

    #[test]
    fn ring_count_rejects_tail_behind_head() {
        assert_eq!(ring_count(1, 0, 16), None);
        assert_eq!(ring_count(0, u32::MAX, 16), None);
    }

    #[test]
    fn ring_count_with_nothing_outstanding() {
        assert_eq!(ring_count(7, 7, 0), Some(0));
        assert_eq!(ring_count(7, 8, 0), None);
    }

    #[test]
    fn chunk_range_bounds() {
        assert_eq!(chunk_range(0, 0, 4096), Some(0..0));
        assert_eq!(chunk_range(0, 4096, 4096), Some(0..4096));
        assert_eq!(chunk_range(4096, 0, 4096), Some(4096..4096));
        assert_eq!(chunk_range(4095, 1, 4096), Some(4095..4096));
        assert_eq!(chunk_range(4095, 2, 4096), None);
        assert_eq!(chunk_range(4097, 0, 4096), None);
        assert_eq!(chunk_range(0, 4097, 4096), None);
    }

    #[test]
    fn chunk_range_overflow() {
        assert_eq!(chunk_range(u64::MAX, 2, 4096), None);
        assert_eq!(chunk_range(u64::MAX - 1, u32::MAX, usize::MAX), None);
    }
}
