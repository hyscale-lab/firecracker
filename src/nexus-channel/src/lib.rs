// SPDX-License-Identifier: Apache-2.0

//! The Nexus channel: two endpoints exchange bodies over shared memory.
//!
//! Each endpoint owns a control region (its ring indices, sleeping flag and
//! the descriptors it produces) that the peer maps read-only, and both share
//! a data area that carries one body at a time. `layout` is the Rust side of
//! the layout in `resources/patch/nexus/nexus_channel.h`; `rings` moves
//! single descriptors, and `endpoint` moves bodies over them. Channel 2 has no
//! bodies: `relay` defines its operations, one per descriptor, on a wire
//! buffer in place of the data area. The peer is untrusted: everything read
//! from its control region is copied out and checked before use.

mod device;
mod endpoint;
mod layout;
mod map;
pub mod relay;
mod rings;

pub use device::Device;
pub use endpoint::{EmptyRequests, Endpoint, ReceivedChunk, Sender};
pub use layout::{
    Ctrl, DESC_MORE, DESC_SIZE, Desc, PAYLOAD_LEN, RING_OFFSET, Ring, chunk_range, ctrl_len,
    ring_count,
};
pub use map::{Control, Region};
pub use rings::{Rings, Stats, Wake, ring_eventfd};
