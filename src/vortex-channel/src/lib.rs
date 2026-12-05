// SPDX-License-Identifier: Apache-2.0

//! The Vortex channel: two endpoints exchange bodies over shared memory.
//!
//! Each endpoint owns a control region (its ring indices, sleeping flag and
//! the descriptors it produces) that the peer maps read-only, and both share
//! a data area that carries one body at a time. `layout` is the Rust side of
//! the layout in `resources/patch/vortex/vortex_channel.h`; `endpoint` is the
//! protocol. The peer is untrusted: everything read from its control region
//! is copied out and checked before use.

mod device;
mod endpoint;
mod layout;
mod map;

pub use device::Device;
pub use endpoint::{Endpoint, Stats, Wake, ring_eventfd};
pub use layout::{
    Ctrl, DESC_MORE, DESC_SIZE, Desc, PAYLOAD_LEN, RING_OFFSET, Ring, chunk_range, ctrl_len,
    ring_count,
};
pub use map::{Control, Region};
