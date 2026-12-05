// SPDX-License-Identifier: Apache-2.0

//! The Vortex channel device: one endpoint of a shared-memory channel, as a
//! PCI device.
//!
//! | BAR | Holds | Guest access |
//! |---|---|---|
//! | 0 | Registers, MSI-X table and pending bits | Trapped |
//! | 2 | The endpoint's control region, then the peer's | Memory; the peer's half is read-only |
//! | 4 | The shared region: a data area or a wire buffer | Memory |
//!
//! The memory and the two events belong to the manager. [`Objects`] receives
//! them over a Unix socket and [`VortexDevice::bind`] installs them: three KVM
//! memory slots, the doorbell event as the ioeventfd of the doorbell register,
//! and the wakeup event as the irqfd of the one MSI-X vector. After that a
//! doorbell or an interrupt does not pass through this process. An endpoint
//! that is not bound has no memory slots, and its guest must not use it.
//! A snapshot holds the endpoint without its binding, see [`persist`].
//!
//! [`relay`] is not a device of the guest. It is the peer of a backend VM's
//! channel 2 endpoint, in the backend VM's own process.
//!
//! The constants are the Rust side of the device section of
//! `resources/patch/vortex/vortex_channel.h`; change them together.

mod device;
mod objects;
pub mod persist;
pub mod relay;

pub use device::VortexDevice;
pub use objects::Objects;

use crate::pci::configuration::PciConfigurationError;
use crate::vstate::interrupts::InterruptError;
use crate::vstate::vm::VmError;

const VENDOR_ID: u16 = 0x1234;
const DEVICE_ID: u16 = 0x5658;

const REGS_BAR: u8 = 0;
const CTRL_BAR: u8 = 2;
const SHARED_BAR: u8 = 4;

/// Size of BAR 0.
pub const REGS_BAR_SIZE: u64 = 0x1000;
// Registers, at the start of BAR 0. All but the doorbell are read-only.
const REG_CTRL_SIZE: usize = 0x00; // u64: bytes of one control region
const REG_SHARED_SIZE: usize = 0x08; // u64: bytes of the shared region
const REG_DOORBELL: u64 = 0x10; // u32: any write wakes the peer
const REG_ID: usize = 0x40; // the endpoint's id, NUL padded
/// Bytes of the id register. An id is shorter, so that it ends in a NUL.
pub const ID_LEN: usize = 64;
const REGS_LEN: usize = REG_ID + ID_LEN;
const MSIX_TABLE_OFFSET: u32 = 0x800;
const MSIX_PBA_OFFSET: u32 = 0xc00;

/// Errors of a channel endpoint.
#[derive(Debug, thiserror::Error, displaydoc::Display)]
pub enum VortexError {
    /// Vortex endpoints need the PCI transport (--enable-pci)
    PciDisabled,
    /// Cannot allocate guest addresses for a BAR: {0}
    Allocate(vm_allocator::Error),
    /// No KVM memory slot is left
    NoSlot,
    /// Cannot receive the objects from {0}: {1}
    Receive(String, std::io::Error),
    /// Expected five descriptors in one message, received {0}
    Count(usize),
    /// The {0} is {1} bytes, but was declared as {2} bytes
    ObjectSize(&'static str, u64, u64),
    /// Cannot map the {0}: {1}
    Map(&'static str, std::io::Error),
    /// Cannot set a memory slot: {0}
    Slot(VmError),
    /// Cannot register the doorbell event: {0}
    Doorbell(kvm_ioctls::Error),
    /// Cannot set up the interrupt: {0}
    Interrupt(InterruptError),
    /// Invalid PCI configuration state: {0}
    Configuration(PciConfigurationError),
    /// The state has {0} MSI-X vectors, an endpoint has one
    Vectors(usize),
}
