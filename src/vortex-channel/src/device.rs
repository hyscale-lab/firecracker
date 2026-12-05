// SPDX-License-Identifier: Apache-2.0

//! The memory and the wakeup of one endpoint. A guest gets them from the
//! character device of the channel driver; the constants below are the Rust
//! side of the driver section of `resources/patch/vortex/vortex_channel.h`.

use std::fs::OpenOptions;
use std::io;
use std::os::fd::{IntoRawFd, RawFd};
use std::os::unix::fs::OpenOptionsExt;
use std::path::Path;

use crate::endpoint::Wake;
use crate::map::Region;

const IOC_DOORBELL: u32 = 0x5600; // _IO('V', 0)
const IOC_SIZES: u32 = 0x8010_5601; // _IOR('V', 1, struct vortex_sizes)

/// The mmap offset of a region is its number shifted by this.
const MAP_SHIFT: u32 = 40;
const MAP_OWN: libc::off_t = 0;
const MAP_PEER: libc::off_t = 1;
const MAP_SHARED: libc::off_t = 2;

/// `struct vortex_sizes`.
#[repr(C)]
#[derive(Default)]
struct Sizes {
    ctrl: u64,
    shared: u64,
}

/// What an [`Endpoint`](crate::Endpoint) is made of.
#[derive(Debug)]
pub struct Device {
    /// Our control region, writable.
    pub own: Region,
    /// The peer's control region, read-only.
    pub peer: Region,
    /// The shared region: the data area.
    pub shared: Region,
    /// How we sleep and how we wake the peer.
    pub wake: Wake,
}

impl Device {
    /// Opens the endpoint behind a device node, `/dev/vortex-<id>`. The
    /// descriptor is never closed: `wake` uses it for as long as the process
    /// lives.
    pub fn open(path: &Path) -> io::Result<Self> {
        let context = |what: &str, err: io::Error| {
            io::Error::new(err.kind(), format!("{what} {}: {err}", path.display()))
        };
        // Non-blocking, as `Wake::wait_fd` must be: a read that finds no
        // wakeup returns instead of blocking.
        let fd = OpenOptions::new()
            .read(true)
            .write(true)
            .custom_flags(libc::O_NONBLOCK)
            .open(path)
            .map_err(|err| context("open", err))?
            .into_raw_fd();
        let mut sizes = Sizes::default();
        // SAFETY: the driver writes one `struct vortex_sizes` to the pointer,
        // which is what `sizes` is.
        if unsafe { libc::ioctl(fd, IOC_SIZES as libc::Ioctl, &mut sizes) } < 0 {
            return Err(context(
                "get the region sizes of",
                io::Error::last_os_error(),
            ));
        }
        let size = |bytes: u64| {
            usize::try_from(bytes).map_err(|_| io::Error::other("region size exceeds usize"))
        };
        let map = |region: libc::off_t, bytes, writable| {
            Region::map(fd, region << MAP_SHIFT, size(bytes)?, writable)
                .map_err(|err| context("map a region of", err))
        };
        Ok(Self {
            own: map(MAP_OWN, sizes.ctrl, true)?,
            peer: map(MAP_PEER, sizes.ctrl, false)?,
            shared: map(MAP_SHARED, sizes.shared, true)?,
            wake: Wake {
                wait_fd: fd,
                doorbell_fd: fd,
                ring: ring_device,
            },
        })
    }
}

/// Rings the doorbell through the driver, which writes the doorbell register.
fn ring_device(fd: RawFd) -> io::Result<()> {
    // SAFETY: this ioctl takes no argument.
    if unsafe { libc::ioctl(fd, IOC_DOORBELL as libc::Ioctl) } < 0 {
        let err = io::Error::last_os_error();
        return Err(io::Error::new(
            err.kind(),
            format!("ring the doorbell: {err}"),
        ));
    }
    Ok(())
}
