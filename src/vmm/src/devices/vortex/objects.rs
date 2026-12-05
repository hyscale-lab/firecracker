// SPDX-License-Identifier: Apache-2.0

//! The memory objects and events an endpoint is bound to, and how they
//! arrive. The jailer closes inherited descriptors, so the manager sends
//! them over a Unix socket inside the jail.

use std::fs::File;
use std::io;
use std::os::fd::{AsRawFd, FromRawFd, IntoRawFd};
use std::os::unix::net::UnixStream;

use vmm_sys_util::eventfd::EventFd;
use vmm_sys_util::sock_ctrl_msg::ScmSocket;

use super::VortexError;
use crate::utils::u64_to_usize;
use crate::vmm_config::vortex::VortexConfig;

/// What one endpoint is bound to, in the order the manager sends it.
#[derive(Debug)]
pub struct Objects {
    /// The endpoint's control region, which the guest reads and writes.
    pub own: File,
    /// The peer's control region, which the guest only reads.
    pub peer: File,
    /// The shared region.
    pub shared: File,
    /// The peer writes this event to interrupt the guest.
    pub wakeup: EventFd,
    /// KVM signals this event when the guest writes the doorbell register.
    pub doorbell: EventFd,
}

impl Objects {
    /// Receives the objects of an endpoint, and refuses memory objects that
    /// are not of the sizes `config` declares.
    pub fn receive(socket_path: &str, config: &VortexConfig) -> Result<Self, VortexError> {
        let objects = Self::receive_from(socket_path)?;
        // The slots and the size registers use the declared sizes, so an
        // object of another size must not be mapped.
        for (name, file, declared) in [
            ("own control region", &objects.own, config.ctrl_size),
            ("peer control region", &objects.peer, config.ctrl_size),
            ("shared region", &objects.shared, config.shared_size),
        ] {
            let size = file
                .metadata()
                .map_err(|err| VortexError::Receive(socket_path.to_owned(), err))?
                .len();
            if size != declared {
                return Err(VortexError::ObjectSize(name, size, declared));
            }
        }
        Ok(objects)
    }

    /// Connects to `socket_path` and receives the five descriptors, which the
    /// manager sends in one message as soon as it accepts. The manager made
    /// this API call and waits for its answer, so there is no timeout here.
    pub fn receive_from(socket_path: &str) -> Result<Self, VortexError> {
        let failed = |err| VortexError::Receive(socket_path.to_owned(), err);
        let socket = UnixStream::connect(socket_path).map_err(failed)?;
        let mut byte = [0u8];
        let mut iov = [libc::iovec {
            iov_base: byte.as_mut_ptr().cast(),
            iov_len: byte.len(),
        }];
        let mut fds = [-1; 5];
        // SAFETY: the iovec names one writable byte that outlives the call.
        let (_, count) = unsafe { socket.recv_with_fds(&mut iov, &mut fds) }
            .map_err(|err| failed(err.into()))?;
        // Every descriptor that arrived is owned from here on, so that an
        // error below closes them all.
        let files: Vec<File> = fds[..count]
            .iter()
            // SAFETY: recv_with_fds returned these descriptors as new and
            // open, and nothing else owns them.
            .map(|fd| unsafe { File::from_raw_fd(*fd) })
            .collect();
        let [own, peer, shared, wakeup, doorbell]: [File; 5] = files
            .try_into()
            .map_err(|files: Vec<File>| VortexError::Count(files.len()))?;

        // SAFETY: each descriptor is open and owned by the `File` it is taken
        // from. If one is not an eventfd, KVM refuses it when it is bound.
        let event = |file: File| unsafe { EventFd::from_raw_fd(file.into_raw_fd()) };
        Ok(Self {
            own,
            peer,
            shared,
            wakeup: event(wakeup),
            doorbell: event(doorbell),
        })
    }

    /// Duplicates the descriptors. A boot uses a copy, so that it can be
    /// tried again after it failed.
    pub fn try_clone(&self) -> io::Result<Self> {
        Ok(Self {
            own: self.own.try_clone()?,
            peer: self.peer.try_clone()?,
            shared: self.shared.try_clone()?,
            wakeup: self.wakeup.try_clone()?,
            doorbell: self.doorbell.try_clone()?,
        })
    }
}

/// A shared mapping of a memory object in this process: the host side of a
/// KVM memory slot.
#[derive(Debug)]
pub struct Mapping {
    /// Kept as an integer so that the device stays `Send`.
    pub addr: u64,
    pub len: u64,
}

impl Mapping {
    /// Maps the first `len` bytes of `file`, read-only unless `writable`.
    pub fn new(file: &File, len: u64, writable: bool) -> io::Result<Self> {
        let prot = if writable {
            libc::PROT_READ | libc::PROT_WRITE
        } else {
            libc::PROT_READ
        };
        // SAFETY: a new mapping at an address the kernel chooses does not
        // touch any memory this process already uses.
        let addr = unsafe {
            libc::mmap(
                std::ptr::null_mut(),
                u64_to_usize(len),
                prot,
                libc::MAP_SHARED,
                file.as_raw_fd(),
                0,
            )
        };
        if addr == libc::MAP_FAILED {
            return Err(io::Error::last_os_error());
        }
        Ok(Self {
            addr: addr as u64,
            len,
        })
    }
}

impl Drop for Mapping {
    fn drop(&mut self) {
        // SAFETY: `addr` and `len` are one mapping made by `new`. The device
        // removes the memory slot that points into it before it drops this.
        unsafe { libc::munmap(self.addr as *mut libc::c_void, u64_to_usize(self.len)) };
    }
}
