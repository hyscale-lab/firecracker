// SPDX-License-Identifier: Apache-2.0

//! Mappings of the channel's memory objects.

use std::io;
use std::os::fd::RawFd;
use std::ptr;

use crate::layout::{Ctrl, DESC_SIZE, Desc, RING_OFFSET, Ring, ctrl_len};

/// A shared mapping of one memory object. The peer may change the bytes at
/// any time, so they are only ever copied in or out, never borrowed.
#[derive(Debug)]
pub struct Region {
    ptr: *mut u8,
    len: usize,
}

// SAFETY: the mapping belongs to the process, not to a thread, and the bytes
// behind it are only ever copied in or out.
unsafe impl Send for Region {}

impl Region {
    /// Maps `len` bytes of `fd` from `offset`, read-only unless `writable`.
    pub fn map(fd: RawFd, offset: libc::off_t, len: usize, writable: bool) -> io::Result<Self> {
        let prot = if writable {
            libc::PROT_READ | libc::PROT_WRITE
        } else {
            libc::PROT_READ
        };
        // SAFETY: a new mapping at an address the kernel chooses does not
        // touch any memory this process already uses.
        let ptr = unsafe { libc::mmap(ptr::null_mut(), len, prot, libc::MAP_SHARED, fd, offset) };
        if ptr == libc::MAP_FAILED {
            let err = io::Error::last_os_error();
            return Err(io::Error::new(
                err.kind(),
                format!("mmap {len} bytes of fd {fd}: {err}"),
            ));
        }
        Ok(Self {
            ptr: ptr.cast(),
            len,
        })
    }

    /// Length of the mapping in bytes.
    pub fn size(&self) -> usize {
        self.len
    }

    /// Where the mapping starts, for a caller that hands a range of it to the
    /// kernel. The caller keeps the range inside `size()`.
    pub fn as_ptr(&self) -> *mut u8 {
        self.ptr
    }

    /// Copies `out.len()` bytes at `offset` out of the region.
    pub fn read(&self, offset: usize, out: &mut [u8]) {
        assert!(offset <= self.len && out.len() <= self.len - offset);
        // SAFETY: the assert keeps the source inside the mapping, and `out`
        // is private memory, so the two do not overlap.
        unsafe { ptr::copy_nonoverlapping(self.ptr.add(offset), out.as_mut_ptr(), out.len()) }
    }

    /// Copies `src` into the region at `offset`. The region must be writable.
    pub fn write(&self, offset: usize, src: &[u8]) {
        assert!(offset <= self.len && src.len() <= self.len - offset);
        // SAFETY: the assert keeps the destination inside the mapping, and
        // `src` is private memory, so the two do not overlap.
        unsafe { ptr::copy_nonoverlapping(src.as_ptr(), self.ptr.add(offset), src.len()) }
    }

    /// Copies bytes directly between mappings, checking both ranges first.
    /// The destination must be writable. No shared bytes are borrowed.
    pub fn copy_to(
        &self,
        offset: usize,
        destination: &Region,
        target: usize,
        len: usize,
    ) -> io::Result<()> {
        if offset > self.len
            || len > self.len - offset
            || target > destination.len
            || len > destination.len - target
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "copy is outside a shared region",
            ));
        }
        // SAFETY: both ranges were checked above. `copy` permits overlap,
        // including a copy within the same mapping; neither range is borrowed.
        unsafe { ptr::copy(self.ptr.add(offset), destination.ptr.add(target), len) };
        Ok(())
    }
}

impl Drop for Region {
    fn drop(&mut self) {
        // SAFETY: `ptr` and `len` are one mapping made by `map`, and nothing
        // borrows from it.
        unsafe { libc::munmap(self.ptr.cast(), self.len) };
    }
}

/// A control region: the owner's, mapped writable, or the peer's, mapped
/// read-only.
#[derive(Debug)]
pub struct Control {
    map: Region,
    ring_len: u32,
}

impl Control {
    /// Views `map` as a control region with rings of `ring_len` descriptors.
    pub fn new(map: Region, ring_len: u32) -> io::Result<Self> {
        if !ring_len.is_power_of_two() || ctrl_len(ring_len) > map.size() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!(
                    "ring length {ring_len} must be a power of two whose rings fit a control \
                     region of {} bytes",
                    map.size()
                ),
            ));
        }
        Ok(Self { map, ring_len })
    }

    /// Descriptors per ring.
    pub fn ring_len(&self) -> u32 {
        self.ring_len
    }

    /// The header. On the peer's region, only load from it.
    pub fn header(&self) -> &Ctrl {
        // SAFETY: the mapping is page aligned, at least RING_OFFSET bytes
        // (checked in `new`) and lives as long as `self`. `Ctrl` holds only
        // atomics, so the other process may write it while we hold this.
        unsafe { &*self.map.ptr.cast::<Ctrl>() }
    }

    /// Copies the descriptor at `index` out of `ring`. The caller validates
    /// the copy; the slot is not read again.
    pub fn read(&self, ring: Ring, index: u32) -> Desc {
        // SAFETY: `slot` is inside the mapping and aligned. Any bytes are a
        // valid `Desc`, and the volatile read copies them exactly once even
        // while the owner rewrites the slot.
        unsafe { self.slot(ring, index).read_volatile() }
    }

    /// Writes `desc` at `index` of `ring`. Only on the owner's region.
    pub fn write(&self, ring: Ring, index: u32, desc: Desc) {
        // SAFETY: `slot` is inside the mapping and aligned.
        unsafe { self.slot(ring, index).write_volatile(desc) }
    }

    fn slot(&self, ring: Ring, index: u32) -> *mut Desc {
        // Invariant: an index is masked before use, so any value, including a
        // free-running one that wrapped, names a slot of its ring.
        let slot = match ring {
            Ring::Sub => 0,
            Ring::Comp => self.ring_len,
        } + (index & (self.ring_len - 1));
        // SAFETY: slot < 2 * ring_len, and `new` checked that the mapping
        // holds 2 * ring_len descriptors after RING_OFFSET.
        unsafe {
            self.map
                .ptr
                .add(RING_OFFSET + slot as usize * DESC_SIZE)
                .cast()
        }
    }
}
