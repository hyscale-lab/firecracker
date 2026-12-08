// SPDX-License-Identifier: Apache-2.0

//! The relay's sockets in io_uring. The ring is restricted to the four
//! socket operations on fixed files, so a socket is used through a slot of
//! the ring's fixed file table: the slot with its connection's number.

use std::os::fd::{AsRawFd, RawFd};

use vmm_sys_util::eventfd::EventFd;

use super::RelayError;
use crate::io_uring::operation::{OpCode, Operation};
use crate::io_uring::restriction::Restriction;
use crate::io_uring::{IoUring, IoUringError};

/// The two operations that may wait on a socket at one time: inbound, a
/// Receive or an Accept, and outbound, a Send or a Connect.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Dir {
    In = 0,
    Out = 1,
}

/// What an operation in flight belongs to.
#[derive(Debug, Clone, Copy)]
pub(super) struct Token {
    pub slot: u32,
    pub dir: Dir,
}

#[derive(Debug)]
pub(super) struct Sockets {
    ring: IoUring<Token>,
    /// The kernel signals it when an operation has completed.
    pub completion: EventFd,
}

impl Sockets {
    /// A ring for `slots` sockets, each with at most one operation in
    /// flight per direction.
    pub fn new(slots: u32) -> Result<Self, RelayError> {
        let completion = EventFd::new(libc::EFD_NONBLOCK).map_err(RelayError::Event)?;
        let ring = IoUring::with_fixed_fds(
            2 * slots,
            vec![-1; slots as usize],
            vec![
                Restriction::RequireFixedFds,
                Restriction::AllowFilesUpdate,
                Restriction::AllowOpCode(OpCode::Connect),
                Restriction::AllowOpCode(OpCode::Accept),
                Restriction::AllowOpCode(OpCode::Send),
                Restriction::AllowOpCode(OpCode::Recv),
            ],
            Some(completion.as_raw_fd()),
        )
        .map_err(RelayError::IoUring)?;
        Ok(Self { ring, completion })
    }

    /// Puts the socket `fd` in `slot`, or empties the slot if `fd` is -1.
    pub fn set(&self, slot: u32, fd: RawFd) -> Result<(), IoUringError> {
        self.ring.update_file(slot, fd)
    }

    /// `addr` must not move or be freed before `submit`.
    // A sockaddr_in is 16 bytes.
    #[allow(clippy::cast_possible_truncation)]
    pub fn connect(&mut self, slot: u32, addr: &libc::sockaddr_in) -> Result<(), IoUringError> {
        let len = size_of::<libc::sockaddr_in>() as u32;
        let dir = Dir::Out;
        self.push(Operation::connect(
            slot,
            std::ptr::from_ref(addr) as usize,
            len,
            Token { slot, dir },
        ))
    }

    pub fn accept(&mut self, slot: u32) -> Result<(), IoUringError> {
        let dir = Dir::In;
        self.push(Operation::accept(slot, Token { slot, dir }))
    }

    /// A send from, or a receive into, the `len` bytes at `addr`, which the
    /// caller has checked to be inside the wire buffer.
    pub fn transfer(
        &mut self,
        slot: u32,
        dir: Dir,
        addr: usize,
        len: u32,
    ) -> Result<(), IoUringError> {
        let token = Token { slot, dir };
        self.push(match dir {
            Dir::Out => Operation::send(slot, addr, len, token),
            Dir::In => Operation::recv(slot, addr, len, token),
        })
    }

    fn push(&mut self, op: Operation<Token>) -> Result<(), IoUringError> {
        self.ring.push(op).map_err(|(err, _)| err)
    }

    /// Hands the pushed operations to the kernel. It does not wait.
    pub fn submit(&mut self) -> Result<(), IoUringError> {
        self.ring.submit().map(|_| ())
    }

    /// The next completed operation with its result: a count or a new
    /// descriptor, or else an error number.
    #[allow(clippy::type_complexity)]
    pub fn pop(&mut self) -> Result<Option<(Token, Result<u32, i32>)>, IoUringError> {
        Ok(self.ring.pop()?.map(|cqe| {
            let result = cqe
                .result()
                .map_err(|err| err.raw_os_error().unwrap_or(libc::EIO));
            (cqe.user_data(), result)
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn empty_slot_returns_positive_errno() {
        let mut sockets = Sockets::new(1).unwrap();
        sockets.accept(0).unwrap();
        sockets.ring.submit_and_wait_all().unwrap();
        let (_, result) = sockets.pop().unwrap().unwrap();
        assert_eq!(result, Err(libc::EBADF));
    }
}
