// SPDX-License-Identifier: Apache-2.0

//! The relay's connections: the sockets behind the numbers a guest names,
//! and the guest's operations that wait on each.

use std::io;
use std::net::Ipv4Addr;
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
use std::time::Instant;

use super::lifeline::Lifeline;

/// An operation of the guest that has not been answered.
#[derive(Debug)]
pub(super) struct Waiting {
    pub tag: u64,
    pub deadline: Instant,
    /// Bytes asked for, of a Send or a Receive.
    pub len: u32,
    /// The deadline passed and the socket was shut down for it. The
    /// operation is answered when io_uring returns it, as every other.
    pub expired: bool,
}

#[derive(Debug)]
pub(super) enum Kind {
    /// A Connect is in flight. io_uring reads the address when the connect
    /// is submitted, so it has a place of its own until then.
    Connecting(Box<libc::sockaddr_in>),
    Stream,
    /// `parked` is a connection that arrived when no Accept waited: the
    /// accept of one that timed out stays in flight. The next Accept gets it.
    Listener {
        parked: Option<u32>,
    },
    /// The TCP connection of the RDMA connection. Always `hidden`.
    Rdma(Box<Lifeline>),
}

#[derive(Debug)]
pub(super) struct Conn {
    pub sock: OwnedFd,
    pub kind: Kind,
    /// The guest's operation that waits in each direction, by `Dir`.
    pub waiting: [Option<Waiting>; 2],
    /// io_uring operations on the socket that have not completed.
    pub in_flight: u8,
    /// Both halves of an opted-in pair are in flight. The first CQE clears it.
    pub paired: bool,
    /// The number is no longer the guest's: it closed the connection, or
    /// its Connect failed. Invariant: the slot is freed only when this is
    /// set and nothing is in flight, so a completion always finds the
    /// connection it belongs to.
    pub closed: bool,
    /// The guest was not given this number: a connection parked at its
    /// listener, or the lifeline of the RDMA connection. Invariant:
    /// `Table::get` refuses it, so no operation of the guest reaches a
    /// connection before an Accept has returned it, or the lifeline ever.
    pub hidden: bool,
}

impl Conn {
    pub fn new(sock: OwnedFd, kind: Kind) -> Self {
        Self {
            sock,
            kind,
            waiting: [None, None],
            in_flight: 0,
            paired: false,
            closed: false,
            hidden: false,
        }
    }

    /// Ends what waits on the socket: a receive in flight completes with
    /// nothing, a send, a connect or an accept with an error.
    pub fn shutdown(&self) {
        // SAFETY: shutdown() takes no pointers. Its result is not needed: it
        // fails only on a socket that is not connected, where nothing waits.
        unsafe { libc::shutdown(self.sock.as_raw_fd(), libc::SHUT_RDWR) };
    }
}

/// The connections by number. The length never changes.
#[derive(Debug)]
pub(super) struct Table(Vec<Option<Conn>>);

impl Table {
    pub fn new(slots: u32) -> Self {
        Self((0..slots).map(|_| None).collect())
    }

    /// Numbers are below this.
    pub fn len(&self) -> u32 {
        // `new` made the length from a u32.
        u32::try_from(self.0.len()).unwrap_or(u32::MAX)
    }

    pub fn free(&self) -> Option<u32> {
        let slot = self.0.iter().position(Option::is_none)?;
        u32::try_from(slot).ok()
    }

    /// The connection in `slot`, whether or not the guest closed it.
    pub fn slot(&mut self, slot: u32) -> Option<&mut Conn> {
        self.0.get_mut(slot as usize)?.as_mut()
    }

    /// Check on guest data: `id` is any number. `None` unless it names a
    /// connection or listener that the guest was given and has not closed.
    pub fn get(&mut self, id: u32) -> Option<&mut Conn> {
        self.slot(id).filter(|conn| !conn.closed && !conn.hidden)
    }

    pub fn set(&mut self, slot: u32, conn: Option<Conn>) {
        if let Some(entry) = self.0.get_mut(slot as usize) {
            *entry = conn;
        }
    }

    pub fn iter(&self) -> impl Iterator<Item = &Conn> {
        self.0.iter().flatten()
    }
}

/// A TCP socket that is not connected.
pub(super) fn tcp_socket() -> io::Result<OwnedFd> {
    // SAFETY: socket() takes no pointers.
    let fd = unsafe { libc::socket(libc::AF_INET, libc::SOCK_STREAM | libc::SOCK_CLOEXEC, 0) };
    if fd < 0 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: socket() returned a new descriptor that nothing else owns.
    let sock = unsafe { OwnedFd::from_raw_fd(fd) };
    tcp_nodelay(&sock)?;
    Ok(sock)
}

/// Disable Nagle on both outgoing sockets and newly accepted streams.
pub(super) fn tcp_nodelay(sock: &OwnedFd) -> io::Result<()> {
    let enabled: libc::c_int = 1;
    // SAFETY: `enabled` is a valid c_int for the duration of setsockopt.
    let result = unsafe {
        libc::setsockopt(
            sock.as_raw_fd(),
            libc::IPPROTO_TCP,
            libc::TCP_NODELAY,
            (&enabled as *const libc::c_int).cast(),
            std::mem::size_of::<libc::c_int>() as libc::socklen_t,
        )
    };
    if result < 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

// AF_INET is 2; libc has it as an i32.
#[allow(clippy::cast_possible_truncation)]
pub(super) fn sockaddr(addr: Ipv4Addr, port: u16) -> libc::sockaddr_in {
    libc::sockaddr_in {
        sin_family: libc::AF_INET as libc::sa_family_t,
        sin_port: port.to_be(),
        sin_addr: libc::in_addr {
            s_addr: u32::from(addr).to_be(),
        },
        sin_zero: [0; 8],
    }
}

#[cfg(test)]
mod tests {
    use std::net::{TcpListener, TcpStream};

    use super::*;

    #[test]
    fn outgoing_and_accepted_tcp_sockets_disable_nagle() {
        let socket = TcpStream::from(tcp_socket().unwrap());
        assert!(socket.nodelay().unwrap());
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
        let _client = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
        let accepted = OwnedFd::from(listener.accept().unwrap().0);
        tcp_nodelay(&accepted).unwrap();
        assert!(TcpStream::from(accepted).nodelay().unwrap());
    }
}
