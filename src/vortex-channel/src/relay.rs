// SPDX-License-Identifier: Apache-2.0

//! Channel 2: what a backend VM asks of the relay. A submission is one
//! [`Request`] and gets one completion, a [`Reply`]. Replies come in the
//! order the operations end, which is not the order they were asked in, so
//! each carries the `tag` of its request.
//!
//! Both forms live in the 40 payload bytes of a descriptor, in host byte
//! order like the rest of it:
//!
//! | Payload bytes | Request | Reply |
//! |---|---|---|
//! | 0..8 | `tag` | `tag` |
//! | 8..12 | opcode | status |
//! | 12..16 | connection or listener | `value` |
//! | 16..20 | `timeout_ms` | `errno` |
//! | 20..24 | IPv4 address, as its four bytes in order | |
//! | 24..26 | port | |
//!
//! The descriptor's `offset` and `len` name the range of the wire buffer
//! that a Send reads or a Receive fills. The relay validates the range and
//! the connection; nothing here does.

use std::net::Ipv4Addr;

use crate::layout::{Desc, PAYLOAD_LEN};

const TAG: usize = 0;
const CODE: usize = 8; // opcode or status
const ARG: usize = 12; // connection or value
const AUX: usize = 16; // timeout or errno
const ADDR: usize = 20;
const PORT: usize = 24;

/// An operation and its arguments.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Op {
    /// Opens a TCP connection. The reply's value is the connection.
    Connect { addr: Ipv4Addr, port: u16 },
    /// Listens on a TCP port, on every address. The reply's value is the
    /// listener.
    Listen { port: u16 },
    /// Takes one inbound connection of a listener. The reply's value is the
    /// connection.
    Accept { listener: u32 },
    /// Sends `len` bytes of the wire buffer from `offset`. The reply's value
    /// is the number of bytes sent, which is `len` unless the status is an
    /// error.
    Send { conn: u32, offset: u64, len: u32 },
    /// Receives at most `len` bytes into the wire buffer at `offset`. The
    /// reply's value is the number of bytes received, at least one.
    Receive { conn: u32, offset: u64, len: u32 },
    /// Closes a connection or a listener and frees its number.
    Close { conn: u32 },
}

/// One submission of channel 2.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Request {
    /// Returned in the reply. The relay does not read it.
    pub tag: u64,
    /// How long the operation may wait, from when the relay takes it. Listen
    /// and Close do not wait.
    pub timeout_ms: u32,
    pub op: Op,
}

impl Request {
    pub fn encode(&self) -> Desc {
        let mut desc = Desc::ZERO;
        let p = &mut desc.payload;
        put(p, TAG, self.tag.to_ne_bytes());
        put(p, AUX, self.timeout_ms.to_ne_bytes());
        let (opcode, arg) = match self.op {
            Op::Connect { addr, port } => {
                put(p, ADDR, addr.octets());
                put(p, PORT, port.to_ne_bytes());
                (1, 0)
            }
            Op::Listen { port } => {
                put(p, PORT, port.to_ne_bytes());
                (2, 0)
            }
            Op::Accept { listener } => (3, listener),
            Op::Send { conn, offset, len } => {
                (desc.offset, desc.len) = (offset, len);
                (4, conn)
            }
            Op::Receive { conn, offset, len } => {
                (desc.offset, desc.len) = (offset, len);
                (5, conn)
            }
            Op::Close { conn } => (6, conn),
        };
        put(&mut desc.payload, CODE, u32::to_ne_bytes(opcode));
        put(&mut desc.payload, ARG, arg.to_ne_bytes());
        desc
    }

    /// Reads a submission. A submission with an unknown opcode is an error
    /// that carries its tag, for the reply.
    pub fn decode(desc: &Desc) -> Result<Self, u64> {
        let p = &desc.payload;
        let tag = u64::from_ne_bytes(get(p, TAG));
        let arg = u32::from_ne_bytes(get(p, ARG));
        let port = u16::from_ne_bytes(get(p, PORT));
        let (offset, len) = (desc.offset, desc.len);
        let op = match u32::from_ne_bytes(get(p, CODE)) {
            1 => Op::Connect {
                addr: Ipv4Addr::from(get::<4>(p, ADDR)),
                port,
            },
            2 => Op::Listen { port },
            3 => Op::Accept { listener: arg },
            4 => Op::Send {
                conn: arg,
                offset,
                len,
            },
            5 => Op::Receive {
                conn: arg,
                offset,
                len,
            },
            6 => Op::Close { conn: arg },
            _ => return Err(tag),
        };
        Ok(Self {
            tag,
            timeout_ms: u32::from_ne_bytes(get(p, AUX)),
            op,
        })
    }
}

/// How an operation ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u32)]
pub enum Status {
    Ok = 0,
    /// The opcode is not an operation.
    BadOp = 1,
    /// The number names no connection, or one of the wrong kind: a listener
    /// for Send and Receive, a connection for Accept.
    BadConn = 2,
    /// The range is not inside the wire buffer, or a Receive is empty.
    BadRange = 3,
    /// The connection already has a Send, or a Receive, or the listener an
    /// Accept, that has not ended.
    Busy = 4,
    /// Every connection number is in use.
    Limit = 5,
    /// The operation did not end within its timeout. A connection is shut
    /// down by it and answers `Closed` from then on; a listener is not.
    Timeout = 6,
    /// The other end, or a Close or an earlier timeout, ended the connection.
    Closed = 7,
    /// The host failed the operation; `errno` says how.
    Io = 8,
}

/// One completion of channel 2.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Reply {
    pub tag: u64,
    pub status: Status,
    /// See [`Op`].
    pub value: u32,
    /// The host's error number when `status` is [`Status::Io`].
    pub errno: u32,
}

impl Reply {
    pub fn encode(&self) -> Desc {
        let mut desc = Desc::ZERO;
        put(&mut desc.payload, TAG, self.tag.to_ne_bytes());
        put(&mut desc.payload, CODE, (self.status as u32).to_ne_bytes());
        put(&mut desc.payload, ARG, self.value.to_ne_bytes());
        put(&mut desc.payload, AUX, self.errno.to_ne_bytes());
        desc
    }

    /// Reads a completion. `None` for a status that is not one.
    pub fn decode(desc: &Desc) -> Option<Self> {
        use Status::*;
        let p = &desc.payload;
        let status = [
            Ok, BadOp, BadConn, BadRange, Busy, Limit, Timeout, Closed, Io,
        ]
        .into_iter()
        .find(|status| *status as u32 == u32::from_ne_bytes(get(p, CODE)))?;
        Some(Self {
            tag: u64::from_ne_bytes(get(p, TAG)),
            status,
            value: u32::from_ne_bytes(get(p, ARG)),
            errno: u32::from_ne_bytes(get(p, AUX)),
        })
    }
}

/// The `N` payload bytes from `at`, one of the constant offsets above.
fn get<const N: usize>(payload: &[u8; PAYLOAD_LEN], at: usize) -> [u8; N] {
    let mut bytes = [0; N];
    bytes.copy_from_slice(&payload[at..at + N]);
    bytes
}

fn put<const N: usize>(payload: &mut [u8; PAYLOAD_LEN], at: usize, bytes: [u8; N]) {
    payload[at..at + N].copy_from_slice(&bytes);
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn requests_survive_the_descriptor() {
        let addr = Ipv4Addr::new(10, 0, 1, 2);
        for op in [
            Op::Connect { addr, port: 9000 },
            Op::Listen { port: 8081 },
            Op::Accept { listener: 7 },
            Op::Send {
                conn: 3,
                offset: 1 << 33,
                len: 4096,
            },
            Op::Receive {
                conn: u32::MAX,
                offset: 12,
                len: u32::MAX,
            },
            Op::Close { conn: 5 },
        ] {
            let request = Request {
                tag: 0x0102_0304_0506_0708,
                timeout_ms: 0x0a0b_0c0d,
                op,
            };
            assert_eq!(Request::decode(&request.encode()), Ok(request));
        }
    }

    #[test]
    fn unknown_opcode_is_refused_with_its_tag() {
        let mut desc = Request {
            tag: 99,
            timeout_ms: 0,
            op: Op::Close { conn: 1 },
        }
        .encode();
        for opcode in [0u32, 7, u32::MAX] {
            put(&mut desc.payload, CODE, opcode.to_ne_bytes());
            assert_eq!(Request::decode(&desc), Err(99));
        }
    }

    #[test]
    fn replies_survive_the_descriptor() {
        for status in [Status::Ok, Status::Timeout, Status::Io] {
            let reply = Reply {
                tag: u64::MAX - 1,
                status,
                value: 0x1234_5678,
                errno: 104,
            };
            assert_eq!(Reply::decode(&reply.encode()), Some(reply));
        }
        let mut desc = Desc::ZERO;
        put(&mut desc.payload, CODE, 9u32.to_ne_bytes());
        assert_eq!(Reply::decode(&desc), None);
    }
}
