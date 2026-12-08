// SPDX-License-Identifier: Apache-2.0

use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
use std::sync::atomic::Ordering::SeqCst;

use super::*;
use crate::{Control, ctrl_len, ring_eventfd};

struct Pair {
    left: Endpoint,
    right: Endpoint,
    producer: Control,
    consumer: Control,
    _fds: Vec<OwnedFd>,
}

fn memory(len: usize) -> OwnedFd {
    // SAFETY: the name is NUL terminated; the returned descriptor is new.
    let fd = unsafe { libc::memfd_create(c"channel-test".as_ptr(), libc::MFD_CLOEXEC) };
    assert!(fd >= 0);
    // SAFETY: memfd_create returned a new descriptor that nothing else owns.
    let fd = unsafe { OwnedFd::from_raw_fd(fd) };
    let len = libc::off_t::try_from(len).unwrap();
    // SAFETY: ftruncate takes no pointers.
    let result = unsafe { libc::ftruncate(fd.as_raw_fd(), len) };
    assert_eq!(result, 0);
    fd
}

fn map(fd: &OwnedFd, len: usize) -> Region {
    Region::map(fd.as_raw_fd(), 0, len, true).unwrap()
}

fn pair(area: usize, chunk: u32, ring: u32) -> Pair {
    let ctrl = ctrl_len(ring);
    let (a, b, data) = (memory(ctrl), memory(ctrl), memory(area));
    let events: Vec<_> = (0..2)
        .map(|_| {
            // SAFETY: eventfd takes no pointers and returns a new descriptor.
            let fd = unsafe { libc::eventfd(0, libc::EFD_CLOEXEC | libc::EFD_NONBLOCK) };
            assert!(fd >= 0);
            // SAFETY: eventfd returned a new descriptor that nothing else owns.
            unsafe { OwnedFd::from_raw_fd(fd) }
        })
        .collect();
    let endpoint = |own, peer, index: usize| {
        Endpoint::new(
            map(own, ctrl),
            map(peer, ctrl),
            map(&data, area),
            ring,
            chunk,
            Duration::ZERO,
            Wake {
                wait_fd: events[index].as_raw_fd(),
                doorbell_fd: events[1 - index].as_raw_fd(),
                ring: ring_eventfd,
            },
        )
        .unwrap()
    };
    let (left, right) = (endpoint(&a, &b, 0), endpoint(&b, &a, 1));
    let (producer, consumer) = (
        Control::new(map(&a, ctrl), ring).unwrap(),
        Control::new(map(&b, ctrl), ring).unwrap(),
    );
    let mut fds = vec![a, b, data];
    fds.extend(events);
    Pair {
        left,
        right,
        producer,
        consumer,
        _fds: fds,
    }
}

fn deadline() -> Instant {
    Instant::now() + Duration::from_secs(2)
}

#[test]
fn streaming_wraps_with_small_rings_and_arbitrary_pieces() {
    let Pair {
        mut left,
        mut right,
        _fds,
        ..
    } = pair(7, 3, 2);
    std::thread::scope(|scope| {
        let receiver = scope.spawn(move || {
            for len in [0, 1, 3, 4, 7, 8, 97] {
                let mut body = vec![0; len];
                assert_eq!(
                    right.recv_body_into(&mut body, deadline()).unwrap(),
                    [42; PAYLOAD_LEN]
                );
                assert_eq!(
                    body,
                    (0..len)
                        .map(|i| u8::try_from(i).unwrap())
                        .collect::<Vec<_>>()
                );
            }
        });
        let source_fd = memory(5);
        let source = map(&source_fd, 5);
        for len in [0, 1, 3, 4, 7, 8, 97] {
            let body: Vec<_> = (0..len).map(|i| u8::try_from(i).unwrap()).collect();
            let mut sender = left.send_stream(&[42; PAYLOAD_LEN], len, deadline());
            for (i, piece) in body.chunks(5).enumerate() {
                if i % 2 == 0 {
                    sender.send_piece(piece).unwrap();
                } else {
                    source.write(0, piece);
                    sender.send_region(&source, 0, piece.len()).unwrap();
                }
            }
            sender.finish().unwrap();
        }
        receiver.join().unwrap();
    });
}

#[test]
fn chunk_uses_descriptor_copy_and_returns_credit_after_use() {
    let mut p = pair(8, 8, 2);
    p.left.data.write(0, b"abcdefgh");
    p.left
        .rings
        .submit(Desc {
            len: 8,
            payload: [7; PAYLOAD_LEN],
            ..Desc::ZERO
        })
        .unwrap();
    let chunk = p.right.recv_chunk(8, deadline()).unwrap();
    p.producer.write(
        Ring::Sub,
        0,
        Desc {
            offset: u64::MAX,
            len: u32::MAX,
            ..Desc::ZERO
        },
    );
    let fd = memory(8);
    let destination = map(&fd, 8);
    chunk.copy_range_to(0, &destination, 0, 3).unwrap();
    chunk.copy_range_to(3, &destination, 3, 5).unwrap();
    let mut bytes = [0; 8];
    destination.read(0, &mut bytes);
    assert_eq!(&bytes, b"abcdefgh");
    assert_eq!(chunk.payload(), [7; PAYLOAD_LEN]);
    assert_eq!(p.consumer.header().comp_tail.load(SeqCst), 0);
    assert!(chunk.copy_range_to(7, &destination, 0, 2).is_err());
    chunk.complete().unwrap();
    assert_eq!(p.consumer.header().comp_tail.load(SeqCst), 1);
    assert_eq!(p.left.rings.take(Ring::Comp).unwrap().unwrap().credit, 8);
}

#[test]
fn held_credit_prevents_overwrite_and_send_has_deadline() {
    let mut p = pair(8, 8, 2);
    let mut sender = p.left.send_stream(
        &[0; PAYLOAD_LEN],
        16,
        Instant::now() + Duration::from_millis(30),
    );
    sender.send_piece(b"abcdefgh").unwrap();
    let chunk = p.right.recv_chunk(16, deadline()).unwrap();
    assert_eq!(
        sender.send_piece(b"XXXXXXXX").unwrap_err().kind(),
        io::ErrorKind::TimedOut
    );
    let mut bytes = [0; 8];
    chunk.read_into(&mut bytes).unwrap();
    assert_eq!(&bytes, b"abcdefgh");
    chunk.complete().unwrap();
}

#[test]
fn malformed_ranges_limits_and_short_bodies_stay_unconsumed() {
    for (offset, len, limit) in [(u64::MAX, 2, 8), (8, 1, 8), (0, 9, 9), (0, 8, 7)] {
        let mut p = pair(8, 8, 2);
        p.left
            .rings
            .submit(Desc {
                offset,
                len,
                ..Desc::ZERO
            })
            .unwrap();
        assert_eq!(
            p.right.recv_chunk(limit, deadline()).unwrap_err().kind(),
            io::ErrorKind::InvalidData
        );
        assert_eq!(p.consumer.header().comp_tail.load(SeqCst), 0);
    }
    let mut p = pair(8, 8, 2);
    p.left
        .rings
        .submit(Desc {
            len: 3,
            ..Desc::ZERO
        })
        .unwrap();
    assert_eq!(
        p.right
            .recv_body_into(&mut [0; 4], deadline())
            .unwrap_err()
            .kind(),
        io::ErrorKind::InvalidData
    );
    assert_eq!(p.consumer.header().comp_tail.load(SeqCst), 0);
    assert_eq!(
        p.right.recv_chunk(8, Instant::now()).unwrap_err().kind(),
        io::ErrorKind::TimedOut
    );
}

#[test]
fn sender_rejects_excess_credit_and_wrong_declared_length() {
    let mut p = pair(8, 8, 2);
    let mut sender = p.left.send_stream(&[0; PAYLOAD_LEN], 1, deadline());
    assert_eq!(
        sender.send_piece(&[0; 2]).unwrap_err().kind(),
        io::ErrorKind::InvalidInput
    );
    sender.send_piece(&[1]).unwrap();
    p.right.rings.consume(Ring::Sub);
    p.right
        .rings
        .complete(Desc {
            credit: 2,
            ..Desc::ZERO
        })
        .unwrap();
    assert_eq!(
        sender.finish().unwrap_err().kind(),
        io::ErrorKind::InvalidData
    );
    let mut p = pair(8, 8, 2);
    assert_eq!(
        p.left
            .send_stream(&[0; PAYLOAD_LEN], 1, deadline())
            .finish()
            .unwrap_err()
            .kind(),
        io::ErrorKind::InvalidInput
    );
}

#[test]
fn region_copy_checks_both_ranges_before_writing() {
    let fd = memory(8);
    let region = map(&fd, 8);
    region.write(0, b"abcdefgh");
    assert!(region.copy_to(usize::MAX, &region, 0, 1).is_err());
    assert!(region.copy_to(0, &region, 7, 2).is_err());
    assert!(region.copy_to(7, &region, 0, 2).is_err());
    region.copy_to(8, &region, 8, 0).unwrap();
    let mut bytes = [0; 8];
    region.read(0, &mut bytes);
    assert_eq!(&bytes, b"abcdefgh");
    region.copy_to(0, &region, 2, 6).unwrap();
    region.read(0, &mut bytes);
    assert_eq!(&bytes, b"ababcdef");
}

#[test]
fn whole_body_helpers_interoperate_with_streaming_in_both_directions() {
    let Pair {
        mut left,
        mut right,
        _fds,
        ..
    } = pair(7, 3, 2);
    std::thread::scope(|scope| {
        let receiver = scope.spawn(move || {
            let mut body = Vec::new();
            for len in [8, 0, 19] {
                let payload = right.recv_body(&mut body, len, deadline()).unwrap();
                assert_eq!(body, vec![5; len]);
                right.send_body(&payload, &body, deadline()).unwrap();
            }
        });
        for len in [8, 0, 19] {
            let mut body = vec![5; len];
            left.send_body(&[3; PAYLOAD_LEN], &body, deadline())
                .unwrap();
            body.fill(0);
            assert_eq!(
                left.recv_body_into(&mut body, deadline()).unwrap(),
                [3; PAYLOAD_LEN]
            );
            assert_eq!(body, vec![5; len]);
        }
        receiver.join().unwrap();
    });
}

#[test]
fn piece_boundaries_do_not_shorten_channel_chunks() {
    // The second case models a wire piece much smaller than a chunk which
    // itself exceeds the data area, with the derived ring length of two.
    for (area, chunk, len) in [(7, 3, 29), (16, 32, 49)] {
        let Pair {
            mut left,
            mut right,
            _fds,
            ..
        } = pair(area, chunk, 2);
        std::thread::scope(|scope| {
            let receiver = scope.spawn(move || {
                let mut received = 0;
                while received < len {
                    let got = right.recv_chunk(len - received, deadline()).unwrap();
                    let expected = (len - received)
                        .min(chunk as usize)
                        .min(area - received % area);
                    assert_eq!(got.len(), expected);
                    assert_eq!(got.more(), received + expected < len);
                    let mut bytes = vec![0; expected];
                    got.read_into(&mut bytes).unwrap();
                    assert_eq!(
                        bytes,
                        (received..received + expected)
                            .map(|n| u8::try_from(n).unwrap())
                            .collect::<Vec<_>>()
                    );
                    received += expected;
                    got.complete().unwrap();
                }
            });
            let source_fd = memory(1);
            let source = map(&source_fd, 1);
            let mut sender = left.send_stream(&[0; PAYLOAD_LEN], len, deadline());
            for n in 0..len {
                let byte = [u8::try_from(n).unwrap()];
                if n % 2 == 0 {
                    sender.send_piece(&byte).unwrap();
                } else {
                    source.write(0, &byte);
                    sender.send_region(&source, 0, 1).unwrap();
                }
            }
            sender.finish().unwrap();
            receiver.join().unwrap();
        });
    }
}

#[test]
fn buffered_bytes_count_towards_length_but_cannot_receive_credit() {
    let mut p = pair(16, 8, 2);
    let mut sender = p.left.send_stream(&[0; PAYLOAD_LEN], 24, deadline());
    sender.send_piece(&[0; 4]).unwrap();
    assert!(p.right.rings.peek(Ring::Sub).unwrap().is_none());
    sender.send_piece(&[0; 8]).unwrap(); // Eight published, four buffered.
    assert_eq!(
        sender.send_piece(&[0; 13]).unwrap_err().kind(),
        io::ErrorKind::InvalidInput
    );
    p.right.rings.consume(Ring::Sub);
    p.right
        .rings
        .complete(Desc {
            credit: 12,
            ..Desc::ZERO
        })
        .unwrap();
    assert_eq!(
        sender.send_piece(&[0]).unwrap_err().kind(),
        io::ErrorKind::InvalidData
    );

    let mut p = pair(16, 8, 2);
    let mut sender = p.left.send_stream(&[0; PAYLOAD_LEN], 8, deadline());
    sender.send_piece(&[0; 4]).unwrap();
    assert_eq!(
        sender.finish().unwrap_err().kind(),
        io::ErrorKind::InvalidInput
    );
}
