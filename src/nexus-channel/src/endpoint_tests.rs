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
fn paired_submissions_reserve_both_slots_and_wrap_with_one_wake() {
    let first = Desc { len: 1, ..Desc::ZERO };
    let second = Desc { len: 2, ..Desc::ZERO };
    for len in [1, 2] {
        let mut p = pair(8, 2, len);
        let (tx, rx) = (&mut p.left.rings, &mut p.right.rings);
        if len == 2 {
            tx.submit(Desc::ZERO).unwrap();
            rx.take(Ring::Sub).unwrap().unwrap();
        }
        let err = tx.submit_pair(first, second).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::WouldBlock);
        assert_eq!(tx.pending(), len - 1);
        assert_eq!(p.producer.read(Ring::Sub, len - 1), Desc::ZERO);
        assert_eq!(rx.take(Ring::Sub).unwrap(), None);
        if len == 1 {
            continue;
        }
        rx.complete(Desc::ZERO).unwrap();
        tx.take(Ring::Comp).unwrap().unwrap();
        // The private tail is now at the last ring slot.
        assert!(rx.park(Ring::Sub));
        tx.submit_pair(first, second).unwrap();
        assert_eq!(tx.pending(), 2);
        rx.unpark().unwrap();
        assert_eq!(rx.stats.wakeups, 1);
        assert_eq!(tx.stats.doorbells, 1);
        assert_eq!(rx.take(Ring::Sub).unwrap(), Some(first));
        assert_eq!(rx.take(Ring::Sub).unwrap(), Some(second));
        assert_eq!(rx.take(Ring::Sub).unwrap(), None);
    }
}

#[test]
fn paired_submissions_race_park_and_wait_for_both_completions() {
    let Pair { mut left, mut right, _fds, .. } = pair(8, 2, 2);
    let first = Desc { len: 1, ..Desc::ZERO };
    let second = Desc { len: 2, ..Desc::ZERO };
    std::thread::scope(|scope| {
        scope.spawn(move || {
            for _ in 0..128 {
                right.rings.wait(Ring::Sub, deadline()).unwrap();
                assert_eq!(right.rings.take(Ring::Sub).unwrap(), Some(first));
                assert_eq!(right.rings.take(Ring::Sub).unwrap(), Some(second));
                right.rings.complete(second).unwrap();
                std::thread::yield_now();
                right.rings.complete(first).unwrap();
            }
        });
        for _ in 0..128 {
            left.rings.submit_pair(first, second).unwrap();
            for reply in [second, first] {
                left.rings.wait(Ring::Comp, deadline()).unwrap();
                assert_eq!(left.rings.take(Ring::Comp).unwrap(), Some(reply));
            }
            assert_eq!(left.rings.pending(), 0);
        }
    });
}

#[test]
fn quiet_send_publishes_but_preserves_the_receive_wake() {
    let mut p = pair(8, 2, 2);
    let (tx, rx) = (&mut p.left.rings, &mut p.right.rings);
    let send = Desc { len: 16, ..Desc::ZERO };
    let receive = Desc { len: 1, ..Desc::ZERO };
    for wake in 1..=8 {
        tx.submit_pair(send, receive).unwrap();
        assert_eq!(rx.take(Ring::Sub).unwrap(), Some(send));
        assert_eq!(rx.take(Ring::Sub).unwrap(), Some(receive));
        assert!(tx.park(Ring::Comp));
        rx.complete_paired_send(send);
        assert_eq!(rx.stats.doorbells, wake - 1);
        assert_eq!(tx.peek(Ring::Comp).unwrap(), Some(send));
        rx.complete(receive).unwrap();
        tx.unpark().unwrap();
        assert_eq!(tx.stats.wakeups, wake);
        assert_eq!(tx.take(Ring::Comp).unwrap(), Some(send));
        assert_eq!(tx.take(Ring::Comp).unwrap(), Some(receive));
    }
}

#[test]
fn empty_get_pairs_reply_and_completion_before_one_wake() {
    let mut p = pair(8, 2, 2);
    p.left.rings.submit(Desc::ZERO).unwrap();
    assert!(p.left.rings.park(Ring::Sub));
    let mut reply = p
        .right
        .recv_chunk(0, deadline())
        .unwrap()
        .reply_stream(&[2; PAYLOAD_LEN], 2, deadline())
        .unwrap();
    reply.send_piece(b"a").unwrap();
    assert!(p.left.rings.peek(Ring::Sub).unwrap().is_none());
    assert!(p.left.rings.peek(Ring::Comp).unwrap().is_none());
    reply.send_piece(b"b").unwrap();
    assert!(p.left.rings.peek(Ring::Sub).unwrap().is_some());
    assert_eq!(p.left.rings.take(Ring::Comp).unwrap(), Some(Desc::ZERO));
    p.left.rings.unpark().unwrap();
    assert_eq!(p.left.stats().wakeups, 1);
    let mut bytes = [0; 2];
    p.left.recv_body_into(&mut bytes, deadline()).unwrap();
    assert_eq!(&bytes, b"ab");
    reply.finish().unwrap();
    assert_eq!(p.right.stats().doorbells, 1);
}

#[test]
fn empty_get_wraps_and_interoperates_with_synchronous_calls() {
    let get = [1; PAYLOAD_LEN];
    let control = [2; PAYLOAD_LEN];
    let put = [3; PAYLOAD_LEN];
    const BODY: &[u8] = b"body longer than a chunk";
    for (client_coalesces, backend_coalesces) in [(true, true), (true, false), (false, true)] {
        let Pair {
            mut left,
            mut right,
            _fds,
            ..
        } = pair(7, 3, 2);
        std::thread::scope(|scope| {
            let receiver = scope.spawn(move || {
                for _ in 0..9 {
                    let req = right.recv_chunk(0, deadline()).unwrap();
                    assert_eq!(req.payload(), get);
                    let mut response = if backend_coalesces {
                        req.reply_stream(&get, BODY.len(), deadline()).unwrap()
                    } else {
                        req.complete().unwrap();
                        right.send_stream(&get, BODY.len(), deadline())
                    };
                    for piece in BODY.chunks(2) {
                        response.send_piece(piece).unwrap();
                    }
                    response.finish().unwrap();
                }
                assert_eq!(right.recv_body_into(&mut [], deadline()).unwrap(), control);
                right.send_body(&control, &[], deadline()).unwrap();
                let mut received = [0; BODY.len()];
                assert_eq!(right.recv_body_into(&mut received, deadline()).unwrap(), put);
                assert_eq!(&received, BODY);
                right.send_body(&put, &[], deadline()).unwrap();
            });
            for _ in 0..9 {
                let mut received = [0; BODY.len()];
                let reply = if client_coalesces {
                    left.request_empty_into(&get, &mut received, deadline())
                        .unwrap()
                } else {
                    left.send_body(&get, &[], deadline()).unwrap();
                    left.recv_body_into(&mut received, deadline()).unwrap()
                };
                assert_eq!(&received, BODY);
                assert_eq!(reply, get);
                assert_eq!(left.rings.pending(), 0);
            }
            left.send_body(&control, &[], deadline()).unwrap();
            assert_eq!(left.recv_body_into(&mut [], deadline()).unwrap(), control);
            left.send_body(&put, BODY, deadline()).unwrap();
            assert_eq!(left.recv_body_into(&mut [], deadline()).unwrap(), put);
            receiver.join().unwrap();
        });
    }
}

#[test]
fn previous_response_credit_and_next_request_wake_finish_once() {
    let mut p = pair(8, 8, 1);
    p.right.rings.submit(Desc { len: 7, ..Desc::ZERO }).unwrap();
    p.left.rings.take(Ring::Sub).unwrap().unwrap();
    assert!(p.right.rings.park(Ring::Comp));
    p.left.rings.submit_after_completion(7, Desc::ZERO).unwrap();
    p.right.rings.unpark().unwrap();
    assert_eq!(p.left.stats().doorbells, 1);
    assert_eq!(p.right.stats().wakeups, 1);
    assert_eq!(p.right.rings.take(Ring::Comp).unwrap().unwrap().credit, 7);
    assert_eq!(p.right.rings.take(Ring::Sub).unwrap(), Some(Desc::ZERO));
}

#[test]
fn deferred_credit_spans_tiny_rings_then_drains_before_control_and_put() {
    let get = [1; PAYLOAD_LEN];
    let control = [2; PAYLOAD_LEN];
    let put = [3; PAYLOAD_LEN];
    for ring in [1, 2] {
        let Pair { mut left, mut right, producer, _fds, .. } = pair(7, 3, ring);
        std::thread::scope(|scope| {
            let peer = scope.spawn(move || {
                for byte in 1u8..=9 {
                    let req = right.recv_chunk(0, deadline()).unwrap();
                    assert_eq!(req.payload(), get);
                    let mut tx = req.reply_stream(&get, 11, deadline()).unwrap();
                    tx.send_piece(&[byte; 11]).unwrap();
                    tx.finish().unwrap();
                }
                assert_eq!(right.recv_body_into(&mut [], deadline()).unwrap(), control);
                right.send_body(&control, &[], deadline()).unwrap();
                let mut data = [0; 11];
                assert_eq!(right.recv_body_into(&mut data, deadline()).unwrap(), put);
                assert_eq!(data, [9; 11]);
                right.send_body(&put, &[], deadline()).unwrap();
            });
            let mut data = [0; 11];
            {
                let mut batch = left.empty_requests();
                for byte in 1u8..=9 {
                    let defer = byte != 9;
                    let reply = batch.request_into(&get, &mut data, deadline(), defer).unwrap();
                    assert_eq!(reply, get);
                    assert_eq!(data, [byte; 11]);
                    assert_eq!(batch.deferred_count(), usize::from(byte.min(8)));
                    // Each body wraps after chunks of 3, 3, 1, 3, 1 bytes.
                    assert_eq!(
                        producer.header().comp_tail.load(SeqCst),
                        u32::from(byte) * 5 - u32::from(defer)
                    );
                }
                batch.flush().unwrap();
            }
            left.send_body(&control, &[], deadline()).unwrap();
            assert_eq!(left.recv_body_into(&mut [], deadline()).unwrap(), control);
            left.send_body(&put, &data, deadline()).unwrap();
            assert_eq!(left.recv_body_into(&mut [], deadline()).unwrap(), put);
            peer.join().unwrap();
        });
    }
}

#[test]
fn deferred_credit_flushes_once_on_expiry_drop_and_explicit_exit() {
    let get = [1; PAYLOAD_LEN];
    for exit in ["expiry", "drop", "flush", "stall"] {
        let Pair { mut left, mut right, producer, _fds, .. } = pair(8, 8, 1);
        std::thread::scope(|scope| {
            let peer = scope.spawn(move || {
                let req = right.recv_chunk(0, deadline()).unwrap();
                let end = if exit == "stall" {
                    Instant::now() + Duration::from_millis(100)
                } else {
                    deadline()
                };
                let mut tx = req.reply_stream(&get, 1, end).unwrap();
                tx.send_piece(b"a").unwrap();
                if exit == "stall" {
                    assert_eq!(tx.finish().unwrap_err().kind(), io::ErrorKind::TimedOut);
                } else {
                    tx.finish().unwrap();
                }
            });
            let mut batch = left.empty_requests();
            batch.request_into(&get, &mut [0], deadline(), true).unwrap();
            assert_eq!(producer.header().comp_tail.load(SeqCst), 0);
            match exit {
                "expiry" => {
                    let err = batch.request_into(&get, &mut [0], Instant::now(), true).unwrap_err();
                    assert_eq!(err.kind(), io::ErrorKind::TimedOut);
                    assert_eq!(producer.header().comp_tail.load(SeqCst), 1);
                }
                "flush" => batch.flush().unwrap(),
                "stall" => peer.join().unwrap(),
                _ => {}
            }
            drop(batch);
            assert_eq!(producer.header().comp_tail.load(SeqCst), 1);
        });
    }
}

#[test]
fn empty_get_rejects_missing_nonzero_and_extra_completions() {
    for (count, credit, len, defer) in [
        (0, 0, 0, false),
        (1, 1, 0, false),
        (2, 0, 0, false),
        (0, 0, 0, true),
        (1, 1, 0, true),
        (2, 0, 0, true),
        (1, 0, 1, true),
    ] {
        let Pair {
            mut left,
            mut right,
            _fds,
            ..
        } = pair(8, 8, 2);
        std::thread::scope(|scope| {
            let bad_peer = scope.spawn(move || {
                assert_eq!(right.recv_chunk(0, deadline()).unwrap().len(), 0);
                right.rings.consume(Ring::Sub);
                for _ in 0..count {
                    right
                        .rings
                        .complete(Desc { credit, len, ..Desc::ZERO })
                        .unwrap();
                }
                right.send_body(&[1; PAYLOAD_LEN], b"a", deadline()).unwrap();
            });
            let err = left
                .empty_requests()
                .request_into(&[1; PAYLOAD_LEN], &mut [0], deadline(), defer)
                .unwrap_err();
            assert_eq!(err.kind(), io::ErrorKind::InvalidData);
            assert_eq!(left.rings.pending(), 1);
            bad_peer.join().unwrap();
        });
    }
}

#[test]
fn incomplete_reply_leaves_empty_request_unacknowledged() {
    let Pair {
        mut left,
        mut right,
        _fds,
        ..
    } = pair(8, 8, 2);
    std::thread::scope(|scope| {
        let peer = scope.spawn(move || {
            let mut reply = right
                .recv_chunk(0, deadline())
                .unwrap()
                .reply_stream(&[1; PAYLOAD_LEN], 2, deadline())
                .unwrap();
            reply.send_piece(b"a").unwrap();
            assert_eq!(reply.finish().unwrap_err().kind(), io::ErrorKind::InvalidInput);
        });
        assert_eq!(
            left.request_empty_into(
                &[1; PAYLOAD_LEN],
                &mut [0; 2],
                Instant::now() + Duration::from_millis(50),
            )
            .unwrap_err()
            .kind(),
            io::ErrorKind::TimedOut
        );
        assert!(left.rings.peek(Ring::Comp).unwrap().is_none());
        peer.join().unwrap();
    });
}

#[test]
fn paired_publication_checks_reply_room_before_credit() {
    let mut p = pair(8, 8, 2);
    p.right.rings.submit(Desc::ZERO).unwrap();
    p.right.rings.submit(Desc::ZERO).unwrap();
    let err = p
        .right
        .rings
        .submit_after_completion(0, Desc::ZERO)
        .unwrap_err();
    assert_eq!(err.kind(), io::ErrorKind::WouldBlock);
    assert_eq!(p.consumer.header().comp_tail.load(SeqCst), 0);
    assert_eq!(p.consumer.header().sub_tail.load(SeqCst), 2);
}

#[test]
fn reply_requires_one_empty_request_and_a_clean_sender() {
    for (len, flags, total, own_pending) in [(1, 0, 1, false), (0, DESC_MORE, 1, false), (0, 0, 0, false), (0, 0, 1, true)] {
        let mut p = pair(8, 8, 2);
        if own_pending {
            p.right.rings.submit(Desc::ZERO).unwrap();
        }
        p.left.rings.submit(Desc { len, flags, ..Desc::ZERO }).unwrap();
        let err = p
            .right
            .recv_chunk(8, deadline())
            .unwrap()
            .reply_stream(&[0; PAYLOAD_LEN], total, deadline())
            .unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::InvalidInput);
        assert!(p.right.rings.peek(Ring::Sub).unwrap().is_some());
        assert!(p.left.rings.peek(Ring::Comp).unwrap().is_none());
    }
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
