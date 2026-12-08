// Copyright 2021 Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#![allow(clippy::cast_possible_truncation, clippy::tests_outside_test_module)]

use std::fs::File;
use std::io::Write;
use std::os::fd::OwnedFd;
use std::os::unix::fs::FileExt;
use std::os::unix::io::AsRawFd;
use std::path::Path;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::mpsc;
use std::thread;
use std::time::Duration;

use vm_memory::VolatileMemory;
use vmm::utils::signal::{Killable, register_signal_handler, sigrtmin};
use vmm::vstate::memory::{Bytes, MmapRegion};
use vmm_sys_util::epoll::{ControlOperation, Epoll, EpollEvent, EventSet};
use vmm_sys_util::eventfd::EventFd;
use vmm_sys_util::tempfile::TempFile;

mod test_utils {
    use vm_memory::VolatileMemory;
    use vmm::io_uring::operation::{OpCode, Operation};
    use vmm::io_uring::{IoUring, IoUringError, SQueueError};
    use vmm::vstate::memory::MmapRegion;

    fn drain_cqueue(ring: &mut IoUring<usize>) {
        while let Some(entry) = ring.pop().unwrap() {
            entry.result().unwrap();
        }
    }

    pub fn drive_submission_and_completion(
        ring: &mut IoUring<usize>,
        mem_region: &MmapRegion,
        opcode: OpCode,
        num_bytes: usize,
    ) {
        for i in 0..num_bytes {
            loop {
                let operation = match opcode {
                    OpCode::Read => Operation::read(
                        0,
                        mem_region
                            .as_volatile_slice()
                            .subslice(i, 1)
                            .unwrap()
                            .ptr_guard_mut()
                            .as_ptr() as usize,
                        1,
                        i as u64,
                        i,
                    ),
                    OpCode::Write => Operation::write(
                        0,
                        mem_region
                            .as_volatile_slice()
                            .subslice(i, 1)
                            .unwrap()
                            .ptr_guard_mut()
                            .as_ptr() as usize,
                        1,
                        i as u64,
                        i,
                    ),
                    _ => panic!("Only supports read and write."),
                };

                match ring.push(operation) {
                    Ok(()) => break,
                    Err((IoUringError::SQueue(SQueueError::FullQueue), _)) => {
                        // Stop and wait.
                        ring.submit_and_wait_all().unwrap();
                        drain_cqueue(ring);

                        // Retry this OP
                    }
                    Err(_) => panic!("Unexpected error."),
                }
            }
        }

        ring.submit_and_wait_all().unwrap();
        drain_cqueue(ring);
        assert_eq!(ring.pending_sqes().unwrap(), 0);
    }
}
use vmm::io_uring::operation::{OpCode, Operation};
use vmm::io_uring::restriction::Restriction;
use vmm::io_uring::{IoUring, IoUringError, SQueueError};

use crate::test_utils::drive_submission_and_completion;

const NUM_ENTRIES: u32 = 128;

#[test]
fn test_ring_new() {
    // Invalid entries count: 0.
    assert!(matches!(
        IoUring::<u8>::new(0, vec![], vec![], None),
        Err(IoUringError::Setup(err)) if err.kind() == std::io::ErrorKind::InvalidInput
    ));
    // Try to register too many files.
    let dummy_file = TempFile::new().unwrap().into_file();
    assert!(matches!(
        IoUring::<u8>::new(10, vec![&dummy_file; 40000usize], vec![], None), // Max is 32768.
        Err(IoUringError::RegisterFileLimitExceeded)
    ));
}

#[test]
fn test_eventfd() {
    // Test that events get delivered.
    let eventfd = EventFd::new(0).unwrap();

    let file = TempFile::new().unwrap().into_file();
    let mut ring =
        IoUring::new(NUM_ENTRIES, vec![&file], vec![], Some(eventfd.as_raw_fd())).unwrap();
    let user_data: u8 = 71;
    let buf = [0; 4];
    let epoll = Epoll::new().unwrap();
    let mut ready_event = EpollEvent::default();

    epoll
        .ctl(
            ControlOperation::Add,
            eventfd.as_raw_fd(),
            EpollEvent::new(EventSet::IN, 0),
        )
        .unwrap();

    ring.push(Operation::read(0, buf.as_ptr() as usize, 4, 0, user_data))
        .unwrap();
    ring.submit().unwrap();

    assert_eq!(
        epoll
            .wait(500, std::slice::from_mut(&mut ready_event))
            .unwrap(),
        1
    );
    assert_eq!(ready_event.event_set(), EventSet::IN);
}

#[test]
fn test_restrictions() {
    // Check that only the allowlisted opcodes are permitted.
    {
        let file = TempFile::new().unwrap().into_file();
        let mut ring = IoUring::new(
            NUM_ENTRIES,
            vec![&file],
            vec![
                Restriction::RequireFixedFds,
                Restriction::AllowOpCode(OpCode::Read),
            ],
            None,
        )
        .unwrap();
        let buf = [0; 4];

        // Read operations are allowed.

        ring.push(Operation::read(0, buf.as_ptr() as usize, 4, 0, 71))
            .unwrap();
        assert_eq!(ring.submit_and_wait_all().unwrap(), 1);
        ring.pop().unwrap().unwrap().result().unwrap();

        // Other operations are not allowed.

        ring.push(Operation::write(0, buf.as_ptr() as usize, 4, 0, 71))
            .unwrap();
        assert_eq!(ring.submit_and_wait_all().unwrap(), 1);
        ring.pop().unwrap().unwrap().result().unwrap_err();
    }
}

#[test]
fn test_ring_push() {
    // Forgot to register file.
    {
        let buf = [0; 4];
        let mut ring = IoUring::new(NUM_ENTRIES, vec![], vec![], None).unwrap();

        assert!(matches!(
            ring.push(Operation::read(0, buf.as_ptr() as usize, 4, 0, 71)),
            Err((IoUringError::NoRegisteredFds, 71))
        ));
        assert_eq!(ring.pending_sqes().unwrap(), 0);
    }

    // Now register file.
    {
        let file = TempFile::new().unwrap().into_file();
        let mut ring = IoUring::new(NUM_ENTRIES, vec![&file], vec![], None).unwrap();
        let user_data: u8 = 71;
        let buf = [0; 4];

        // Invalid fd.
        assert!(matches!(
            ring.push(Operation::read(1, buf.as_ptr() as usize, 4, 0, user_data)),
            Err((IoUringError::InvalidFixedFd(1), 71))
        ));
        assert_eq!(ring.pending_sqes().unwrap(), 0);
        assert_eq!(ring.num_ops(), 0);

        // Valid fd.
        ring.push(Operation::read(0, buf.as_ptr() as usize, 4, 0, user_data))
            .unwrap();

        assert_eq!(ring.pending_sqes().unwrap(), 1);
        assert_eq!(ring.num_ops(), 1);

        // Full Queue.
        for _ in 1..(NUM_ENTRIES) {
            ring.push(Operation::read(0, buf.as_ptr() as usize, 4, 0, user_data))
                .unwrap();
        }

        assert_eq!(ring.pending_sqes().unwrap(), NUM_ENTRIES);
        assert_eq!(ring.num_ops(), NUM_ENTRIES);

        assert!(matches!(
            ring.push(Operation::read(0, buf.as_ptr() as usize, 4, 0, user_data)),
            Err((IoUringError::SQueue(SQueueError::FullQueue), 71))
        ));

        assert_eq!(ring.pending_sqes().unwrap(), NUM_ENTRIES);
        assert_eq!(ring.num_ops(), NUM_ENTRIES);

        // We didn't get to submit so pop() should return None.
        assert!(ring.pop().unwrap().is_none());
        assert_eq!(ring.num_ops(), NUM_ENTRIES);

        // Full Ring.
        ring.submit().unwrap();
        // Wait for the io_uring ops to reach the CQ
        thread::sleep(Duration::from_millis(150));
        for _ in 0..NUM_ENTRIES {
            ring.push(Operation::read(0, buf.as_ptr() as usize, 4, 0, user_data))
                .unwrap();
        }
        ring.submit().unwrap();
        // Wait for the io_uring ops to reach the CQ
        thread::sleep(Duration::from_millis(150));
        assert_eq!(ring.num_ops(), NUM_ENTRIES * 2);
        // The CQ should be full now
        assert!(matches!(
            ring.push(Operation::read(0, buf.as_ptr() as usize, 4, 0, user_data)),
            Err((IoUringError::FullCQueue, 71))
        ));

        // Check if there are NUM_ENTRIES * 2 cqes
        let mut num_cqes = 0;
        while let Ok(Some(_entry)) = ring.pop() {
            num_cqes += 1;
        }
        assert_eq!(num_cqes, NUM_ENTRIES * 2);
        assert_eq!(ring.num_ops(), 0);
    }
}

#[test]
fn test_ring_submit() {
    {
        let file = TempFile::new().unwrap().into_file();
        let mut ring = IoUring::new(NUM_ENTRIES, vec![&file], vec![], None).unwrap();
        let user_data: u8 = 71;
        let buf = [0; 4];

        // Return 0 if we didn't push any sqes.
        assert_eq!(ring.submit().unwrap(), 0);
        assert_eq!(ring.num_ops(), 0);

        // Now push an sqe.
        ring.push(Operation::read(0, buf.as_ptr() as usize, 4, 0, user_data))
            .unwrap();

        assert_eq!(ring.num_ops(), 1);
        assert_eq!(ring.submit().unwrap(), 1);
        // Now push & submit some more.
        ring.push(Operation::read(0, buf.as_ptr() as usize, 4, 0, user_data))
            .unwrap();
        ring.push(Operation::read(0, buf.as_ptr() as usize, 4, 0, user_data))
            .unwrap();

        assert_eq!(ring.num_ops(), 3);
        assert_eq!(ring.submit().unwrap(), 2);
    }
}

#[test]
fn test_submit_and_wait_all() {
    let file = TempFile::new().unwrap().into_file();
    let mut ring = IoUring::new(NUM_ENTRIES, vec![&file], vec![], None).unwrap();
    let user_data: u8 = 71;
    let buf = [0; 4];

    // Return 0 if we didn't push any sqes.
    assert_eq!(ring.submit_and_wait_all().unwrap(), 0);

    // Now push an sqe.
    ring.push(Operation::read(0, buf.as_ptr() as usize, 4, 0, user_data))
        .unwrap();
    assert_eq!(ring.pending_sqes().unwrap(), 1);
    assert_eq!(ring.num_ops(), 1);

    // A correct waiting period yields the completed entries.
    assert_eq!(ring.submit_and_wait_all().unwrap(), 1);
    assert_eq!(ring.pop().unwrap().unwrap().user_data(), user_data);
    assert_eq!(ring.pending_sqes().unwrap(), 0);
    assert_eq!(ring.num_ops(), 0);

    // Now push, submit & wait for some more entries.
    ring.push(Operation::read(0, buf.as_ptr() as usize, 4, 0, 72))
        .unwrap();
    ring.push(Operation::read(0, buf.as_ptr() as usize, 4, 0, 73))
        .unwrap();
    ring.push(Operation::read(0, buf.as_ptr() as usize, 4, 0, 74))
        .unwrap();
    ring.push(Operation::read(0, buf.as_ptr() as usize, 4, 0, 75))
        .unwrap();

    assert_eq!(ring.pending_sqes().unwrap(), 4);
    assert_eq!(ring.num_ops(), 4);
    assert_eq!(ring.submit_and_wait_all().unwrap(), 4);
    assert_eq!(ring.pending_sqes().unwrap(), 0);
    assert_eq!(ring.num_ops(), 4);
    assert!(ring.pop().unwrap().is_some());
    assert!(ring.pop().unwrap().is_some());
    assert!(ring.pop().unwrap().is_some());
    assert!(ring.pop().unwrap().is_some());
    assert!(ring.pop().unwrap().is_none());
    assert_eq!(ring.num_ops(), 0);
}

/// Block until the thread at `task` sleeps in an `io_uring_enter` called with `to_submit` SQEs.
fn wait_in_enter(task: &Path, to_submit: u32) {
    let path = task.join("syscall");
    let nr = libc::SYS_io_uring_enter.to_string();
    let to_submit = format!("{to_submit:#x}");
    loop {
        // "<nr> <fd> <to_submit> ..." while blocked, "running" otherwise.
        let state = std::fs::read_to_string(&path).unwrap();
        let mut fields = state.split_whitespace();
        if fields.next() == Some(nr.as_str()) && fields.nth(1) == Some(to_submit.as_str()) {
            return;
        }
        thread::yield_now();
    }
}

#[test]
fn test_submit_and_wait_all_interrupted() {
    // Counts handler runs of the waiter
    static SIGNALS: AtomicUsize = AtomicUsize::new(0);
    extern "C" fn count(_: libc::c_int, _: *mut libc::siginfo_t, _: *mut libc::c_void) {
        SIGNALS.fetch_add(1, Ordering::Release);
    }
    register_signal_handler(sigrtmin(), count).unwrap();

    let (reader, mut writer) = std::io::pipe().unwrap();
    let (task_tx, task_rx) = mpsc::channel();
    let waiter = thread::spawn(move || {
        let task = std::fs::read_link("/proc/thread-self").unwrap();
        task_tx.send(Path::new("/proc").join(task)).unwrap();
        let file = File::from(OwnedFd::from(reader));
        let mut ring = IoUring::new(NUM_ENTRIES, vec![&file], vec![], None).unwrap();
        let buf = [0u8; 4];

        // The read stays in flight until the pipe has data.
        ring.push(Operation::read(0, buf.as_ptr() as usize, 4, 0, 1))
            .unwrap();
        assert_eq!(ring.submit_and_wait_all().unwrap(), 1);
        assert_eq!(ring.pop().unwrap().unwrap().result().unwrap(), 4);
        assert_eq!(ring.num_ops(), 0);
    });
    let task = task_rx.recv().unwrap();

    // First enter submits and waits: interrupted, submitted = 1, CQ still empty.
    // Second one only waits: interrupted with an empty CQ, fails with EINTR.
    for to_submit in [1, 0] {
        wait_in_enter(&task, to_submit);
        waiter.kill(sigrtmin()).unwrap();
    }
    // ensures both handlers have run, so retry already returned EINTR
    while SIGNALS.load(Ordering::Acquire) < 2 {
        thread::yield_now();
    }

    // finally writes into the pipe and read can be processed.
    writer.write_all(b"done").unwrap();
    waiter.join().unwrap();
}

#[test]
fn test_write() {
    // Test that writing the sorted values 1-100 into a file works correctly.

    const NUM_BYTES: usize = 100;
    // Setup.
    let file = TempFile::new().unwrap().into_file();
    let mut ring = IoUring::new(NUM_ENTRIES, vec![&file], vec![], None).unwrap();

    // Create & init a memory mapping for storing the write buffers.
    let mem_region: MmapRegion = MmapRegion::build(
        None,
        NUM_BYTES,
        libc::PROT_READ | libc::PROT_WRITE,
        libc::MAP_ANONYMOUS | libc::MAP_PRIVATE,
    )
    .unwrap();

    let expected_result: Vec<u8> = (0..(NUM_BYTES as u8)).collect();

    for i in 0..NUM_BYTES {
        mem_region
            .as_volatile_slice()
            .write_obj(i as u8, i)
            .unwrap();
    }

    // Init the file with all zeros.
    file.write_all_at(&[0; NUM_BYTES], 0).unwrap();

    // Perform the IO.
    drive_submission_and_completion(&mut ring, &mem_region, OpCode::Write, NUM_BYTES);

    // Verify the result.
    let mut buf = [0u8; NUM_BYTES];
    file.read_exact_at(&mut buf, 0).unwrap();
    assert_eq!(buf, &expected_result[..]);
}

#[test]
fn test_read() {
    // Test that reading the sorted values 1-100 from a file works correctly.

    const NUM_BYTES: usize = 100;
    // Setup.
    let file = TempFile::new().unwrap().into_file();
    let mut ring = IoUring::new(NUM_ENTRIES, vec![&file], vec![], None).unwrap();

    // Create & init a memory mapping for storing the read buffers.
    let mem_region: MmapRegion = MmapRegion::build(
        None,
        NUM_BYTES,
        libc::PROT_READ | libc::PROT_WRITE,
        libc::MAP_ANONYMOUS | libc::MAP_PRIVATE,
    )
    .unwrap();

    // Init the file with 1-100.
    let init_contents: Vec<u8> = (0..(NUM_BYTES as u8)).collect();
    file.write_all_at(&init_contents, 0).unwrap();

    // Perform the IO.
    drive_submission_and_completion(&mut ring, &mem_region, OpCode::Read, NUM_BYTES);

    let mut buf = [0; NUM_BYTES];
    mem_region
        .as_volatile_slice()
        .read_slice(&mut buf, 0)
        .unwrap();
    // Verify the result.
    assert_eq!(buf, &init_contents[..]);
}

/// The socket operations, on a ring made as the Nexus relay makes its own:
/// restricted to fixed files, with a table that starts empty and is filled
/// one slot at a time.
#[test]
fn test_sockets() {
    use std::net::{Ipv4Addr, TcpListener};
    use std::os::fd::{FromRawFd, OwnedFd};

    const LISTENER: u32 = 0;
    const CLIENT: u32 = 1;
    const SERVER: u32 = 2;

    let mut ring = IoUring::with_fixed_fds(
        NUM_ENTRIES,
        vec![-1; 3],
        vec![
            Restriction::RequireFixedFds,
            Restriction::AllowFilesUpdate,
            Restriction::AllowOpCode(OpCode::Connect),
            Restriction::AllowOpCode(OpCode::Accept),
            Restriction::AllowOpCode(OpCode::Send),
            Restriction::AllowOpCode(OpCode::Recv),
        ],
        None,
    )
    .unwrap();
    // Runs what was pushed and returns the results by user data.
    let run = |ring: &mut IoUring<usize>, results: &mut [Option<std::io::Result<u32>>]| {
        ring.submit_and_wait_all().unwrap();
        while let Some(cqe) = ring.pop().unwrap() {
            let result = cqe.result();
            results[cqe.user_data()] = Some(result);
        }
    };

    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
    let addr = libc::sockaddr_in {
        sin_family: libc::AF_INET as libc::sa_family_t,
        sin_port: listener.local_addr().unwrap().port().to_be(),
        sin_addr: libc::in_addr {
            s_addr: u32::from(Ipv4Addr::LOCALHOST).to_be(),
        },
        sin_zero: [0; 8],
    };
    // SAFETY: socket() takes no pointers, and returns a descriptor that
    // nothing else owns.
    let client = unsafe { OwnedFd::from_raw_fd(libc::socket(libc::AF_INET, libc::SOCK_STREAM, 0)) };
    ring.update_file(LISTENER, listener.as_raw_fd()).unwrap();
    ring.update_file(CLIENT, client.as_raw_fd()).unwrap();
    // A slot beyond the table is refused.
    ring.update_file(3, client.as_raw_fd()).unwrap_err();

    let mut results = [None, None];
    ring.push(Operation::accept(LISTENER, 0)).unwrap();
    ring.push(Operation::connect(
        CLIENT,
        std::ptr::from_ref(&addr) as usize,
        size_of::<libc::sockaddr_in>() as u32,
        1,
    ))
    .unwrap();
    run(&mut ring, &mut results);
    let [Some(Ok(accepted)), Some(Ok(0))] = results else {
        panic!("accept and connect ended with {results:?}");
    };
    // An accept returns a descriptor of the process, not a slot of the table.
    // SAFETY: the kernel returned it as new and open.
    let server = unsafe { OwnedFd::from_raw_fd(i32::try_from(accepted).unwrap()) };
    ring.update_file(SERVER, server.as_raw_fd()).unwrap();

    let sent = *b"through the relay";
    let mut received = [0u8; 17];
    let mut results = [None, None];
    ring.push(Operation::send(CLIENT, sent.as_ptr() as usize, 17, 0))
        .unwrap();
    ring.push(Operation::recv(
        SERVER,
        received.as_mut_ptr() as usize,
        17,
        1,
    ))
    .unwrap();
    run(&mut ring, &mut results);
    assert!(
        matches!(results, [Some(Ok(17)), Some(Ok(17))]),
        "{results:?}"
    );
    assert_eq!(received, sent);

    // An emptied slot no longer names the socket.
    ring.update_file(SERVER, -1).unwrap();
    let mut results = [None];
    ring.push(Operation::recv(
        SERVER,
        received.as_mut_ptr() as usize,
        17,
        0,
    ))
    .unwrap();
    run(&mut ring, &mut results);
    let [Some(Err(err))] = results else {
        panic!("a receive on an empty slot ended with {results:?}");
    };
    assert_eq!(err.raw_os_error(), Some(libc::EBADF));
}
