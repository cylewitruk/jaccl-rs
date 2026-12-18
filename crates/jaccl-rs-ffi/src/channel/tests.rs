//! The channel ABI's logic on fake channels, through the same generic
//! functions the exported ones call.

use std::net::TcpListener;
use std::sync::Arc;
use std::thread;
use std::time::Duration;

use jaccl_rs::fake::{Fabric, FakeLink};

use super::*;
use crate::tests::last_error;

const DEVICES: &str = r#"[[null, "rdma_en0"], ["rdma_en0", null]]"#;
const SECOND: i64 = 1_000_000_000;

/// A connected pair of fake channel handles, rank 0 first.
fn pair() -> (Arc<ChannelHandle<FakeLink>>, Arc<ChannelHandle<FakeLink>>) {
    pair_on(&Arc::new(Fabric::default()), ChannelOptions::default())
}

/// As [`pair`], on `fabric`, both ranks sized by `options`.
fn pair_on(
    fabric: &Arc<Fabric>,
    options: ChannelOptions,
) -> (Arc<ChannelHandle<FakeLink>>, Arc<ChannelHandle<FakeLink>>) {
    let addr = TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .to_string();
    let ranks: Vec<_> = (0..2)
        .map(|rank| {
            let (fabric, addr) = (Arc::clone(fabric), addr.clone());
            thread::spawn(move || {
                let config = Config::new(rank, Config::parse_devices(DEVICES).unwrap())
                    .unwrap()
                    .with_coordinator(addr)
                    .with_setup_timeout(Some(Duration::from_secs(10)));
                let channel = Channel::connect(&mut fabric.backend(), &config, &options).unwrap();
                Arc::new(ChannelHandle::new(channel))
            })
        })
        .collect();
    let mut ranks = ranks.into_iter().map(|rank| rank.join().unwrap());
    (ranks.next().unwrap(), ranks.next().unwrap())
}

#[test]
fn a_request_and_its_reply_through_the_abi() {
    let (max, pro) = pair();
    let (max, pro) = (Arc::as_ptr(&max), Arc::as_ptr(&pro));
    let mut buf = [0_u8; 64];
    let (mut len, mut tag, mut request_id) = (0, 0, 0);
    // SAFETY: live handles and writable output buffers for each call.
    let mut serve_request = |timeout| unsafe {
        serve(
            pro,
            buf.as_mut_ptr().cast(),
            buf.len(),
            timeout,
            &raw mut len,
            &raw mut tag,
            &raw mut request_id,
        )
    };
    assert_eq!(serve_request(0), status::WOULD_BLOCK);

    let request = b"request";
    let mut ticket = 0;
    // SAFETY: (here and below) live handles, and buffers and out-pointers
    // valid for the lengths given.
    let status = unsafe { submit(max, 7, request.as_ptr().cast(), 7, 0, &raw mut ticket) };
    assert_eq!(status, status::OK);

    let served = serve_request(SECOND);
    assert_eq!(
        (served, len, tag, &buf[..len]),
        (status::OK, 7, 7, &request[..])
    );

    let mut reply = [0_u8; 4];
    // SAFETY: as above.
    let early = unsafe {
        recv(
            max,
            ticket,
            reply.as_mut_ptr().cast(),
            4,
            0,
            &raw mut len,
            &raw mut tag,
        )
    };
    assert_eq!(early, status::WOULD_BLOCK);

    let answer = b"the reply";
    // SAFETY: as above.
    let replied = unsafe { send(pro, request_id, 8, answer.as_ptr().cast(), 9, SECOND) };
    assert_eq!(replied, status::OK);
    // SAFETY: as above.
    let short = unsafe {
        recv(
            max,
            ticket,
            reply.as_mut_ptr().cast(),
            4,
            SECOND,
            &raw mut len,
            &raw mut tag,
        )
    };
    assert_eq!((short, len), (status::TRUNCATED, 9), "{}", last_error());
    // SAFETY: as above.
    let claimed = unsafe {
        recv(
            max,
            ticket,
            buf.as_mut_ptr().cast(),
            64,
            SECOND,
            &raw mut len,
            &raw mut tag,
        )
    };
    assert_eq!(
        (claimed, len, tag, &buf[..len]),
        (status::OK, 9, 8, &answer[..])
    );
    // SAFETY: a live handle.
    assert_eq!(unsafe { check(max) }, status::OK);
}

#[test]
fn exchange_and_poll_through_the_abi() {
    let (max, pro) = pair();
    let raw_pro = Arc::as_ptr(&pro) as usize;
    let server = thread::spawn(move || {
        let pro = raw_pro as *const ChannelHandle<FakeLink>;
        let mut buf = [0_u8; 16];
        let (mut len, mut tag, mut request_id) = (0, 0, 0);
        // SAFETY: the handle outlives the thread (joined below).
        let served = unsafe {
            serve(
                pro,
                buf.as_mut_ptr().cast(),
                16,
                5 * SECOND,
                &raw mut len,
                &raw mut tag,
                &raw mut request_id,
            )
        };
        assert_eq!(served, status::OK);
        // SAFETY: as above.
        unsafe { send(pro, request_id, 2, b"pong".as_ptr().cast(), 4, 5 * SECOND) }
    });
    let max = Arc::as_ptr(&max);
    let mut out = [0_u8; 16];
    let (mut ticket, mut len, mut tag) = (0, 0, 0);
    // SAFETY: a live handle and buffers of the lengths given.
    let exchanged = unsafe {
        exchange(
            max,
            1,
            b"ping".as_ptr().cast(),
            4,
            out.as_mut_ptr().cast(),
            16,
            5 * SECOND,
            &raw mut ticket,
            &raw mut len,
            &raw mut tag,
        )
    };
    assert_eq!((exchanged, &out[..len], tag), (status::OK, &b"pong"[..], 2));
    assert_ne!(ticket, 0);
    assert_eq!(server.join().unwrap(), status::OK);

    // Three one-way messages, polled one event at a time.
    let pro = Arc::as_ptr(&pro);
    for tag in 1..=3 {
        // SAFETY: as above.
        let sent = unsafe { send(max, 0, tag, b"x".as_ptr().cast(), 1, SECOND) };
        assert_eq!(sent, status::OK);
    }
    let mut seen = Vec::new();
    while seen.len() < 3 {
        let mut event = jaccl_rs_channel_event::default();
        let mut count = 0;
        // SAFETY: a live handle and room for one event.
        let polled = unsafe { poll(pro, &raw mut event, 1, &raw mut count) };
        assert_eq!(polled, status::OK);
        if count == 1 {
            assert_eq!((event.kind, event.len), (EVENT_INCOMING, 1));
            seen.push(event.tag);
        }
    }
    assert_eq!(seen, [1, 2, 3]);
}

#[test]
fn rejects_invalid_arguments() {
    let (max, _pro) = pair();
    let max = Arc::as_ptr(&max);
    let mut ticket = 0;
    // SAFETY: NULL channels and bad arguments are rejected before use.
    let null = unsafe { submit::<FakeLink>(ptr::null(), 0, ptr::null(), 0, 0, &raw mut ticket) };
    assert_eq!(null, status::INVALID);
    assert!(last_error().contains("channel is NULL"), "{}", last_error());
    // SAFETY: as above.
    let no_ticket = unsafe { submit(max, 0, ptr::null(), 0, 0, ptr::null_mut()) };
    assert_eq!(no_ticket, status::INVALID);
    let big = vec![0_u8; 1 << 17];
    // SAFETY: as above.
    let oversized = unsafe { send(max, 0, 0, big.as_ptr().cast(), big.len(), 0) };
    assert_eq!(oversized, status::INVALID);
    // SAFETY: as above.
    let no_request = unsafe { jaccl_rs_channel_reply(ptr::null_mut(), 0, 0, ptr::null(), 0, 0) };
    assert_eq!(no_request, status::INVALID);
    // SAFETY: a live handle.
    assert_eq!(unsafe { check(max) }, status::OK);

    let bad_size = jaccl_rs_channel_options {
        size: 4,
        ..jaccl_rs_channel_options::default()
    };
    let mut out = ptr::dangling_mut();
    // SAFETY: valid strings and options, and a writable `out`.
    let opened = unsafe {
        jaccl_rs_channel_open(
            0,
            c"[[null]]".as_ptr(),
            c"127.0.0.1:1".as_ptr(),
            &raw const bad_size,
            0,
            &raw mut out,
        )
    };
    assert_eq!(opened, status::INVALID);
    assert!(out.is_null());
    assert!(last_error().contains("options size"), "{}", last_error());
}

/// Invalid region queries clear a writable result and reject a missing output.
#[test]
fn region_data_validates_and_clears_the_output() {
    // SAFETY: both missing arguments are accepted for validation.
    let missing = unsafe { region::jaccl_rs_region_data(None, ptr::null_mut()) };
    assert_eq!(missing, status::INVALID);
    assert!(last_error().contains("out is NULL"));

    let mut out = ptr::dangling_mut();
    // SAFETY: the missing region is rejected and out is writable.
    let invalid = unsafe { region::jaccl_rs_region_data(None, &raw mut out) };
    assert_eq!(invalid, status::INVALID);
    assert!(out.is_null());
}

#[test]
fn options_read_only_their_size_until_it_matches() {
    /// Just the leading size field, aligned like the struct, as an older,
    /// shorter struct would start.
    #[repr(C, align(8))]
    struct Short(u32);
    let short = Short(4);
    let options = (&raw const short).cast::<jaccl_rs_channel_options>();
    // SAFETY: only the `size` field is read before it is rejected.
    let read = unsafe { super::options(options) };
    std::assert_matches!(
        read,
        Err(Fail {
            status: status::INVALID,
            ..
        })
    );
}

#[test]
fn exchange_posts_nothing_unless_it_can_finish() {
    let (max, pro) = pair();
    let (max, pro) = (Arc::as_ptr(&max), Arc::as_ptr(&pro));
    let mut out = [0_u8; 8];
    let (mut ticket, mut len, mut tag) = (7, 0, 0);
    // SAFETY: a live handle; the missing `len` is rejected before posting,
    // and the stale ticket cleared.
    let no_len = unsafe {
        exchange(
            max,
            0,
            b"x".as_ptr().cast(),
            1,
            out.as_mut_ptr().cast(),
            8,
            SECOND,
            &raw mut ticket,
            ptr::null_mut(),
            &raw mut tag,
        )
    };
    assert_eq!((no_len, ticket), (status::INVALID, 0));
    // SAFETY: as above.
    let no_wait = unsafe {
        exchange(
            max,
            0,
            b"x".as_ptr().cast(),
            1,
            out.as_mut_ptr().cast(),
            8,
            0,
            &raw mut ticket,
            &raw mut len,
            &raw mut tag,
        )
    };
    assert_eq!((no_wait, ticket), (status::INVALID, 0));
    // Nothing reached the peer.
    let (mut request_id, mut served_len, mut served_tag) = (0, 0, 0);
    // SAFETY: a live handle and an 8-byte buffer.
    let served = unsafe {
        serve(
            pro,
            out.as_mut_ptr().cast(),
            8,
            50_000_000,
            &raw mut served_len,
            &raw mut served_tag,
            &raw mut request_id,
        )
    };
    assert_eq!(served, status::TIMEOUT);
}

#[test]
fn options_of_either_version_are_read() {
    let given = jaccl_rs_channel_options {
        size: u32::try_from(OPTIONS_V1_SIZE).unwrap(),
        recv_slots: 16,
        recv_slot_bytes: 3,
        ..jaccl_rs_channel_options::default()
    };
    // SAFETY: a whole struct, of which the version 1 prefix is read.
    let (v1, _) = unsafe { super::options(&raw const given) }.unwrap();
    assert_eq!((v1.recv_slots, v1.recv_slot_bytes), (16, None));
    let given = jaccl_rs_channel_options {
        size: u32::try_from(mem::size_of::<jaccl_rs_channel_options>()).unwrap(),
        recv_slot_bytes: 8192,
        ..given
    };
    // SAFETY: a whole struct.
    let (v2, _) = unsafe { super::options(&raw const given) }.unwrap();
    assert_eq!(v2.recv_slot_bytes, Some(8192));
}

#[test]
fn exchange_reports_its_ticket_once_anything_was_sent() {
    let fabric = Arc::new(Fabric::default());
    let options = ChannelOptions {
        max_recv_payload: 1 << 20,
        recv_slot_bytes: Some(4096),
        recv_slots: 4,
        send_slots: 32,
        ..ChannelOptions::default()
    };
    let (max, _pro) = pair_on(&fabric, options);
    let max = Arc::as_ptr(&max);
    // The peer can't re-post: the request stops after four segments, and
    // the deadline passes mid-stream.
    fabric.hold_completions(true);
    let request = vec![1_u8; 10 * 4096];
    let mut out = [0_u8; 8];
    let (mut ticket, mut len, mut tag) = (0, 0, 0);
    // SAFETY: a live handle, and buffers and out-pointers valid for the
    // lengths given.
    let status = unsafe {
        exchange(
            max,
            0,
            request.as_ptr().cast(),
            request.len(),
            out.as_mut_ptr().cast(),
            8,
            50_000_000,
            &raw mut ticket,
            &raw mut len,
            &raw mut tag,
        )
    };
    assert_eq!(status, status::TIMEOUT);
    assert_ne!(ticket, 0, "part of the request was sent");
    fabric.hold_completions(false);
}

#[test]
fn a_reply_into_a_destination_is_claimed_with_null() {
    let (max, pro) = pair();
    let (max, pro) = (Arc::as_ptr(&max), Arc::as_ptr(&pro));
    for reply in [&b"into the destination"[..], &[][..]] {
        let mut dest = [0_u8; 32];
        let mut ticket = 0;
        // SAFETY: live handles; `dest` stays untouched until the claim.
        let status = unsafe {
            submit_into(
                max,
                0,
                b"q".as_ptr().cast(),
                1,
                dest.as_mut_ptr().cast(),
                32,
                SECOND,
                &raw mut ticket,
            )
        };
        assert_eq!(status, status::OK);
        let mut buf = [0_u8; 8];
        let (mut len, mut tag, mut request) = (0, 0, 0);
        // SAFETY: as above.
        let served = unsafe {
            serve(
                pro,
                buf.as_mut_ptr().cast(),
                8,
                SECOND,
                &raw mut len,
                &raw mut tag,
                &raw mut request,
            )
        };
        assert_eq!(served, status::OK);
        // SAFETY: as above.
        let replied =
            unsafe { super::send(pro, request, 9, reply.as_ptr().cast(), reply.len(), SECOND) };
        assert_eq!(replied, status::OK);
        // SAFETY: a NULL, 0 claim of a direct reply.
        let claimed = unsafe {
            recv(
                max,
                ticket,
                ptr::null_mut(),
                0,
                SECOND,
                &raw mut len,
                &raw mut tag,
            )
        };
        assert_eq!((claimed, len, tag), (status::OK, reply.len(), 9));
        assert_eq!(&dest[..len], reply);
    }
}

#[test]
fn detach_through_the_abi() {
    let (max, _pro) = pair();
    let max = Arc::as_ptr(&max);
    let mut dest = [0_u8; 8];
    let mut ticket = 0;
    // SAFETY: a live handle; `dest` is released by the detach.
    let status = unsafe {
        submit_into(
            max,
            0,
            b"q".as_ptr().cast(),
            1,
            dest.as_mut_ptr().cast(),
            8,
            SECOND,
            &raw mut ticket,
        )
    };
    assert_eq!(status, status::OK);
    // SAFETY: a live handle.
    assert_eq!(unsafe { detach(max, ticket) }, status::OK);
    // SAFETY: as above.
    assert_eq!(unsafe { detach(max, ticket + 100) }, status::INVALID);
}

mod connect_fd {
    use std::ffi::CString;
    use std::io::Read as _;
    use std::net::TcpListener;
    use std::os::fd::IntoRawFd as _;
    use std::os::unix::net::{UnixDatagram, UnixStream};
    use std::{fs, ptr};

    use super::*;

    /// Connects over `fd` on `fabric`, as `local_id` expecting `peer`.
    fn connect(
        fabric: &Arc<Fabric>,
        fd: i32,
        ids: (u64, u64),
    ) -> (i32, *mut ChannelHandle<FakeLink>) {
        let device = CString::new("rdma_en0").unwrap();
        // Anything but NULL: the call must clear it.
        let mut out = ptr::dangling_mut();
        let fabric = Arc::clone(fabric);
        // SAFETY: `fd` is handed over; the string and out-pointer are valid.
        let status = unsafe {
            super::connect_fd(
                |_| Ok(fabric.backend()),
                fd,
                device.as_ptr(),
                ptr::null(),
                ids,
                5 * SECOND,
                &raw mut out,
            )
        };
        (status, out)
    }

    fn free(handle: *mut ChannelHandle<FakeLink>) {
        // SAFETY: made by `Box::into_raw` in `connect_fd`, freed once.
        drop(unsafe { Box::from_raw(handle) });
    }

    #[test]
    fn connects_over_a_socket_pair() {
        let fabric = Arc::new(Fabric::default());
        let (a, b) = UnixStream::pair().unwrap();
        let (a, b) = (a.into_raw_fd(), b.into_raw_fd());
        let peer = {
            let fabric = Arc::clone(&fabric);
            thread::spawn(move || {
                let (status, out) = connect(&fabric, b, (1, 0));
                (status, out as usize)
            })
        };
        let (status, out) = connect(&fabric, a, (0, 1));
        let (peer_status, peer_out) = peer.join().unwrap();
        assert_eq!(
            (status, peer_status),
            (status::OK, status::OK),
            "{}",
            last_error()
        );
        // SAFETY: live handles.
        let ids = unsafe {
            (
                (*out).channel.peer_id(),
                (*(peer_out as *mut ChannelHandle<FakeLink>))
                    .channel
                    .peer_id(),
            )
        };
        assert_eq!(ids, (Some(1), Some(0)));
        free(out);
        free(peer_out as *mut _);
    }

    #[test]
    fn a_negative_fd_is_rejected_and_clears_out() {
        let fabric = Arc::new(Fabric::default());
        let (status, out) = connect(&fabric, -1, (NO_ID, NO_ID));
        assert_eq!(status, status::INVALID);
        assert!(out.is_null());
        let (status, out) = connect(&fabric, 1 << 20, (NO_ID, NO_ID));
        assert_eq!(status, status::INVALID, "a closed descriptor");
        assert!(out.is_null());
    }

    #[test]
    fn anything_but_a_connected_stream_socket_is_rejected_and_closed() {
        let fabric = Arc::new(Fabric::default());
        // A pipe: its read end sees EOF once the write end is closed.
        let mut fds = [0; 2];
        // SAFETY: `fds` holds two descriptors.
        assert_eq!(unsafe { libc::pipe(fds.as_mut_ptr()) }, 0);
        let (status, out) = connect(&fabric, fds[1], (NO_ID, NO_ID));
        assert_eq!(status, status::INVALID);
        assert!(out.is_null());
        // SAFETY: the read end is ours.
        let mut read_end = unsafe { fs::File::from_raw_fd(fds[0]) };
        let mut rest = Vec::new();
        assert_eq!(read_end.read_to_end(&mut rest).unwrap(), 0);

        let (datagram, _) = UnixDatagram::pair().unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        // SAFETY: a fresh socket, never connected.
        let unconnected = unsafe { libc::socket(libc::AF_INET, libc::SOCK_STREAM, 0) };
        let file = fs::File::open("/dev/null").unwrap();
        for fd in [
            datagram.into_raw_fd(),
            listener.into_raw_fd(),
            unconnected,
            file.into_raw_fd(),
        ] {
            let (status, out) = connect(&fabric, fd, (NO_ID, NO_ID));
            assert_eq!(status, status::INVALID, "fd {fd}: {}", last_error());
            assert!(out.is_null());
        }
    }

    #[test]
    fn a_null_out_still_consumes_the_fd() {
        let fabric = Arc::new(Fabric::default());
        let (a, mut b) = UnixStream::pair().unwrap();
        let device = CString::new("rdma_en0").unwrap();
        // SAFETY: `a` is handed over; the string is valid; out is NULL.
        let status = unsafe {
            super::connect_fd(
                |_| Ok(fabric.backend()),
                a.into_raw_fd(),
                device.as_ptr(),
                ptr::null(),
                (NO_ID, NO_ID),
                SECOND,
                ptr::null_mut(),
            )
        };
        assert_eq!(status, status::INVALID);
        let mut rest = Vec::new();
        assert_eq!(b.read_to_end(&mut rest).unwrap(), 0);
    }
}

mod set_open {
    use std::ffi::CString;
    use std::ptr;

    use super::*;

    const TRIANGLE: &str = r#"[[null, "rdma_en0", "rdma_en1"], ["rdma_en0", null, "rdma_en2"], ["rdma_en1", "rdma_en2", null]]"#;

    const TIMEOUT: i64 = 10 * SECOND;
    /// For sets that fail: a rank that starts after rank 0 gave up retries
    /// its join this long.
    const FAILING_TIMEOUT: i64 = 3 * SECOND;

    /// Runs `set_open` for every rank of `TRIANGLE` on `fabric`, rank `r`
    /// asking for `peers[r]`; returns each rank's status and outputs.
    fn open_all(
        peers: [Vec<i32>; 3],
        bad_options_on: Option<usize>,
        flags: u32,
        timeout_ns: i64,
    ) -> Vec<(i32, Vec<usize>)> {
        let fabric = Arc::new(Fabric::default());
        let addr = TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap()
            .to_string();
        let handles: Vec<_> = peers
            .into_iter()
            .enumerate()
            .map(|(rank, peers)| {
                let (fabric, addr) = (Arc::clone(&fabric), addr.clone());
                thread::spawn(move || {
                    let devices = CString::new(TRIANGLE).unwrap();
                    let coordinator = CString::new(addr).unwrap();
                    let bad = jaccl_rs_channel_options {
                        size: 3,
                        ..jaccl_rs_channel_options::default()
                    };
                    let options: Vec<*const jaccl_rs_channel_options> = peers
                        .iter()
                        .enumerate()
                        .map(|(i, _)| {
                            if bad_options_on == Some(rank) && i + 1 == peers.len() {
                                &raw const bad
                            } else {
                                ptr::null()
                            }
                        })
                        .collect();
                    // Anything but NULL: the call must clear them.
                    let mut out: Vec<*mut ChannelHandle<FakeLink>> =
                        vec![ptr::dangling_mut(); peers.len()];
                    let peers_ptr = if peers.is_empty() {
                        ptr::null()
                    } else {
                        peers.as_ptr()
                    };
                    let out_ptr = if peers.is_empty() {
                        ptr::null_mut()
                    } else {
                        out.as_mut_ptr()
                    };
                    let options_ptr = if peers.is_empty() {
                        ptr::null()
                    } else {
                        options.as_ptr()
                    };
                    // SAFETY: strings, arrays and outputs are valid for the
                    // lengths given.
                    let status = unsafe {
                        super::set_open(
                            || Ok(fabric.backend()),
                            (
                                i32::try_from(rank).unwrap(),
                                devices.as_ptr(),
                                coordinator.as_ptr(),
                                1,
                            ),
                            (u32::try_from(peers.len()).unwrap(), peers_ptr, options_ptr),
                            ptr::null(),
                            flags,
                            timeout_ns,
                            out_ptr,
                        )
                    };
                    let out = out.into_iter().map(|handle| handle as usize).collect();
                    (status, out)
                })
            })
            .collect();
        handles
            .into_iter()
            .map(|handle| handle.join().unwrap())
            .collect()
    }

    fn free(handles: &[usize]) {
        for &handle in handles {
            // SAFETY: made by `Box::into_raw` in `set_open`, freed once.
            drop(unsafe { Box::from_raw(handle as *mut ChannelHandle<FakeLink>) });
        }
    }

    /// Rank 0 aborts, every rank fails and every output is cleared. The
    /// other ranks' statuses vary: rank 0 doesn't wait for ranks that
    /// haven't joined, so a late one finds its store closing or gone.
    fn assert_all_failed(results: &[(i32, Vec<usize>)]) {
        assert_eq!(results[0].0, status::ABORTED);
        for (status, out) in results {
            assert_ne!(*status, status::OK);
            assert_ne!(*status, status::INTERNAL);
            assert!(out.iter().all(|&handle| handle == 0));
        }
    }

    #[test]
    fn a_triangle_opens_through_the_abi() {
        let results = open_all([vec![1, 2], vec![0, 2], vec![0, 1]], None, 0, TIMEOUT);
        for (status, out) in &results {
            assert_eq!(*status, status::OK, "{}", last_error());
            assert!(out.iter().all(|&handle| handle != 0));
            free(out);
        }
    }

    #[test]
    fn ranks_without_peers_pass_null_arrays() {
        let results = open_all([vec![1], vec![0], vec![]], None, 0, TIMEOUT);
        assert!(results.iter().all(|(status, _)| *status == status::OK));
        for (_, out) in &results {
            free(out);
        }
    }

    #[test]
    fn a_bad_later_options_element_fails_every_rank_and_clears_outputs() {
        let results = open_all(
            [vec![1, 2], vec![0, 2], vec![0, 1]],
            Some(1),
            0,
            FAILING_TIMEOUT,
        );
        assert_all_failed(&results);
        // Rank 0 hosts until the bad rank reported.
        assert_eq!(results[1].0, status::ABORTED);
    }

    #[test]
    fn a_shared_failure_set_opens() {
        let results = open_all(
            [vec![1, 2], vec![0, 2], vec![0, 1]],
            None,
            crate::CHANNEL_SET_SHARED_FAILURE,
            TIMEOUT,
        );
        for (status, out) in &results {
            assert_eq!(*status, status::OK, "{}", last_error());
            free(out);
        }
    }

    #[test]
    fn a_shared_failure_set_aborts_this_rank_s_other_channels() {
        let results = open_all(
            [vec![1, 2], vec![0, 2], vec![0, 1]],
            None,
            crate::CHANNEL_SET_SHARED_FAILURE,
            TIMEOUT,
        );
        let out = &results[0].1;
        // SAFETY: rank 0's two live handles.
        let (first, second) = unsafe {
            (
                &*(out[0] as *const ChannelHandle<FakeLink>),
                &*(out[1] as *const ChannelHandle<FakeLink>),
            )
        };
        first.channel.abort_handle().abort("test");
        assert!(second.channel.check().is_err());
        for (_, out) in &results {
            free(out);
        }
    }

    #[test]
    fn unknown_flags_fail_every_rank() {
        let results = open_all([vec![1], vec![0], vec![]], None, 1 << 7, FAILING_TIMEOUT);
        assert_all_failed(&results);
    }
}
