//! Zero-copy channels between two in-process ranks on fake links.

use std::net::TcpListener;
use std::os::unix::net::UnixStream;
use std::panic::{self, AssertUnwindSafe};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::thread;
use std::time::Duration;

use proptest::prelude::*;

use super::*;
use crate::Config;
use crate::cancel::{CancelToken, SetupContext};
use crate::channel::ChannelBuilder;
use crate::control::{Ready, test_stream};
use crate::fake::{Fabric, FakeBuf, FakeLink, Stage, TestMemory};
use crate::wire::{FRAME_SIZE, MAX_POSTED_FRAMES};

const DEVICES: &str = r#"[[null, "rdma_en0"], ["rdma_en0", null]]"#;
/// Slots of one frame: 4,032 payload bytes each.
const SLOT: usize = FRAME_SIZE;
const SEGMENT: usize = SLOT - HEADER_BYTES;

fn options() -> ChannelOptions {
    ChannelOptions {
        max_recv_payload: 64 << 10,
        recv_slot_bytes: Some(SLOT),
        recv_slots: 4,
        inbox: 4,
        send_slots: 4,
        max_outstanding: 4,
    }
}

fn config(rank: usize, coordinator: &str) -> Config {
    Config::new(rank, Config::parse_devices(DEVICES).unwrap())
        .unwrap()
        .with_coordinator(coordinator)
        .with_setup_timeout(Some(Duration::from_secs(10)))
}

/// Connects both ranks on `fabric`, each in zero-copy mode if given one;
/// returns each rank's result.
fn connect_on(
    fabric: &Arc<Fabric>,
    modes: [Option<ZeroCopy>; 2],
) -> [Result<Channel<FakeLink>>; 2] {
    let addr = TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .to_string();
    let ranks = modes.map(|mode| (mode, Arc::clone(fabric), addr.clone()));
    let mut rank = 0;
    let handles = ranks.map(|(mode, fabric, addr)| {
        let config = config(rank, &addr);
        rank += 1;
        thread::spawn(move || {
            let backend = &mut fabric.backend();
            match mode {
                Some(mode) => Channel::connect_zero_copy(backend, &config, &options(), &mode),
                None => Channel::connect(backend, &config, &options()),
            }
        })
    });
    handles.map(|handle| handle.join().unwrap())
}

/// Keep both control and data in memory so Miri can exercise the lease lifecycle.
fn pair_with([a, b]: [ZeroCopy; 2]) -> (Channel<FakeLink>, Channel<FakeLink>) {
    let fabric = Arc::new(Fabric::default());
    let (left, right) = test_stream::pair(test_stream::Behaviour::default());
    thread::scope(|scope| {
        let connect = |mode, stream| {
            ChannelBuilder::new("rdma_en0", options())
                .zero_copy(mode)
                .connect(
                    &mut fabric.backend(),
                    Ready(stream),
                    &SetupContext::new(soon(), None),
                )
                .unwrap()
        };
        let peer = scope.spawn(move || connect(b, right));
        (connect(a, left), peer.join().unwrap())
    })
}

fn pair() -> (Channel<FakeLink>, Channel<FakeLink>) {
    pair_with([ZeroCopy::new(), ZeroCopy::new()])
}

#[allow(clippy::unnecessary_wraps, reason = "the deadline parameters' type")]
fn soon() -> Option<Instant> {
    // Interpreting a multi-slot transfer can exceed the native test deadline.
    Some(Instant::now() + Duration::from_secs(if cfg!(miri) { 60 } else { 5 }))
}

fn bytes(seed: usize, len: usize) -> Vec<u8> {
    (0..len)
        .map(|i| u8::try_from((i * 31 + seed * 7) % 251).unwrap())
        .collect()
}

/// `len` bytes registered with `channel`.
fn region(channel: &Channel<FakeLink>, len: usize) -> FakeBuf {
    let memory = TestMemory::new(len, &Arc::default());
    // SAFETY: the memory lives until its owner is dropped, and is only
    // reached through the buffer.
    unsafe { Channel::register(&[channel], memory.base(), len, memory) }.unwrap()
}

/// A buffer for a `len`-byte message to `channel`'s peer, filled with
/// `payload`.
fn filled(channel: &Channel<FakeLink>, payload: &[u8]) -> FakeBuf {
    let len = channel
        .region_bytes(payload.len())
        .unwrap_or(HEADER_BYTES + payload.len());
    let mut buf = region(channel, len);
    buf[HEADER_BYTES..][..payload.len()].copy_from_slice(payload);
    buf
}

#[test]
fn a_one_segment_message_is_leased_in_its_slot() {
    let (a, b) = pair();
    assert!(a.is_zero_copy() && b.is_zero_copy());
    let payload = bytes(1, 100);
    let sent = a
        .send_region(5, filled(&a, &payload), payload.len(), soon())
        .unwrap();
    let lease = b.serve_lease(soon()).unwrap();
    assert!(lease.in_slot());
    assert_eq!(
        (lease.tag(), lease.request(), &*lease),
        (5, None, &payload[..])
    );
    // Sent short: the header and payload only, in one frame.
    let buf = a.reclaim(sent, soon()).unwrap();
    assert_eq!(buf.len(), HEADER_BYTES + payload.len());
}

#[test]
fn requests_and_replies_round_trip_from_regions_many_times() {
    let (a, b) = pair();
    let (mut request, mut reply) = (region(&a, SLOT), region(&b, SLOT));
    // More rounds than slots: every slot is posted again on release, and
    // every buffer reclaimed and reused.
    for round in 0..20 {
        let (len, reply_len) = (round * 100, SEGMENT - round);
        request[HEADER_BYTES..][..len].copy_from_slice(&bytes(round, len));
        let (ticket, sent) = a.submit_region(1, request, len, soon()).unwrap();
        let incoming = b.serve_lease(soon()).unwrap();
        assert_eq!(&*incoming, &bytes(round, len)[..]);
        let id = incoming.request().unwrap();
        drop(incoming);
        reply[HEADER_BYTES..][..reply_len].copy_from_slice(&bytes(round + 1, reply_len));
        let replied = b.reply_region(id, 2, reply, reply_len, soon()).unwrap();
        let lease = a.wait_lease(ticket, soon()).unwrap();
        assert!(lease.in_slot());
        assert_eq!(
            (lease.tag(), &*lease),
            (2, &bytes(round + 1, reply_len)[..])
        );
        request = a.reclaim(sent, soon()).unwrap();
        reply = b.reclaim(replied, soon()).unwrap();
        assert_eq!((request.len(), reply.len()), (SLOT, SLOT));
    }
}

#[test]
fn slots_released_out_of_order_are_posted_again_and_order_holds() {
    let (a, b) = pair();
    for round in 0..3 {
        // `max_held` (3 of 4 slots) leases, released last first.
        let leases: Vec<_> = (0..3)
            .map(|i| {
                let payload = bytes(round * 10 + i, 10 + i);
                a.send_region(0, filled(&a, &payload), payload.len(), soon())
                    .unwrap();
                let lease = b.serve_lease(soon()).unwrap();
                assert!(lease.in_slot());
                assert_eq!(&*lease, &payload[..]);
                lease
            })
            .collect();
        for lease in leases.into_iter().rev() {
            drop(lease);
        }
    }
}

#[test]
fn arrivals_beyond_max_held_are_copied_so_the_peer_keeps_going() {
    let (a, b) = pair_with([ZeroCopy::new(), ZeroCopy::new().max_held(2)]);
    for i in 0..4 {
        let payload = bytes(i, 50);
        a.send_region(0, filled(&a, &payload), payload.len(), soon())
            .unwrap();
    }
    let leases: Vec<_> = (0..4).map(|_| b.serve_lease(soon()).unwrap()).collect();
    let in_slot: Vec<_> = leases.iter().map(Lease::in_slot).collect();
    assert_eq!(in_slot, [true, true, false, false]);
    for (i, lease) in leases.iter().enumerate() {
        assert_eq!(&**lease, &bytes(i, 50)[..]);
    }
}

#[test]
fn messages_larger_than_a_slot_or_the_ring_are_staged() {
    let (a, b) = pair();
    // Twice the four slots' payload: posted as credit allows.
    let payload = bytes(3, 8 * SEGMENT + 17);
    let buf = filled(&a, &payload);
    assert_eq!(a.region_bytes(payload.len()), None);
    let sender = thread::spawn(move || {
        let sent = a.send_region(9, buf, payload.len(), soon()).unwrap();
        // Copied out: the buffer comes back at once.
        let buf = sent.try_reclaim().unwrap();
        (a, buf)
    });
    let lease = b.serve_lease(soon()).unwrap();
    let (_a, buf) = sender.join().unwrap();
    assert!(!lease.in_slot());
    assert_eq!(&*lease, &buf[HEADER_BYTES..][..lease.len()]);
}

#[test]
fn copying_claims_work_in_zero_copy_mode() {
    let (a, b) = pair();
    for i in 0..12 {
        let ticket = a.submit(0, &bytes(i, 300), soon()).unwrap();
        let mut request = [0; 300];
        let incoming = b.serve(&mut request, soon()).unwrap();
        assert_eq!(request[..], bytes(i, 300));
        b.reply(incoming.request.unwrap(), 1, &bytes(i + 1, 200), soon())
            .unwrap();
        let mut reply = [0; 200];
        a.wait(ticket, &mut reply, soon()).unwrap();
        assert_eq!(reply[..], bytes(i + 1, 200));
    }
}

/// Supply caller memory and retain its address for slot identity checks.
fn receive_arena(drops: &Arc<AtomicUsize>) -> (ZeroCopy, usize) {
    let memory = TestMemory::new(4 * SLOT, drops);
    let base = memory.base().as_ptr().addr();
    // SAFETY: the memory lives until its owner is dropped, and is the
    // channel's alone.
    let arena = unsafe { ZeroCopy::new().recv_arena(memory.base(), 4 * SLOT, memory) };
    (arena, base)
}

/// A normal reply can land in the requester's original slot up to its payload limit.
#[test]
fn ordinary_reply_uses_the_registered_arena_until_it_spans_slots() {
    let (arena, base) = receive_arena(&Arc::default());
    let (a, b) = pair_with([arena, ZeroCopy::new()]);
    for len in [SEGMENT, SEGMENT + 1] {
        let (ticket, sent) = a.submit_region(0, filled(&a, b"q"), 1, soon()).unwrap();
        let request = b.serve_lease(soon()).unwrap();
        assert!(request.in_slot());
        assert_eq!(&*request, b"q");
        let payload = bytes(4, len);
        b.reply(request.request().unwrap(), 0, &payload, soon())
            .unwrap();
        let reply = a.wait_lease(ticket, soon()).unwrap();
        let offset = reply.as_ptr().addr().wrapping_sub(base);
        assert_eq!(offset < 4 * SLOT, len == SEGMENT);
        assert_eq!(reply.in_slot(), len == SEGMENT);
        if reply.in_slot() {
            assert_eq!(offset % SLOT, HEADER_BYTES);
        }
        assert_eq!(&*reply, &payload[..]);
        a.reclaim(sent, soon()).unwrap();
    }
}

#[test]
fn a_receive_arena_holds_the_slots_until_everything_is_gone() {
    let drops = Arc::new(AtomicUsize::new(0));
    let (arena, base) = receive_arena(&drops);
    let (a, b) = pair_with([ZeroCopy::new(), arena]);
    let payload = bytes(4, 40);
    a.send_region(0, filled(&a, &payload), payload.len(), soon())
        .unwrap();
    let lease = b.serve_lease(soon()).unwrap();
    let at = lease.as_ptr() as usize - base;
    assert!(at < 4 * SLOT && (at - HEADER_BYTES).is_multiple_of(SLOT));
    drop((a, b));
    assert_eq!(
        drops.load(Ordering::Acquire),
        0,
        "a lease still holds a slot"
    );
    assert_eq!(&*lease, &payload[..]);
    drop(lease);
    assert_eq!(drops.load(Ordering::Acquire), 1);
}

#[test]
fn invalid_zero_copy_settings_are_refused_before_connecting() {
    let drops = Arc::new(AtomicUsize::new(0));
    let memory = TestMemory::new(SLOT, &drops);
    // SAFETY: as above.
    let short = unsafe { ZeroCopy::new().recv_arena(memory.base(), SLOT, memory) };
    std::assert_matches!(validate(&short, &options()), Err(Error::InvalidArgument(_)));
    std::assert_matches!(
        validate(&ZeroCopy::new().max_held(4), &options()),
        Err(Error::InvalidArgument(_))
    );
    drop(short);
    assert_eq!(drops.load(Ordering::Acquire), 1);
}

#[test]
fn an_arena_serves_one_channel_only() {
    let memory = TestMemory::new(4 * SLOT, &Arc::default());
    // SAFETY: as above.
    let arena = unsafe { ZeroCopy::new().recv_arena(memory.base(), 4 * SLOT, memory) };
    let (_a, _b) = pair_with([ZeroCopy::new(), arena.clone()]);
    let [_, again] = connect_on(
        &Arc::new(Fabric::default()),
        [Some(ZeroCopy::new()), Some(arena)],
    );
    std::assert_matches!(again, Err(Error::InvalidArgument(_)));
}

#[test]
fn cancelled_setup_drops_the_arena_s_owner() {
    let drops = Arc::new(AtomicUsize::new(0));
    let memory = TestMemory::new(4 * SLOT, &drops);
    // SAFETY: as above.
    let arena = unsafe { ZeroCopy::new().recv_arena(memory.base(), 4 * SLOT, memory) };
    let (ours_fabric, theirs_fabric) = (Arc::new(Fabric::default()), Arc::new(Fabric::default()));
    let token = CancelToken::new();
    {
        let token = token.clone();
        ours_fabric.call_next(Stage::Register, move || token.cancel());
    }
    let (ours, theirs) = UnixStream::pair().unwrap();
    let peer = thread::spawn(move || {
        ChannelBuilder::new("x", options()).connect(
            &mut theirs_fabric.backend(),
            Ready(theirs),
            &SetupContext::new(soon(), None),
        )
    });
    let ours = ChannelBuilder::new("x", options())
        .zero_copy(arena)
        .connect(
            &mut ours_fabric.backend(),
            Ready(ours),
            &SetupContext::new(soon(), Some(token)),
        );
    std::assert_matches!(ours, Err(Error::Cancelled));
    assert!(peer.join().unwrap().is_err());
    assert_eq!(drops.load(Ordering::Acquire), 1);
}

#[test]
fn a_region_send_needs_room_for_its_header_and_keeps_the_buffer() {
    let (a, _b) = pair();
    let error = a
        .send_region(0, region(&a, HEADER_BYTES - 1), 0, soon())
        .unwrap_err();
    std::assert_matches!(error.error, Error::InvalidArgument(_));
    assert_eq!(error.sent.try_reclaim().unwrap().len(), HEADER_BYTES - 1);
    assert!(a.check().is_ok());
}

#[test]
fn padding_spans_the_peer_s_slot_frames_and_is_zeroed() {
    let wide = ChannelOptions {
        recv_slot_bytes: Some(3 * FRAME_SIZE),
        ..options()
    };
    let fabric = Arc::new(Fabric::default());
    let addr = TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .to_string();
    let (a, b) = {
        let one = {
            let (fabric, addr) = (Arc::clone(&fabric), addr.clone());
            thread::spawn(move || {
                Channel::connect_zero_copy(
                    &mut fabric.backend(),
                    &config(1, &addr),
                    &wide,
                    &ZeroCopy::new(),
                )
            })
        };
        let zero = Channel::connect_zero_copy(
            &mut fabric.backend(),
            &config(0, &addr),
            &options(),
            &ZeroCopy::new(),
        );
        (zero.unwrap(), one.join().unwrap().unwrap())
    };
    let bytes_needed = a.region_bytes(10).unwrap();
    assert_eq!(bytes_needed, 2 * FRAME_SIZE + 1);
    // Without room for the padding, nothing is sent.
    let error = a
        .send_region(0, region(&a, bytes_needed - 1), 10, soon())
        .unwrap_err();
    std::assert_matches!(error.error, Error::InvalidArgument(_));
    let mut buf = region(&a, bytes_needed);
    // Stale bytes past the payload never leave.
    buf.fill(0xEE);
    buf[HEADER_BYTES..][..10].copy_from_slice(&bytes(5, 10));
    let sent = a.send_region(0, buf, 10, soon()).unwrap();
    let lease = b.serve_lease(soon()).unwrap();
    assert_eq!(&*lease, &bytes(5, 10)[..]);
    let buf = a.reclaim(sent, soon()).unwrap();
    assert!(buf[HEADER_BYTES + 10..].iter().all(|&byte| byte == 0));
}

#[test]
fn an_unregistered_buffer_is_refused_and_returned() {
    // Two pairs on one fabric: registered with one link, not the other.
    let fabric = Arc::new(Fabric::default());
    let [a, _b] = connect_on(&fabric, [Some(ZeroCopy::new()), Some(ZeroCopy::new())]);
    let [c, _d] = connect_on(&fabric, [Some(ZeroCopy::new()), Some(ZeroCopy::new())]);
    let (a, c) = (a.unwrap(), c.unwrap());
    let error = a.send_region(0, filled(&c, b"x"), 1, soon()).unwrap_err();
    std::assert_matches!(error.error, Error::InvalidArgument(_));
    assert!(error.sent.try_reclaim().is_ok());
}

#[test]
fn one_registration_serves_several_channels() {
    let fabric = Arc::new(Fabric::default());
    let [a, b] = connect_on(&fabric, [Some(ZeroCopy::new()), Some(ZeroCopy::new())]);
    let [c, d] = connect_on(&fabric, [Some(ZeroCopy::new()), Some(ZeroCopy::new())]);
    let (a, b, c, d) = (a.unwrap(), b.unwrap(), c.unwrap(), d.unwrap());
    let memory = TestMemory::new(SLOT, &Arc::default());
    // Listed twice, in any order: registered once per link.
    // SAFETY: as above.
    let mut buf = unsafe { Channel::register(&[&c, &a, &c], memory.base(), SLOT, memory) }.unwrap();
    buf[HEADER_BYTES..][..3].copy_from_slice(b"one");
    let buf = a
        .reclaim(a.send_region(0, buf, 3, soon()).unwrap(), soon())
        .unwrap();
    assert_eq!(&*b.serve_lease(soon()).unwrap(), b"one");
    c.send_region(0, buf, 3, soon()).unwrap();
    assert_eq!(&*d.serve_lease(soon()).unwrap(), b"one");
}

#[test]
fn a_region_send_without_credit_times_out_without_poisoning() {
    let (a, b) = pair();
    // The peer's inbox (4 entries) is full until it claims: the fifth
    // send waits.
    for _ in 0..4 {
        a.send_region(0, filled(&a, b"x"), 1, soon()).unwrap();
    }
    let error = a
        .send_region(
            0,
            filled(&a, b"y"),
            1,
            Some(Instant::now() + Duration::from_millis(50)),
        )
        .unwrap_err();
    std::assert_matches!(error.error, Error::TimedOut(_));
    assert!(error.sent.try_reclaim().is_ok());
    assert!(a.check().is_ok());
    // Claiming frees the peer's slots again.
    for _ in 0..4 {
        drop(b.serve_lease(soon()).unwrap());
    }
    a.send_region(0, filled(&a, b"z"), 1, soon()).unwrap();
    assert_eq!(&*b.serve_lease(soon()).unwrap(), b"z");
}

#[test]
fn leases_outlive_a_faulted_or_dropped_channel() {
    let (a, b) = pair();
    for i in 0..2 {
        let payload = bytes(i, 20);
        a.send_region(0, filled(&a, &payload), payload.len(), soon())
            .unwrap();
    }
    let first = b.serve_lease(soon()).unwrap();
    let second = b.serve_lease(soon()).unwrap();
    b.abort_handle().abort("test");
    assert!(b.check().is_err());
    assert_eq!(&*first, &bytes(0, 20)[..]);
    drop(first);
    drop(b);
    assert_eq!(&*second, &bytes(1, 20)[..]);
    drop(second);
    // The peer hears of the abort.
    let deadline = Instant::now() + Duration::from_secs(5);
    while a.check().is_ok() && Instant::now() < deadline {
        thread::sleep(Duration::from_millis(5));
    }
    assert!(a.check().is_err());
}

#[test]
fn a_lost_peer_faults_and_sent_buffers_come_back() {
    let (a, b) = pair();
    let (ticket, sent) = a.submit_region(0, filled(&a, b"ping"), 4, soon()).unwrap();
    b.abort_handle().abort("gone");
    drop(b);
    std::assert_matches!(a.wait_lease(ticket, soon()), Err(_));
    assert!(a.check().is_err());
    // The send completed, or the channel's drop releases it.
    let sent = match a.reclaim(sent, soon()) {
        Ok(_) => return,
        Err(error) => error.sent,
    };
    drop(a);
    assert!(sent.try_reclaim().is_ok());
}

#[test]
fn a_lease_dropped_while_unwinding_posts_its_slot_again() {
    let (a, b) = pair();
    for round in 0..8 {
        let payload = bytes(round, 30);
        a.send_region(0, filled(&a, &payload), payload.len(), soon())
            .unwrap();
        let unwound = panic::catch_unwind(AssertUnwindSafe(|| {
            let lease = b.serve_lease(soon()).unwrap();
            assert_eq!(&*lease, &payload[..]);
            panic!("while holding the lease");
        }));
        assert!(unwound.is_err());
    }
    assert!(a.check().is_ok() && b.check().is_ok());
}

#[test]
fn a_lease_of_a_reply_in_its_destination_copies_it_and_releases_the_destination() {
    let (a, b) = pair();
    let mut out = [0_u8; 64];
    // SAFETY: `out` is released by the lease claim below.
    let ticket = unsafe { a.submit_into(0, b"q", out.as_mut_ptr(), out.len(), soon()) }.unwrap();
    let request = b.serve_lease(soon()).unwrap().request().unwrap();
    b.reply(request, 0, b"answer", soon()).unwrap();
    let lease = a.wait_lease(ticket, soon()).unwrap();
    assert_eq!(&out[..6], b"answer");
    // The destination is the caller's again: reusing it changes nothing.
    out.fill(0);
    assert!(!lease.in_slot());
    assert_eq!(&*lease, b"answer");
    std::assert_matches!(a.try_recv(ticket, &mut out), Err(Error::InvalidArgument(_)));
}

#[test]
fn a_failed_region_post_hands_the_buffer_back_at_once() {
    let fabric = Arc::new(Fabric::default());
    let [a, _b] = connect_on(&fabric, [Some(ZeroCopy::new()), Some(ZeroCopy::new())]);
    let a = a.unwrap();
    let buf = region(&a, SLOT);
    fabric.fail_next(Stage::PostSend);
    let error = a.send_region(0, buf, 10, soon()).unwrap_err();
    std::assert_matches!(error.error, Error::Transfer(_));
    // Whole, though only the header and payload were to be sent.
    assert_eq!(error.sent.try_reclaim().unwrap().len(), SLOT);
    assert!(a.check().is_err());
}

#[test]
fn a_slot_that_fails_to_be_posted_again_faults_the_channel() {
    let fabric = Arc::new(Fabric::default());
    let [a, b] = connect_on(&fabric, [Some(ZeroCopy::new()), Some(ZeroCopy::new())]);
    let (a, b) = (a.unwrap(), b.unwrap());
    a.send_region(0, filled(&a, b"x"), 1, soon()).unwrap();
    let lease = b.serve_lease(soon()).unwrap();
    fabric.fail_next(Stage::PostRecv);
    drop(lease);
    assert!(b.check().is_err());
}

#[test]
fn an_abort_ends_a_region_send_waiting_for_credit() {
    let (a, _b) = pair();
    // The peer's inbox (4 entries) is full: the fifth send waits.
    for _ in 0..4 {
        a.send_region(0, filled(&a, b"x"), 1, soon()).unwrap();
    }
    let abort = a.abort_handle();
    let aborter = thread::spawn(move || {
        thread::sleep(Duration::from_millis(50));
        abort.abort("test");
    });
    let error = a.send_region(0, filled(&a, b"y"), 1, soon()).unwrap_err();
    aborter.join().unwrap();
    std::assert_matches!(error.error, Error::Aborted(_));
    assert!(error.sent.try_reclaim().is_ok());
}

#[test]
fn a_send_grant_below_one_peer_slot_is_refused_at_setup() {
    let fabric = Arc::new(Fabric::default());
    // Each peer slot spans one frame; none fit a grant of none.
    fabric.grant_frames(0, MAX_POSTED_FRAMES);
    let [a, b] = connect_on(&fabric, [Some(ZeroCopy::new()), Some(ZeroCopy::new())]);
    std::assert_matches!(a, Err(Error::InvalidArgument(_)));
    assert!(b.is_err());
}

#[test]
fn a_peer_short_of_slots_held_here_waits_without_spinning_and_a_release_serves_it() {
    let (a, b) = pair();
    // `max_held` (3 of 4) slots held: one credit left for a.
    let mut held: Vec<_> = (0..3)
        .map(|i| {
            a.send_region(0, filled(&a, &bytes(i, 9)), 9, soon())
                .unwrap();
            b.serve_lease(soon()).unwrap()
        })
        .collect();
    // Two segments at once: short of credit, so a NUDGEs b, whose driver
    // can only wait for a release.
    let payload = bytes(9, 2 * SEGMENT);
    std::assert_matches!(a.try_send(1, &payload), Err(Error::WouldBlock));
    let driver = &b.shared.driver;
    let deadline = Instant::now() + Duration::from_secs(5);
    while driver.pauses.load(Ordering::Relaxed) == 0 {
        assert!(Instant::now() < deadline, "b's driver never paused");
        thread::yield_now();
    }
    let before = driver.steps.load(Ordering::Relaxed);
    thread::sleep(Duration::from_millis(100));
    // About one step per 100 µs pause, not a spin (over 100,000).
    let steps = driver.steps.load(Ordering::Relaxed) - before;
    assert!(steps < 3000, "{steps} driver steps");
    // One release serves it: the same all-or-nothing send now fits.
    drop(held.pop());
    loop {
        match a.try_send(1, &payload) {
            Ok(()) => break,
            Err(Error::WouldBlock) if Instant::now() < deadline => thread::yield_now(),
            other => panic!("{other:?}"),
        }
    }
    let lease = b.try_serve_lease();
    let lease = lease.or_else(|_| b.serve_lease(soon())).unwrap();
    assert_eq!(&*lease, &payload[..]);
}

#[test]
fn leases_claimed_without_waiting_are_writable() {
    let (a, b) = pair();
    std::assert_matches!(b.try_serve_lease(), Err(Error::WouldBlock));
    let (ticket, _) = a.submit_region(0, filled(&a, b"ask"), 3, soon()).unwrap();
    let mut request = b.serve_lease(soon()).unwrap();
    // A lease is the caller's own: reply from the bytes it received.
    request.copy_from_slice(b"ack");
    b.reply(request.request().unwrap(), 0, &request, soon())
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(5);
    let reply = loop {
        match a.try_recv_lease(ticket) {
            Err(Error::WouldBlock) if Instant::now() < deadline => thread::yield_now(),
            other => break other.unwrap(),
        }
    };
    assert!(reply.in_slot());
    assert_eq!(&*reply, b"ack");
}

#[test]
fn a_receive_ring_beyond_the_granted_frames_is_refused_and_fewer_send_frames_still_work() {
    let fabric = Arc::new(Fabric::default());
    // Four one-frame slots need four frames of receives.
    fabric.grant_frames(MAX_POSTED_FRAMES, 3);
    let [a, b] = connect_on(&fabric, [Some(ZeroCopy::new()), Some(ZeroCopy::new())]);
    std::assert_matches!(a, Err(Error::InvalidArgument(_)));
    assert!(b.is_err());
    // Two frames of sends: two in flight at most, but every message lands.
    let fabric = Arc::new(Fabric::default());
    fabric.grant_frames(2, MAX_POSTED_FRAMES);
    let [a, b] = connect_on(&fabric, [Some(ZeroCopy::new()), Some(ZeroCopy::new())]);
    let (a, b) = (a.unwrap(), b.unwrap());
    // Two send slots, so three segments can't be posted at once.
    std::assert_matches!(
        a.try_send(0, &bytes(4, 3 * SEGMENT)),
        Err(Error::InvalidArgument(_))
    );
    let payload = bytes(5, 6 * SEGMENT);
    let sender = thread::spawn(move || {
        a.send(0, &payload, soon()).unwrap();
        (a, payload)
    });
    let lease = b.serve_lease(soon()).unwrap();
    let (_a, payload) = sender.join().unwrap();
    assert_eq!(&*lease, &payload[..]);
}

#[test]
fn registering_with_no_channel_fails() {
    let memory = TestMemory::new(SLOT, &Arc::default());
    // SAFETY: as above.
    let registered = unsafe { Channel::<FakeLink>::register(&[], memory.base(), SLOT, memory) };
    std::assert_matches!(registered, Err(Error::InvalidArgument(_)));
}

#[test]
fn a_message_larger_than_the_ring_arrives_while_leases_are_held() {
    let (a, b) = pair();
    // `max_held` (3 of 4) slots held: one keeps cycling.
    let held: Vec<_> = (0..3)
        .map(|i| {
            a.send_region(0, filled(&a, &bytes(i, 9)), 9, soon())
                .unwrap();
            b.serve_lease(soon()).unwrap()
        })
        .collect();
    let payload = bytes(7, 10 * SEGMENT);
    let sender = thread::spawn(move || {
        a.send(1, &payload, soon()).unwrap();
        (a, payload)
    });
    let lease = b.serve_lease(soon()).unwrap();
    let (_a, payload) = sender.join().unwrap();
    assert_eq!(&*lease, &payload[..]);
    for (i, lease) in held.iter().enumerate() {
        assert_eq!(&**lease, &bytes(i, 9)[..]);
    }
}

#[test]
fn reclaiming_on_another_channel_is_refused() {
    let fabric = Arc::new(Fabric::default());
    let [a, _b] = connect_on(&fabric, [Some(ZeroCopy::new()), Some(ZeroCopy::new())]);
    let [c, _d] = connect_on(&fabric, [Some(ZeroCopy::new()), Some(ZeroCopy::new())]);
    let (a, c) = (a.unwrap(), c.unwrap());
    fabric.hold_completions(true);
    let sent = a.send_region(0, filled(&a, b"x"), 1, soon()).unwrap();
    let error = c.reclaim(sent, soon()).unwrap_err();
    std::assert_matches!(error.error, Error::InvalidArgument(_));
    fabric.hold_completions(false);
    assert!(a.reclaim(error.sent, soon()).is_ok());
}

#[test]
fn a_zero_copy_rank_and_a_plain_one_interoperate() {
    let fabric = Arc::new(Fabric::default());
    let [a, b] = connect_on(&fabric, [Some(ZeroCopy::new()), None]);
    let (a, b) = (a.unwrap(), b.unwrap());
    assert!(a.is_zero_copy() && !b.is_zero_copy());
    // From a region to a plain rank, short; and staged back.
    a.send_region(0, filled(&a, b"to plain"), 8, soon())
        .unwrap();
    let lease = b.serve_lease(soon()).unwrap();
    assert!(!lease.in_slot());
    assert_eq!(&*lease, b"to plain");
    b.send(0, b"to zero-copy", soon()).unwrap();
    let lease = a.serve_lease(soon()).unwrap();
    assert!(lease.in_slot());
    assert_eq!(&*lease, b"to zero-copy");
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(12))]

    /// Any mix of region and staged sends, with leases held and released
    /// in any order, delivers every message intact and in order.
    #[test]
    fn any_mix_of_sends_and_lease_orders_delivers_in_order(
        steps in prop::collection::vec((0_usize..3 * SEGMENT, any::<bool>(), 0_usize..3), 1..24)
    ) {
        let (a, b) = pair();
        let mut held = Vec::new();
        for (i, &(len, from_region, release)) in steps.iter().enumerate() {
            let payload = bytes(i, len);
            let sender = thread::scope(|scope| {
                let send = scope.spawn(|| {
                    if from_region {
                        let sent = a.send_region(0, filled(&a, &payload), len, soon())?;
                        drop(sent);
                        Ok(())
                    } else {
                        a.send(0, &payload, soon())
                    }
                });
                let lease = b.serve_lease(soon()).unwrap();
                prop_assert_eq!(&*lease, &payload[..]);
                held.push(lease);
                // Keep at most two leases, releasing by `release`.
                while held.len() > 2 {
                    let at = release.min(held.len() - 1);
                    held.remove(at);
                }
                Ok(send.join().unwrap())
            })?;
            prop_assert!(sender.is_ok());
        }
    }
}
