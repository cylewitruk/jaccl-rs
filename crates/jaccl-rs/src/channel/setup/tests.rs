//! Setup: the builder over any control stream, identities, the setup
//! header, cancellation, failures at every stage, and the coordinator
//! path's 0.2.0 wire format.

use std::io::{Read as _, Write as _};
use std::net::{TcpListener, TcpStream};
use std::os::unix::net::UnixStream;
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

use super::*;
use crate::cancel::CancelToken;
use crate::control::test_stream::{self, Behaviour};
use crate::control::{ControlStream, Ready, TcpAccept, TcpDial, spawn_faults};
use crate::fake::{Fabric, FakeLink, Stage};
use crate::side_channel::ABORT_HELLO;

type Built = Result<Channel<FakeLink>>;

#[allow(clippy::unnecessary_wraps, reason = "the deadline parameters' type")]
fn soon() -> Option<Instant> {
    Some(Instant::now() + Duration::from_secs(5))
}

fn cx() -> SetupContext {
    SetupContext::new(soon(), None)
}

/// Connects `builders` over `streams` on `fabric`, each end on its own
/// thread after `before` ran there.
fn build_on<S: ControlStream>(
    fabric: &Arc<Fabric>,
    streams: (S, S),
    builders: [ChannelBuilder; 2],
    before: [fn(); 2],
) -> (Built, Built) {
    let [a, b] = builders;
    let end = |builder: ChannelBuilder, stream: S, before: fn()| {
        let fabric = Arc::clone(fabric);
        thread::spawn(move || {
            before();
            builder.connect(&mut fabric.backend(), Ready(stream), &cx())
        })
    };
    let (a, b) = (end(a, streams.0, before[0]), end(b, streams.1, before[1]));
    (a.join().unwrap(), b.join().unwrap())
}

fn builder() -> ChannelBuilder {
    ChannelBuilder::new("rdma_en0", ChannelOptions::default())
}

/// Two named ends over the supplied control streams.
fn named<S: ControlStream>(fabric: &Arc<Fabric>, streams: (S, S)) -> (Built, Built) {
    build_on(
        fabric,
        streams,
        [
            builder().local_id(0).expect_peer(1),
            builder().local_id(1).expect_peer(0),
        ],
        [|| {}; 2],
    )
}

/// A request from `a`, answered by `b`.
fn round_trip(a: &Channel<FakeLink>, b: &Channel<FakeLink>) {
    let ticket = a.submit(1, b"ping", soon()).unwrap();
    let request = b.serve(&mut [0; 16], soon()).unwrap().request.unwrap();
    b.reply(request, 2, b"pong", soon()).unwrap();
    let mut reply = [0; 4];
    a.wait(ticket, &mut reply, soon()).unwrap();
    assert_eq!(&reply, b"pong");
}

/// A reported depth of 32 is distinct from the fallback in each direction.
#[test]
fn assumed_frame_limits_are_distinct_from_equal_grants() {
    let fabric = Arc::new(Fabric::default());
    let mut link = fabric.backend().open("test").unwrap();
    let options = ChannelOptions::default();
    let mut peer = hello_of::<FakeLink>(&options);
    for send in [false, true] {
        if send {
            fabric.grant_frames(32, 1023);
            peer.slot_bytes = 33 * FRAME_SIZE;
        } else {
            fabric.grant_frames(1023, 32);
        }
        for assumed in [true, false] {
            link.assumed_frame_limits = if send {
                (assumed, !assumed)
            } else {
                (!assumed, assumed)
            };
            let Err(Error::InvalidArgument(reason)) = agree(&link, (&options, None), &peer, "peer")
            else {
                panic!("expected a frame limit error");
            };
            assert_eq!(reason.contains("assuming 32 frames"), assumed, "{reason}");
            assert_eq!(reason.contains("granted 32 frames"), !assumed, "{reason}");
        }
    }
}

#[test]
fn a_built_pair_exchanges_over_a_unix_socket() {
    let fabric = Arc::new(Fabric::default());
    let (a, b) = named(&fabric, UnixStream::pair().unwrap());
    let (a, b) = (a.unwrap(), b.unwrap());
    assert_eq!((a.local_id(), a.peer_id()), (Some(0), Some(1)));
    assert_eq!((b.local_id(), b.peer_id()), (Some(1), Some(0)));
    #[allow(deprecated, reason = "the compatibility projection")]
    let ranks = (a.rank(), b.rank());
    assert_eq!(ranks, (0, 1));
    round_trip(&a, &b);
    round_trip(&b, &a);
}

#[test]
fn a_built_pair_connects_by_dialling_and_accepting() {
    let fabric = Arc::new(Fabric::default());
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let accepting = {
        let fabric = Arc::clone(&fabric);
        thread::spawn(move || builder().connect(&mut fabric.backend(), TcpAccept(listener), &cx()))
    };
    let a = builder()
        .connect(&mut fabric.backend(), TcpDial(addr), &cx())
        .unwrap();
    let b = accepting.join().unwrap().unwrap();
    assert_eq!((a.peer_id(), b.peer_id()), (None, None));
    round_trip(&a, &b);
}

#[test]
fn an_unexpected_identity_fails_both_ends() {
    let fabric = Arc::new(Fabric::default());
    for announced in [Some(3), None] {
        let other = announced.map_or_else(builder, |id| builder().local_id(id));
        let (a, b) = build_on(
            &fabric,
            UnixStream::pair().unwrap(),
            [builder().expect_peer(7), other],
            [|| {}; 2],
        );
        std::assert_matches!(a, Err(Error::Protocol(reason)) if reason.contains("expected peer 7"));
        std::assert_matches!(b, Err(Error::Aborted(_)));
    }
    assert_eq!(fabric.live_links(), 0);
}

#[test]
fn a_peer_failing_to_prepare_reports_why() {
    let fabric = Arc::new(Fabric::default());
    let invalid = ChannelOptions {
        recv_slots: 0,
        ..ChannelOptions::default()
    };
    let (a, b) = build_on(
        &fabric,
        UnixStream::pair().unwrap(),
        [builder(), ChannelBuilder::new("rdma_en0", invalid)],
        [|| {}; 2],
    );
    std::assert_matches!(a, Err(Error::Aborted(reason)) if reason.contains("recv_slots"));
    std::assert_matches!(b, Err(Error::InvalidArgument(_)));
    assert_eq!(fabric.live_links(), 0);
}

#[test]
fn an_incompatible_peer_is_rejected() {
    let fabric = Arc::new(Fabric::default());
    let (ours, mut theirs) = UnixStream::pair().unwrap();
    let peer = thread::spawn(move || {
        theirs.write_all(&[0xAB; 24]).unwrap();
        let mut header = [0; 24];
        theirs.read_exact(&mut header).unwrap();
        header
    });
    let result = builder().connect(&mut fabric.backend(), Ready(ours), &cx());
    std::assert_matches!(result, Err(Error::Protocol(reason)) if reason.contains("compatible"));
    assert_eq!(&peer.join().unwrap()[..4], b"JRCS");
}

#[test]
fn cancelling_wakes_a_handshake_without_a_deadline() {
    let fabric = Arc::new(Fabric::default());
    // The peer never answers.
    let (ours, _idle) = UnixStream::pair().unwrap();
    let token = CancelToken::new();
    let canceller = {
        let token = token.clone();
        thread::spawn(move || {
            thread::sleep(Duration::from_millis(50));
            token.cancel();
        })
    };
    let started = Instant::now();
    let cx = SetupContext::new(None, Some(token));
    let result = builder().connect(&mut fabric.backend(), Ready(ours), &cx);
    canceller.join().unwrap();
    std::assert_matches!(result, Err(Error::Cancelled));
    assert!(started.elapsed() < Duration::from_secs(2));
}

#[test]
fn cancelling_before_connecting_fails_at_once() {
    let fabric = Arc::new(Fabric::default());
    let (ours, _theirs) = UnixStream::pair().unwrap();
    let token = CancelToken::new();
    token.cancel();
    let cx = SetupContext::new(None, Some(token));
    std::assert_matches!(
        builder().connect(&mut fabric.backend(), Ready(ours), &cx),
        Err(Error::Cancelled)
    );
}

#[test]
fn cancelling_between_provider_calls_stops_setup() {
    // Each end on its own fabric, so this end's provider calls are counted
    // alone; setup ends before the links connect.
    let (ours_fabric, theirs_fabric) = (Arc::new(Fabric::default()), Arc::new(Fabric::default()));
    let token = CancelToken::new();
    {
        let token = token.clone();
        ours_fabric.call_next(Stage::Alloc, move || token.cancel());
    }
    let (ours, theirs) = UnixStream::pair().unwrap();
    let peer = thread::spawn(move || {
        builder().connect(&mut theirs_fabric.backend(), Ready(theirs), &cx())
    });
    let cx = SetupContext::new(soon(), Some(token));
    let ours = builder().connect(&mut ours_fabric.backend(), Ready(ours), &cx);
    std::assert_matches!(ours, Err(Error::Cancelled));
    std::assert_matches!(peer.join().unwrap(), Err(Error::Aborted(_)));
    // The allocation it was cancelled in, and nothing after.
    assert_eq!(ours_fabric.steps(Stage::Alloc), 1);
    assert_eq!(ours_fabric.steps(Stage::Init), 0);
    assert_eq!(ours_fabric.live_links(), 0);
}

#[test]
fn cancelling_after_setup_leaves_the_channel_alone() {
    let fabric = Arc::new(Fabric::default());
    let token = CancelToken::new();
    let (ours, theirs) = UnixStream::pair().unwrap();
    let peer = {
        let fabric = Arc::clone(&fabric);
        thread::spawn(move || builder().connect(&mut fabric.backend(), Ready(theirs), &cx()))
    };
    let cx = SetupContext::new(soon(), Some(token.clone()));
    let a = builder()
        .connect(&mut fabric.backend(), Ready(ours), &cx)
        .unwrap();
    let b = peer.join().unwrap().unwrap();
    token.cancel();
    round_trip(&a, &b);
    assert!(a.check().is_ok());
}

#[test]
fn a_failed_thread_spawn_before_the_barrier_fails_both_ends() {
    // Spawns on the setup thread: four handshake turns, then the watcher,
    // then the driver.
    for skip in [4, 5] {
        let fabric = Arc::new(Fabric::default());
        let fail: fn() = if skip == 4 {
            || spawn_faults::fail_after(4)
        } else {
            || spawn_faults::fail_after(5)
        };
        let (a, b) = build_on(
            &fabric,
            UnixStream::pair().unwrap(),
            [builder(), builder()],
            [fail, || {}],
        );
        std::assert_matches!(a, Err(Error::SideChannel(_)), "skip {skip}");
        std::assert_matches!(b, Err(Error::Aborted(_)), "skip {skip}");
        assert_eq!(fabric.live_links(), 0);
    }
}

#[test]
fn a_failure_after_the_barrier_faults_the_peer() {
    let fabric = Arc::new(Fabric::default());
    let streams = test_stream::pair_with(
        Behaviour {
            fail_runtime_timeouts: true,
            ..Behaviour::default()
        },
        Behaviour::default(),
    );
    let (a, b) = build_on(&fabric, streams, [builder(), builder()], [|| {}; 2]);
    std::assert_matches!(a, Err(Error::SideChannel(_)));
    // The peer returned its channel, which then lost its connection.
    let b = b.unwrap();
    let deadline = Instant::now() + Duration::from_secs(5);
    while b.check().is_ok() && Instant::now() < deadline {
        thread::sleep(Duration::from_millis(5));
    }
    std::assert_matches!(b.check(), Err(Error::Aborted(_)));
}

#[test]
fn a_failure_at_any_stage_fails_both_ends_and_frees_everything() {
    for stage in [
        Stage::Open,
        Stage::Alloc,
        Stage::Init,
        Stage::Connect,
        Stage::PostRecv,
    ] {
        let fabric = Arc::new(Fabric::default());
        fabric.fail_next(stage);
        let (a, b) = named(&fabric, UnixStream::pair().unwrap());
        assert!(a.is_err() && b.is_err(), "{stage:?}: {a:?} {b:?}");
        assert_eq!(fabric.live_links(), 0, "{stage:?}");
        // An immediate retry works.
        let (a, b) = named(&fabric, UnixStream::pair().unwrap());
        round_trip(&a.unwrap(), &b.unwrap());
    }
}

/// A credit write can detect peer loss before the watcher reads an abort.
#[test]
fn a_broken_credit_write_reports_the_lost_peer() {
    let streams = test_stream::pair(Behaviour::default());
    let disconnect = streams.0.disconnect_reader();
    let (a, b) = named(&Arc::new(Fabric::default()), streams);
    let (a, b) = (a.unwrap(), b.unwrap());

    // Receiving a one-way message returns credit over the control
    // stream. Only that direction is broken, so the watcher cannot win.
    disconnect();
    a.send(1, b"ping", soon()).unwrap();
    b.serve(&mut [0; 4], soon()).unwrap();

    let deadline = Instant::now() + Duration::from_secs(5);
    while b.check().is_ok() && Instant::now() < deadline {
        thread::yield_now();
    }
    std::assert_matches!(
        b.check(),
        Err(Error::Aborted(reason)) if reason.starts_with("lost the connection to peer 0: ")
    );
}

#[test]
fn a_triangle_of_channels_works_and_faults_stay_on_their_edge() {
    let fabric = Arc::new(Fabric::default());
    let edges = [(0, 1), (0, 2), (1, 2)];
    let connects: Vec<_> = edges
        .iter()
        .flat_map(|&(low, high)| {
            let (a, b) = UnixStream::pair().unwrap();
            [(low, high, a), (high, low, b)]
        })
        .map(|(me, peer, stream)| {
            let fabric = Arc::clone(&fabric);
            thread::spawn(move || {
                let channel = builder()
                    .local_id(me)
                    .expect_peer(peer)
                    .connect(&mut fabric.backend(), Ready(stream), &cx())
                    .unwrap();
                ((me, peer), channel)
            })
        })
        .collect();
    let mut channels: std::collections::HashMap<_, _> =
        connects.into_iter().map(|c| c.join().unwrap()).collect();
    let mut take = |me: u64, peer: u64| channels.remove(&(me, peer)).unwrap();
    let pairs: Vec<_> = edges
        .iter()
        .map(|&(low, high)| (take(low, high), take(high, low)))
        .collect();
    // Every edge at once.
    thread::scope(|scope| {
        for (a, b) in &pairs {
            scope.spawn(|| {
                for _ in 0..20 {
                    round_trip(a, b);
                    round_trip(b, a);
                }
            });
        }
    });
    // A fault on 0–1 leaves 0–2 and 1–2 working.
    pairs[0].0.abort_handle().abort("test");
    let deadline = Instant::now() + Duration::from_secs(5);
    while pairs[0].1.check().is_ok() && Instant::now() < deadline {
        thread::sleep(Duration::from_millis(5));
    }
    std::assert_matches!(pairs[0].1.check(), Err(Error::Aborted(reason)) if reason.contains("peer 0"));
    for (a, b) in &pairs[1..] {
        round_trip(a, b);
        assert!(a.check().is_ok() && b.check().is_ok());
    }
}

const DEVICES: &str = r#"[[null, "rdma_en0"], ["rdma_en0", null]]"#;

fn free_address() -> String {
    TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .to_string()
}

fn config(rank: usize, coordinator: &str) -> Config {
    Config::new(rank, Config::parse_devices(DEVICES).unwrap())
        .unwrap()
        .with_coordinator(coordinator)
        .with_setup_timeout(Some(Duration::from_secs(10)))
}

/// A 0.2.0 rank's hello for the default options, byte for byte: magic,
/// version 2, then slot bytes (69,632), receive slots (8), inbox (4) and
/// largest message (65,536), each a little-endian `u32`.
const V2_DEFAULT_HELLO: [u8; HELLO_BYTES] = [
    b'J', b'R', b'C', b'H', 2, 0, 0, 0, 0x00, 0x10, 0x01, 0x00, 8, 0, 0, 0, 4, 0, 0, 0, 0x00, 0x00,
    0x01, 0x00,
];

/// `hello` is a 0.2.0 hello but for the flags byte, which 0.2.0 ignores.
fn assert_v2_compatible(hello: &[u8]) {
    assert_eq!(hello[6], SHORT_SEGMENTS);
    let mut v2 = hello.to_vec();
    v2[6] = 0;
    assert_eq!(v2, V2_DEFAULT_HELLO);
}

fn read_n(stream: &mut TcpStream, n: usize) -> Vec<u8> {
    let mut buf = vec![0; n];
    stream.read_exact(&mut buf).unwrap();
    buf
}

/// A peer's half of the coordinator exchanges: a valid hello and a fake
/// queue pair's destination.
fn hand_played(fabric: &Arc<Fabric>) -> ([u8; HELLO_BYTES], [u8; Destination::SIZE], FakeLink) {
    let mut link = fabric.backend().open("rdma_en0").unwrap();
    link.init().unwrap();
    let hello = hello_of::<FakeLink>(&ChannelOptions::default()).encode();
    let destination = link.destination().unwrap().encode();
    (hello, destination, link)
}

#[test]
fn the_coordinator_path_keeps_the_v2_bytes_as_rank_0() {
    let fabric = Arc::new(Fabric::default());
    let addr = free_address();
    let ours = {
        let (fabric, addr) = (Arc::clone(&fabric), addr.clone());
        thread::spawn(move || {
            Channel::connect(
                &mut fabric.backend(),
                &config(0, &addr),
                &ChannelOptions::default(),
            )
        })
    };
    let mut stream = loop {
        if let Ok(stream) = TcpStream::connect(&addr) {
            break stream;
        }
        thread::sleep(Duration::from_millis(5));
    };
    let (hello, destination, _link) = hand_played(&fabric);
    stream.write_all(&1_i32.to_le_bytes()).unwrap();
    stream.write_all(&hello).unwrap();
    let hellos = read_n(&mut stream, 2 * HELLO_BYTES);
    assert_eq!(&hellos[HELLO_BYTES..], hello);
    assert_v2_compatible(&hellos[..HELLO_BYTES]);
    stream.write_all(&1_i32.to_le_bytes()).unwrap();
    assert_eq!(read_n(&mut stream, 8), [1, 0, 0, 0, 1, 0, 0, 0]);
    stream.write_all(&destination).unwrap();
    let destinations = read_n(&mut stream, 2 * Destination::SIZE);
    assert_eq!(&destinations[Destination::SIZE..], destination);
    stream.write_all(&ABORT_HELLO).unwrap();
    assert_eq!(read_n(&mut stream, 16), [ABORT_HELLO, ABORT_HELLO].concat());
    let channel = ours.join().unwrap().unwrap();
    assert_eq!((channel.local_id(), channel.peer_id()), (Some(0), Some(1)));
}

#[test]
fn the_coordinator_path_keeps_the_v2_bytes_as_rank_1() {
    let fabric = Arc::new(Fabric::default());
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let ours = {
        let fabric = Arc::clone(&fabric);
        thread::spawn(move || {
            Channel::connect(
                &mut fabric.backend(),
                &config(1, &addr),
                &ChannelOptions::default(),
            )
        })
    };
    let (mut stream, _) = listener.accept().unwrap();
    // A 0.2.0 peer: no flags.
    let (_, destination, _link) = hand_played(&fabric);
    let hello = V2_DEFAULT_HELLO;
    assert_eq!(read_n(&mut stream, 4), [1, 0, 0, 0]);
    let theirs = read_n(&mut stream, HELLO_BYTES);
    assert_v2_compatible(&theirs);
    stream.write_all(&hello).unwrap();
    stream.write_all(&theirs).unwrap();
    assert_eq!(read_n(&mut stream, 4), 1_i32.to_le_bytes());
    stream.write_all(&[1, 0, 0, 0, 1, 0, 0, 0]).unwrap();
    let theirs = read_n(&mut stream, Destination::SIZE);
    stream.write_all(&destination).unwrap();
    stream.write_all(&theirs).unwrap();
    assert_eq!(read_n(&mut stream, 8), *b"jrsabrt\x01");
    stream
        .write_all(&[ABORT_HELLO, ABORT_HELLO].concat())
        .unwrap();
    let channel = ours.join().unwrap().unwrap();
    assert_eq!((channel.local_id(), channel.peer_id()), (Some(1), Some(0)));
}

#[test]
fn zero_copy_mode_refuses_a_0_2_peer() {
    let fabric = Arc::new(Fabric::default());
    let addr = free_address();
    let ours = {
        let (fabric, addr) = (Arc::clone(&fabric), addr.clone());
        thread::spawn(move || {
            Channel::connect_zero_copy(
                &mut fabric.backend(),
                &config(0, &addr),
                &ChannelOptions::default(),
                &ZeroCopy::new(),
            )
        })
    };
    let mut stream = loop {
        if let Ok(stream) = TcpStream::connect(&addr) {
            break stream;
        }
        thread::sleep(Duration::from_millis(5));
    };
    stream.write_all(&1_i32.to_le_bytes()).unwrap();
    stream.write_all(&V2_DEFAULT_HELLO).unwrap();
    read_n(&mut stream, 2 * HELLO_BYTES);
    std::assert_matches!(
        ours.join().unwrap(),
        Err(Error::Protocol(reason)) if reason.contains("0.3")
    );
    assert_eq!(fabric.live_links(), 0);
}

#[test]
fn a_device_failure_after_the_coordinator_hello_fails_the_peer_promptly() {
    let fabric = Arc::new(Fabric::default());
    fabric.fail_next(Stage::Open);
    let addr = free_address();
    let started = Instant::now();
    let ranks: Vec<_> = (0..2)
        .map(|rank| {
            let (fabric, addr) = (Arc::clone(&fabric), addr.clone());
            thread::spawn(move || {
                Channel::connect(
                    &mut fabric.backend(),
                    &config(rank, &addr),
                    &ChannelOptions::default(),
                )
            })
        })
        .collect();
    for rank in ranks {
        assert!(rank.join().unwrap().is_err());
    }
    assert!(started.elapsed() < Duration::from_secs(5));
    assert_eq!(fabric.live_links(), 0);
}

#[test]
fn built_channels_in_one_domain_share_their_fate() {
    let fabric = Arc::new(Fabric::default());
    let domain = crate::domain::FailureDomain::new();
    let pair = |domain: &crate::domain::FailureDomain| {
        let (ours, theirs) = UnixStream::pair().unwrap();
        let peer = {
            let fabric = Arc::clone(&fabric);
            thread::spawn(move || builder().connect(&mut fabric.backend(), Ready(theirs), &cx()))
        };
        let ours = builder()
            .failure_domain(domain)
            .connect(&mut fabric.backend(), Ready(ours), &cx())
            .unwrap();
        (ours, peer.join().unwrap().unwrap())
    };
    let ((a, a_peer), (b, b_peer)) = (pair(&domain), pair(&domain));
    a.abort_handle().abort("test");
    let deadline = Instant::now() + Duration::from_secs(5);
    while (b.check().is_ok() || b_peer.check().is_ok() || a_peer.check().is_ok())
        && Instant::now() < deadline
    {
        thread::sleep(Duration::from_millis(2));
    }
    assert!(b.check().is_err() && b_peer.check().is_err() && a_peer.check().is_err());
}

/// A real Linux hello selects the padded short format even when the sender is fake.
#[cfg(target_os = "linux")]
#[test]
fn linux_hello_selects_padded_regions() {
    let fabric = Arc::new(Fabric::default());
    let link = fabric.backend().open("test").unwrap();
    let options = ChannelOptions {
        recv_slot_bytes: Some(2 * FRAME_SIZE),
        ..ChannelOptions::default()
    };
    let hello = hello_of::<RdmaLink>(&options);
    let peer = Hello::decode(&hello.encode()).unwrap();
    assert_eq!(peer.flags, PAD_FINAL_FRAME);
    let agreed = agree(&link, (&options, Some(&ZeroCopy::new())), &peer, "peer").unwrap();
    assert_eq!(
        protocol::in_place_len(1, peer.slot_bytes, agreed.peer_padding),
        Some(FRAME_SIZE + 13)
    );
}
