//! End-to-end tests with real control sockets and simulated queue pairs.
use std::net::TcpListener;
use std::sync::{Arc, OnceLock};
use std::thread;
use std::time::{Duration, Instant};

use super::*;
#[cfg(target_os = "linux")]
use crate::affinity;
use crate::channel::set::tests::cx;
use crate::fake::{Fabric, FakeLink, Stage, TestMemory};
use crate::{ChannelSet, Config};

/// Start all ranks on a line, optionally adding a shortcut or branch.
fn connect(
    fabric: &Arc<Fabric>,
    n: usize,
    edges: &[(usize, usize)],
    choose: impl Fn(usize, usize) -> Option<ChannelOptions> + Sync,
) -> Vec<Result<RoutedChannels<FakeLink>>> {
    connect_using(n, edges, choose, |_, builder| {
        builder.connect_routed(&mut fabric.backend(), &cx())
    })
}

/// Run one setup policy per rank over the same test fabric.
fn connect_using(
    n: usize,
    edges: &[(usize, usize)],
    choose: impl Fn(usize, usize) -> Option<ChannelOptions> + Sync,
    start: impl Fn(usize, ConfigSetBuilder) -> Result<RoutedChannels<FakeLink>> + Sync,
) -> Vec<Result<RoutedChannels<FakeLink>>> {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let mut listener = Some(listener);
    let mut devices = vec![vec![Vec::new(); n]; n];
    for &(a, b) in edges {
        devices[a][b].push(format!("{a}/{b}"));
        devices[b][a].push(format!("{b}/{a}"));
    }

    thread::scope(|scope| {
        let jobs: Vec<_> = (0..n)
            .map(|rank| {
                let config = Config::new(rank, devices.clone())
                    .unwrap()
                    .with_coordinator(addr.to_string());
                let mut builder = ChannelSet::from_config(&config, 9).with_leases(true);
                // Rank 0 comes first.
                if let Some(listener) = listener.take() {
                    builder = builder.listener(listener);
                }
                for peer in 0..n {
                    if let Some(options) = choose(rank, peer) {
                        builder = builder.peer(peer as u64, options);
                    }
                }
                let start = &start;
                scope.spawn(move || start(rank, builder))
            })
            .collect();
        jobs.into_iter().map(|job| job.join().unwrap()).collect()
    })
}

/// Traffic from every source can use the same tags and ticket numbers.
/// The diamond exercises deterministic equal-cost routing.
#[test]
fn simultaneous_pairs_and_reversed_replies() {
    let fabric = Arc::new(Fabric::default());
    let edges = [(0, 1), (0, 2), (1, 3), (2, 3), (3, 4)];
    let sets = connect(&fabric, 5, &edges, |rank, peer| {
        (rank != peer).then_some(ChannelOptions {
            recv_slot_bytes: Some(if rank == 0 { 8192 } else { 4096 }),
            ..ChannelOptions::default()
        })
    });
    assert_eq!(fabric.live_links(), 2 * edges.len());

    thread::scope(|scope| {
        for (rank, set) in sets.into_iter().enumerate() {
            let set = set.unwrap();
            scope.spawn(move || {
                let deadline = cx().deadline();
                let mut pending = Vec::new();
                for peer in set.peers() {
                    let channel = set.channel(peer).unwrap();
                    let a = channel
                        .try_submit(u64::MAX, &[u8::try_from(rank).unwrap(); 6700])
                        .unwrap();
                    let b = channel.try_submit(0, &[]).unwrap();
                    pending.push((channel, peer, a, b));
                }
                for &(channel, peer, _, _) in &pending {
                    let a = channel.serve_lease(deadline).unwrap();
                    let b = channel.serve_lease(deadline).unwrap();
                    assert_eq!((a.tag(), b.tag(), b.len()), (u64::MAX, 0, 0));
                    assert_eq!(&*a, &[u8::try_from(peer).unwrap(); 6700]);
                    channel
                        .reply(b.request().unwrap(), 1, b"second", deadline)
                        .unwrap();
                    channel
                        .reply(a.request().unwrap(), 2, b"first", deadline)
                        .unwrap();
                }
                for (channel, _, a, b) in pending {
                    let first = channel.wait_lease(a, deadline).unwrap();
                    assert_eq!(&*first, b"first");
                    assert_eq!(&*channel.wait_lease(b, deadline).unwrap(), b"second");
                }
                set.close(deadline).unwrap();
            });
        }
    });
    assert_eq!(fabric.live_links(), 0);
}

/// A listener that rank 0 is given stays bound until the set has closed.
#[test]
fn a_set_keeps_the_listener_that_it_is_given() {
    let fabric = Arc::new(Fabric::default());
    let choose = |rank: usize, peer| (rank != peer).then(ChannelOptions::default);
    let addr = OnceLock::new();
    let sets = connect_using(2, &[(0, 1)], choose, |_, builder| {
        addr.get_or_init(|| builder.config.coordinator().unwrap().to_owned());
        builder.connect_routed(&mut fabric.backend(), &cx())
    });
    let addr = addr.get().unwrap();
    assert!(TcpListener::bind(addr).is_err());

    thread::scope(|scope| {
        for set in sets {
            scope.spawn(|| set.unwrap().close(cx().deadline()).unwrap());
        }
    });
    TcpListener::bind(addr).unwrap();
}

/// Relays enter close immediately and still drive both directions.
/// Outlive the set with a lease and stream beyond a full receive window.
#[test]
fn idle_relays_drain_after_endpoints() {
    let fabric = Arc::new(Fabric::default());
    let sets = connect(&fabric, 4, &[(0, 1), (1, 2), (2, 3)], |r, p| {
        (r.abs_diff(p) == 3).then_some(ChannelOptions {
            recv_slot_bytes: Some(4096),
            recv_slots: 2,
            send_slots: 2,
            max_recv_payload: 300_000,
            ..ChannelOptions::default()
        })
    });
    let mut sets = sets.into_iter().map(Result::unwrap);
    let src = sets.next().unwrap();
    let dst = sets.next_back().unwrap();
    let deadline = cx().deadline();
    let held = thread::scope(|scope| {
        for relay in sets {
            assert_eq!(relay.peers().count(), 0);
            scope.spawn(move || relay.close(deadline).unwrap());
        }
        scope.spawn(move || {
            let ch = src.channel(3).unwrap();
            let memory = TestMemory::new(4096, &Arc::default());
            // SAFETY: the owner keeps the allocation live and exclusively
            // accessible through the returned region.
            let mut slot =
                unsafe { Channel::register(&[ch], memory.base(), 4096, memory) }.unwrap();
            slot[HEADER_BYTES..HEADER_BYTES + 2].copy_from_slice(b"ok");
            let sent = ch.try_send_region(4, slot, 2).unwrap();
            let _slot = ch.reclaim(sent, deadline).unwrap();
            ch.send(5, &vec![7; 299_999], deadline).unwrap();
            src.close(deadline).unwrap();
        });
        let ch = dst.channel(0).unwrap();
        let held = ch.serve_lease(deadline).unwrap();
        assert!(held.in_slot());
        let next = ch.serve_lease(deadline).unwrap();
        assert_eq!(&*next, vec![7; 299_999]);
        dst.close(deadline).unwrap();
        held
    });
    assert_eq!(&*held, b"ok");
    drop(held);
    assert_eq!(fabric.live_links(), 0);
}

/// Exhaust one logical inbox and keep using the same physical hop.
#[test]
fn isolated_inbox_backpressure() {
    let fabric = Arc::new(Fabric::default());
    let sets: Vec<_> = connect(&fabric, 3, &[(0, 1), (1, 2)], |r, p| {
        (r != p).then_some(ChannelOptions {
            inbox: 1,
            ..ChannelOptions::default()
        })
    })
    .into_iter()
    .map(Result::unwrap)
    .collect();
    let busy = sets[0].channel(2).unwrap();
    busy.try_send(0, b"waiting").unwrap();
    std::assert_matches!(busy.try_send(0, b"blocked"), Err(Error::WouldBlock));
    let idle = sets[0].channel(1).unwrap();
    idle.try_send(1, b"free").unwrap();
    assert_eq!(
        &*sets[1]
            .channel(0)
            .unwrap()
            .serve_lease(cx().deadline())
            .unwrap(),
        b"free"
    );

    drop(sets);
    assert_eq!(fabric.live_links(), 0);
}

/// On a fresh line with no other traffic the second post is the relay's.
#[test]
fn forwarding_failure_aborts_request() {
    let fabric = Arc::new(Fabric::default());
    let sets: Vec<_> = connect(&fabric, 3, &[(0, 1), (1, 2)], |r, p| {
        (r.abs_diff(p) == 2).then_some(ChannelOptions::default())
    })
    .into_iter()
    .map(Result::unwrap)
    .collect();
    let relay = Arc::clone(&fabric);
    fabric.call_next(Stage::PostSend, move || relay.fail_next(Stage::PostSend));
    let ticket = sets[2].channel(0).unwrap().try_submit(1, b"fail").unwrap();
    let response = sets[2].channel(0).unwrap().wait(
        ticket,
        &mut [0; 16],
        Some(Instant::now() + Duration::from_secs(3)),
    );
    std::assert_matches!(
        response,
        Err(Error::Aborted(_) | Error::Failed(_) | Error::Transfer(_))
    );
    drop(sets);
    assert_eq!(fabric.live_links(), 0);
}

/// A silent loss at the second hop must unwind idle relays too.
#[test]
fn silent_loss_at_a_relay_aborts_the_route() {
    let fabric = Arc::new(Fabric::default());
    let mut sets = connect(&fabric, 3, &[(0, 1), (1, 2)], |r, p| {
        (r.abs_diff(p) == 2).then_some(ChannelOptions::default())
    })
    .into_iter()
    .map(Result::unwrap);
    let src = sets.next().unwrap();
    let relay = sets.next().unwrap();
    let dst = sets.next().unwrap();

    fabric.drop_send("1/2", 1);
    let ch = src.channel(2).unwrap();
    let ticket = ch.try_submit(13, b"lost").unwrap();
    let deadline = cx().deadline().unwrap();
    while fabric.pending_drops() != 0 {
        assert!(Instant::now() < deadline, "relay never posted");
        thread::yield_now();
    }
    relay.check().unwrap();
    std::assert_matches!(
        dst.channel(0).unwrap().try_serve(&mut [0; 4]),
        Err(Error::WouldBlock)
    );

    let soon = Some(Instant::now() + Duration::from_millis(100));
    std::assert_matches!(ch.wait(ticket, &mut [0; 8], soon), Err(Error::TimedOut(_)));
    std::assert_matches!(ch.check(), Err(Error::TimedOut(_)));

    // Observe propagation before teardown can itself abort the route.
    for set in [&relay, &dst] {
        while set.check().is_ok() {
            assert!(Instant::now() < deadline, "abort did not reach a rank");
            thread::yield_now();
        }
        std::assert_matches!(set.check(), Err(Error::Aborted(_)));
    }
    drop((src, relay, dst));
    assert_eq!(fabric.live_links(), 0);
}

/// A bad logical edge must unwind the already open physical links.
#[test]
fn asymmetric_logical_peers_fail_setup() {
    let fabric = Arc::new(Fabric::default());
    let sets = connect(&fabric, 3, &[(0, 1), (1, 2)], |r, p| {
        (r == 0 && p == 2).then_some(ChannelOptions::default())
    });
    assert!(sets.iter().all(Result::is_err));
    assert_eq!(fabric.live_links(), 0);
}

/// A relay cannot retire while an endpoint still owns a logical channel.
#[test]
fn relay_deadline_aborts_pending_request() {
    let fabric = Arc::new(Fabric::default());
    let mut sets = connect(&fabric, 3, &[(0, 1), (1, 2)], |r, p| {
        (r.abs_diff(p) == 2).then_some(ChannelOptions::default())
    })
    .into_iter()
    .map(Result::unwrap);
    let src = sets.next().unwrap();
    let relay = sets.next().unwrap();
    let dst = sets.next().unwrap();

    let ch = src.channel(2).unwrap();
    let ticket = ch.try_submit(13, b"no reply").unwrap();
    let request = dst
        .channel(0)
        .unwrap()
        .serve_lease(cx().deadline())
        .unwrap();
    assert_eq!(request.tag(), 13);

    let soon = Some(Instant::now() + Duration::from_millis(100));
    assert!(relay.close(soon).is_err());
    let response = ch.wait(ticket, &mut [0; 16], cx().deadline());
    std::assert_matches!(
        response,
        Err(Error::Aborted(_) | Error::Failed(_) | Error::Transfer(_))
    );
    drop((src, dst, request));
    assert_eq!(fabric.live_links(), 0);
}

/// Multiple streams fill the middle hop in both directions. Check the
/// application sequence and every byte across repeated credit windows.
#[test]
fn overlapping_streams_preserve_fifo() {
    let fabric = Arc::new(Fabric::default());
    let sets = connect(&fabric, 4, &[(0, 1), (1, 2), (2, 3)], |r, p| {
        (r / 2 != p / 2).then_some(ChannelOptions {
            max_recv_payload: 4096,
            recv_slots: 32,
            send_slots: 32,
            inbox: 32,
            ..ChannelOptions::default()
        })
    });

    thread::scope(|scope| {
        for (rank, set) in sets.into_iter().enumerate() {
            let set = set.unwrap();
            scope.spawn(move || {
                let deadline = cx().deadline();
                for batch in 0..4 {
                    for seq in 0..32_u64 {
                        let tag = batch * 32 + seq;
                        let payload = [u8::try_from(rank).unwrap() ^ tag.to_le_bytes()[0]; 4096];
                        for peer in set.peers() {
                            set.channel(peer)
                                .unwrap()
                                .send(tag, &payload, deadline)
                                .unwrap();
                        }
                    }
                    for seq in 0..32_u64 {
                        let tag = batch * 32 + seq;
                        for peer in set.peers() {
                            let data = set.channel(peer).unwrap().serve_lease(deadline).unwrap();
                            assert_eq!(data.tag(), tag);
                            assert_eq!(
                                &*data,
                                &[u8::try_from(peer).unwrap() ^ tag.to_le_bytes()[0]; 4096]
                            );
                        }
                    }
                }
                set.close(deadline).unwrap();
            });
        }
    });
    assert_eq!(fabric.live_links(), 0);
}

/// A provider panic must abort logical waits even before joining the worker.
#[test]
fn panic_wakes_requester() {
    let fabric = Arc::new(Fabric::default());
    let sets: Vec<_> = connect(&fabric, 2, &[(0, 1)], |r, p| {
        (r != p).then_some(ChannelOptions::default())
    })
    .into_iter()
    .map(Result::unwrap)
    .collect();

    fabric.call_next(Stage::PostSend, || panic!("injected worker panic"));
    let channel = sets[0].channel(1).unwrap();
    let ticket = channel.try_submit(1, b"fail").unwrap();
    std::assert_matches!(
        channel.wait_lease(ticket, cx().deadline()),
        Err(Error::Aborted(_) | Error::Failed(_) | Error::Transfer(_))
    );
    assert!(sets[0].check().is_err());
    drop(sets);
    assert_eq!(fabric.live_links(), 0);
}

/// TCP grants cannot account for physical posts. A single one-way packet
/// below the hop refresh threshold must cause two reverse RDMA posts.
#[test]
fn one_way_grant_crosses_relay() {
    let fabric = Arc::new(Fabric::default());
    let sets: Vec<_> = connect(&fabric, 3, &[(0, 1), (1, 2)], |r, p| {
        (r.abs_diff(p) == 2).then_some(ChannelOptions {
            inbox: 1,
            ..ChannelOptions::default()
        })
    })
    .into_iter()
    .map(Result::unwrap)
    .collect();
    let before = fabric.steps(Stage::PostSend);
    let deadline = cx().deadline();
    sets[0].channel(2).unwrap().try_send(1, b"one").unwrap();
    let msg = sets[2].channel(0).unwrap().serve_lease(deadline).unwrap();
    assert_eq!(&*msg, b"one");
    drop(msg);

    while fabric.steps(Stage::PostSend) < before + 4 {
        assert!(Instant::now() < deadline.unwrap(), "no return grant");
        thread::yield_now();
    }
}

/// A large logical slot leaves one physical receive on the shared hop.
/// Exercise retries and segmentation alongside a smaller flow.
#[test]
fn mixed_slots_share_a_depth_one_hop() {
    let fabric = Arc::new(Fabric::default());
    let size = MAX_POSTED_FRAMES * FRAME_SIZE;
    assert_eq!(hop_options(size - FRAME_SIZE).recv_slots, 1);
    let sets = connect(&fabric, 3, &[(0, 1), (1, 2)], |r, p| match (r, p) {
        (2, 0) => Some(ChannelOptions {
            recv_slots: 1,
            max_recv_payload: size,
            ..ChannelOptions::default()
        }),
        (0 | 1, 2) | (2, 1) => Some(ChannelOptions::default()),
        _ => None,
    });
    let large = vec![19; size];
    thread::scope(|scope| {
        for (rank, set) in sets.into_iter().enumerate() {
            let set = set.unwrap();
            let payload = &large;
            scope.spawn(move || {
                let deadline = cx().deadline();
                match rank {
                    0 => set.channel(2).unwrap().send(0, payload, deadline).unwrap(),
                    1 => {
                        for i in 0..8 {
                            set.channel(2).unwrap().send(i, b"small", deadline).unwrap();
                        }
                    }
                    _ => {
                        for i in 0..8 {
                            let data = set.channel(1).unwrap().serve_lease(deadline).unwrap();
                            assert_eq!((data.tag(), &*data), (i, &b"small"[..]));
                        }
                        let data = set.channel(0).unwrap().serve_lease(deadline).unwrap();
                        assert_eq!(&*data, payload.as_slice());
                    }
                }
                set.close(deadline).unwrap();
            });
        }
    });
    assert_eq!(fabric.live_links(), 0);
}

/// Reject invalid logical options before opening a physical queue.
#[test]
fn invalid_options_abort_physical_setup() {
    let fabric = Arc::new(Fabric::default());
    let sets = connect(&fabric, 2, &[(0, 1)], |r, p| {
        (r != p).then_some(ChannelOptions {
            recv_slots: r,
            ..ChannelOptions::default()
        })
    });
    assert!(sets.iter().all(Result::is_err));
    assert_eq!(fabric.live_links(), 0);
}

/// A rank without logical peers can place its router independently.
#[test]
fn initialize_only_the_relay() {
    let fabric = Arc::new(Fabric::default());
    let (tx, rx) = mpsc::channel();
    let sets = connect_using(
        3,
        &[(0, 1), (1, 2)],
        |r, p| (r.abs_diff(p) == 2).then_some(ChannelOptions::default()),
        |rank, builder| {
            let mut backend = fabric.backend();
            if rank != 1 {
                return builder.connect_routed(&mut backend, &cx());
            }
            let tx = tx.clone();
            builder.connect_routed_with_init(&mut backend, &cx(), move || {
                #[cfg(target_os = "linux")]
                {
                    let cpu = affinity::allowed_cpus()?[0];
                    affinity::pin_current(cpu)?;
                    assert_eq!(affinity::allowed_cpus()?, [cpu]);
                }
                tx.send(thread::current().id()).unwrap();
                Ok(())
            })
        },
    );
    let mut sets = sets.into_iter().map(Result::unwrap);
    let (first, relay, last) = (
        sets.next().unwrap(),
        sets.next().unwrap(),
        sets.next().unwrap(),
    );
    let worker = relay.worker.as_ref().unwrap().thread().id();
    assert_eq!(rx.try_recv().unwrap(), worker);
    assert!(rx.try_recv().is_err());

    let deadline = cx().deadline();
    first
        .channel(2)
        .unwrap()
        .send(3, b"ready", deadline)
        .unwrap();
    let msg = last.channel(0).unwrap().serve_lease(deadline).unwrap();
    assert_eq!(&*msg, b"ready");
    drop(msg);
    thread::scope(|scope| {
        for set in [first, relay, last] {
            scope.spawn(move || set.close(deadline).unwrap());
        }
    });
    assert_eq!(fabric.live_links(), 0);
}

/// No rank can pass the ready barrier when a router fails to initialize.
#[test]
fn router_setup_failure_reaches_every_rank() {
    for failed in 0..3 {
        let fabric = Arc::new(Fabric::default());
        let domain = FailureDomain::new();
        let sets = connect_using(
            3,
            &[(0, 1), (1, 2)],
            |r, p| (r.abs_diff(p) == 2).then_some(ChannelOptions::default()),
            |rank, builder| {
                let builder = if rank == failed {
                    builder.failure_domain(&domain)
                } else {
                    builder
                };
                builder.connect_routed_with_init(&mut fabric.backend(), &cx(), move || {
                    if rank != failed {
                        return Ok(());
                    }
                    assert_ne!(rank, 2, "injected initializer panic");
                    Err(Error::Config("placement rejected".into()))
                })
            },
        );
        for (rank, set) in sets.into_iter().enumerate() {
            let error = set.err().expect("rank passed ready after router failure");
            assert!(!matches!(error, Error::TimedOut(_)), "{error}");
            if rank == failed {
                if failed == 2 {
                    std::assert_matches!(error, Error::Transfer(_));
                } else {
                    std::assert_matches!(error, Error::Config(reason) if reason == "placement rejected");
                }
            }
        }
        // The domain must fault before the worker drops its physical channels.
        let reason = if failed == 2 {
            "router panicked"
        } else {
            "placement rejected"
        };
        std::assert_matches!(domain.check(), Err(Error::Aborted(message)) if message.contains(reason));
        assert_eq!(fabric.live_links(), 0);
    }
}
