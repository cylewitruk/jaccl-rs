//! Exercise the live collective implementations on deterministic links.

use std::assert_matches;

use super::pattern;
use crate::fake::sim::{Fault, Profile, Run, Scenario, Topology};
use crate::{Error, ReduceOp, SizeClasses, StreamWindow};

/// Synthetic two-rank ring with nonzero host and wire costs.
fn pair() -> Scenario {
    let mut profile = Profile::new(40, 800);
    profile.post_ns = 120;
    Scenario::new(2, Topology::Ring, profile)
}

/// Exercise host callbacks and verify both ranks' entire output.
fn stream(s: &Scenario, n: usize) -> Run<()> {
    s.run(|group, rank| {
        assert_eq!(
            group.has_extended_stream_window(),
            s.stream_window == StreamWindow::Extended
                && !s.legacy
                && s.classes == SizeClasses::Enabled
                && group.is_ring()
                && group.size() == 2
        );
        let input = pattern(group.rank(), n);
        let mut output = vec![0; n * group.size()];
        rank.stream(group, &input, &mut output, 40)?;
        for (i, chunk) in output.chunks(n).enumerate() {
            assert_eq!(chunk, pattern(i, n));
        }
        Ok(())
    })
    .unwrap()
}

/// The legacy control uses the real negotiation and the same workload.
#[test]
fn trailer_boundaries_and_credit_cost() {
    for (n, data, legacy) in [
        (32_768, 2, 1),
        (524_280, 1, 1),
        (524_281, 2, 1),
        (524_288, 2, 1),
        (1_048_560, 2, 2),
        (1_048_561, 3, 2),
        (1_048_576, 3, 2),
    ] {
        let mut scenario = pair();
        let run = stream(&scenario, n);
        assert!(run.results.iter().all(Result::is_ok));
        let credits = if n == 32_768 { 0 } else { data };
        assert_eq!(run.posts.len(), 2 * (data + credits));
        assert_eq!(
            run.posts.iter().filter(|p| p.bytes == 1024).count(),
            2 * credits
        );

        scenario.legacy = true;
        let old = stream(&scenario, n);
        assert!(old.results.iter().all(Result::is_ok));
        assert_eq!(old.posts.len(), 4 * legacy);
        if n == 32_768 {
            assert!(run.finish_ns[0] < old.finish_ns[0]);
        }
    }
}

/// Count data posts and check wire extents across the first refill.
#[test]
fn streaming_window_boundaries() {
    let mut s = pair();
    s.stream_window = StreamWindow::Extended;
    for (n, posts) in [
        (65_536, 2),
        (65_537, 2),
        (524_272, 2),
        (524_280, 2),
        (524_281, 2),
        (524_288, 2),
        (1_048_560, 2),
        (1_048_561, 4),
        (1_048_576, 4),
        (2_097_120, 4),
        (2_097_121, 9),
        (2_097_152, 9),
        (9 * (262_144 - 8), 9),
        (9 * (262_144 - 8) + 1, 10),
    ] {
        let r = stream(&s, n);
        assert!(r.results.iter().all(Result::is_ok));
        let extent = (n.div_ceil(posts) + 8).next_multiple_of(16);
        assert_eq!(r.posts.len(), 2 * posts);
        assert!(r.posts.iter().all(|p| p.bytes == extent));
    }

    s.legacy = true;
    let r = stream(&s, 1_048_576);
    assert!(r.results.iter().all(Result::is_ok));
    assert_eq!(r.posts.iter().filter(|p| p.bytes == 4096).count(), 4);
    assert_eq!(r.posts.iter().filter(|p| p.bytes == 524_288).count(), 4);
}

/// Only two-rank, all-class rings offer a larger window.
#[test]
fn streaming_window_scope() {
    for (size, classes, n) in [
        (2, SizeClasses::Enabled, 1),
        (2, SizeClasses::Enabled, 4096),
        (2, SizeClasses::Enabled, 32_760),
        (2, SizeClasses::Enabled, 32_768),
        (2, SizeClasses::Enabled, 65_536),
        (2, SizeClasses::FrameOnly, 65_537),
        (3, SizeClasses::Enabled, 65_537),
    ] {
        let mut s = Scenario::new(size, Topology::Ring, Profile::new(40, 800));
        s.classes = classes;
        let control = stream(&s, n);
        s.stream_window = StreamWindow::Extended;
        let enabled = stream(&s, n);
        assert!(
            control
                .results
                .iter()
                .chain(&enabled.results)
                .all(Result::is_ok)
        );
        assert_eq!(enabled.posts, control.posts);
        assert_eq!(enabled.finish_ns, control.finish_ns);
    }
}

/// Missing earlier posts break the sequence. A missing final post on
/// either queue leaves the rank waiting. Neither may leak remote data.
#[test]
fn streaming_window_loss() {
    for (n, posts) in [(524_288, 2), (1_048_576, 4)] {
        for lost in 1..=posts {
            let mut s = pair();
            s.stream_window = StreamWindow::Extended;
            s.faults.insert((0, 1, lost), Fault::Drop);
            let r = s
                .run(|group, rank| {
                    let mut out = vec![0xee; 2 * n];
                    let result = rank.stream(group, &vec![1; n], &mut out, 40);
                    if group.rank() == 1 {
                        assert!(out[..n].iter().all(|&b| b == 0xee));
                    }
                    result
                })
                .unwrap();
            assert!(r.posts.iter().any(|p| p.fault == Some(Fault::Drop)));
            if lost + 2 <= posts {
                assert_matches!(&r.results[1], Err(Error::Protocol(reason)) if reason.contains("sequence"));
            } else {
                assert_matches!(&r.results[1], Err(Error::TimedOut(_)));
            }
        }
    }
}

/// Only the first send on each lane can arrive before its peer posts.
#[test]
fn streaming_refill_preposts_under_skew() {
    let mut s = pair();
    s.stream_window = StreamWindow::Extended;
    s.links.insert((1, 0), Profile::new(16, 5_000));
    s.faults.insert((0, 1, 5), Fault::Delay(200_000));
    let n = 4_194_241;
    let posts = 17;
    let r = s
        .run(|group, rank| {
            let local = group.rank();
            let input = pattern(local, n);
            let mut out = vec![0; 2 * n];
            for slow in [1, 0] {
                if local == slow {
                    rank.delay(1_000_000)?;
                }
                rank.stream(group, &input, &mut out, if local == slow { 1 } else { 80 })?;
                for (peer, part) in out.chunks_exact(n).enumerate() {
                    assert_eq!(part, pattern(peer, n));
                }
            }
            Ok(())
        })
        .unwrap();
    assert!(r.results.iter().all(Result::is_ok));
    assert_eq!(r.posts.len(), 2 * 2 * posts);
    assert!(r.posts.iter().any(|p| p.receive_ready.unwrap() > p.posted));
    for p in r.posts.iter().filter(|p| (p.ordinal - 1) % posts >= 2) {
        assert!(p.receive_ready.unwrap() <= p.posted, "{p:?}");
    }
}

/// A missing refill can leave a verified prefix, never a shifted suffix.
#[test]
fn streaming_refill_loss() {
    const WIDTH: usize = 256 * 1024 - 8;
    const N: usize = 9 * WIDTH;
    for lost in 1..=9 {
        let mut s = pair();
        s.stream_window = StreamWindow::Extended;
        s.faults.insert((0, 1, lost), Fault::Drop);
        let r = s
            .run(|group, rank| {
                let mut out = vec![0xee; 2 * N];
                let result = rank.stream(group, &vec![1; N], &mut out, 40);
                if group.rank() == 1 {
                    let prefix = out[..N].iter().take_while(|&&b| b == 1).count();
                    assert!(prefix <= (lost - 1) * WIDTH && prefix.is_multiple_of(WIDTH));
                    assert!(out[prefix..N].iter().all(|&b| b == 0xee));
                }
                result
            })
            .unwrap();
        assert!(r.posts.iter().any(|p| p.fault == Some(Fault::Drop)));
        if lost <= 7 {
            assert_matches!(&r.results[1], Err(Error::Protocol(reason)) if reason.contains("sequence"));
        } else {
            assert_matches!(&r.results[1], Err(Error::TimedOut(_)));
        }
    }
}

/// Each queue needs two receives, each up to 128 frames or 64 on refill.
#[test]
fn streaming_window_queue_limit() {
    let mut s = pair();
    s.stream_window = StreamWindow::Extended;
    for (n, frames) in [(2_097_120, 256), (9 * (262_144 - 8), 128)] {
        let mut link = Profile::new(40, 800);
        link.frames = frames;
        s.links.insert((0, 1), link);
        assert!(stream(&s, n).results.iter().all(Result::is_ok));

        link.frames -= 1;
        s.links.insert((0, 1), link);
        assert!(
            stream(&s, n)
                .results
                .iter()
                .any(|r| matches!(r, Err(Error::Transfer(_))))
        );
    }
}

/// A full-mesh gather and reductions use the same test as a line and ring.
#[test]
fn repeatable_topologies() {
    for (size, topology) in [
        (8, Topology::Mesh),
        (5, Topology::Ring),
        (4, Topology::Routed(vec![(0, 1), (1, 2), (2, 3)])),
    ] {
        let mut s = Scenario::new(size, topology, Profile::new(40, 500));
        s.classes = SizeClasses::FrameOnly;
        s.links.insert((0, 1), Profile::new(20, 1200));
        s.links.insert((1, 2), Profile::new(80, 400));
        s.faults.insert((0, 1, 1), Fault::Delay(15_000));
        let run = || {
            let r = s
                .run(|g, rank| {
                    assert!(g.is_sequenced());
                    if g.rank() == 1 {
                        rank.delay(700)?;
                    }

                    let mut out = vec![0; size * 4100];
                    g.all_gather(&pattern(g.rank(), 4100), &mut out)?;
                    for (i, chunk) in out.chunks(4100).enumerate() {
                        assert_eq!(chunk, pattern(i, 4100));
                    }

                    let value = i32::try_from(g.rank() + 1).unwrap();
                    let sum = i32::try_from(size * (size + 1) / 2).unwrap();
                    let mut values = [value; 19];
                    g.all_reduce_in_place(ReduceOp::Sum, &mut values)?;
                    assert_eq!(values, [sum; 19]);

                    let mut scattered = [0; 17];
                    g.sum_scatter(&vec![value; 17 * size], &mut scattered)?;
                    assert_eq!(scattered, [sum; 17]);
                    Ok(())
                })
                .unwrap();
            for result in r.results {
                result.unwrap();
            }
            assert!(r.posts.iter().any(|p| p.fault.is_some()));
            assert!(
                r.posts
                    .iter()
                    .all(|p| p.start.is_some() && p.completion > p.start)
            );
            (r.finish_ns, r.posts)
        };
        assert_eq!(run(), run());
    }
}

/// Local completion without delivery cannot make a stuck call succeed.
#[test]
fn lost_final_post_and_unmatched_receives_terminate() {
    let mut scenario = pair();
    scenario.faults.insert((0, 1, 1), Fault::Drop);
    let r = stream(&scenario, 128);
    assert!(r.results[0].is_ok());
    assert_matches!(&r.results[1], Err(Error::TimedOut(_)));
    assert_eq!(
        r.posts
            .iter()
            .filter(|p| p.fault == Some(Fault::Drop))
            .count(),
        1
    );

    let r = pair()
        .run(|g, _| g.recv(&mut [0; 16], 1 - g.rank()))
        .unwrap();
    for result in r.results {
        assert_matches!(result, Err(Error::TimedOut(_)));
    }
}

/// Real sequence validation rejects a successor in a missing receive slot.
#[test]
fn a_drop_does_not_splice_calls() {
    let mut scenario = pair();
    scenario.faults.insert((0, 1, 1), Fault::Drop);
    let r = scenario
        .run(|g, _| {
            if g.rank() == 0 {
                g.send(&[1; 64], 1)?;
                g.send(&[2; 64], 1)
            } else {
                let mut out = [0; 64];
                let result = g.recv(&mut out, 0);
                assert_eq!(out, [0; 64]);
                result
            }
        })
        .unwrap();
    assert_matches!(&r.results[1], Err(Error::Protocol(_)));
}

/// Serializer cost is shared across queue pairs, independent across directions.
#[test]
fn full_duplex_and_slow_peer() {
    let mut s = pair();
    let r = stream(&s, 32_768);
    for rank in 0..2 {
        let sends: Vec<_> = r.posts.iter().filter(|p| p.from == rank).collect();
        assert_eq!(sends.len(), 2);
        let start = sends[0].start.unwrap();
        assert_eq!(sends[0].bytes, 16_400);
        assert_eq!(sends[1].start, Some(start + 3280));
        assert_eq!(sends[0].completion, Some(start + 3280 + 800));
    }
    assert_eq!(r.finish_ns[0], r.finish_ns[1]);
    s.links.insert((0, 1), Profile::new(10, 800));
    let slow = stream(&s, 32_768);
    assert!(slow.finish_ns[1] > r.finish_ns[1]);
}

/// The configured frame budget applies to receive posts as well as sends.
#[test]
fn bounded_queues_and_invalid_inputs() {
    let mut s = pair();
    let mut limited = Profile::new(20, 100);
    limited.frames = 1;
    s.links.insert((0, 1), limited);
    let r = stream(&s, 32_768);
    assert!(
        r.results
            .iter()
            .any(|r| matches!(r, Err(Error::Transfer(_))))
    );

    s.faults.insert((0, 2, 1), Fault::Drop);
    assert_matches!(s.run(|_, _| Ok(())), Err(Error::Config(_)));
    let disconnected = Scenario::new(3, Topology::Routed(vec![(0, 1)]), limited);
    assert_matches!(disconnected.run(|_, _| Ok(())), Err(Error::Config(_)));
}

/// An early panic wakes blocked peers instead of hanging the test runner.
#[test]
#[should_panic(expected = "workload panic")]
fn rank_panic_releases_peers() {
    let _ = pair().run(|g, _| {
        assert_ne!(g.rank(), 1, "workload panic");
        g.recv(&mut [0; 8], 1)
    });
}

/// A three-hop workload uses the physical edges and charges each relay.
/// A virtual deadline separates a completed prefix from a delayed final hop.
#[test]
fn routed_deadline() {
    let mut s = Scenario::new(
        4,
        Topology::Routed(vec![(0, 1), (1, 2), (2, 3)]),
        Profile::new(40, 100),
    );
    s.links.insert((1, 2), Profile::new(80, 100));
    s.links.insert((2, 3), Profile::new(20, 100));
    let run = |s: &Scenario| {
        s.run(|g, _| {
            let data = pattern(0, 304);
            match g.rank() {
                0 => g.send(&data, 3),
                3 => {
                    let mut out = vec![0; data.len()];
                    g.recv(&mut out, 0)?;
                    assert_eq!(out, data);
                    Ok(())
                }
                _ => g.forward(0, 3, data.len()),
            }
        })
        .unwrap()
    };

    let r = run(&s);
    assert!(r.results.iter().all(Result::is_ok));
    assert_eq!(r.posts.len(), 3);
    // Each send is 320 bytes including padding and the sequence word.
    assert_eq!(r.finish_ns[3], 3 * 100 + 64 + 32 + 128);
    s.deadline_ns = Some(r.finish_ns[3]);
    assert!(run(&s).results.iter().all(Result::is_ok));

    s.faults.insert((2, 3, 1), Fault::Delay(1));
    let late = run(&s);
    assert!(late.results[0].is_ok());
    assert_matches!(&late.results[3], Err(Error::TimedOut(_)));
    assert_eq!(late.posts[2].completion, Some(525));
    assert_eq!(late.finish_ns[3], 524);
}

/// A slow reader and more than two chunks force repeated pipeline refills.
#[test]
fn streaming_refills_with_skew() {
    for legacy in [true, false] {
        let mut s = Scenario::new(4, Topology::Ring, Profile::new(40, 1000));
        s.legacy = legacy;
        s.classes = SizeClasses::FrameOnly;
        let r = s
            .run(|g, rank| {
                assert_ne!(g.is_sequenced(), legacy);
                let input = pattern(g.rank(), 20_000);
                let mut out = vec![0; input.len() * g.size()];
                let rate = if g.rank() == 2 { 1 } else { 40 };
                rank.stream(g, &input, &mut out, rate)?;
                for (peer, slice) in out.chunks(input.len()).enumerate() {
                    assert_eq!(slice, pattern(peer, input.len()));
                }
                g.barrier()
            })
            .unwrap();
        for result in r.results {
            result.unwrap();
        }
        assert!(r.finish_ns[2] >= 100_000);
    }
}

/// Lose a credit rather than data. The peer must not send without a grant.
#[test]
fn lost_streaming_credit() {
    let mut s = pair();
    s.faults.insert((0, 1, 1), Fault::Drop);
    let r = stream(&s, 65_537);
    let dropped = r
        .posts
        .iter()
        .find(|p| p.fault == Some(Fault::Drop))
        .unwrap();
    assert_eq!(dropped.bytes, 1024);
    assert!(
        r.posts
            .iter()
            .filter(|p| p.from == 1)
            .all(|p| p.bytes == 1024)
    );
    for result in r.results {
        assert_matches!(result, Err(Error::TimedOut(_)));
    }
}
