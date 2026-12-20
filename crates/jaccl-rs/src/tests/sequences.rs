//! Negotiated collective framing and silent loss across call boundaries.

use super::*;
use crate::StreamWindow;
use crate::fake::offers;
use crate::link::Schedule;
use crate::wire::{Destination, FRAME_SIZE, MAX_BUFFER_SIZE, MESH_MAX_PEERS};

/// A second call can already be sending while its peer waits for the first.
#[test]
fn sequence_rejects_the_next_call_before_copying_its_bytes() {
    for sender in 0..2 {
        let fabric = Arc::new(Fabric::default());
        let receiver = 1 - sender;
        fabric.drop_send(&format!("{sender}/{receiver}/0"), 1);
        let results = connect_ranks_on(
            &fabric,
            mesh(2, 1),
            with_abort_channel,
            move |rank, group| {
                let mut group = group.unwrap();
                assert!(group.is_sequenced());
                group.set_timeout(Some(Duration::from_secs(5)));

                let mut out = [0xee; 128];
                let first = group.all_gather(&[1; 64], &mut out);
                if rank == receiver {
                    assert_eq!(&out[sender * 64..][..64], &[0xee; 64]);
                }
                let second = group.all_gather(&[2; 64], &mut out);
                (first, second)
            },
        );
        assert_eq!(fabric.pending_drops(), 0);
        std::assert_matches!(&results[sender], (Ok(()), Err(Error::Aborted(_))));
        std::assert_matches!(&results[receiver],
            (Err(Error::Protocol(reason)), Err(Error::Failed(_))) if reason.contains("sequence"));
    }
}

/// A missing chunk on a relay's outgoing hop invalidates the receiver.
#[test]
fn sequence_rejects_a_gap_after_forwarding() {
    const CHUNK: usize = 64 * 1024 - 8;
    const LEN: usize = 3 * CHUNK;
    for mapped in [false, true] {
        let mut fabric = Fabric::default();
        fabric.mapped = mapped;
        let fabric = Arc::new(fabric);
        // One post for the first 8 KiB transfer. Drop the second post
        // of the following three-chunk transfer.
        fabric.drop_send("1-2", 3);
        thread::scope(|scope| {
            for (rank, gather) in local_all_gathers(3).into_iter().enumerate() {
                let fabric = &fabric;
                scope.spawn(move || {
                    let mut group = Group::new(
                        &mut fabric.backend(),
                        &routed_config(rank, 3, &[(0, 1), (1, 2)]),
                        SideChannel::new(3, gather),
                        SizeClasses::Enabled,
                    )
                    .unwrap();
                    assert!(group.is_sequenced());
                    group.set_timeout(Some(Duration::from_secs(5)));

                    match rank {
                        0 => group.send(&[5; 8192], 2).unwrap(),
                        1 => group.forward(0, 2, 8192).unwrap(),
                        _ => {
                            let mut out = [0; 8192];
                            group.recv(&mut out, 0).unwrap();
                            assert_eq!(out, [5; 8192]);
                        }
                    }

                    match rank {
                        0 => group.send(&vec![7; LEN], 2).unwrap(),
                        1 => group.forward(0, 2, LEN).unwrap(),
                        _ => {
                            let mut out = vec![0; LEN];
                            std::assert_matches!(group.recv(&mut out, 0),
                                Err(Error::Protocol(reason)) if reason.contains("sequence"));
                            assert!(out[CHUNK..].iter().all(|&b| b == 0));
                            assert!(group.check().is_err());
                        }
                    }
                });
            }
        });
        assert_eq!(fabric.pending_drops(), 0);
        assert_eq!(fabric.steps(Stage::PostSend), 2 * (1 + 3));
    }
}

/// Fanout must preserve distinct per-peer counters even on a shared buffer.
#[test]
fn sequences_survive_private_traffic_before_fanout() {
    mesh(3, 1).run(|rank, group| {
        group.set_timeout(Some(Duration::from_secs(5)));
        for len in [1, 4096, 8192, 32_768, 32_769] {
            match rank {
                0 => group.send(&[9], 1).unwrap(),
                1 => group.recv(&mut [0], 0).unwrap(),
                _ => {}
            }
            let mut out = vec![0; len * 3];
            group.all_gather(&pattern(rank, len), &mut out).unwrap();
            for peer in 0..3 {
                assert_eq!(&out[peer * len..][..len], pattern(peer, len));
            }
            let mut data = vec![1u8; len];
            group.all_reduce_in_place(ReduceOp::Sum, &mut data).unwrap();
            assert_eq!(data, vec![3; len]);
        }
    });
}

/// Direct reductions balance bulk posts across both slots.
/// Repeated prefix changes must preserve the data up to the trailer.
#[test]
fn sequenced_pair_balances_bulk_posts() {
    const CASES: [(usize, usize); 14] = [
        (4088, 1),
        (4096, 1),
        (6143, 1),
        (6144, 2),
        (8192, 2),
        (16376, 2),
        (8193, 2),
        (32_767, 2),
        (32_768, 1),
        (65_536, 1),
        (65_537, 2),
        (131_072, 2),
        (MAX_BUFFER_SIZE - 8, 8),
        (MAX_BUFFER_SIZE, 8),
    ];
    let fabric = Arc::new(Fabric::default());
    let observer = Arc::clone(&fabric);
    mesh(2, 1).run_with(&fabric, local_all_gathers(2), move |_, group| {
        let allocations = observer.steps(Stage::Alloc);
        group.set_timeout(Some(Duration::from_secs(5)));
        for (len, _) in CASES {
            let mut data = vec![1u8; len];
            group.all_reduce_in_place(ReduceOp::Sum, &mut data).unwrap();
            assert_eq!(data, vec![2; len]);
        }
        assert_eq!(observer.steps(Stage::Alloc), allocations);
    });
    let posts = 2 * CASES.iter().map(|(_, posts)| posts).sum::<usize>();
    assert_eq!(fabric.steps(Stage::PostSend), posts);
    assert_eq!(fabric.steps(Stage::PostRecv), posts);
}

/// Two balanced posts per direction can overlap in a sequenced ring.
/// Each legacy direction sends a single four-frame post.
#[test]
fn ring_gather_post_count() {
    const LEN: usize = 32 * 1024;
    for size in [2, 3] {
        for legacy in [true, false] {
            let fabric = Arc::new(Fabric::default());
            ring(size, 1).run_with(&fabric, offers(size, legacy), move |rank, group| {
                group.set_timeout(Some(Duration::from_secs(5)));
                let input = pattern(rank, LEN);
                let mut out = vec![0; size * LEN];
                group.all_gather(&input, &mut out).unwrap();
                for (peer, bytes) in out.as_chunks::<LEN>().0.iter().enumerate() {
                    assert_eq!(bytes.as_slice(), pattern(peer, LEN));
                }
            });
            let expected = size * (size - 1) * 2 * if legacy { 1 } else { 2 };
            assert_eq!(fabric.steps(Stage::PostSend), expected);
            assert_eq!(fabric.steps(Stage::PostRecv), expected);
        }
    }
}

/// Exercise both direct lanes, their shared slots with the credit
/// pipeline, and odd payloads with unequal logical halves.
#[test]
fn streaming_pair_boundaries() {
    const SIZES: [usize; 18] = [
        0, 1, 1016, 4088, 4089, 4096, 4097, 8176, 16_376, 16_377, 16_384, 32_752, 32_760, 32_761,
        32_768, 32_769, 65_536, 65_537,
    ];
    for legacy in [false, true] {
        let fabric = Arc::new(Fabric::default());
        ring(2, 1).run_with(&fabric, offers(2, legacy), |rank, group| {
            group.set_timeout(Some(Duration::from_secs(5)));
            for len in SIZES {
                let input = pattern(rank, len);
                let mut out = vec![0; 2 * len];
                group
                    .all_gather_memory(&mut &input[..], &mut out[..])
                    .unwrap();
                for peer in 0..2 {
                    assert_eq!(&out[peer * len..][..len], pattern(peer, len));
                }
            }
        });
        // All non-empty cases here use a credit and data or two
        // halves, except for single-post direct exchanges.
        let per_rank: usize = SIZES
            .into_iter()
            .map(|len| match len {
                0 => 0,
                1..=FRAME_SIZE | 16_377..=32_760 if !legacy => 1,
                _ => 2,
            })
            .sum();
        assert_eq!(fabric.steps(Stage::PostSend), 2 * per_rank);
        assert_eq!(fabric.steps(Stage::PostRecv), 2 * per_rank);
    }
}

/// Verify offset order across schedule changes and abort on a late producer error.
fn check_streaming_pair(
    mapped: bool,
    window: StreamWindow,
    sizes: &'static [usize],
    failing_len: usize,
    fail_at: usize,
) {
    let mut fabric = Fabric::default();
    fabric.mapped = mapped;
    let ready = Barrier::new(2);
    let results = connect_ranks_on(
        &Arc::new(fabric),
        ring(2, 2),
        move |rank, config| with_abort_channel(rank, config).with_stream_window(window),
        move |rank, group| {
            let mut group = group.unwrap();
            group.set_timeout(Some(Duration::from_secs(5)));
            let mut io = Skew {
                rank,
                seen: vec![0; 2],
                fail_at: None,
                fail_consume: None,
            };
            assert_eq!(
                group.has_extended_stream_window(),
                window == StreamWindow::Extended
            );
            for &len in sizes {
                io.seen.fill(0);
                if rank == 1 && len == 2_097_120 {
                    thread::sleep(Duration::from_millis(5));
                }
                group.all_gather_with(len, &mut io).unwrap();
                assert_eq!(io.seen, [len; 2]);

                let mut sum = [1u32; 2];
                group.all_reduce_in_place(ReduceOp::Sum, &mut sum).unwrap();
                assert_eq!(sum, [2; 2]);
                if rank == 0 {
                    group.send(&[7], 1).unwrap();
                } else {
                    let mut byte = [0];
                    group.recv(&mut byte, 0).unwrap();
                    assert_eq!(byte, [7]);
                }
            }
            // Neither rank may still be in the preceding point-to-point call
            // when rank zero aborts.
            ready.wait();
            io.seen.fill(0);
            io.fail_at = (rank == 0).then_some(fail_at);
            let result = group.all_gather_with(failing_len, &mut io);
            assert!(group.check().is_err());
            assert_eq!(io.seen[1 - rank], 0);
            result
        },
    );
    std::assert_matches!(&results[0], Err(Error::Transfer(_)));
    std::assert_matches!(&results[1], Err(Error::Aborted(_)));
}

/// Unequal slices, a slow consumer and failure on the second lane.
#[test]
fn streaming_pair_skew_and_failure() {
    check_streaming_pair(
        false,
        StreamWindow::Standard,
        &[32_768, 1, 20_480, 65_537, 4097, 32_769],
        32_768,
        16_384,
    );
}

/// Reuse slots across small, preposted and rolling calls, then fail before the drain.
#[test]
fn streaming_window_reuse_and_abort() {
    for mapped in [false, true] {
        check_streaming_pair(
            mapped,
            StreamWindow::Extended,
            &[
                65_536, 65_537, 1_048_561, 2_097_120, 2_097_121, 3_145_681, 4_194_240, 4_194_241,
                1_048_577, 524_288,
            ],
            1_048_576,
            3 * 262_144,
        );
    }
}

/// Standard and extended peers cannot share the same streaming schedule.
#[test]
fn streaming_window_requires_agreement() {
    let results = connect_ranks(
        ring(2, 1),
        |rank, config| {
            if rank == 0 {
                config.with_stream_window(StreamWindow::Extended)
            } else {
                config
            }
        },
        |_, group| group.map(|_| ()),
    );
    for result in results {
        std::assert_matches!(result, Err(Error::Protocol(_)));
    }
}

/// A callback can fail after earlier slots have been delivered and reused.
#[test]
fn streaming_refill_callback_failure() {
    const WIDTH: usize = 256 * 1024 - 8;
    // When producing slice i, the preceding slice is still in flight.
    for (produce, consume, delivered) in [
        (Some(0), None, 0),
        (Some(WIDTH), None, 0),
        (Some(4 * WIDTH), None, 3),
        (Some(8 * WIDTH), None, 7),
        (None, Some((0, 4 * WIDTH)), 3),
        (None, Some((1, 4 * WIDTH)), 4),
        (None, Some((1, 8 * WIDTH)), 8),
    ] {
        let results = connect_ranks(
            ring(2, 1),
            |rank, config| {
                with_abort_channel(rank, config).with_stream_window(StreamWindow::Extended)
            },
            move |rank, group| {
                let mut group = group.unwrap();
                group.set_timeout(Some(Duration::from_secs(5)));
                let mut io = Skew {
                    rank,
                    seen: vec![0; 2],
                    fail_at: if rank == 0 { produce } else { None },
                    fail_consume: if rank == 0 { consume } else { None },
                };
                let result = group.all_gather_with(9 * WIDTH, &mut io);
                if result.is_err() {
                    assert!(group.check().is_err());
                }
                if rank == 0 {
                    assert_eq!(io.seen[1], delivered * WIDTH);
                }
                result
            },
        );
        std::assert_matches!(&results[0], Err(Error::Transfer(_)));
        if delivered == 8 {
            // The final send is already posted when the last consumer fails.
            std::assert_matches!(&results[1], Ok(()) | Err(Error::Aborted(_)));
        } else {
            std::assert_matches!(&results[1], Err(Error::Aborted(_)));
        }
    }
}

/// A missing slice must invalidate the exchange before any remote
/// callbacks, even when the next call has the same wire length.
#[test]
fn streaming_pair_checks_both_lanes_before_delivery() {
    for (len, lanes) in [
        (4096, 1),
        (4097, 2),
        (16_377, 1),
        (32_760, 1),
        (32_761, 2),
        (32_768, 2),
        (65_536, 2),
        (524_288, 2),
        (1_048_576, 4usize),
    ] {
        // Lose the last post on each active lane. Its successor arrives
        // in the next call. Intra-call losses are tested in the simulator.
        for lost in lanes.saturating_sub(1).max(1)..=lanes {
            let mut fabric = Fabric::default();
            fabric.mapped = len > 65_536;
            let fabric = Arc::new(fabric);
            fabric.drop_send("0/1/0", lost);
            let results = connect_ranks_on(
                &fabric,
                ring(2, 1),
                move |rank, config| {
                    let config = with_abort_channel(rank, config);
                    if len > 65_536 {
                        config.with_stream_window(StreamWindow::Extended)
                    } else {
                        config
                    }
                },
                move |rank, group| {
                    let mut group = group.unwrap();
                    group.set_timeout(Some(Duration::from_secs(5)));
                    let mut out = vec![0xee; 2 * len];
                    let first = group.all_gather_memory(&mut vec![1; len][..], &mut out[..]);
                    if rank == 1 {
                        assert!(out[..len].iter().all(|&b| b == 0xee));
                    }
                    let second = group.all_gather_memory(&mut vec![2; len][..], &mut out[..]);
                    (first, second)
                },
            );
            assert_eq!(fabric.pending_drops(), 0);
            std::assert_matches!(&results[0], (Ok(()), Err(Error::Aborted(_))));
            std::assert_matches!(&results[1],
                (Err(Error::Protocol(reason)), Err(Error::Failed(_))) if reason.contains("sequence"));
        }
    }
}

/// Without another exchange to expose the gap, the deadline must
/// terminate a missing final post without delivering half a result.
#[test]
fn streaming_pair_missing_last_post_times_out() {
    const LEN: usize = 32_768;
    let fabric = Arc::new(Fabric::default());
    fabric.drop_send("0/1/0", 2);
    let done = Barrier::new(2);
    let results = ring(2, 1).run_with(&fabric, local_all_gathers(2), move |rank, group| {
        group.set_timeout(Some(Duration::from_millis(300)));
        let mut out = vec![0xee; 2 * LEN];
        let result = group.all_gather_memory(&mut vec![1; LEN][..], &mut out[..]);
        done.wait();
        if rank == 1 {
            assert!(out[..LEN].iter().all(|&b| b == 0xee));
            assert!(group.check().is_err());
        }
        result
    });
    assert_eq!(fabric.pending_drops(), 0);
    assert!(results[0].is_ok());
    std::assert_matches!(&results[1], Err(Error::TimedOut(_)));
}

/// The second credit cannot unblock a send waiting for the first.
#[test]
fn sequence_checks_streaming_ring_credits() {
    let fabric = Arc::new(Fabric::default());
    fabric.drop_send("0/2/0", 1);
    let results = connect_ranks_on(&fabric, ring(3, 1), with_abort_channel, |_, group| {
        let mut group = group.unwrap();
        group.set_timeout(Some(Duration::from_secs(5)));
        group.all_gather_memory(&mut [0u8; 8192][..], &mut vec![0u8; 3 * 8192][..])
    });
    assert_eq!(fabric.pending_drops(), 0);
    std::assert_matches!(&results[2], Err(Error::Protocol(reason)) if reason.contains("sequence"));
}

/// A gap on a worker wire poisons the entire group.
#[test]
fn sequence_detects_a_missing_chunk_on_a_secondary_wire() {
    const LEN: usize = 3 * MAX_BUFFER_SIZE;
    let fabric = Arc::new(Fabric::default());
    fabric.drop_send("0/1/1", 1);
    let results = connect_ranks_on(&fabric, mesh(2, 2), with_abort_channel, |_, group| {
        let mut group = group.unwrap();
        group.set_timeout(Some(Duration::from_secs(5)));
        group.all_gather(&vec![1; LEN], &mut vec![0; 2 * LEN])
    });
    assert_eq!(fabric.pending_drops(), 0);
    std::assert_matches!(&results[1], Err(Error::Protocol(reason)) if reason.contains("sequence"));
}

/// Emulate the MLX setup exchanges and consume one full, untagged frame.
#[test]
fn legacy_barrier_keeps_the_entire_mlx_frame() {
    let fabric = Arc::new(Fabric::default());
    let mut gathers = local_all_gathers(2);
    let mut legacy = SideChannel::new(2, gathers.pop().unwrap());
    let channel = SideChannel::new(2, gathers.pop().unwrap());
    thread::scope(|scope| {
        scope.spawn(|| {
            let mut group = Group::new(
                &mut fabric.backend(),
                &mesh(2, 1).config(0),
                channel,
                SizeClasses::Enabled,
            )
            .unwrap();
            assert!(!group.is_sequenced());
            group.set_timeout(Some(Duration::from_secs(5)));
            group.send(&[0x5a; FRAME_SIZE], 1).unwrap();
        });

        let mut link = fabric.backend().open("legacy").unwrap();
        link.init().unwrap();
        let peers = legacy
            .all_gather_destinations(&[link.destination().unwrap(), Destination::NONE])
            .unwrap();
        link.connect(&peers[0][1]).unwrap();
        legacy.barrier().unwrap();
        link.post_recv(FakeLink::alloc(&[&link], FRAME_SIZE).unwrap(), 0)
            .unwrap();
        let start = Instant::now();
        while link
            .poll(1, |_, received| {
                let (buf, len) = received.unwrap();
                assert_eq!(len, FRAME_SIZE);
                assert_eq!(&*buf, &[0x5a; FRAME_SIZE]);
            })
            .unwrap()
            == 0
        {
            assert!(start.elapsed() < Duration::from_secs(5));
        }
    });
}

/// Older routed peers understand the topology marker and send zero at the barrier.
#[test]
fn routed_legacy_offer_keeps_old_chunk_boundaries() {
    let fabric = Arc::new(Fabric::default());
    thread::scope(|scope| {
        for (rank, gather) in offers(3, true).into_iter().enumerate() {
            let fabric = &fabric;
            scope.spawn(move || {
                let mut group = Group::new(
                    &mut fabric.backend(),
                    &routed_config(rank, 3, &[(0, 1), (1, 2)]),
                    SideChannel::new(3, gather),
                    SizeClasses::Enabled,
                )
                .unwrap();
                group.set_timeout(Some(Duration::from_secs(5)));
                assert!(!group.is_sequenced());
                match rank {
                    0 => group.send(&[9; 8193], 2).unwrap(),
                    1 => group.forward(0, 2, 8193).unwrap(),
                    _ => {
                        let mut out = [0; 8193];
                        group.recv(&mut out, 0).unwrap();
                        assert_eq!(out, [9; 8193]);
                    }
                }
            });
        }
    });
    // Legacy framing sends 8 KiB and one more frame over each hop.
    assert_eq!(fabric.steps(Stage::PostSend), 4);
}

/// A single zero offer must select legacy framing even on the other edges.
#[test]
fn sequence_negotiation_preserves_legacy_reduction_order() {
    for topology in [ring(3, 1), mesh(3, 1)] {
        let run = |legacy| {
            let gathers = offers(3, legacy);
            topology.run_with(&Arc::default(), gathers, move |rank, group| {
                assert_eq!(group.is_sequenced(), !legacy);
                group.set_timeout(Some(Duration::from_secs(5)));
                // Stay within the deterministic direct mesh reduction threshold.
                let count = if topology.ring { 24_576 } else { 8192 };
                let mut data = vec![[1e20_f32, 1.0, -1e20][rank]; count];
                group.all_reduce_in_place(ReduceOp::Sum, &mut data).unwrap();
                data.into_iter().map(f32::to_bits).collect::<Vec<_>>()
            })
        };
        assert_eq!(run(true), run(false));
    }
}

/// Equal signed zeros expose operand reversal. Include uneven halves
/// on both sides of the two-rank direction switch.
#[test]
fn sequenced_pair_preserves_ring_operands() {
    let run = |legacy| {
        ring(2, 1).run_with(&Arc::default(), offers(2, legacy), |rank, group| {
            group.set_timeout(Some(Duration::from_secs(5)));
            let mut results = Vec::new();
            for len in [2047, 2048, 2049, 4097, 8192] {
                let input = vec![[0.0_f32, -0.0][rank]; len];
                let mut out = vec![0.0_f32; len];
                group.all_reduce(ReduceOp::Max, &input, &mut out).unwrap();
                results.extend(out.into_iter().map(f32::to_bits));

                let mut data = input;
                group.all_reduce_in_place(ReduceOp::Min, &mut data).unwrap();
                results.extend(data.into_iter().map(f32::to_bits));
            }
            results
        })
    };
    assert_eq!(run(false), run(true));
}

/// Check the exact offer and confirmation bytes for every streaming mode.
#[test]
fn sequence_negotiation_requires_consensus() {
    use side_channel::{ALL_CLASSES, FRAME_ONLY, STREAM_WINDOW};

    let exchange = |offer, expected: [[u8; 4]; 2], replies: [[u8; 4]; 2]| {
        let mut rounds = expected.into_iter().zip(replies);
        let mut channel = SideChannel::new(2, move |src: &[u8], dst: &mut [u8]| {
            let (local, peer) = rounds.next().unwrap();
            assert_eq!(src, local);
            dst[..4].copy_from_slice(src);
            dst[4..].copy_from_slice(&peer);
            Ok(())
        });
        match offer {
            ALL_CLASSES => side_channel::negotiate(&mut channel, SizeClasses::Enabled),
            FRAME_ONLY => side_channel::negotiate(&mut channel, SizeClasses::FrameOnly),
            _ => side_channel::confirm(&mut channel, offer),
        }
    };

    let zero = [0; 4];
    for (offer, word) in [
        (ALL_CLASSES, *b"JS1S"),
        (FRAME_ONLY, *b"JS1F"),
        (STREAM_WINDOW, *b"JS1E"),
    ] {
        assert!(exchange(offer, [word, word], [word, word]).unwrap());
        assert!(!exchange(offer, [word, zero], [zero, zero]).unwrap());

        // A peer cannot change the outcome in the confirmation round.
        std::assert_matches!(
            exchange(offer, [word, word], [word, zero]),
            Err(Error::Protocol(_))
        );
        std::assert_matches!(
            exchange(offer, [word, zero], [zero, word]),
            Err(Error::Protocol(_))
        );
    }

    // Reject conflicting modes, unsupported versions and unknown offers.
    for (offer, peer) in [
        (ALL_CLASSES, FRAME_ONLY),
        (FRAME_ONLY, ALL_CLASSES),
        (ALL_CLASSES, STREAM_WINDOW),
        (STREAM_WINDOW, ALL_CLASSES),
        (FRAME_ONLY, STREAM_WINDOW),
        (STREAM_WINDOW, FRAME_ONLY),
        (ALL_CLASSES, *b"JS2S"),
        (STREAM_WINDOW, *b"JS2E"),
        (ALL_CLASSES, *b"JS1?"),
        (ALL_CLASSES, *b"????"),
    ] {
        std::assert_matches!(
            exchange(offer, [offer, zero], [peer, zero]),
            Err(Error::Protocol(_))
        );
    }
}

/// Two posts per edge are already in flight. Only the receiver on the
/// lossy edge should report a gap, even if the buffer is shared.
#[test]
fn sequence_checks_fanout_and_scatter_per_destination() {
    const LEN: usize = 2 * (FRAME_SIZE - 3 * 8);
    for scatter in [false, true] {
        let fabric = Arc::new(Fabric::default());
        fabric.drop_send("0/2/0", 1);
        let topology = Topology {
            classes: SizeClasses::FrameOnly,
            ..mesh(3, 1)
        };
        let results = topology.run_with(&fabric, local_all_gathers(3), move |_, group| {
            group.set_timeout(Some(Duration::from_secs(5)));
            if scatter {
                group.sum_scatter(&vec![1u8; LEN * 3], &mut [0u8; LEN])
            } else {
                group.all_gather(&[1; LEN], &mut vec![0; LEN * 3])
            }
        });
        assert_eq!(fabric.pending_drops(), 0);
        std::assert_matches!(&results[..], [Ok(()), Ok(()), Err(Error::Protocol(reason))] if reason.contains("sequence"));
    }
}

/// A mapped slot can grow back to its full class and shrink again.
#[test]
fn sequenced_mapped_slots_rejoin_their_own_tails() {
    for topology in [mesh(2, 1), ring(3, 1)] {
        let mut fabric = Fabric::default();
        fabric.mapped = true;
        topology.run_with(
            &Arc::new(fabric),
            local_all_gathers(topology.size),
            move |_, group| {
                group.set_timeout(Some(Duration::from_secs(5)));
                for len in [8192, 16376, 8193] {
                    let mut input = vec![7; len];
                    let mut out = vec![0; len * topology.size];
                    group
                        .all_gather_memory(&mut input[..], &mut out[..])
                        .unwrap();
                    assert!(out.iter().all(|&b| b == 7));
                }
            },
        );
    }
}

/// The widest mesh reserves a full word for every destination.
#[test]
fn sequenced_max_mesh_trailer_boundary() {
    let mut pool = Pool::<FakeLink>::default();
    pool.enable_sequences(MESH_MAX_PEERS, Some(MESH_MAX_PEERS - 1));
    let payload = MAX_BUFFER_SIZE - 8 * MESH_MAX_PEERS;
    for (len, posts) in [(payload, 1), (payload + 1, 2)] {
        let (_, capacity) = pool.framing(SizeClasses::Enabled, len, Schedule::Stream);
        assert_eq!(len.div_ceil(capacity), posts);
        assert_eq!(capacity % 8, 0);
    }
}
