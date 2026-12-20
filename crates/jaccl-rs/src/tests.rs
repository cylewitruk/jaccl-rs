//! Collectives across in-process ranks on fake links.

mod sequences;
#[cfg(feature = "sim")]
mod simulation;

use std::mem::MaybeUninit;
use std::net::TcpListener;
use std::sync::atomic::Ordering;
use std::sync::{Arc, Barrier, Mutex, mpsc};
use std::thread;
use std::time::{Duration, Instant};

use proptest::prelude::*;

use crate::config::Config;
use crate::element::{Bool, Element, ReduceOp};
use crate::error::Error;
use crate::fake::{Fabric, FakeLink, NEXT_RECV, Stage, local_all_gathers};
use crate::group::Group;
use crate::link::{Backend, Link as _, Pool};
use crate::routed::Plan;
use crate::side_channel::{self, AllGather, SideChannel, TcpAllGather};
use crate::wire::SizeClasses;
use crate::{Gather, Result as TransportResult};

#[derive(Clone, Copy, Debug)]
struct Topology {
    size: usize,
    wires: usize,
    ring: bool,
    classes: SizeClasses,
}

const fn mesh(size: usize, wires: usize) -> Topology {
    Topology {
        size,
        wires,
        ring: false,
        classes: SizeClasses::Enabled,
    }
}

const fn ring(size: usize, wires: usize) -> Topology {
    Topology {
        size,
        wires,
        ring: true,
        classes: SizeClasses::Enabled,
    }
}

impl Topology {
    fn config(self, rank: usize) -> Config {
        let devices = (0..self.size)
            .map(|src| {
                (0..self.size)
                    .map(|dst| {
                        if src == dst {
                            Vec::new()
                        } else {
                            (0..self.wires)
                                .map(|wire| format!("{src}/{dst}/{wire}"))
                                .collect()
                        }
                    })
                    .collect()
            })
            .collect();
        Config::new(rank, devices)
            .unwrap()
            .with_prefer_ring(self.ring)
    }

    /// Runs `f` on every rank of a fresh group; returns the results in
    /// rank order.
    fn run<T: Send + 'static>(
        self,
        f: impl Fn(usize, &mut Group<FakeLink>) -> T + Send + Sync + 'static,
    ) -> Vec<T> {
        let gathers = local_all_gathers(self.size);
        self.run_with(&Arc::new(Fabric::default()), gathers, f)
    }

    fn run_with<T: Send + 'static, A: AllGather + 'static>(
        self,
        fabric: &Arc<Fabric>,
        gathers: Vec<A>,
        f: impl Fn(usize, &mut Group<FakeLink>) -> T + Send + Sync + 'static,
    ) -> Vec<T> {
        let f = Arc::new(f);
        let handles: Vec<_> = gathers
            .into_iter()
            .enumerate()
            .map(|(rank, gather)| {
                let (fabric, f) = (Arc::clone(fabric), Arc::clone(&f));
                thread::spawn(move || {
                    let channel = SideChannel::new(self.size, gather);
                    let mut group = Group::new(
                        &mut fabric.backend(),
                        &self.config(rank),
                        channel,
                        self.classes,
                    )
                    .expect("group setup");
                    assert_eq!(group.is_ring(), self.ring);
                    assert_eq!((group.rank(), group.size()), (rank, self.size));
                    f(rank, &mut group)
                })
            })
            .collect();
        handles
            .into_iter()
            .map(|handle| handle.join().unwrap())
            .collect()
    }
}

/// Distinct, rank-dependent bytes.
fn pattern(rank: usize, len: usize) -> Vec<u8> {
    (0..len)
        .map(|i| u8::try_from((i * 131 + rank * 17 + i / 4096) % 251).unwrap())
        .collect()
}

fn values(rank: usize, len: usize) -> Vec<i64> {
    (0..len)
        .map(|i| i64::try_from((i * 7919 + rank * 104_729) % 1_000_003).unwrap() - 500_000)
        .collect()
}

/// Opaque application consumer that holds its first slot while peers progress.
struct Skew {
    rank: usize,
    seen: Vec<usize>,
    fail_at: Option<usize>,
    fail_consume: Option<(usize, usize)>,
}

impl Gather for Skew {
    fn produce(&mut self, offset: usize, slot: &mut [u8]) -> TransportResult<()> {
        if self.fail_at == Some(offset) {
            return Err(Error::InvalidArgument("producer failed".into()));
        }
        slot.fill((self.rank + offset / 4096).to_le_bytes()[0]);
        Ok(())
    }

    fn consume(&mut self, rank: usize, offset: usize, bytes: &[u8]) -> TransportResult<()> {
        if self.fail_consume == Some((rank, offset)) {
            return Err(Error::InvalidArgument("consumer failed".into()));
        }
        if self.rank == 1 && rank == 0 && offset == 0 {
            thread::sleep(Duration::from_millis(3));
        }
        assert_eq!(offset, self.seen[rank]);
        assert!(
            bytes
                .iter()
                .all(|&b| b == (rank + offset / 4096).to_le_bytes()[0])
        );
        self.seen[rank] += bytes.len();
        Ok(())
    }
}

/// Wrap credit slots repeatedly and reject further calls after a producer failure.
#[test]
fn streaming_skew_and_failure() {
    for mut topology in [ring(2, 1), ring(4, 1), mesh(3, 1)] {
        topology.classes = SizeClasses::FrameOnly;
        topology.run(move |rank, group| {
            group.set_timeout(Some(Duration::from_secs(5)));
            let mut io = Skew {
                rank,
                seen: vec![0; group.size()],
                fail_at: None,
                fail_consume: None,
            };
            for len in [0, 4096 * 15 + 1, 1, 4096] {
                io.seen.fill(0);
                group.all_gather_with(len, &mut io).unwrap();
                assert_eq!(io.seen, vec![len; group.size()]);
            }
            std::assert_matches!(
                group.all_gather_with(usize::MAX, &mut io),
                Err(Error::InvalidArgument(_))
            );
            group.check().unwrap();
            io.fail_at = Some(0);
            std::assert_matches!(group.all_gather_with(1, &mut io), Err(Error::Transfer(_)));
            assert!(group.check().is_err());
        });
    }
}

/// Slow rank, multiple wraps and a partial final slot followed by an
/// ordinary collective on the same connections.
#[test]
fn streaming_gather() {
    for topology in [mesh(2, 1), mesh(4, 2), ring(2, 1), ring(5, 2)] {
        topology.run(move |rank, group| {
            let len = 3 * 524_288 + 11;
            let mut input = pattern(rank, len);
            let mut output = vec![0; len * group.size()];
            assert!(
                group
                    .all_gather_memory(&mut input[..], &mut output[..len])
                    .is_err()
            );
            if rank == 1 {
                thread::sleep(Duration::from_millis(2));
            }
            group
                .all_gather_memory(&mut input[..], &mut output[..])
                .unwrap();
            for (peer, bytes) in output.chunks_exact(len).enumerate() {
                assert_eq!(bytes, pattern(peer, len));
            }
            group.barrier().unwrap();
        });
    }
}

fn check_all_gather(topology: Topology, len: usize) {
    let results = topology.run(move |rank, group| {
        let input = pattern(rank, len);
        let mut output = vec![0xaa; len * group.size()];
        group.all_gather(&input, &mut output).unwrap();
        output
    });
    let expected: Vec<u8> = (0..topology.size)
        .flat_map(|rank| pattern(rank, len))
        .collect();
    for (rank, output) in results.iter().enumerate() {
        assert!(
            *output == expected,
            "{topology:?} len {len}: rank {rank} gathered wrong bytes"
        );
    }
}

fn reference<T: Element>(op: ReduceOp, inputs: &[Vec<T>]) -> Vec<T> {
    let mut acc = inputs[0].clone();
    for input in &inputs[1..] {
        op.reduce_into(&mut acc, input);
    }
    acc
}

fn check_all_reduce(topology: Topology, len: usize, op: ReduceOp, in_place: bool) {
    let results = topology.run(move |rank, group| {
        let input = values(rank, len);
        if in_place {
            let mut data = input;
            group.all_reduce_in_place(op, &mut data).unwrap();
            data
        } else {
            let mut output = vec![0; len];
            group.all_reduce(op, &input, &mut output).unwrap();
            output
        }
    });
    let inputs: Vec<_> = (0..topology.size).map(|rank| values(rank, len)).collect();
    let expected = reference(op, &inputs);
    for (rank, output) in results.iter().enumerate() {
        assert!(
            *output == expected,
            "{topology:?} len {len} {op:?}: rank {rank} reduced wrongly"
        );
    }
}

fn check_sum_scatter(topology: Topology, count: usize) {
    let size = topology.size;
    let results = topology.run(move |rank, group| {
        let input = values(rank, count * size);
        let mut output = vec![0; count];
        group.sum_scatter(&input, &mut output).unwrap();
        output
    });
    let inputs: Vec<_> = (0..size).map(|rank| values(rank, count * size)).collect();
    let sum = reference(ReduceOp::Sum, &inputs);
    for (rank, output) in results.iter().enumerate() {
        assert_eq!(
            *output,
            sum[rank * count..][..count],
            "{topology:?} count {count}: rank {rank}"
        );
    }
}

/// Rank 0 sends to rank 1, then rank 1 back to rank 0.
fn check_send_recv(topology: Topology, len: usize) {
    let results = topology.run(move |rank, group| {
        let mut got = vec![0; len];
        if rank == 0 {
            group.send(&pattern(0, len), 1).unwrap();
            group.recv(&mut got, 1).unwrap();
        } else if rank == 1 {
            group.recv(&mut got, 0).unwrap();
            group.send(&pattern(1, len), 0).unwrap();
        }
        group.barrier().unwrap();
        got
    });
    assert!(
        results[0] == pattern(1, len) && results[1] == pattern(0, len),
        "{topology:?} len {len}"
    );
}

const KIB: usize = 1024;
const MIB: usize = 1024 * KIB;
/// Thunderbolt's message limit; larger collectives must be chunked.
const MAX_MESSAGE: usize = 16_773_120;

/// Mix initialized and uninitialized callers on the same wires. An odd
/// length exercises both pipeline reuse and a partial final frame.
#[test]
fn uninitialized_multi_wire_output() {
    for topology in [mesh(2, 2), ring(3, 2)] {
        topology.run(move |rank, group| {
            let len = 3 * MIB + 7;
            let input = pattern(rank, len);

            if rank == 0 {
                let mut out = vec![MaybeUninit::uninit(); len * topology.size];
                group.all_gather_uninit(&input, &mut out).unwrap();

                // SAFETY: successful all-gather initialized every rank's range.
                let bytes = unsafe { out.assume_init_ref() };
                for (peer, part) in bytes.chunks_exact(len).enumerate() {
                    assert_eq!(part, pattern(peer, len));
                }

                let mut reply = vec![MaybeUninit::uninit(); len];
                group.recv_uninit(&mut reply, 1).unwrap();
                // SAFETY: successful receive initialized the whole reply.
                assert_eq!(unsafe { reply.assume_init_ref() }, pattern(1, len));
            } else {
                let mut out = vec![0; len * topology.size];
                group.all_gather(&input, &mut out).unwrap();
                assert_eq!(&out[..len], pattern(0, len));

                if rank == 1 {
                    group.send(&input, 0).unwrap();
                }
            }
            group.barrier().unwrap();
        });
    }
}

#[test]
fn mesh_all_gather() {
    for len in [
        0,
        1,
        4095,
        4096,
        8193,
        64 * KIB,
        100_000,
        600 * KIB,
        3 * 512 * KIB,
    ] {
        check_all_gather(mesh(2, 1), len);
    }
    check_all_gather(mesh(3, 1), 70_000);
}

#[test]
fn mesh_all_gather_beyond_max_message_on_all_wires() {
    check_all_gather(mesh(2, 3), MAX_MESSAGE + 4097);
}

#[test]
fn mesh_all_reduce() {
    for len in [1, 511, 512, 5000, 70_001] {
        check_all_reduce(mesh(2, 1), len, ReduceOp::Sum, false);
    }
    check_all_reduce(mesh(2, 2), 200_000, ReduceOp::Max, true);
    check_all_reduce(mesh(3, 1), 1000, ReduceOp::Min, false);
}

/// Rank one is the right operand even when its destination is also its input.
#[test]
fn mesh_pair_preserves_operand_order() {
    for size in [2, 3, 4] {
        let topology = Topology {
            classes: SizeClasses::FrameOnly,
            ..mesh(size, 1)
        };
        topology.run(move |rank, group| {
            let nan = f32::from_bits(0x7fc0_0001);
            let rows = [
                [0.0, -0.0, nan, 2.0],
                [-0.0, 0.0, 1.0, nan],
                [nan, 1.0, -0.0, 0.0],
                [1.0, nan, 0.0, -0.0],
            ];
            // A single frame, then two full frames and a short tail.
            for repeats in [1, 513] {
                let inputs: Vec<_> = rows[..size].iter().map(|row| row.repeat(repeats)).collect();
                for op in [ReduceOp::Min, ReduceOp::Max] {
                    let expected = reference(op, &inputs);
                    let mut out = vec![0.0; expected.len()];
                    group.all_reduce(op, &inputs[rank], &mut out).unwrap();
                    let mut data = inputs[rank].clone();
                    group.all_reduce_in_place(op, &mut data).unwrap();
                    for ((a, b), want) in out.iter().zip(&data).zip(expected) {
                        assert_eq!(a.to_bits(), want.to_bits());
                        assert_eq!(b.to_bits(), want.to_bits());
                    }
                }
            }
        });
    }
}

/// Force each peer to arrive first at rank zero without relying on scheduling.
#[test]
fn mesh_reduction_order() {
    const LIMIT: usize = 32 * 1024 / size_of::<f32>();
    for (late, expected) in [(1, 0.0_f32), (2, 1.0_f32)] {
        let gate = Arc::new(Barrier::new(2));
        let results = mesh(3, 1).run(move |rank, group| {
            let order = || {
                if rank == 0 {
                    NEXT_RECV.set(Some(Arc::clone(&gate)));
                } else if rank == late {
                    gate.wait();
                }
            };
            // Adding one to 2^25 rounds away. Cancelling first preserves it.
            let value = [33_554_432.0_f32, -33_554_432.0, 1.0][rank];
            let mut shard = [0.0];
            order();
            group.sum_scatter(&[value; 3], &mut shard).unwrap();
            let mut direct = vec![value; LIMIT];
            order();
            group
                .all_reduce_in_place(ReduceOp::Sum, &mut direct)
                .unwrap();
            // Three equal shards followed by one element reduced in rank order.
            let input = vec![value; LIMIT + 2];
            let mut out = vec![0.0; input.len()];
            order();
            group.all_reduce(ReduceOp::Sum, &input, &mut out).unwrap();
            let mut in_place = input;
            order();
            group
                .all_reduce_in_place(ReduceOp::Sum, &mut in_place)
                .unwrap();
            (shard[0], direct, out, in_place)
        });
        assert_eq!(results[0].0.to_bits(), expected.to_bits());
        for (_, direct, out, in_place) in &results {
            assert!(direct.iter().all(|v| v.to_bits() == 1.0_f32.to_bits()));
            for (values, reference) in [(out, &results[0].2), (in_place, &results[0].3)] {
                assert_eq!(values, reference);
                assert_eq!(values[0].to_bits(), expected.to_bits());
                assert_eq!(values[LIMIT + 1].to_bits(), 1.0_f32.to_bits());
            }
        }
    }
}

#[test]
fn mesh_all_reduce_scatter_gather() {
    // Above 32 KiB per wire with more than two ranks, plus a tail.
    check_all_reduce(mesh(3, 1), 50_003, ReduceOp::Sum, false);
    check_all_reduce(mesh(4, 1), 40_002, ReduceOp::Max, true);
    check_all_reduce(mesh(3, 2), 70_000, ReduceOp::Sum, true);
}

#[test]
fn mesh_sum_scatter() {
    check_sum_scatter(mesh(2, 1), 1);
    check_sum_scatter(mesh(3, 1), 10_000);
    check_sum_scatter(mesh(2, 2), 70_000);
}

#[test]
fn mesh_send_recv() {
    for len in [0, 10, 4096, 1_000_000, 3 * 512 * KIB] {
        check_send_recv(mesh(2, 1), len);
    }
    check_send_recv(mesh(3, 2), 2 * MIB + 3);
}

#[test]
fn ring_all_gather() {
    for len in [1, 4097, 64 * KIB, 300_000, 6 * 512 * KIB] {
        check_all_gather(ring(2, 1), len);
    }
    check_all_gather(ring(3, 1), 50_001);
    check_all_gather(ring(4, 2), 123_457);
    check_all_gather(ring(3, 2), 5 * MIB + 3);
    // Fewer elements than wires leaves empty slices past each rank's chunk.
    for len in [1, 2, 3] {
        check_all_gather(ring(2, 2), len);
        check_all_gather(ring(3, 2), len);
    }
}

#[test]
fn ring_all_reduce() {
    // Single direction (small) and both directions (large).
    for len in [1, 3, 4096, 10_000] {
        check_all_reduce(ring(2, 1), len, ReduceOp::Sum, false);
    }
    for len in [1, 511, 4097, 8192] {
        check_all_reduce(ring(2, 1), len, ReduceOp::Min, true);
    }
    check_all_reduce(ring(2, 2), 8192, ReduceOp::Max, false);
    // More than 512 KiB per direction exercises the multi-step ring on two ranks.
    for in_place in [false, true] {
        check_all_reduce(ring(2, 1), 300_000, ReduceOp::Sum, in_place);
    }
    check_all_reduce(ring(3, 1), 100_001, ReduceOp::Sum, true);
    check_all_reduce(ring(4, 2), 77_777, ReduceOp::Max, false);
    check_all_reduce(ring(3, 2), 5, ReduceOp::Min, true);
}

/// Both passes reuse the same buffers even when one rank has an empty slice.
#[test]
fn ring_pair_reuses_both_passes() {
    ring(2, 1).run(|rank, group| {
        for len in [7, 1, 3] {
            let input = values(rank, len);
            let expected = reference(ReduceOp::Sum, &[values(0, len), values(1, len)]);
            let mut out = vec![0; len];
            group.all_reduce(ReduceOp::Sum, &input, &mut out).unwrap();
            assert_eq!(out, expected);
            let mut data = input;
            group.all_reduce_in_place(ReduceOp::Sum, &mut data).unwrap();
            assert_eq!(data, expected);
            group.barrier().unwrap();
        }
    });
}

#[test]
fn ring_sum_scatter() {
    check_sum_scatter(ring(2, 1), 7);
    check_sum_scatter(ring(3, 1), 20_000);
    check_sum_scatter(ring(4, 2), 30_000);
}

#[test]
fn ring_send_recv() {
    check_send_recv(ring(2, 1), 70_000);
    check_send_recv(ring(2, 1), 3 * 512 * KIB);
    check_send_recv(ring(2, 2), 1_000_001);
}

#[test]
fn ring_send_needs_a_neighbour() {
    ring(4, 1).run(|rank, group| {
        if rank == 0 {
            assert!(group.send(&[1], 2).is_err());
        }
    });
}

/// Count both allocations and per-link registrations for each size policy.
#[test]
fn only_active_classes_register_staging_buffers() {
    // Per class and wire, a three-rank mesh shares two sends across both
    // peers. Its other twelve buffers each belong to a single peer.
    for (shape, buffers, registrations) in [(mesh(3, 1), 14, 16), (ring(2, 1), 8, 8)] {
        for (classes, active) in [(SizeClasses::FrameOnly, 1), (SizeClasses::Enabled, 8)] {
            let fabric = Arc::new(Fabric::default());
            let topology = Topology { classes, ..shape };
            topology.run_with(&fabric, local_all_gathers(shape.size), |_, _| ());
            assert_eq!(fabric.steps(Stage::Alloc), shape.size * active * buffers);
            assert_eq!(
                fabric.alloc_registrations.load(Ordering::Relaxed),
                shape.size * active * registrations
            );
        }
    }
}

#[test]
fn frame_only_size_classes() {
    let pair = Topology {
        classes: SizeClasses::FrameOnly,
        ..mesh(2, 1)
    };
    check_all_gather(pair, 50_000);
    for size in [2, 3, 4] {
        for in_place in [false, true] {
            check_all_reduce(Topology { size, ..pair }, 3001, ReduceOp::Sum, in_place);
        }
    }
    for shape in [mesh(3, 1), ring(3, 1)] {
        let topology = Topology {
            classes: SizeClasses::FrameOnly,
            ..shape
        };
        check_all_gather(topology, 50_000);
        check_all_reduce(topology, 30_000, ReduceOp::Sum, false);
        check_sum_scatter(topology, 3001);
        check_send_recv(topology, 20_001);
    }
}

fn float_input(rank: usize, len: usize) -> Vec<f32> {
    (0..len)
        .map(|i| {
            #[allow(clippy::cast_precision_loss, reason = "test data")]
            let (x, scale) = ((i * (rank + 3)) as f32, 1.0 + rank as f32);
            x.sin() * 1e3 / scale
        })
        .collect()
}

/// Every rank ends with bitwise identical floats. Below 32 KiB per wire the
/// mesh reduces in rank order, so they equal the sequential reduction.
#[test]
fn mesh_float_sums_are_deterministic() {
    for (len, sequential) in [(4000, true), (20_000, false)] {
        let results = mesh(4, 1).run(move |rank, group| {
            let mut data = float_input(rank, len);
            group.all_reduce_in_place(ReduceOp::Sum, &mut data).unwrap();
            data
        });
        let bits = |data: &[f32]| data.iter().map(|x| x.to_bits()).collect::<Vec<_>>();
        assert!(
            results
                .windows(2)
                .all(|pair| bits(&pair[0]) == bits(&pair[1]))
        );
        if sequential {
            let expected = reference(
                ReduceOp::Sum,
                &(0..4)
                    .map(|rank| float_input(rank, len))
                    .collect::<Vec<_>>(),
            );
            assert_eq!(bits(&results[0]), bits(&expected));
        }
    }
}

#[test]
fn repeated_collectives_reuse_buffers() {
    mesh(2, 1).run(|rank, group| {
        for round in 0..20 {
            let len = 1 + round * 3000;
            let mut out = vec![0; 2 * len];
            group
                .all_gather(&pattern(rank + round, len), &mut out)
                .unwrap();
            assert_eq!(
                out[len * (1 - rank)..][..len],
                pattern(1 - rank + round, len)
            );
            group.barrier().unwrap();
        }
    });
}

#[test]
fn length_mismatches_are_rejected_without_failing_the_group() {
    mesh(2, 1).run(|_, group| {
        assert!(group.all_gather(&[1, 2], &mut [0; 3]).is_err());
        assert!(
            group
                .all_reduce(ReduceOp::Sum, &[1_i32], &mut [0; 2])
                .is_err()
        );
        group.barrier().unwrap();
    });
}

/// Group setup over JACCL's TCP side channel.
#[test]
fn setup_over_tcp() {
    let size = 3;
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let others: Vec<_> = (1..size)
        .map(|rank| {
            let addr = addr.clone();
            thread::spawn(move || TcpAllGather::connect(rank, size, &addr).unwrap())
        })
        .collect();
    let mut gathers = vec![TcpAllGather::serve(&listener, size).unwrap()];
    gathers.extend(others.into_iter().map(|handle| handle.join().unwrap()));
    let results = mesh(size, 1).run_with(&Arc::new(Fabric::default()), gathers, |rank, group| {
        let mut out = vec![0; 3 * 5];
        group.all_gather(&pattern(rank, 5), &mut out).unwrap();
        out
    });
    assert!(results.windows(2).all(|pair| pair[0] == pair[1]));
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(12))]

    #[test]
    fn all_gather_any_shape(size in 2_usize..5, wires in 1_usize..3, is_ring: bool, len in 0_usize..200_000) {
        let topology = if is_ring { ring(size, wires) } else { mesh(size, wires) };
        check_all_gather(topology, if is_ring { len.max(1) } else { len });
    }

    #[test]
    fn all_reduce_any_shape(size in 2_usize..5, wires in 1_usize..3, is_ring: bool, len in 1_usize..60_000, in_place: bool) {
        let topology = if is_ring { ring(size, wires) } else { mesh(size, wires) };
        check_all_reduce(topology, len, ReduceOp::Sum, in_place);
    }
}

#[test]
fn staging_zeroes_bytes_past_the_new_data() {
    let mut pool = Pool::<FakeLink>::default();
    let id = pool.push(Some(FakeLink::alloc(&[], 64).unwrap()));
    pool.stage(id, &[0xff_u8; 64]).unwrap();
    pool.stage(id, &[1_u8]).unwrap();
    let mut expected = [0_u8; 64];
    expected[0] = 1;
    assert_eq!(pool.view::<u8>(id, 64).unwrap(), expected);
    pool.stage::<u8>(id, &[]).unwrap();
    assert_eq!(pool.view::<u8>(id, 64).unwrap(), [0; 64]);
}

#[test]
fn staging_sends_booleans_as_zero_or_one() {
    let mut pool = Pool::<FakeLink>::default();
    let id = pool.push(Some(FakeLink::alloc(&[], 4).unwrap()));
    pool.stage(id, &[Bool(0), Bool(1), Bool(2), Bool(255)])
        .unwrap();
    assert_eq!(pool.view::<u8>(id, 4).unwrap(), [0, 1, 1, 1]);
}

/// A provider failure retains its cause and reports the full topology.
#[test]
fn fourth_link_failure_reports_collective_requirements() {
    /// Simulate a provider with space for three live queue pairs.
    struct Limited(Arc<Fabric>);

    impl Backend for Limited {
        type Link = FakeLink;

        fn open(&mut self, device: &str) -> crate::Result<FakeLink> {
            if self.0.live_links() == 3 {
                self.0.fail_next(Stage::Open);
            }
            self.0.backend().open(device)
        }
    }

    for (shape, name) in [(mesh(3, 2), "mesh"), (ring(2, 2), "ring")] {
        let fabric = Arc::new(Fabric::default());
        let side = SideChannel::new(shape.size, |_: &[u8], _: &mut [u8]| unreachable!());
        let result = Group::new(
            &mut Limited(Arc::clone(&fabric)),
            &shape.config(0),
            side,
            shape.classes,
        );
        let Err(err) = result else {
            panic!("the fourth link should fail");
        };
        let message = err.to_string();
        assert!(
            message.contains(&format!(
                "{name}, {} ranks, 2 wires, 4 queue pairs per rank",
                shape.size
            )),
            "{message}"
        );
        let Error::CollectiveSetup { source, .. } = err else {
            panic!("{message}")
        };
        std::assert_matches!(*source, Error::Transfer(reason) if reason.contains("Open"));
        assert_eq!(fabric.steps(Stage::Open), 4);
        assert_eq!(fabric.live_links(), 0);
    }
}

#[test]
fn connect_rejects_an_invalid_topology_before_waiting_for_peers() {
    let devices = Config::parse_devices("[[null, null], [null, null]]").unwrap();
    let config = Config::new(0, devices)
        .unwrap()
        .with_coordinator("127.0.0.1:0");
    let (tx, rx) = mpsc::channel();
    thread::spawn(move || {
        let fabric = Arc::new(Fabric::default());
        let group = Group::connect(&mut fabric.backend(), &config, SizeClasses::Enabled);
        tx.send(group.map(drop))
    });
    let result = rx
        .recv_timeout(Duration::from_secs(10))
        .expect("init waited for peers");
    std::assert_matches!(result, Err(Error::Config(_)));
}

/// A loopback coordinator address with a free port.
fn coordinator() -> String {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    listener.local_addr().unwrap().to_string()
}

/// Connects every rank of `topology` over TCP at a fresh coordinator, each
/// with its config adjusted by `configure`, and runs `f` on the result.
fn connect_ranks<T: Send + 'static>(
    topology: Topology,
    configure: impl Fn(usize, Config) -> Config + Send + Sync + 'static,
    f: impl Fn(usize, crate::Result<Group<FakeLink>>) -> T + Send + Sync + 'static,
) -> Vec<T> {
    connect_ranks_on(&Arc::default(), topology, configure, f)
}

/// Like [`connect_ranks`], with a fabric the caller can arm and inspect.
fn connect_ranks_on<T: Send + 'static>(
    fabric: &Arc<Fabric>,
    topology: Topology,
    configure: impl Fn(usize, Config) -> Config + Send + Sync + 'static,
    f: impl Fn(usize, crate::Result<Group<FakeLink>>) -> T + Send + Sync + 'static,
) -> Vec<T> {
    let addr = coordinator();
    let (configure, f) = (Arc::new(configure), Arc::new(f));
    let handles: Vec<_> = (0..topology.size)
        .map(|rank| {
            let (fabric, addr, configure, f) = (
                Arc::clone(fabric),
                addr.clone(),
                Arc::clone(&configure),
                Arc::clone(&f),
            );
            thread::spawn(move || {
                let config = configure(rank, topology.config(rank).with_coordinator(addr));
                f(
                    rank,
                    Group::connect(&mut fabric.backend(), &config, topology.classes),
                )
            })
        })
        .collect();
    handles
        .into_iter()
        .map(|handle| handle.join().unwrap())
        .collect()
}

fn with_abort_channel(_: usize, config: Config) -> Config {
    config
        .with_abort_channel(true)
        .with_setup_timeout(Some(Duration::from_secs(10)))
}

#[test]
fn a_timed_out_call_poisons_the_group() {
    let done = Arc::new(Barrier::new(2));
    let results = mesh(2, 1).run(move |rank, group| {
        let result = (rank == 0).then(|| {
            group.set_timeout(Some(Duration::from_millis(100)));
            let start = Instant::now();
            let first = group.all_gather(&[1; 64], &mut [0; 128]);
            let elapsed = start.elapsed();
            let later = group.barrier();
            (first, elapsed, later)
        });
        done.wait();
        result
    });
    let (first, elapsed, later) = results.into_iter().next().flatten().unwrap();
    std::assert_matches!(first, Err(Error::TimedOut(_)));
    assert!(elapsed < Duration::from_secs(5), "took {elapsed:?}");
    std::assert_matches!(later, Err(Error::TimedOut(_)));
}

#[test]
fn an_abort_wakes_a_blocked_call() {
    let done = Arc::new(Barrier::new(2));
    let results = mesh(2, 1).run(move |rank, group| {
        let result = (rank == 0).then(|| {
            let handle = group.abort_handle();
            thread::spawn(move || {
                thread::sleep(Duration::from_millis(50));
                handle.abort("watchdog");
            });
            group.all_gather(&[1; 64], &mut [0; 128])
        });
        done.wait();
        result
    });
    std::assert_matches!(
        results.into_iter().next().flatten(),
        Some(Err(Error::Aborted(reason))) if reason == "watchdog"
    );
}

#[test]
fn the_abort_channel_needs_the_tcp_side_channel() {
    let fabric = Arc::new(Fabric::default());
    let gather = local_all_gathers(2).into_iter().next().unwrap();
    let result = Group::new(
        &mut fabric.backend(),
        &mesh(2, 1).config(0).with_abort_channel(true),
        SideChannel::new(2, gather),
        SizeClasses::Enabled,
    );
    std::assert_matches!(result, Err(Error::InvalidArgument(_)));
}

#[test]
fn the_abort_channel_aborts_a_peer_blocked_in_a_collective() {
    let results = connect_ranks(mesh(2, 1), with_abort_channel, |rank, group| {
        let mut group = group.unwrap();
        if rank == 1 {
            thread::sleep(Duration::from_millis(50));
            group.abort_handle().abort("rank one gave up");
        }
        group.all_gather(&[1; 64], &mut [0; 128])
    });
    std::assert_matches!(
        &results[0],
        Err(Error::Aborted(reason)) if reason.contains("rank 1 aborted: rank one gave up")
    );
    std::assert_matches!(&results[1], Err(Error::Aborted(_)));
}

#[test]
fn rank_0_relays_an_abort_to_the_other_ranks() {
    let results = connect_ranks(mesh(3, 1), with_abort_channel, |rank, group| {
        let mut group = group.unwrap();
        if rank == 2 {
            thread::sleep(Duration::from_millis(50));
            group.abort_handle().abort("rank two gave up");
        }
        group.all_gather(&[1; 64], &mut [0; 192])
    });
    for result in &results {
        std::assert_matches!(result, Err(Error::Aborted(reason)) if reason.contains("rank two gave up"));
    }
}

#[test]
fn a_timeout_aborts_the_peers_too() {
    let results = connect_ranks(mesh(2, 1), with_abort_channel, |rank, group| {
        let mut group = group.unwrap();
        // Both wait for a message neither sends; only rank 0 has a timeout.
        if rank == 0 {
            group.set_timeout(Some(Duration::from_millis(100)));
        }
        group.recv(&mut [0; 64], 1 - rank)
    });
    std::assert_matches!(&results[0], Err(Error::TimedOut(_)));
    std::assert_matches!(&results[1], Err(Error::Aborted(_)));
}

/// The rank that received everything must still wait for its peer at close.
#[test]
fn silent_loss_in_all_gather_aborts_the_sender_at_close() {
    let fabric = Arc::new(Fabric::default());
    fabric.drop_send("0/1/0", 1);
    let results = connect_ranks_on(&fabric, mesh(2, 1), with_abort_channel, |rank, group| {
        let mut group = group.unwrap();
        group.set_timeout(Some(if rank == 1 {
            Duration::from_millis(250)
        } else {
            Duration::from_secs(5)
        }));
        let mut out = [0; 128];
        let call = group.all_gather(&[7; 64], &mut out);
        if rank == 0 {
            assert_eq!(out, [7; 128]);
        }
        (call, group.close())
    });
    assert_eq!(fabric.pending_drops(), 0);
    std::assert_matches!(&results[0], (Ok(()), Err(Error::Aborted(_))));
    std::assert_matches!(
        &results[1],
        (Err(Error::TimedOut(_)), Err(Error::TimedOut(_)))
    );
    assert_eq!(fabric.live_links(), 0);
}

/// A later, equal-size call must never fill a stale receive across a control barrier.
#[test]
fn silent_loss_stops_the_next_collective_at_the_control_barrier() {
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
                group.set_timeout(Some(if rank == receiver {
                    Duration::from_millis(250)
                } else {
                    Duration::from_secs(5)
                }));
                let mut out = [0; 128];
                let first = group.all_gather(&[1; 64], &mut out);
                let boundary = group.control_barrier();
                let next = group.all_gather(&[2; 64], &mut out);
                (first, boundary, next)
            },
        );
        assert_eq!(fabric.pending_drops(), 0);
        std::assert_matches!(
            &results[sender],
            (Ok(()), Err(Error::Aborted(_)), Err(Error::Aborted(_)))
        );
        std::assert_matches!(
            &results[receiver],
            (
                Err(Error::TimedOut(_)),
                Err(Error::TimedOut(_)),
                Err(Error::TimedOut(_))
            )
        );
        assert_eq!(fabric.live_links(), 0);
    }
}

/// Repeated control phases neither post UC data nor acknowledge a later close.
#[test]
fn control_barrier_repeats_before_close() {
    let fabric = Arc::new(Fabric::default());
    let results = connect_ranks_on(&fabric, mesh(3, 1), with_abort_channel, |_, group| {
        let mut group = group?;
        group.set_timeout(Some(Duration::from_secs(5)));
        for _ in 0..16 {
            group.control_barrier()?;
        }
        group.close()
    });
    for result in results {
        result.unwrap();
    }
    assert_eq!(fabric.steps(Stage::PostSend), 0);
}

/// Reject an unsupported barrier before posting, leaving normal calls usable.
#[test]
fn control_barrier_requires_the_abort_channel() {
    mesh(2, 1).run(|_, group| {
        std::assert_matches!(group.control_barrier(), Err(Error::InvalidArgument(_)));
        group.set_timeout(Some(Duration::from_secs(5)));
        group.barrier().unwrap();
    });
}

/// Neither a shutdown acknowledgement nor a barrier can stand in for the other.
#[test]
fn control_barrier_rejects_a_close() {
    let results = connect_ranks(mesh(2, 1), with_abort_channel, |rank, group| {
        let mut group = group?;
        group.set_timeout(Some(Duration::from_secs(5)));
        if rank == 0 {
            group.control_barrier()
        } else {
            group.close()
        }
    });
    std::assert_matches!(&results[0], Err(Error::Protocol(_)));
    std::assert_matches!(&results[1], Err(Error::Aborted(_)));
}

/// A control timeout sticks and wakes the rank waiting on the data link.
#[test]
fn control_barrier_timeout_aborts_a_missing_participant() {
    let results = connect_ranks(mesh(2, 1), with_abort_channel, |rank, group| {
        let mut group = group.unwrap();
        if rank == 0 {
            group.set_deadline(Some(Instant::now() + Duration::from_millis(100)));
            std::assert_matches!(group.control_barrier(), Err(Error::TimedOut(_)));
            group.set_deadline(None);
            group.check()
        } else {
            group.set_timeout(Some(Duration::from_secs(5)));
            group.recv(&mut [0; 64], 0)
        }
    });
    std::assert_matches!(&results[0], Err(Error::TimedOut(_)));
    std::assert_matches!(&results[1], Err(Error::Aborted(_)));
}

#[test]
fn closing_a_group_normally_does_not_abort_its_peers() {
    let closed = Arc::new(Barrier::new(2));
    let results = connect_ranks(mesh(2, 1), with_abort_channel, move |rank, group| {
        let mut group = group.unwrap();
        group.all_gather(&[1; 64], &mut [0; 128]).unwrap();
        if rank == 1 {
            drop(group);
            closed.wait();
            return Ok(());
        }
        closed.wait();
        thread::sleep(Duration::from_millis(100));
        group.check()
    });
    assert!(results.iter().all(Result::is_ok), "{results:?}");
}

#[test]
fn setup_times_out_without_peers() {
    let config = mesh(2, 1)
        .config(0)
        .with_coordinator(coordinator())
        .with_setup_timeout(Some(Duration::from_millis(200)));
    let fabric = Arc::new(Fabric::default());
    let start = Instant::now();
    let result = Group::connect(&mut fabric.backend(), &config, SizeClasses::Enabled);
    std::assert_matches!(result, Err(Error::TimedOut(_)));
    assert!(start.elapsed() < Duration::from_secs(5));
}

#[test]
fn the_abort_channel_needs_every_rank() {
    let results = connect_ranks(
        mesh(2, 1),
        |rank, config| {
            config
                .with_abort_channel(rank == 0)
                .with_setup_timeout(Some(Duration::from_millis(500)))
        },
        |_, group| group.map(drop),
    );
    assert!(results[0].is_err(), "{results:?}");
}

/// Rank-independent sparse configuration, with one simulated device per edge.
fn routed_config(rank: usize, size: usize, edges: &[(usize, usize)]) -> Config {
    let mut devices = vec![vec![vec![]; size]; size];
    for &(a, b) in edges {
        devices[a][b].push(format!("{a}-{b}"));
        devices[b][a].push(format!("{b}-{a}"));
    }
    Config::new(rank, devices).unwrap().with_routing(true)
}

/// Run every group operation over the same queues and reuse them after skew.
fn routed_case(size: usize, edges: &[(usize, usize)], classes: SizeClasses, len: usize) {
    let mut fabric = Fabric::default();
    // Per-edge fake arenas force a relay copy, while ordinary receive
    // buffers are registered for direct repost on every outgoing peer.
    fabric.mapped = classes == SizeClasses::FrameOnly;
    let fabric = Arc::new(fabric);
    thread::scope(|scope| {
        for (rank, gather) in local_all_gathers(size).into_iter().enumerate() {
            let fabric = Arc::clone(&fabric);
            scope.spawn(move || {
                let mut group = Group::new(
                    &mut fabric.backend(),
                    &routed_config(rank, size, edges),
                    SideChannel::new(size, gather),
                    classes,
                )
                .unwrap();
                group.set_timeout(Some(Duration::from_secs(8)));
                assert!(group.is_routed());
                assert!(group.forward(rank, (rank + 1) % size, 1).is_err());
                assert!(group.send(&[], size).is_err());
                let mut output = vec![0; size * len];
                let input = pattern(rank, len);
                group.all_gather(&input, &mut output).unwrap();
                for peer in 0..size {
                    assert_eq!(&output[peer * len..][..len], pattern(peer, len));
                }

                let mut storage = vec![MaybeUninit::uninit(); output.len()];
                group.all_gather_uninit(&input, &mut storage).unwrap();
                // SAFETY: the routed gather initialized each rank's range.
                assert_eq!(unsafe { storage.assume_init_ref() }, output);

                let mut io = Skew {
                    rank,
                    seen: vec![0; size],
                    fail_at: None,
                    fail_consume: None,
                };
                group.all_gather_with(len, &mut io).unwrap();
                assert_eq!(io.seen, vec![len; size]);

                for (src, dst) in [(0, size - 1), (size - 1, 0), (1, 0)] {
                    if rank == src {
                        group.send(&input, dst).unwrap();
                    } else if rank == dst {
                        let mut received = vec![MaybeUninit::uninit(); len];
                        group.recv_uninit(&mut received, src).unwrap();
                        // SAFETY: the final hop wrote the complete payload.
                        assert_eq!(unsafe { received.assume_init_ref() }, pattern(src, len));
                    } else {
                        group.forward(src, dst, len).unwrap();
                    }
                }
                group.barrier().unwrap();
                let count = len.div_ceil(8);
                let mut result = vec![0; count];
                let inputs: Vec<_> = (0..size).map(|p| values(p, count)).collect();
                for op in [ReduceOp::Sum, ReduceOp::Min, ReduceOp::Max] {
                    group.all_reduce(op, &inputs[rank], &mut result).unwrap();
                    assert_eq!(result, reference(op, &inputs));
                }
                // IEEE max picks the right operand on ties. Both halves
                // of a split reduction must agree on the sign of zero.
                let mut zero = [if rank % 2 == 0 { 0.0_f32 } else { -0.0_f32 }];
                group.all_reduce_in_place(ReduceOp::Max, &mut zero).unwrap();
                let mut signs = vec![0; size];
                group
                    .all_gather(&[u8::from(zero[0].is_sign_negative())], &mut signs)
                    .unwrap();
                assert!(signs.iter().all(|&s| s == signs[0]));
                if size == 2 {
                    assert_eq!(signs[0], 1);
                }
                let mut bools = [Bool(42); 3];
                group
                    .all_reduce_in_place(ReduceOp::Max, &mut bools)
                    .unwrap();
                assert_eq!(bools, [Bool(1); 3]);
                let shards: Vec<_> = (0..size).map(|p| values(p, count * size)).collect();
                group.sum_scatter(&shards[rank], &mut result).unwrap();
                assert_eq!(
                    result,
                    &reference(ReduceOp::Sum, &shards)[rank * count..][..count]
                );
                group.barrier().unwrap();

                // Even a producer argument error is fatal after entering a gather.
                io.fail_at = Some(0);
                std::assert_matches!(group.all_gather_with(1, &mut io), Err(Error::Transfer(_)));
                assert!(group.check().is_err());
            });
        }
    });
}

/// Lines, a congested branch and a diamond with equal-cost paths.
#[test]
fn routed_collectives() {
    let star: Vec<_> = (1..10).map(|p| (0, p)).collect();
    routed_case(10, &star, SizeClasses::FrameOnly, 4097);
    routed_case(3, &[(0, 1), (1, 2), (2, 0)], SizeClasses::Enabled, 65_535);
    routed_case(
        6,
        &[(0, 1), (1, 2), (2, 3), (3, 4), (4, 5), (5, 0)],
        SizeClasses::FrameOnly,
        65_537,
    );
    let branch = [(0, 1), (1, 2), (1, 3), (3, 4), (3, 5)];
    assert!((0..6).any(|rank| Plan::new(&routed_config(rank, 6, &branch)).unwrap().saved > 0));
    routed_case(2, &[(0, 1)], SizeClasses::FrameOnly, 0);
    routed_case(
        4,
        &[(0, 1), (1, 2), (2, 3)],
        SizeClasses::Enabled,
        1_048_593,
    );
    routed_case(6, &branch, SizeClasses::FrameOnly, 20_577);
    routed_case(
        5,
        &[(0, 2), (0, 1), (1, 3), (2, 3), (3, 4)],
        SizeClasses::Enabled,
        8193,
    );
}

/// Reject an invalid graph before any transport operation.
#[test]
fn routed_rejects_bad_edges() {
    for edges in [&[(0, 1)][..], &[(0, 1), (1, 2), (2, 2)][..]] {
        assert!(Plan::new(&routed_config(0, 3, edges)).is_err());
    }
    let one_way = Config::new(
        0,
        vec![vec![vec![], vec!["x".into()]], vec![vec![], vec![]]],
    )
    .unwrap();
    assert!(Plan::new(&one_way).is_err());
}

/// Reject mixed framing or opt-in at the first side-channel exchange.
#[test]
fn routed_setup_must_agree() {
    for routed_rank in [Some(0), Some(1), None] {
        let fabric = Arc::new(Fabric::default());
        thread::scope(|scope| {
            for (rank, gather) in local_all_gathers(2).into_iter().enumerate() {
                let fabric = Arc::clone(&fabric);
                scope.spawn(move || {
                    let config = mesh(2, 1)
                        .config(rank)
                        .with_routing(routed_rank.is_none_or(|r| r == rank));
                    let classes = if rank == 0 {
                        SizeClasses::FrameOnly
                    } else {
                        SizeClasses::Enabled
                    };
                    std::assert_matches!(
                        Group::new(
                            &mut fabric.backend(),
                            &config,
                            SideChannel::new(2, gather),
                            classes
                        ),
                        Err(Error::Protocol(_))
                    );
                });
            }
        });
    }
}

/// A missing sender cannot leave a relay spinning past the deadline.
#[test]
fn routed_forward_timeout() {
    let fabric = Arc::new(Fabric::default());
    let done = Barrier::new(3);
    thread::scope(|scope| {
        for (rank, gather) in local_all_gathers(3).into_iter().enumerate() {
            let fabric = Arc::clone(&fabric);
            let done = &done;
            scope.spawn(move || {
                let config = routed_config(rank, 3, &[(0, 1), (1, 2)]);
                let mut group = Group::new(
                    &mut fabric.backend(),
                    &config,
                    SideChannel::new(3, gather),
                    SizeClasses::FrameOnly,
                )
                .unwrap();
                if rank == 1 {
                    group.set_timeout(Some(Duration::from_millis(50)));
                    let result = group.forward(0, 2, 65537);
                    done.wait();
                    std::assert_matches!(result, Err(Error::TimedOut(_)));
                    assert!(group.check().is_err());
                } else {
                    done.wait();
                }
            });
        }
    });
}

/// The same shutdown protocol works with independent control sockets or
/// framed abort watchers, including several ranks connected to a coordinator.
#[test]
fn close_after_collectives() {
    for abort in [false, true] {
        for (topology, routed) in [
            (mesh(2, 1), false),
            (mesh(3, 1), false),
            (ring(3, 2), false),
            (mesh(3, 1), true),
        ] {
            let results = connect_ranks(
                topology,
                move |_, config| {
                    config
                        .with_routing(routed)
                        .with_abort_channel(abort)
                        .with_setup_timeout(Some(Duration::from_secs(5)))
                },
                |rank, group| -> TransportResult<_> {
                    let mut group = group?;
                    group.set_timeout(Some(Duration::from_secs(5)));
                    let handle = group.abort_handle();
                    group.barrier()?;

                    let data = pattern(0, 65_537);
                    if rank == 0 {
                        group.send(&data, 1)?;
                    } else if rank == 1 {
                        let mut out = vec![0; data.len()];
                        group.recv(&mut out, 0)?;
                        assert_eq!(out, data);
                    }
                    group.close()?;
                    Ok(handle)
                },
            );
            for result in results {
                result.unwrap().check().unwrap();
            }
        }
    }
}

/// A normal drop never serves as a remote completion acknowledgement.
#[test]
fn close_rejects_missing_peer() {
    for abort in [false, true] {
        for missing in 0..3 {
            let results = connect_ranks(
                mesh(3, 1),
                move |_, config| config.with_abort_channel(abort),
                move |rank, group| {
                    let mut group = group?;
                    group.set_timeout(Some(Duration::from_secs(3)));
                    group.barrier()?;
                    if rank == missing {
                        return Ok(());
                    }
                    group.close()
                },
            );
            for (rank, result) in results.into_iter().enumerate() {
                assert_eq!(result.is_ok(), rank == missing, "{rank}: {result:?}");
            }
        }
    }
}

/// Hold a live peer outside close until the other rank's deadline expires.
#[test]
fn close_obeys_deadline() {
    for abort in [false, true] {
        let (finished, wait) = mpsc::channel();
        let wait = Mutex::new(wait);
        let results = connect_ranks(
            mesh(2, 1),
            move |_, config| config.with_abort_channel(abort),
            move |rank, group| {
                let mut group = group.unwrap();
                if rank == 0 {
                    group.set_timeout(Some(Duration::from_secs(10)));
                    group.set_deadline(Some(Instant::now() + Duration::from_millis(100)));
                    let result = group.close();
                    finished.send(()).unwrap();
                    result
                } else {
                    wait.lock()
                        .unwrap()
                        .recv_timeout(Duration::from_secs(5))
                        .unwrap();
                    drop(group);
                    Ok(())
                }
            },
        );
        std::assert_matches!(&results[0], Err(Error::TimedOut(_)));
    }
}

/// An abort handle must wake an outstanding control read even with no
/// deadline. Keep the peer alive until the call has returned.
#[test]
fn abort_wakes_group_control_waits() {
    for (abort, barrier) in [(false, false), (true, false), (true, true)] {
        let (finished, wait) = mpsc::channel();
        let wait = Mutex::new(wait);
        let results = connect_ranks(
            mesh(2, 1),
            move |_, config| config.with_abort_channel(abort),
            move |rank, group| {
                let mut group = group.unwrap();
                if rank == 1 {
                    wait.lock()
                        .unwrap()
                        .recv_timeout(Duration::from_secs(5))
                        .unwrap();
                    drop(group);
                    return Ok(());
                }
                let handle = group.abort_handle();
                let watchdog = thread::spawn(move || {
                    thread::sleep(Duration::from_millis(150));
                    handle.abort("cancel control wait");
                });
                let result = if barrier {
                    group.control_barrier()
                } else {
                    group.close()
                };
                finished.send(()).unwrap();
                watchdog.join().unwrap();
                result
            },
        );
        std::assert_matches!(&results[0], Err(Error::Aborted(_)));
    }
}

/// Check both release orders with the same fake transport. Rank zero
/// retires its endpoint first, while rank one keeps its endpoint live.
#[test]
fn close_orders_release_around_peer_acknowledgements() {
    let fabric = Arc::new(Fabric::default());
    let handles: Vec<_> = local_all_gathers(2)
        .into_iter()
        .enumerate()
        .map(|(rank, mut gather)| {
            let fabric = Arc::clone(&fabric);
            thread::spawn(move || {
                let view = Arc::clone(&fabric);
                let (trace, observed) = mpsc::channel();
                let after_release = if rank == 0 {
                    side_channel::RELEASED
                } else {
                    side_channel::CLOSED
                };
                let channel = SideChannel::new(2, move |src: &[u8], dst: &mut [u8]| {
                    if src == i32::from(side_channel::FINISHED).to_le_bytes()
                        || src == i32::from(after_release).to_le_bytes()
                    {
                        trace.send(view.live_links()).unwrap();
                    }
                    gather.all_gather(src, dst)
                });

                let topology = mesh(2, 1);
                let group = Group::new(
                    &mut fabric.backend(),
                    &topology.config(rank),
                    channel,
                    topology.classes,
                )
                .unwrap();

                group.close_in_order(rank == 0).unwrap();

                assert_eq!(fabric.live_links(), 0);
                assert_eq!(observed.try_iter().collect::<Vec<_>>(), [2, 1 - rank]);
            })
        })
        .collect();
    for handle in handles {
        handle.join().unwrap();
    }
}
