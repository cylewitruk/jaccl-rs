//! Collectives across in-process ranks on fake links.

use std::net::TcpListener;
use std::sync::{Arc, mpsc};
use std::thread;
use std::time::Duration;

use proptest::prelude::*;

use crate::config::Config;
use crate::element::{Bool, Element, ReduceOp};
use crate::error::Error;
use crate::fake::{Fabric, FakeLink, local_all_gathers};
use crate::group::Group;
use crate::link::{Link as _, Pool};
use crate::side_channel::{AllGather, SideChannel, TcpAllGather};
use crate::wire::SizeClasses;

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
                                .map(|wire| format!("rdma_en{wire}"))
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
        self.run_with(gathers, f)
    }

    fn run_with<T: Send + 'static, A: AllGather + 'static>(
        self,
        gathers: Vec<A>,
        f: impl Fn(usize, &mut Group<FakeLink>) -> T + Send + Sync + 'static,
    ) -> Vec<T> {
        let fabric = Arc::new(Fabric::default());
        let f = Arc::new(f);
        let handles: Vec<_> = gathers
            .into_iter()
            .enumerate()
            .map(|(rank, gather)| {
                let (fabric, f) = (Arc::clone(&fabric), Arc::clone(&f));
                thread::spawn(move || {
                    let channel = SideChannel::new(self.size, gather);
                    let mut group = Group::new(
                        &mut fabric.backend(),
                        &self.config(rank),
                        channel,
                        self.classes,
                    )
                    .expect("group setup");
                    assert_eq!(matches!(group, Group::Ring(_)), self.ring);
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

#[test]
fn mesh_all_gather() {
    for len in [0, 1, 4095, 4096, 8193, 100_000, 600 * KIB, 3 * 512 * KIB] {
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
    for len in [1, 4097, 300_000, 6 * 512 * KIB] {
        check_all_gather(ring(2, 1), len);
    }
    check_all_gather(ring(3, 1), 50_001);
    check_all_gather(ring(4, 2), 123_457);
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
    check_all_reduce(ring(3, 1), 100_001, ReduceOp::Sum, true);
    check_all_reduce(ring(4, 2), 77_777, ReduceOp::Max, false);
    check_all_reduce(ring(3, 2), 5, ReduceOp::Min, true);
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

#[test]
fn frame_only_size_classes() {
    let topology = Topology {
        classes: SizeClasses::FrameOnly,
        ..mesh(2, 1)
    };
    check_all_gather(topology, 50_000);
    check_all_reduce(topology, 3000, ReduceOp::Sum, true);
    let topology = Topology {
        classes: SizeClasses::FrameOnly,
        ..ring(3, 1)
    };
    check_all_reduce(topology, 30_000, ReduceOp::Sum, false);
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
    let results = mesh(size, 1).run_with(gathers, |rank, group| {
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

#[test]
fn init_rejects_an_invalid_topology_before_waiting_for_peers() {
    let devices = Config::parse_devices("[[null, null], [null, null]]").unwrap();
    let config = Config::new(0, devices)
        .unwrap()
        .with_coordinator("127.0.0.1:0");
    let (tx, rx) = mpsc::channel();
    thread::spawn(move || tx.send(crate::init(&config).map(drop)));
    let result = rx
        .recv_timeout(Duration::from_secs(10))
        .expect("init waited for peers");
    std::assert_matches!(result, Err(Error::Config(_)));
}
