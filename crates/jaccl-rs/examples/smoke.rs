//! Runs a fixed sequence of collectives and verifies the results, against
//! other jaccl-rs ranks or MLX ranks running `examples/mlx_peer.py`.
//!
//! ```text
//! MLX_RANK=0 MLX_IBV_DEVICES=devices.json MLX_JACCL_COORDINATOR=10.0.0.1:12345 \
//!     cargo run --release --example smoke
//! ```
//!
//! Every rank must run the same sequence; set `MLX_JACCL_RING=1` on all of
//! them for a ring.

use std::error::Error;
use std::time::Instant;

use jaccl_rs::{Config, Group, ReduceOp};

/// All-gather sizes in bytes: below, at and above every framing boundary,
/// and beyond Thunderbolt's 16,773,120-byte message limit.
const GATHER_SIZES: [usize; 7] = [1, 4095, 4096, 65_537, 524_288, 16_773_121, 40_000_000];
const REDUCE_LEN: usize = 1_000_003;
const P2P_LEN: usize = 3_000_001;

/// Byte `i` of rank `rank`'s pattern (matches `mlx_peer.py`).
fn pattern(rank: usize, len: usize) -> Vec<u8> {
    (0..len)
        .map(|i| u8::try_from((i * 131 + rank * 17 + i / 4096) % 251).expect("below 251"))
        .collect()
}

fn values(rank: usize) -> Vec<i64> {
    (0..REDUCE_LEN)
        .map(|i| i64::try_from((i * 7919 + rank * 104_729) % 1_000_003).expect("small") - 500_000)
        .collect()
}

#[allow(clippy::cast_precision_loss, reason = "test data")]
fn floats(rank: usize) -> Vec<f32> {
    (0..REDUCE_LEN)
        .map(|i| ((i % 1000) as f32) * 0.25 + rank as f32)
        .collect()
}

fn check(name: &str, ok: bool, start: Instant) -> Result<(), String> {
    println!(
        "{name}: {} in {:?}",
        if ok { "ok" } else { "MISMATCH" },
        start.elapsed()
    );
    if ok {
        Ok(())
    } else {
        Err(format!("{name} mismatch"))
    }
}

fn run(group: &mut Group) -> Result<(), Box<dyn Error>> {
    let (rank, size) = (group.rank(), group.size());
    for len in GATHER_SIZES {
        let start = Instant::now();
        let mut out = vec![0; len * size];
        group.all_gather(&pattern(rank, len), &mut out)?;
        let expected: Vec<u8> = (0..size).flat_map(|r| pattern(r, len)).collect();
        check(&format!("all_gather {len} B"), out == expected, start)?;
    }

    let start = Instant::now();
    let mut sums = values(rank);
    group.all_reduce_in_place(ReduceOp::Sum, &mut sums)?;
    let mut expected = values(0);
    for r in 1..size {
        ReduceOp::Sum.reduce_into(&mut expected, &values(r));
    }
    check("all_sum i64", sums == expected, start)?;

    let start = Instant::now();
    let mut sums = vec![0.0; REDUCE_LEN];
    group.all_reduce(ReduceOp::Sum, &floats(rank), &mut sums)?;
    let mut expected = floats(0);
    for r in 1..size {
        ReduceOp::Sum.reduce_into(&mut expected, &floats(r));
    }
    let bits = |data: &[f32]| data.iter().map(|x| x.to_bits()).collect::<Vec<_>>();
    check("all_sum f32", bits(&sums) == bits(&expected), start)?;

    if size >= 2 && rank < 2 {
        let start = Instant::now();
        let peer = 1 - rank;
        let mut got = vec![0; P2P_LEN];
        if rank == 0 {
            group.send(&pattern(0, P2P_LEN), peer)?;
            group.recv(&mut got, peer)?;
        } else {
            group.recv(&mut got, peer)?;
            group.send(&pattern(1, P2P_LEN), peer)?;
        }
        check("send/recv", got == pattern(peer, P2P_LEN), start)?;
    }

    group.barrier()?;
    println!("rank {rank}: all checks passed");
    Ok(())
}

fn main() -> Result<(), Box<dyn Error>> {
    let config = Config::from_env()?;
    let mut group = jaccl_rs::init(&config)?;
    println!(
        "rank {} of {}: {}",
        group.rank(),
        group.size(),
        if matches!(group, Group::Ring(_)) {
            "ring"
        } else {
            "mesh"
        }
    );
    run(&mut group)
}
