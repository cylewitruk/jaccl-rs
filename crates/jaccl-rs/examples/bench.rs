//! Times collectives (median, min and max of many iterations after warm-up) for comparison
//! with `examples/mlx_bench.py`. Same environment as `examples/smoke.rs`.

use std::error::Error;
use std::time::{Duration, Instant};

use jaccl_rs::{Config, ReduceOp};

/// Per-rank sizes in bytes.
const SIZES: [usize; 7] = [
    4 << 10,
    64 << 10,
    512 << 10,
    4 << 20,
    16 << 20,
    32 << 20,
    64 << 20,
];
const WARMUP: usize = 3;

fn iters(len: usize) -> usize {
    ((256 << 20) / len).clamp(5, 200)
}

#[allow(clippy::cast_precision_loss, reason = "reporting")]
fn report(name: &str, len: usize, mut samples: Vec<Duration>) {
    samples.sort();
    let time = samples[samples.len() / 2];
    let us = |d: Duration| d.as_secs_f64() * 1e6;
    println!(
        "{name:<12} {len:>10} B  {:>10.1} us  {:>7.2} GB/s  (min {:.1} us, max {:.1} us)",
        us(time),
        len as f64 / time.as_secs_f64() / 1e9,
        us(samples[0]),
        us(samples[samples.len() - 1])
    );
}

fn main() -> Result<(), Box<dyn Error>> {
    let mut group = jaccl_rs::init(&Config::from_env()?)?;
    let size = group.size();
    let rank = group.rank();
    for len in SIZES {
        let input = vec![u8::try_from(rank).unwrap_or(0); len];
        let mut out = vec![0; len * size];
        group.barrier()?;
        let samples = (0..WARMUP + iters(len))
            .map(|_| {
                let start = Instant::now();
                group.all_gather(&input, &mut out).map(|()| start.elapsed())
            })
            .collect::<Result<Vec<_>, _>>()?;
        if rank == 0 {
            report("all_gather", len, samples[WARMUP..].to_vec());
        }
    }
    for len in SIZES {
        let mut data = vec![1.0_f32; len / 4];
        group.barrier()?;
        let samples = (0..WARMUP + iters(len))
            .map(|_| {
                let start = Instant::now();
                group
                    .all_reduce_in_place(ReduceOp::Sum, &mut data)
                    .map(|()| start.elapsed())
            })
            .collect::<Result<Vec<_>, _>>()?;
        if rank == 0 {
            report("all_sum f32", len, samples[WARMUP..].to_vec());
        }
    }
    Ok(())
}
