//! Compare registered forwarding against receive/copy/send on a line.
//! Number ranks in cable order. A two-rank run also supports an ordinary mesh.

#[path = "support/pattern.rs"]
mod pattern;
#[path = "support/provider.rs"]
mod provider;
#[path = "support/stats.rs"]
mod stats;

use std::time::{Duration, Instant};

use jaccl_rs::{Config, Group, ReduceOp, Result, SizeClasses};

/// Bounce one message between endpoints, optionally taking an application copy.
fn bounce(group: &mut Group, input: &[u8], scratch: &mut [u8], staged: bool) -> Result<()> {
    let rank = group.rank();
    let last = group.size() - 1;
    if rank == 0 {
        group.send(input, if staged { 1 } else { last })?;
        group.recv(scratch, if staged { 1 } else { last })?;
    } else if rank == last {
        let peer = if staged { rank - 1 } else { 0 };
        group.recv(scratch, peer)?;
        group.send(scratch, peer)?;
    } else if staged {
        group.recv(scratch, rank - 1)?;
        group.send(scratch, rank + 1)?;
        group.recv(scratch, rank + 1)?;
        group.send(scratch, rank - 1)?;
    } else {
        group.forward(0, last, input.len())?;
        group.forward(last, 0, input.len())?;
    }
    Ok(())
}

/// Report rank zero's elapsed time. Validation and synchronization are untimed.
fn sample(
    group: &mut Group,
    name: &str,
    len: usize,
    mut call: impl FnMut(&mut Group) -> Result<()>,
) -> Result<()> {
    let mut times = Vec::with_capacity(64);
    group.barrier()?;
    for i in 0..72 {
        let start = Instant::now();
        call(group)?;
        if i >= 8 {
            times.push(start.elapsed().as_secs_f64() * 1e6);
        }
    }
    group.barrier()?;
    if group.rank() == 0 {
        let median = stats::median(&mut times);
        println!(
            "{name} bytes={len} p50_us={median:.2} p95_us={:.2}",
            times[60]
        );
    }
    Ok(())
}

/// Exercise traffic from every source and both relay directions.
fn main() -> std::result::Result<(), Box<dyn std::error::Error>> {
    let timeout = Some(Duration::from_secs(8));
    let config = Config::from_env()?.with_setup_timeout(timeout);
    let mut group = Group::connect(&mut provider::provider()?, &config, SizeClasses::detect())?;
    group.set_timeout(timeout);
    let rank = group.rank();
    let size = group.size();
    for len in [2048, 8192, 32768, 131_072] {
        let mut data = pattern::pattern(rank, len);
        let mut gathered = vec![0; len * size];
        let mut reduced = vec![0_u32; len / 4];
        let input = vec![u32::try_from(rank + 1)?; len / 4];
        for staged in [true, false] {
            if staged && size == 2 {
                continue;
            }
            let mut scratch = vec![0; len];
            let name = if staged { "staged_rtt" } else { "rtt" };
            sample(&mut group, name, len, |g| {
                data[0] = data[0].wrapping_add(1);
                bounce(g, &data, &mut scratch, staged)
            })?;
            if rank == 0 {
                assert_eq!(scratch, data);
            }
        }
        data = pattern::pattern(rank, len);
        sample(&mut group, "gather", len, |g| {
            g.all_gather(&data, &mut gathered)
        })?;
        for (src, chunk) in gathered.chunks(len).enumerate() {
            assert_eq!(chunk, pattern::pattern(src, len));
        }
        sample(&mut group, "sum", len, |g| {
            g.all_reduce(ReduceOp::Sum, &input, &mut reduced)
        })?;
        let expected = u32::try_from(size * (size + 1) / 2)?;
        assert!(reduced.iter().all(|&x| x == expected));
    }
    group.close()?;
    Ok(())
}
