//! Run JACCL collectives from the environment, launch two ranks or replay samples.
//! See `docs/benchmarking.md` for profiles and comparison options.

#[cfg(jaccl_bench_ffi)]
mod ffi;
mod measure;
#[path = "../support/provider.rs"]
mod provider;
mod report;
mod runner;

use std::env;
use std::error::Error;
use std::path::Path;
use std::process;
use std::slice;
use std::thread;
use std::time::{Duration, Instant};

#[cfg(jaccl_bench_ffi)]
use jaccl_rs::RdmaLink;
use jaccl_rs::{Config, Group, RdmaBackend, RingGroup, SideChannel, SizeClasses, TcpAllGather};

use measure::Target;
use report::View;

/// Independent runs per link configuration and build.
const RUNS: usize = 6;
/// Single-frame profiles use 4 KiB of input per rank.
const SMALL: bool = cfg!(any(jaccl_bench_small, jaccl_bench_batch, jaccl_bench_alloc));
/// Keep allocation counts distinct from raw nanoseconds during replay.
const SUFFIX: &str = if cfg!(jaccl_bench_alloc) { "alloc" } else { "" };
/// Input KiB per rank, including both mesh striping thresholds.
#[cfg(not(any(jaccl_bench_small, jaccl_bench_batch, jaccl_bench_alloc)))]
const SIZES: [usize; 8] = [4, 64, 512, 1024, 4096, 16384, 32768, 65536];
/// The sustained run limits the long warm-up to one frame per rank.
#[cfg(any(jaccl_bench_small, jaccl_bench_batch, jaccl_bench_alloc))]
const SIZES: [usize; 1] = [4];
/// Untimed trials before each series.
const WARMUP: usize = if SMALL { 2000 } else { 3 };

/// Fallible benchmark or runner operation.
type Result<T> = std::result::Result<T, Box<dyn Error>>;

/// Number of measured calls per operation. Zero KiB denotes a barrier.
fn trials(kib: usize) -> usize {
    if SMALL {
        1000
    } else {
        ((256 << 10) / kib.max(1)).clamp(5, 200)
    }
}

/// Dispatch the driver, offline report or one of the rank processes.
fn main() -> Result<()> {
    let args: Vec<_> = env::args().skip(1).collect();
    match args.as_slice() {
        [] => {
            let group = Group::connect(
                &mut provider::provider()?,
                &Config::from_env()?,
                SizeClasses::detect(),
            )?;
            measure::run(Target::Configured(group), false)
        }
        [cmd, dir] if cmd == "summarize" => report::summarize(Path::new(dir), View::Summary),
        [cmd, dir] if cmd == "distribution" => {
            report::summarize(Path::new(dir), View::Distribution)
        }
        [cmd, dir] if cmd == "ranks" => report::summarize(Path::new(dir), View::Ranks),
        [mode, rank, coordinator, json] if rank == "0" || rank == "1" => {
            // A peer can exit while the other rank is waiting in a collective.
            thread::spawn(|| {
                thread::sleep(Duration::from_secs(60));
                eprintln!("benchmark rank timed out");
                process::exit(1);
            });
            let rank = rank.parse()?;
            let config = Config::new(rank, Config::parse_devices(json)?)?
                .with_coordinator(coordinator)
                .with_setup_timeout(Some(Duration::from_secs(12)));
            #[cfg(jaccl_bench_ffi)]
            if let Some(topology) = mode.strip_prefix("ffi-") {
                let (devices, _) = config.ring_connectivity()?;
                let peer = ffi::Peer::connect(topology, rank, coordinator, &devices)?;
                return measure::run::<RdmaLink>(Target::Cpp(peer), true);
            }
            let target = match mode.as_str() {
                "mesh" => Target::Configured(jaccl_rs::init(&config)?),
                "ring" => {
                    // With two ranks the neighbour is the same in both directions.
                    // Reverse cable order at rank 1 to pair left with right.
                    let (devices, _) = config.ring_connectivity()?;
                    let left = &devices[rank % devices.len()];
                    let right = &devices[(1 - rank) % devices.len()];
                    let tcp = TcpAllGather::connect_until(
                        rank,
                        2,
                        coordinator,
                        Some(Instant::now() + Duration::from_secs(12)),
                    )?;
                    Target::Split(RingGroup::new(
                        &mut RdmaBackend::new()?,
                        rank,
                        2,
                        slice::from_ref(left),
                        slice::from_ref(right),
                        SideChannel::new(2, tcp),
                        SizeClasses::detect(),
                    )?)
                }
                _ => return Err("expected mesh or ring".into()),
            };
            measure::run(target, true)
        }
        _ => runner::run(&args),
    }
}
