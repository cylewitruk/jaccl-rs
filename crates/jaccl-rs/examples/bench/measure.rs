//! Exercise the public collective APIs and check each result outside the timer.

use std::array;
use std::hint::black_box;
#[cfg(not(jaccl_bench_alloc))]
use std::time::Instant;

#[cfg(jaccl_bench_alloc)]
use allocation_counter as allocations;
use bytemuck::{cast_slice, cast_slice_mut};
use jaccl_rs::{Group, Link, ReduceOp, RingGroup};

use super::{Result, SIZES, SUFFIX, WARMUP, report, trials};

/// A configured group or a ring with explicit left and right connections.
pub enum Target<L: Link> {
    /// The public group API for mesh and environment-based runs.
    Configured(Group<L>),
    /// The runner's `RingGroup` uses one cable per connection, shared or separate.
    Split(RingGroup<L>),
    /// A native MLX group called from this same Rust timing loop.
    #[cfg(jaccl_bench_ffi)]
    Cpp(super::ffi::Peer),
}

/// Invoke the same operation on either public group API.
macro_rules! call {
    ($target:expr, $method:ident($($arg:expr),*)) => {
        match &mut $target {
            Target::Configured(group) => group.$method($($arg),*),
            Target::Split(group) => group.$method($($arg),*),
            #[cfg(jaccl_bench_ffi)]
            Target::Cpp(group) => group.$method($($arg),*),
        }
    };
}

/// Operations on one input size.
#[derive(Clone, Copy)]
enum Operation {
    /// Reduce using the input as the destination.
    InPlace(ReduceOp),
    /// Reduce into a separate destination.
    Reduce(ReduceOp),
    /// Return the rank's contiguous shard of the sum.
    Scatter,
    /// Concatenate inputs in rank order.
    Gather,
    /// Exchange one message in each direction between ranks 0 and 1.
    RoundTrip,
}

/// Sample names are shared with the offline report and MLX.
const FORMS: [(&str, Operation); 9] = [
    ("in_place", Operation::InPlace(ReduceOp::Sum)),
    ("out_of_place", Operation::Reduce(ReduceOp::Sum)),
    ("sum_scatter", Operation::Scatter),
    ("all_gather", Operation::Gather),
    ("min_in_place", Operation::InPlace(ReduceOp::Min)),
    ("min", Operation::Reduce(ReduceOp::Min)),
    ("max_in_place", Operation::InPlace(ReduceOp::Max)),
    ("max", Operation::Reduce(ReduceOp::Max)),
    ("send_recv", Operation::RoundTrip),
];

/// Batches have the same number of operations and one timer per batch.
const BATCHES: [&str; 2] = ["mixed_9", "round_trips_9"];

/// MLX returns a new array for reductions.
pub fn forms(mlx: bool) -> impl Iterator<Item = &'static str> {
    BATCHES
        .into_iter()
        .filter(move |_| cfg!(jaccl_bench_batch) && !mlx)
        .chain(FORMS.into_iter().filter_map(move |(name, op)| {
            ((!cfg!(jaccl_bench_batch) || mlx) && (!mlx || !matches!(op, Operation::InPlace(_))))
                .then_some(name)
        }))
}

/// Expected output and input buffers for one payload size.
struct Data {
    /// Rank-ordered inputs, also the expected gather result.
    inputs: Vec<f32>,
    /// Elementwise sums across all ranks.
    sum: Vec<f32>,
    /// Elementwise minima.
    min: Vec<f32>,
    /// Elementwise maxima.
    max: Vec<f32>,
}

impl Data {
    /// Generate rank- and position-dependent values with exact f32 reductions.
    fn new(size: usize, kib: usize) -> Self {
        let n = kib * 1024 / size_of::<f32>();
        let inputs: Vec<_> = (0..size)
            .flat_map(|rank| {
                (0..n).map(move |i| {
                    f32::from(u8::try_from((i * (rank + 1) + 17 * rank) % 251).expect("below 251"))
                })
            })
            .collect();
        let mut sum = vec![0.0; n];
        let mut min = vec![f32::INFINITY; n];
        let mut max = vec![f32::NEG_INFINITY; n];
        for row in inputs.chunks_exact(n) {
            for (i, &v) in row.iter().enumerate() {
                sum[i] += v;
                min[i] = min[i].min(v);
                max[i] = max[i].max(v);
            }
        }
        Self {
            inputs,
            sum,
            min,
            max,
        }
    }

    /// Prepare one destination without touching the other calls in a batch.
    fn prepare<'a>(
        &'a self,
        rank: usize,
        size: usize,
        op: Operation,
        output: &'a mut [f32],
    ) -> Prepared<'a> {
        let n = self.sum.len();
        let row = |r: usize| &self.inputs[r * n..][..n];
        let input = row(rank);
        let expected = match op {
            Operation::InPlace(kind) | Operation::Reduce(kind) => match kind {
                ReduceOp::Sum => &self.sum[..],
                ReduceOp::Min => &self.min,
                ReduceOp::Max => &self.max,
            },
            Operation::Scatter => &self.sum[rank * (n / size)..][..n / size],
            Operation::Gather => &self.inputs,
            Operation::RoundTrip if rank < 2 => row(1 - rank),
            Operation::RoundTrip => &[],
        };
        let out = &mut output[..expected.len()];
        if matches!(op, Operation::InPlace(_)) {
            out.copy_from_slice(input);
        } else {
            out.fill(f32::NAN);
        }
        Prepared {
            op,
            input,
            out,
            expected,
        }
    }
}

/// One operation and its disjoint output, ready for the timer.
struct Prepared<'a> {
    /// Collective or round trip.
    op: Operation,
    /// This rank's contribution.
    input: &'a [f32],
    /// Reused destination.
    out: &'a mut [f32],
    /// Rank-specific reference result.
    expected: &'a [f32],
}

/// Measure elapsed nanoseconds without linking the counting allocator.
#[cfg(not(jaccl_bench_alloc))]
fn sample(run: impl FnOnce() -> Result<()>) -> Result<u128> {
    let start = Instant::now();
    run()?;
    Ok(start.elapsed().as_nanos())
}

/// Count Rust allocations on the calling thread, excluding preparation and checks.
#[cfg(jaccl_bench_alloc)]
fn sample(run: impl FnOnce() -> Result<()>) -> Result<u128> {
    let mut result = Ok(());
    let info = allocations::measure(|| result = run());
    result?;
    Ok(info.count_total.into())
}

/// Synchronize once, invoke all operations consecutively, then verify every result.
fn measure_calls<L: Link, const N: usize>(
    target: &mut Target<L>,
    rank: usize,
    mut calls: [Prepared<'_>; N],
) -> Result<u128> {
    call!(*target, barrier())?;
    let value = sample(|| {
        for call in &mut calls {
            let op = call.op;
            let input = call.input;
            let out = &mut *call.out;
            match black_box(op) {
                Operation::InPlace(kind) => call!(*target, all_reduce_in_place(kind, out))?,
                Operation::Reduce(kind) => call!(*target, all_reduce(kind, input, out))?,
                Operation::Scatter => call!(*target, sum_scatter(input, out))?,
                Operation::Gather => {
                    call!(*target, all_gather(cast_slice(input), cast_slice_mut(out)))?;
                }
                Operation::RoundTrip if rank == 0 => {
                    call!(*target, send(cast_slice(input), 1))?;
                    call!(*target, recv(cast_slice_mut(out), 1))?;
                }
                Operation::RoundTrip if rank == 1 => {
                    call!(*target, recv(cast_slice_mut(out), 0))?;
                    call!(*target, send(cast_slice(input), 0))?;
                }
                Operation::RoundTrip => {}
            }
        }
        Ok(())
    })?;
    for call in calls {
        if call.out != call.expected {
            return Err(format!(
                "rank {rank}: incorrect result for {} elements",
                call.input.len()
            )
            .into());
        }
    }
    Ok(value)
}

/// Time a rotating mix or nine round trips without intervening synchronization.
fn batch<L: Link>(
    target: &mut Target<L>,
    data: &Data,
    outputs: &mut [Vec<f32>; FORMS.len()],
    rotation: usize,
    round_trips: bool,
) -> Result<u128> {
    let rank = call!(*target, rank());
    let size = call!(*target, size());
    let mut buffers = outputs.iter_mut();
    let calls: [_; FORMS.len()] = array::from_fn(|i| {
        let op = if round_trips {
            Operation::RoundTrip
        } else {
            FORMS[(rotation + i) % FORMS.len()].1
        };
        data.prepare(
            rank,
            size,
            op,
            buffers.next().expect("one buffer per operation"),
        )
    });
    measure_calls(target, rank, calls)
}

/// Balance positions and immediate predecessors within each block of 18 trials.
/// Keep the native driver's order in sync (`jaccl_bench.cpp`).
fn operation_index(trial: usize, step: usize) -> usize {
    // Alternate positive and negative offsets, then mirror the next nine rows.
    const OFFSETS: [usize; FORMS.len()] = [0, 1, 8, 2, 7, 3, 6, 4, 5];
    let n = FORMS.len();
    let offset = OFFSETS[step];
    let shift = if (trial / n).is_multiple_of(2) {
        offset
    } else {
        n - offset
    };
    (trial + shift) % n
}

/// Retain samples after warm-up, varying the operation order between trials.
pub fn run<L: Link>(mut target: Target<L>, raw: bool) -> Result<()> {
    let rank = call!(target, rank());
    let size = call!(target, size());
    let mut results = Vec::new();
    for trial in 0..WARMUP + trials(0) {
        call!(target, barrier())?;
        let value = sample(|| Ok(call!(target, barrier())?))?;
        if trial >= WARMUP {
            results.push((0, trial - WARMUP, "barrier", value));
        }
    }
    for kib in SIZES {
        let data = Data::new(size, kib);
        if cfg!(jaccl_bench_batch) {
            if size != 2 {
                return Err("batch measurements require two ranks".into());
            }
            let mut outputs = array::from_fn(|_| vec![0.0; data.inputs.len()]);
            for (index, name) in BATCHES.into_iter().enumerate() {
                for i in 0..WARMUP + trials(kib) {
                    let value = batch(&mut target, &data, &mut outputs, i, index == 1)?;
                    if i >= WARMUP {
                        results.push((kib, i - WARMUP, name, value));
                    }
                }
            }
            continue;
        }
        let mut out = vec![0.0; data.inputs.len()];
        for trial in 0..WARMUP + trials(kib) {
            for step in 0..FORMS.len() {
                let (name, op) = FORMS[operation_index(trial, step)];
                if matches!(op, Operation::Scatter) && !data.sum.len().is_multiple_of(size) {
                    continue;
                }
                let value =
                    measure_calls(&mut target, rank, [data.prepare(rank, size, op, &mut out)])
                        .map_err(|e| format!("{name} trial {trial}: {e}"))?;
                if trial >= WARMUP {
                    results.push((kib, trial - WARMUP, name, value));
                }
            }
        }
    }
    call!(target, barrier())?;
    if raw {
        for (kib, trial, form, value) in results {
            println!("{kib} {trial} {form} {value}{SUFFIX}");
        }
    } else if rank == 0 {
        report::local(&results);
    }
    Ok(())
}

#[cfg(test)]
mod schedule {
    use std::array;

    use super::{FORMS, WARMUP, operation_index};

    /// Each operation occupies each position and follows each other operation twice.
    #[test]
    fn balanced_positions_and_predecessors() {
        const N: usize = FORMS.len();
        let mut positions = [[0; N]; N];
        let mut pairs = [[0; N]; N];
        // A measured window can start partway through the cycle after warm-up.
        for trial in WARMUP..WARMUP + 2 * N {
            let row: [_; N] = array::from_fn(|step| operation_index(trial, step));
            let mut seen = [false; N];
            for (step, &op) in row.iter().enumerate() {
                assert_eq!(operation_index(trial + 2 * N, step), op);
                assert!(!seen[op]);
                seen[op] = true;
                positions[step][op] += 1;
            }
            for &[a, b] in row.array_windows() {
                pairs[a][b] += 1;
            }
        }

        assert_eq!(positions, [[2; N]; N]);
        for (i, row) in pairs.iter().enumerate() {
            let mut expected = [2; N];
            expected[i] = 0;
            assert_eq!(row, &expected);
        }
    }
}

#[cfg(all(test, feature = "fake"))]
mod tests {
    use std::array;
    use std::sync::Arc;
    use std::thread;

    use jaccl_rs::fake::{Fabric, local_all_gathers};
    use jaccl_rs::{Config, Group, RingGroup, SideChannel, SizeClasses};

    use super::{Data, FORMS, Target, batch, measure_calls};
    #[cfg(jaccl_bench_alloc)]
    use super::{black_box, sample};

    /// Only allocations within the operation count toward a sample.
    #[cfg(jaccl_bench_alloc)]
    #[test]
    fn allocation_samples_are_scoped() {
        let mut bytes = Vec::new();
        let count = sample(|| {
            bytes = black_box(vec![1_u8; 64]);
            Ok(())
        })
        .unwrap();
        assert_eq!(count, 1);
        assert_eq!(sample(|| Ok(())).unwrap(), 0);
        assert_eq!(bytes.len(), 64);
    }

    /// Every operation must produce the expected values on both ranks and topologies.
    #[test]
    fn both_ranks_verify_every_operation() {
        for ring in [false, true] {
            let fabric = Arc::new(Fabric::default());
            thread::scope(|scope| {
                for (rank, gather) in local_all_gathers(2).into_iter().enumerate() {
                    let mut backend = fabric.backend();
                    scope.spawn(move || {
                        let side = SideChannel::new(2, gather);
                        let classes = SizeClasses::Enabled;
                        let devices =
                            Config::parse_devices(r#"[[null,["a","b"]],[["a","b"],null]]"#)
                                .unwrap();
                        let config = Config::new(rank, devices).unwrap();
                        let mut target = if ring {
                            let (wires, _) = config.ring_connectivity().unwrap();
                            Target::Split(
                                RingGroup::new(
                                    &mut backend,
                                    rank,
                                    2,
                                    &wires[rank..=rank],
                                    &wires[1 - rank..=1 - rank],
                                    side,
                                    classes,
                                )
                                .unwrap(),
                            )
                        } else {
                            Target::Configured(
                                Group::new(&mut backend, &config, side, classes).unwrap(),
                            )
                        };
                        for kib in [4, 1024] {
                            let data = Data::new(2, kib);
                            let mut out = vec![0.0; data.inputs.len()];
                            for (_, op) in FORMS {
                                measure_calls(
                                    &mut target,
                                    rank,
                                    [data.prepare(rank, 2, op, &mut out)],
                                )
                                .unwrap();
                            }
                            if kib == 4 {
                                let mut outputs = array::from_fn(|_| vec![0.0; data.inputs.len()]);
                                for i in 0..FORMS.len() {
                                    batch(&mut target, &data, &mut outputs, i, false).unwrap();
                                }
                                batch(&mut target, &data, &mut outputs, 0, true).unwrap();
                            }
                        }
                    });
                }
            });
        }
    }
}
