//! Combine samples by trial across ranks, then across runs.

use std::array;
use std::collections::BTreeMap;
use std::fs;
use std::path::Path;

use super::{RUNS, Result, SIZES, SUFFIX, measure, trials};

#[path = "../support/stats.rs"]
mod stats;

use stats::median;

/// Statistics to report from a saved comparison.
#[derive(Clone, Copy)]
pub enum View {
    /// Median latency and throughput or allocation count.
    Summary,
    /// Run percentiles and range of medians.
    Distribution,
    /// Per-rank means and the effect of taking each trial's maximum.
    Ranks,
}

/// Sums over matched trials, including trials where the slower rank changes.
#[derive(Default)]
struct RankTotals {
    /// Sum of samples on each rank.
    sums: [u128; 2],
    /// Sum of absolute differences within each trial.
    gap: u128,
    /// Number of pairs.
    count: u64,
}

impl RankTotals {
    /// Accumulates a single pair before any sorting or averaging.
    fn record(&mut self, a: u64, b: u64) {
        self.sums[0] += u128::from(a);
        self.sums[1] += u128::from(b);
        self.gap += u128::from(a.abs_diff(b));
        self.count += 1;
    }

    /// The mean maximum is the mean of both ranks plus half their mean absolute gap.
    #[allow(
        clippy::cast_precision_loss,
        reason = "reporting bounded sample totals"
    )]
    fn means(&self) -> [f64; 5] {
        let count = self.count as f64;
        let [a, b] = self.sums.map(|sum| sum as f64 / count);
        let center = a.midpoint(b);
        let half_gap = self.gap as f64 / (2.0 * count);
        [a, b, center, half_gap, center + half_gap]
    }
}

/// The barrier has a single latency series independent of payload size.
fn series(mlx: bool) -> impl Iterator<Item = (usize, &'static str)> {
    [(0, "barrier")].into_iter().chain(
        SIZES
            .into_iter()
            .flat_map(move |kib| measure::forms(mlx).map(move |name| (kib, name))),
    )
}

/// Read a complete run indexed by size, operation and trial, independent of row order.
fn samples(text: &str, mlx: bool) -> Result<BTreeMap<(usize, &str, usize), u64>> {
    let mut times = BTreeMap::new();
    for line in text.lines() {
        let mut fields = line.split_whitespace();
        let [Some(kib), Some(trial), Some(form), Some(ns), None] =
            array::from_fn(|_| fields.next())
        else {
            return Err(format!("invalid sample: {line}").into());
        };
        let kib = kib.parse()?;
        let trial = trial.parse()?;
        let value = ns
            .strip_suffix(SUFFIX)
            .ok_or("wrong sample unit")?
            .parse()?;
        if (value == 0 && !cfg!(jaccl_bench_alloc))
            || times.insert((kib, form, trial), value).is_some()
        {
            return Err(format!("unexpected or duplicate sample: {line}").into());
        }
    }
    let mut count = 0;
    for (kib, form) in series(mlx) {
        for trial in 0..trials(kib) {
            if !times.contains_key(&(kib, form, trial)) {
                return Err(format!("missing sample: {kib} {trial} {form}").into());
            }
            count += 1;
        }
    }
    if times.len() != count {
        return Err("unexpected timing samples".into());
    }
    Ok(times)
}

/// Print allocation counts or latency and decimal GB/s, counting both legs of a round trip.
#[allow(clippy::cast_precision_loss, reason = "reporting bounded payloads")]
fn print_row(kib: usize, form: &str, ns: f64) {
    if cfg!(jaccl_bench_alloc) {
        println!("{kib} {form} {ns}");
        return;
    }
    let us = ns / 1000.0;
    let bytes = kib * 1024 * if form == "send_recv" { 2 } else { 1 };
    if bytes == 0 || cfg!(jaccl_bench_batch) {
        println!("{kib} {form} {us:.2} -");
    } else {
        println!("{kib} {form} {us:.2} {:.2}", bytes as f64 / ns);
    }
}

/// Report a single environment-based run on rank 0.
#[allow(clippy::cast_precision_loss, reason = "reporting elapsed times")]
pub fn local(results: &[(usize, usize, &str, u128)]) {
    let mut rows = BTreeMap::new();
    for &(kib, _, name, ns) in results {
        rows.entry((kib, name))
            .or_insert_with(Vec::new)
            .push(ns as f64);
    }
    println!("KiB operation {UNITS}");
    for ((kib, name), mut times) in rows {
        print_row(kib, name, median(&mut times));
    }
}

/// Units in a summary row.
const UNITS: &str = if cfg!(jaccl_bench_alloc) {
    "allocations"
} else {
    "us GB/s"
};

/// Median and nearest-rank p99 of a nonempty run.
fn percentiles(values: &mut [f64]) -> (f64, f64) {
    let p50 = median(values);
    (p50, values[(values.len() * 99).div_ceil(100) - 1])
}

/// Combine each trial's larger rank sample, then summarize across runs.
#[allow(clippy::cast_precision_loss, reason = "reporting elapsed times")]
fn report(dir: &Path, case: &str, build: &str, view: View) -> Result<()> {
    let mlx = build == "mlx";
    let mut runs = BTreeMap::new();
    let mut ranks = BTreeMap::new();
    for run in 0..RUNS {
        let read = |rank| fs::read_to_string(dir.join(format!("{run}-{case}-{build}-{rank}.txt")));
        let (a, b) = (read(0)?, read(1)?);
        let (a, b) = (samples(&a, mlx)?, samples(&b, mlx)?);
        for (kib, form) in series(mlx) {
            let pairs = (0..trials(kib)).map(|trial| {
                let key = (kib, form, trial);
                (a[&key], b[&key])
            });
            if matches!(view, View::Ranks) {
                let totals = ranks.entry((kib, form)).or_insert_with(RankTotals::default);
                for (left, right) in pairs {
                    totals.record(left, right);
                }
                continue;
            }

            let mut times: Vec<_> = pairs.map(|(left, right)| left.max(right) as f64).collect();
            let (medians, tails) = runs
                .entry((kib, form))
                .or_insert(([0.0; RUNS], [0.0; RUNS]));
            (medians[run], tails[run]) = percentiles(&mut times);
        }
    }
    let scale = if cfg!(jaccl_bench_alloc) { 1.0 } else { 1000.0 };
    for ((kib, form), totals) in ranks {
        print!("{case} {build} {kib} {form}");
        for value in totals.means() {
            print!(" {:.3}", value / scale);
        }
        println!();
    }
    for ((kib, form), (mut medians, mut tails)) in runs {
        print!("{case} {build} ");
        let p50 = median(&mut medians);
        if matches!(view, View::Distribution) {
            print!("{kib} {form}");
            for value in [p50, median(&mut tails), medians[0], medians[RUNS - 1]] {
                print!(" {:.3}", value / scale);
            }
            println!();
        } else {
            print_row(kib, form, p50);
        }
    }
    Ok(())
}

/// Use the configuration saved at launch so a missing case fails replay.
pub fn summarize(dir: &Path, view: View) -> Result<()> {
    let plan = fs::read_to_string(dir.join("plan.txt"))?;
    let unit = if cfg!(jaccl_bench_alloc) {
        "allocations"
    } else {
        "us"
    };
    match view {
        View::Summary => println!("links build KiB operation {UNITS}"),
        View::Distribution => println!(
            "links build KiB operation p50_{unit} p99_{unit} min_p50_{unit} max_p50_{unit}"
        ),
        View::Ranks => println!(
            "links build KiB operation mean_rank0_{unit} mean_rank1_{unit} mean_pair_{unit} mean_half_gap_{unit} mean_max_{unit}"
        ),
    }
    for line in plan.lines() {
        let (case, build) = line.split_once(' ').ok_or("invalid benchmark plan")?;
        report(dir, case, build, view)?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::fmt::Write as _;

    use super::{RankTotals, SUFFIX, median, percentiles, samples, series, trials};

    /// Taking the difference of the means would hide alternating slow ranks.
    #[test]
    fn rank_gap_preserves_pairing() {
        let mut totals = RankTotals::default();
        totals.record(3, 9);
        totals.record(8, 2);
        totals.record(4, 4);

        assert_eq!(
            totals.means().map(f64::to_bits),
            [5., 5., 5., 2., 7.].map(f64::to_bits)
        );
    }

    /// Six-run medians must average the middle pair without rounding.
    #[test]
    fn even_and_odd_medians() {
        assert_eq!(
            median(&mut [3., 1., 9., 7., 4., 2.]).to_bits(),
            3.5_f64.to_bits()
        );
        assert_eq!(median(&mut [2., 9., 1.]).to_bits(), 2_f64.to_bits());
        let mut run: Vec<_> = (1..=200).rev().map(f64::from).collect();
        let (p50, p99) = percentiles(&mut run);
        assert_eq!(p50.to_bits(), 100.5_f64.to_bits());
        assert_eq!(p99.to_bits(), 198_f64.to_bits());
    }

    /// Reject incomplete or repeated trials even when the row count is correct.
    #[test]
    fn samples_require_every_trial_once() {
        for mlx in [false, true] {
            let mut rows = String::new();
            for (kib, form) in series(mlx) {
                for trial in (0..trials(kib)).rev() {
                    writeln!(rows, "{kib} {trial} {form} 42{SUFFIX}").unwrap();
                }
            }
            let form = if cfg!(jaccl_bench_batch) && !mlx {
                "mixed_9"
            } else {
                "out_of_place"
            };
            assert_eq!(samples(&rows, mlx).unwrap()[&(4, form, 0)], 42);
            let (_, rest) = rows.split_once('\n').unwrap();
            let zero = format!("0 {} barrier 0{SUFFIX}\n{rest}", trials(0) - 1);
            assert_eq!(samples(&zero, mlx).is_ok(), cfg!(jaccl_bench_alloc));
            let other = if cfg!(jaccl_bench_alloc) { "" } else { "alloc" };
            assert!(
                samples(
                    &format!("0 {} barrier 1{other}\n{rest}", trials(0) - 1),
                    mlx
                )
                .is_err()
            );
            assert!(samples(rest, mlx).is_err());
            assert!(samples(&format!("4 0 {form} 1{SUFFIX}\n{rest}"), mlx).is_err());
            assert!(samples(&rows, !mlx).is_err());
        }
    }
}
