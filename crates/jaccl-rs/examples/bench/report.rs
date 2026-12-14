//! Combine samples by trial across ranks, then across runs.

use std::array;
use std::collections::BTreeMap;
use std::fs;
use std::path::Path;

use super::{RUNS, Result, SIZES, SUFFIX, measure, trials};

#[path = "../support/stats.rs"]
mod stats;

use stats::median;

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
fn report(dir: &Path, case: &str, build: &str, distribution: bool) -> Result<()> {
    let mlx = build == "mlx";
    let mut runs = BTreeMap::new();
    for run in 0..RUNS {
        let read = |rank| fs::read_to_string(dir.join(format!("{run}-{case}-{build}-{rank}.txt")));
        let (a, b) = (read(0)?, read(1)?);
        let (a, b) = (samples(&a, mlx)?, samples(&b, mlx)?);
        for (kib, form) in series(mlx) {
            let mut times: Vec<_> = (0..trials(kib))
                .map(|trial| {
                    let key = (kib, form, trial);
                    a[&key].max(b[&key]) as f64
                })
                .collect();
            let (medians, tails) = runs
                .entry((kib, form))
                .or_insert(([0.0; RUNS], [0.0; RUNS]));
            (medians[run], tails[run]) = percentiles(&mut times);
        }
    }
    for ((kib, form), (mut medians, mut tails)) in runs {
        print!("{case} {build} ");
        let p50 = median(&mut medians);
        if distribution {
            let scale = if cfg!(jaccl_bench_alloc) { 1.0 } else { 1000.0 };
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
pub fn summarize(dir: &Path, distribution: bool) -> Result<()> {
    let plan = fs::read_to_string(dir.join("plan.txt"))?;
    if distribution {
        let unit = if cfg!(jaccl_bench_alloc) {
            "allocations"
        } else {
            "us"
        };
        println!("links build KiB operation p50_{unit} p99_{unit} min_p50_{unit} max_p50_{unit}");
    } else {
        println!("links build KiB operation {UNITS}");
    }
    for line in plan.lines() {
        let (case, build) = line.split_once(' ').ok_or("invalid benchmark plan")?;
        report(dir, case, build, distribution)?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::fmt::Write as _;

    use super::{SUFFIX, median, percentiles, samples, series, trials};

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
