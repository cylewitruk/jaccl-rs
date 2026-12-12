//! Combine samples by trial across ranks, then across runs.

use std::array;
use std::collections::BTreeMap;
use std::fs;
use std::path::Path;

use super::{RUNS, Result, SIZES, measure, trials};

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
        let ns = ns.parse()?;
        if ns == 0 || times.insert((kib, form, trial), ns).is_some() {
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

/// Print latency in microseconds and decimal GB/s, counting both legs of a round trip.
#[allow(clippy::cast_precision_loss, reason = "reporting bounded payloads")]
fn print_row(kib: usize, form: &str, ns: f64) {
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
    println!("KiB operation us GB/s");
    for ((kib, name), mut times) in rows {
        print_row(kib, name, median(&mut times));
    }
}

/// Compute per-run medians of the slower rank at each trial.
#[allow(clippy::cast_precision_loss, reason = "reporting elapsed times")]
fn report(dir: &Path, case: &str, build: &str, mlx: bool) -> Result<()> {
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
            runs.entry((kib, form)).or_insert([0.0; RUNS])[run] = median(&mut times);
        }
    }
    for ((kib, form), mut values) in runs {
        print!("{case} {build} ");
        print_row(kib, form, median(&mut values));
    }
    Ok(())
}

/// Use the configuration saved at launch so a missing case fails replay.
pub fn summarize(dir: &Path) -> Result<()> {
    let plan = fs::read_to_string(dir.join("plan.txt"))?;
    println!("links build KiB operation us GB/s");
    for line in plan.lines() {
        let (case, build) = line.split_once(' ').ok_or("invalid benchmark plan")?;
        report(dir, case, build, build == "mlx")?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::fmt::Write as _;

    use super::{median, samples, series, trials};

    /// Six-run medians must average the middle pair without rounding.
    #[test]
    fn even_and_odd_medians() {
        assert_eq!(
            median(&mut [3., 1., 9., 7., 4., 2.]).to_bits(),
            3.5_f64.to_bits()
        );
        assert_eq!(median(&mut [2., 9., 1.]).to_bits(), 2_f64.to_bits());
    }

    /// Reject incomplete or repeated trials even when the row count is correct.
    #[test]
    fn samples_require_every_trial_once() {
        for mlx in [false, true] {
            let mut rows = String::new();
            for (kib, form) in series(mlx) {
                for trial in (0..trials(kib)).rev() {
                    writeln!(rows, "{kib} {trial} {form} 42").unwrap();
                }
            }
            let form = if cfg!(jaccl_bench_batch) && !mlx {
                "mixed_9"
            } else {
                "out_of_place"
            };
            assert_eq!(samples(&rows, mlx).unwrap()[&(4, form, 0)], 42);
            let (_, rest) = rows.split_once('\n').unwrap();
            assert!(samples(rest, mlx).is_err());
            assert!(samples(&format!("4 0 {form} 1\n{rest}"), mlx).is_err());
            assert!(samples(&rows, !mlx).is_err());
        }
    }
}
