//! Two-rank ring streaming sweep. See docs/simulation.md for calibration.

use std::{env, error};

use jaccl_rs::StreamWindow;
use jaccl_rs::fake::sim::{Profile, Run, Scenario, Topology};

/// Assumed host copy rate in GB/s.
const COPY_RATE: u64 = 60;
/// Assumed cost of submitting one send or receive.
const POST_NS: u64 = 100;

/// Fitted serialization rate in Gb/s.
const RATE: u64 = 70;
/// Fitted latency after transmission.
const LATENCY_NS: u64 = 3700;

/// Streaming reference profile fitted in the calibration test.
fn reference() -> Scenario {
    let mut link = Profile::new(RATE, LATENCY_NS);
    link.post_ns = POST_NS;
    Scenario::new(2, Topology::Ring, link)
}

/// Per-rank inputs in bytes, including both sequence trailer boundaries.
const SIZES: &[usize] = &[
    32_768, 65_540, 98_304, 131_072, 262_144, 524_280, 524_281, 524_288, 1_048_560, 1_048_561,
    1_048_576,
];

/// Run both schedules on the same modeled cable and verify every output.
fn main() -> Result<(), Box<dyn error::Error>> {
    let mut args = env::args().skip(1).peekable();
    let window = args.next_if(|a| a == "--window").is_some();
    let mut sizes = args
        .map(|arg| arg.parse())
        .collect::<Result<Vec<usize>, _>>()?;
    if sizes.is_empty() {
        sizes.extend_from_slice(SIZES);
    }

    let mut scenario = reference();
    if window {
        scenario.stream_window = StreamWindow::Extended;
    }
    println!("bytes_per_rank,legacy,rank0_ns,rank1_ns,rank0_posts,rank0_wire_bytes");
    for n in sizes {
        for legacy in [true, false] {
            scenario.legacy = legacy;
            let run = measure(&scenario, n)?;
            let sends = run.posts.iter().filter(|p| p.from == 0);
            let count = sends.clone().count();
            let bytes: usize = sends.map(|p| p.bytes).sum();
            println!(
                "{n},{legacy},{},{},{count},{bytes}",
                run.finish_ns[0], run.finish_ns[1]
            );
        }
    }
    Ok(())
}

/// One isolated call with modeled CPU callbacks.
fn measure(scenario: &Scenario, n: usize) -> Result<Run<()>, Box<dyn error::Error>> {
    let total = n.checked_mul(2).ok_or("output length overflow")?;
    let run = scenario.run(|group, rank| {
        let input = vec![u8::from(group.rank() == 0); n];
        let mut output = vec![0xff; total];
        rank.stream(group, &input, &mut output, COPY_RATE)?;
        assert!(output[..n].iter().all(|&b| b == 1));
        assert!(output[n..].iter().all(|&b| b == 0));
        Ok(())
    })?;
    for result in &run.results {
        result.as_ref().map_err(ToString::to_string)?;
    }

    Ok(run)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// One credit and one data post per rank. Each transfer overlaps a
    /// host copy. Inputs are bytes and measured rank 0 p50 in picoseconds
    /// (two-rank ring, sequenced build in PR #61, same schedule as standard mode).
    #[test]
    fn fit_reference() {
        let samples: [(u64, u64); 4] = [
            (65_540, 17_062_500),
            (98_304, 20_562_500),
            (131_072, 24_562_500),
            (262_144, 43_000_000),
        ];
        // Fit the closed form for these one-post inputs, then verify the
        // selected parameters against the event engine at each input.
        let predict = |n: u64, rate: u64, latency: u64| {
            let copy = n.div_ceil(COPY_RATE);
            let credit = latency + 8192_u64.div_ceil(rate);
            let data = latency + (8 * (n + 8).next_multiple_of(16)).div_ceil(rate);
            4 * POST_NS + copy.max(credit) + copy.max(data) + copy
        };

        let fit = (1..=80)
            .flat_map(|rate| (0..=10_000).step_by(50).map(move |latency| (rate, latency)))
            .min_by_key(|&(rate, latency)| {
                samples
                    .iter()
                    .map(|&(n, ps)| {
                        let prediction = predict(n, rate, latency) * 1000;
                        u128::from(ps.abs_diff(prediction)).pow(2)
                    })
                    .sum::<u128>()
            });
        assert_eq!(fit, Some((RATE, LATENCY_NS)));

        for (n, _) in samples {
            let r = measure(&reference(), usize::try_from(n).unwrap()).unwrap();
            assert_eq!(r.finish_ns[0], predict(n, RATE, LATENCY_NS));
        }
    }

    /// Held-out predictions for legacy, standard and extended schedules in ns.
    #[test]
    fn held_out_streaming_times() {
        let mut scenario = reference();
        for (n, old, standard, extended) in [
            (524_288, 81_497, 85_602, 77_034),
            (1_048_576, 162_994, 167_097, 145_898),
        ] {
            for (legacy, window, expected) in [
                (true, StreamWindow::Standard, old),
                (false, StreamWindow::Standard, standard),
                (false, StreamWindow::Extended, extended),
            ] {
                scenario.legacy = legacy;
                scenario.stream_window = window;
                let r = measure(&scenario, n).unwrap();
                assert_eq!(r.finish_ns, [expected; 2]);
            }
        }
    }
}
