# Collective simulation

The `sim` feature runs actual `Group` operations on in-process ranks.
It includes `fake`. Default builds include neither backend.

```sh
cargo nextest run -p jaccl-rs --features sim -E 'test(simulation::) | test(parked_rank) | binary(simulate)'
cargo run -p jaccl-rs --features sim --example simulate
cargo run -p jaccl-rs --features sim --example simulate -- 1048560 1048561 1048576
cargo run -p jaccl-rs --features sim --example simulate -- --window 1048560 1048561 1048576 2097120 2097121 2097152
```

The example verifies both outputs and prints CSV for two-rank streaming ring
gather. Inputs are bytes per rank. Send counts include credits. Wire bytes
include padding and trailers, excluding hardware headers. `--window` sets
`Scenario::stream_window` for the [extended ring window](device-memory.md#posting-and-credit).
The legacy control uses the same zero-word handshake in either run.

## Scenarios

Use `jaccl_rs::fake::sim` with a mesh, ring or undirected routing graph.
Each edge has one device. Each direction has independent bandwidth shared
by its queue pairs. See the [runnable example](../crates/jaccl-rs/src/fake/sim.rs)
for mixed rates and a delayed relay.

Faults select a one-based send per direction, including credits.
`Drop` completes locally and leaves the receive posted. Check the trace
to confirm a fault fired. Setup errors fail the run. Workload errors stay
in `results` in rank order. `finish_ns` records each local clock.
Compare `Post::receive_ready` with `Post::posted` to see whether a
matching receive was ready when the send started submission.

## Virtual time

The earliest runnable rank goes first, breaking ties by rank. Empty poll
cycles yield until a completion. With no future progress, blocked ranks
return `TimedOut`. The optional inclusive deadline applies to the whole
scenario. The trace can include scheduled events beyond that deadline.

A transfer starts once both posts and the directed link are ready.
Serialization takes `ceil(8 × bytes / gbps)` ns. Both completions become
visible after the link latency. A direction's profile charges both ranks
for their respective submissions. Its frame limit fails a post that would
exceed the outstanding TX or RX budget until polling releases frames.
It does not change the provider grant advertised at setup.
Use `Rank::stream` to charge copies at callback boundaries and `Rank::delay`
for explicit local work. Other host computation takes zero virtual time.

Keep callbacks local and deterministic. External waits and wall-clock
timeouts can hang a run or make it irreproducible. Use data operations
only. Control barriers and explicit close are outside the model. A send
to a rank that has finished without posting a receive remains unmatched.
Setup, firmware, DMA, thread scheduling, tail latency and hardware
recovery require separate tests.

## Streaming reference

The example models two-rank ring streaming on one 80 Gb/s Thunderbolt 5
link between two Apple silicon hosts. [Measurement details](https://github.com/cylewitruk/jaccl-rs/pull/61)
cover the legacy control and sequenced build based on `c182b1a`. Above
64 KiB, the measured sequenced build uses the same streaming schedule as
standard mode.

Assume 100 ns per post and 60 GB/s per host copy. Minimizing squared error
against the sequenced build's rank 0 medians at 65,540, 98,304, 131,072 and
262,144 bytes gives 70 Gb/s and 3,700 ns. Search 1–80 Gb/s in unit steps and
0–10,000 ns in 50 ns steps. The fitted costs are effective model inputs.

The [calibration test](../crates/jaccl-rs/examples/simulate.rs) includes
the fit inputs and checks all six predictions at the two held-out sizes. Results below
compare one isolated virtual call with rank 0 p50 in µs, taking the median
of six runs with 64 warm-ups and 512 back-to-back measured calls each.

| Per rank | Legacy model | Legacy measured | Standard model | Sequenced build (PR #61) | Extended model only |
| ---- | ---- | ---- | ---- | ---- | ---- |
| 512 KiB | 81.50 | 77.31 | 85.60 | 83.83 | 77.03 |
| 1 MiB | 162.99 | 152.42 | 167.10 | 160.77 | 145.90 |

At 1 MiB the 8-byte trailer forces at least three data posts instead of two.
Standard mode sends three data posts and three credits. Extended mode
sends four balanced data posts without credits. At 1 MiB the model
predicts standard mode takes 4.10 µs longer than legacy. The measured
difference was 8.35 µs.
This calibration underestimates the extra post cost at both boundaries.
Use the trace to check the protocol and measure speedups on a physical link.
