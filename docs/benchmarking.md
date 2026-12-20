# Benchmarking jaccl-rs

Run commands from the workspace root. For hardware measurements,
[enable RDMA](hardware-setup.md#enable-rdma) and keep the hosts and links
idle unless measuring contention. Record the source revisions, toolchain,
device map and link speeds with the samples.

| Benchmark | Launch from | Measures |
| ---- | ---- | ---- |
| [Local reductions](#local-reductions) | One host, no RDMA | CPU reduction throughput and [revision comparisons](#comparing-revisions) |
| [Collectives](#collectives) | Rank 0 over SSH | Mesh and ring latency, throughput and [MLX comparisons](#comparison-options) |
| [Small messages](#sustained-small-messages) | Rank 0 over SSH | Sustained latency and [back-to-back mesh batches](#back-to-back-mesh) |
| [Allocations](#single-wire-allocations) | Rank 0 over SSH | Rust heap allocations per call |
| [C output initialization](#c-output-initialization) | Both ranks | Receive and all-gather latency |
| [Channels](#channel-benchmarks) | Both ranks | Copied, caller-directed and registered transfers |
| [Metal](#metal-receive-latency) | Both Macs | GPU input readiness and completion |
| [Raw RDMA](#raw-rdma) | Both Macs | Registered-buffer round trips without the channel protocol |
| [Routing](routing.md#check-a-line) | All ranks | Cooperative forwarding, routed collectives and asynchronous channels |

## Local reductions

The [Criterion benchmark](../crates/jaccl-rs/benches/reduce.rs) measures
in-place `reduce_into` and out-of-place `reduce_to` for f32 sum, min and max
on 64 KiB, 512 KiB and 4 MiB inputs. Setup and verification run outside the
timer. Throughput counts one input slice per call in decimal GB/s.

```bash
cargo bench --locked -p jaccl-rs --bench reduce
```

Append `-- --test` to check all 18 cases once without collecting timings.

### Comparing revisions

Use the same benchmark code, toolchain and dependency versions in both
builds. Set `CRITERION_HOME` to the same absolute path for both revisions.
Save the baseline on the reference revision.

```bash
cargo bench --locked -p jaccl-rs --bench reduce -- --save-baseline base
```

Compare on the revision under test.

```bash
cargo bench --locked -p jaccl-rs --bench reduce -- --baseline base
```

#### Baselines without Criterion

For a baseline with the same reduction API and workspace layout but no
benchmark, set `BASE_REF` to its revision. Use this alternative baseline
command to run the current benchmark, manifests and dependencies in a
temporary copy of that revision.

```bash
mkdir -p target
base=$(mktemp -d "$PWD/target/reduce-base.XXXXXXXX")
git archive "$BASE_REF" | tar -x -C "$base"
cp Cargo.toml Cargo.lock "$base/"
cp crates/jaccl-rs/Cargo.toml "$base/crates/jaccl-rs/"
cp -R crates/jaccl-rs/benches "$base/crates/jaccl-rs/"
cp -R crates/jaccl-rs/examples/{metal,support} "$base/crates/jaccl-rs/examples/"
export CRITERION_HOME="${CRITERION_HOME:-$PWD/target/criterion}"
(
  cd "$base"
  cargo bench --locked -p jaccl-rs --bench reduce -- --save-baseline base
)
```

## Collectives

The [two-rank runner](../crates/jaccl-rs/examples/bench/runner.rs) copies
executables to rank 1 and starts both ranks. Use compatible hosts with
non-interactive SSH and SCP access from rank 0. On Macs, give each cable
a reachable IPv4 address outside Thunderbolt Bridge.

On rank 0, set `PEER` to rank 1's SSH host and `RANK0_IP` to rank 0's
reachable IPv4 address. Set `A0` and `A1` to cable A's device names on
ranks 0 and 1. Use `B0` and `B1` for cable B. For one cable, omit `--b`
and its arguments.

```bash
cargo build --locked --release --example bench
target/release/examples/bench mesh "$PEER" "$RANK0_IP" --a "$A0" "$A1" --b "$B0" "$B1"
target/release/examples/bench ring "$PEER" "$RANK0_IP" --a "$A0" "$A1" --b "$B0" "$B1"
```

The runner rotates through A, B and both cables (`split`), varying build
order across six rounds. The full sweep measures a barrier and inputs
from 4 KiB to 64 MiB with three warmups and 5–200 timed calls per
operation and size. Group setup, synchronization before each trial and
result checks run outside the timer.

For single calls, the Rust and native C++ drivers vary the operation
order. In each complete block of 18 trials, each of the nine operations
appears twice in each position and follows each other operation twice
within trials. Transitions between trials and partial blocks are
unbalanced. The 1,000-trial profile has 55 complete blocks and 10 extra
trials. Some large sizes in the full sweep have fewer than 18 trials.
Use the same driver revision when comparing libraries.

### Mesh

Mesh stripes inputs of 512 KiB or more across both configured links.
For `sum_scatter`, the threshold applies to the output shard.

### Ring

The runner uses one connection per direction. With both cables, rank 0
uses A on the left and B on the right. Rank 1 reverses the order. Each
leg of a send/receive round trip uses one cable at a time.

### Running ranks separately

Run `cargo run --release --locked --example bench` on each host with the
[rank environment](hardware-setup.md#rank-environment) for a single run
reporting rank 0 times only. With two ranks and two devices, a standalone
ring requests both devices in each direction. Check the
[queue-pair requirements](hardware-setup.md#topology-and-queue-pairs)
before using this configuration.

### Sequenced collectives

For [two-rank ring streaming](hardware-setup.md#sequence-negotiation),
measure `all_gather_memory` with host slices. This reference uses one
80 Gb/s Thunderbolt 5 link between an M4 Max and M4 Pro, macOS 27.2.1
and 27.3, and Rust 1.100.1 release builds. Each cell gives the median
rank 0 p50 / p99 in µs across six runs of 64 warm-ups and 8,192 timed
calls. Setup and output checks are outside the timer.

| Input per rank | Legacy framing | Sequenced framing |
| ---- | ---- | ---- |
| 32,752 B | 13.71 / 14.17 | 9.75 / 11.35 |
| 32,768 B | 13.67 / 14.17 | 11.50 / 12.60 |
| 32,784 B | 20.83 / 24.60 | 11.69 / 13.33 |

### Replaying results

Set `RUN_DIR` to the output directory printed by the SSH runner. Replay
with the same runner build.

```bash
target/release/examples/bench summarize "$RUN_DIR"
target/release/examples/bench distribution "$RUN_DIR"
target/release/examples/bench ranks "$RUN_DIR"
```

| Report | How it combines samples |
| ---- | ---- |
| `summarize` | Larger rank sample per trial, then median of the six run medians |
| `distribution` | Larger rank sample per trial, then the median run p50, median run p99 and lowest and highest run p50 |
| `ranks` | Arithmetic means across matched trials from all six runs for each rank, the pair mean, half the absolute rank difference and the larger sample |

The nearest-rank p99 equals the maximum for fewer than 100 trials.
In `ranks`, the mean maximum equals the pair mean plus the mean half-gap
before rounding. For example, 3 µs and 5 µs contribute 4 µs to the pair
mean and 1 µs to the half-gap. Each rank starts timing when it leaves
the barrier. The samples alone cannot distinguish staggered starts,
peer waiting and local work. Interpret differences near one clock tick
with care.

Latency is in µs. Throughput counts input bytes per rank in decimal GB/s.
Reductions use f32. For two-rank `sum_scatter`, each rank sends half its
input, so input throughput can exceed link bandwidth. For `send_recv`,
latency covers a round trip and throughput counts both messages. A barrier
uses a one-byte all-sum.

### Sustained small messages

Build the runner with `jaccl_bench_small` to measure barriers and 4 KiB
payloads with 2,000 warmups and 1,000 timed calls per operation. Run
the [mesh or ring command](#collectives) with this build.

```bash
cargo rustc -p jaccl-rs --release --locked --example bench -- --cfg jaccl_bench_small
```

Apply the same flag to Rust baselines and the [FFI build](#comparison-options).
The native C++ executable reads the schedule from the runner. The Python
comparison supports the full mesh sweep only.

### Back-to-back mesh

Use `jaccl_bench_batch` in place of `jaccl_bench_small` in all Rust builds
and run the mesh benchmark. Each rank synchronizes once per batch, times
nine consecutive 4 KiB operations and checks the outputs afterward.
`mixed_9` rotates through all nine operations, excluding the barrier.
`round_trips_9` repeats send/receive nine times. Each series uses 2,000
warmup batches and 1,000 timed batches. Latency is in µs per batch.

### Single-wire allocations

The allocation profile counts Rust heap allocations on the calling thread
using the [sustained schedule](#sustained-small-messages) with one link.
The count excludes setup, pre-trial synchronization, buffer preparation,
result checks, work on other threads and provider allocations outside
the Rust allocator.

```bash
cargo rustc -p jaccl-rs --release --locked --example bench -- --cfg jaccl_bench_alloc
target/release/examples/bench mesh "$PEER" "$RANK0_IP" --a "$A0" "$A1"
target/release/examples/bench ring "$PEER" "$RANK0_IP" --a "$A0" "$A1"
target/release/examples/bench distribution "$RUN_DIR"
```

Set `RUN_DIR` for each run. Use the allocation build for replay and any
Rust baseline. Raw counts have an `alloc` suffix. Rebuild without this flag
for timing or MLX comparisons.

### Comparison options

Append comparison options to the runner command. Each build runs on
both hosts with the same devices as the candidate.

| Option | Implementation |
| ---- | ---- |
| `--baseline PATH` | Saved Rust runner with the same schedule and output format |
| `--cpp target/jaccl_bench` | [Native MLX JACCL](../crates/jaccl-rs/examples/bench/jaccl_bench.cpp) |
| `--ffi target/jaccl_ffi_bench` | [Rust calling MLX JACCL through a C ABI](../crates/jaccl-rs/examples/bench/ffi.rs) |
| `--mlx python3 python3` | [MLX Python](../crates/jaccl-rs/examples/bench/mlx_bench.py) with matching MLX versions and NumPy on both hosts, full mesh sweep only |

The compatibility target is MLX 0.32.5. Python timings include dispatch
and `mx.eval` on the CPU stream. The Python driver measures out-of-place
reductions only. Specify the interpreters in rank order. Use absolute
paths if non-interactive SSH selects a different environment.

The [published comparison](../README.md#reference-results) pairs jaccl-rs
`7f2dec9` with native MLX JACCL 0.32.4. Both native comparisons require
`lib/libjaccl.dylib` from the same MLX release on both Macs, plus a C++20
toolchain and matching MLX headers on the build host. Set `MLX` and
`PEER_MLX` to the absolute paths of the `mlx` package directories on
ranks 0 and 1. If the paths match, omit the second `-rpath` in each
link command.

```bash
mkdir -p target
examples=crates/jaccl-rs/examples/bench
inc="$MLX/include/mlx/distributed/jaccl/lib"
clang++ -std=c++20 -O3 -DNDEBUG -isystem "$inc" \
  "$examples/jaccl_bench.cpp" -L"$MLX/lib" -ljaccl \
  -Wl,-rpath,"$MLX/lib" -Wl,-rpath,"$PEER_MLX/lib" -o target/jaccl_bench
clang++ -std=c++20 -O3 -DNDEBUG -isystem "$inc" \
  -c "$examples/ffi.cpp" -o target/jaccl_ffi.o
cargo rustc -p jaccl-rs --release --locked --example bench -- --cfg jaccl_bench_ffi \
  -C link-arg="$PWD/target/jaccl_ffi.o" -L native="$MLX/lib" -l dylib=jaccl -l dylib=c++ \
  -C link-arg=-Wl,-rpath,"$MLX/lib" -C link-arg=-Wl,-rpath,"$PEER_MLX/lib"
cp target/release/examples/bench target/jaccl_ffi_bench
cargo build --release --locked --example bench
target/release/examples/bench mesh "$PEER" "$RANK0_IP" \
  --a "$A0" "$A1" --b "$B0" "$B1" --cpp target/jaccl_bench --ffi target/jaccl_ffi_bench
```

Replace `mesh` with `ring` to use the [ring cable pairing](#ring).

## C output initialization

Set the [rank environment](hardware-setup.md#rank-environment) on both
hosts. Build on both before starting the ignored test on each rank.

```bash
cargo test --locked --release -p jaccl-rs-ffi --lib --no-run
cargo test --locked --release -p jaccl-rs-ffi --lib -- tests::output_initialization --exact --ignored --nocapture
```

Each rank reports 51 samples after five warmups at 64 KiB, 4 MiB and
32 MiB of output. Each contributes half the all-gather output. For
receive, ranks take turns receiving the entire output. The test reuses
buffers and verifies them after each call.

Alternate baseline and candidate builds with the same harness. Compare
`call_ns`, which includes output initialization and peer wait.
The barrier, verification and reporting run outside it. Compare receives
by rank and all-gather by the slower rank on each trial.

The C API writes receives directly into caller storage, as it does
for mesh and routed all-gather. Ring all-gather initializes the output
first because it forwards received pieces from that buffer.

## Channel benchmarks

Configure the [two-rank environment](hardware-setup.md#rank-environment)
with one device per direction. Run the same command on both hosts.
Rank 0 requests and rank 1 replies. See [zero-copy channels](registered-regions.md)
for transfer paths, slot sizing and buffer lifetimes.

### Channel round trips

Use [`slot_latency`](../crates/jaccl-rs/examples/slot_latency.rs) for
per-exchange timings.

```bash
export JACCL_PAYLOADS=8192,32768 JACCL_TRIALS=64,2048
export JACCL_MAPPED=1
cargo run --locked --release --example slot_latency
```

| Setting | Meaning |
| ---- | ---- |
| `JACCL_PAYLOADS` | Request bytes, reply bytes |
| `JACCL_TRIALS` | Warmup count, measured count |
| `JACCL_CHANNEL_SLOTS` | **Reply, request** slot bytes. Defaults round each payload plus its header up to whole frames |
| `JACCL_CHANNEL_DEPTH` | Receive slots per rank. Use 4 for 512 KiB each way to fit the receive frame budget |
| `JACCL_MAPPED=1` | Use mapped Linux buffers |
| `JACCL_STAGED=1` | Send ordinary slices. Registered sends are the default |
| `JACCL_STAGE_DMA=1` | Give [Linux staging](linux.md#choosing-the-channel-tx-mapping) the transmit mapping |

Unset flags to disable them. The first output line reports slot sizes,
direct send eligibility and the count of in-slot deliveries. Staged
sends report `direct_tx=false` even with mapped staging. Check the Linux
driver's `mapped_tx` counter for physical DMA frames.

| Rank | First column (ns) | Second column (ns) |
| ---- | ---- | ---- |
| 0 | Submission through acquiring the reply lease | Submission alone |
| 1 | Waiting for the request through posting the reply, including idle time | Reply posting alone |

Each rank fills its outgoing buffer before timing and verifies the tag,
length and payload afterward. Remote preparation and scheduling can
still affect the requester's time. Report rank 0 percentiles across
repeated runs with alternating build order. For round-trip payload
throughput divide the sum of both payloads by elapsed time.

### Channel latency under CPU contention

Compare idle latency with one additional runnable worker per logical
processor on the requester. Keep workers active through warmup and
measurement. Hold responder placement and the driver constant.

Report the payload sizes and p99 for each workload. For an 8 KiB request
and 32 KiB reply, also count exchanges over 500 µs. A short reply post
followed by a long responder wait can reflect a descheduled requester.

### Reassembly allocations

Run the local fake-transport test to check that ordered four-segment
reassembly and delivery allocate nothing after warmup.

```bash
RUSTFLAGS="--cfg jaccl_bench_alloc" cargo nextest run --locked -p jaccl-rs --lib -E 'test(ordered_reassembly_reuses_storage)'
```

### Comparing transfer paths

The [channel benchmark](../crates/jaccl-rs/examples/channel_bench.rs)
reports round-trip latency. Compare plain sends and `into` with the
`region` series from the zero-copy run. For multi-slot replies,
`submit_into` can avoid a final copy when claiming the assembled message.

```bash
cargo build --release --locked --example channel_bench
export JACCL_CHANNEL_PAIR=4096,16384,1000
export JACCL_CHANNEL_SLOTS=20480,8192
export JACCL_CHANNEL_DEPTH=8
unset JACCL_CHANNEL_ZERO_COPY
target/release/examples/channel_bench
JACCL_CHANNEL_ZERO_COPY=1 target/release/examples/channel_bench
```

`JACCL_CHANNEL_PAIR` sets request bytes, reply bytes and iterations per
round. Use the [slot settings](#channel-round-trips) in reply, request order.
Set `JACCL_CHANNEL_ZERO_COPY=1` on both ranks to add registered sends
and leased receives.

The custom exchange runs six rounds with rotating path order. Both ranks
check registered-path payload addresses against the receive arena.
Compare in-slot and staged counts before interpreting the timings.
These counts include warmups. The default suite also covers multi-slot
transfers and two requests in flight.

```bash
unset JACCL_CHANNEL_PAIR JACCL_CHANNEL_SLOTS JACCL_CHANNEL_DEPTH JACCL_CHANNEL_ZERO_COPY
target/release/examples/channel_bench
```

### Metal receive latency

The [Metal example](../crates/jaccl-rs/examples/metal/run.rs) compares
reading a reply from a shared `MTLBuffer` in place (lease) with a CPU
copy into a second shared buffer (copy). Both paths use `submit_region`,
`serve_lease`, `reply` and `wait_lease`. The example rejects staged
deliveries. A [Metal kernel](../crates/jaccl-rs/examples/metal/verify.metal)
checks every word, including the sequence number at both ends.

Both timers start before reclaiming and submitting the request. **Ready**
ends when Metal can read the input. **GPU complete** includes command
encoding, dispatch, synchronization and validation. Reading in place
avoids a CPU payload copy. The example does not measure DRAM traffic.

```bash
cargo build --release --locked --example metal
export JACCL_CHANNEL_SLOTS=20480,8192
export JACCL_CHANNEL_DEPTH=8
JACCL_CHANNEL_PAIR=4096,16384,1000 target/release/examples/metal
```

Use at least two slots per rank. Each payload and its header must fit
in one slot. The reply must contain at least two whole 32-bit words.
Each of six rounds alternates the order of the two paths and excludes
100 warmup pairs. The iteration count specifies measured pairs per round.
Rank 0 reports each round and the median of the round medians in µs.

### Raw RDMA

Run the [region benchmark](../crates/jaccl-rs/examples/region_bench.rs)
on both Macs to measure registered memory without the channel header or
credit protocol. Its JSON output includes a deliberate frame-count mismatch
on a separate queue pair, receive ordering checks and round-trip timings.

```bash
cargo run --release --locked --example region_bench
```
