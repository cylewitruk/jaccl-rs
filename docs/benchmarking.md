# Benchmarking jaccl-rs

Run commands from the workspace root. For hardware measurements, follow the
[RDMA setup instructions](hardware-setup.md#enable-rdma) and keep both hosts and
links idle.

| Benchmark | Where to run | Measures |
| ---- | ---- | ---- |
| [Local reductions](#local-reductions) | One host, no RDMA | CPU reduction throughput and [revision comparisons](#comparing-revisions) |
| [Mesh and ring](#collectives) | Rank 0 launches both ranks over SSH | Collective latency, throughput and [MLX comparisons](#comparison-options) |
| [Small messages](#sustained-small-messages) | Rank 0 | Sustained latency and [back-to-back mesh batches](#back-to-back-mesh) |
| [Allocations](#single-wire-allocations) | Rank 0 | Rust heap allocations per call |
| [C output initialization](#c-output-initialization) | Both ranks | End-to-end receive and all-gather latency |
| [Channels](#channel-benchmarks) | Both ranks | Copied, caller-directed and registered transfers |
| [Metal](#metal-receive-latency) | Both ranks | GPU input readiness and completion |
| [Raw RDMA](#raw-rdma) | Both ranks | Registered-buffer round trips without the channel protocol |

## C output initialization

Set `MLX_RANK`, `MLX_IBV_DEVICES` and `MLX_JACCL_COORDINATOR` as in the
[hardware setup](hardware-setup.md#device-map). Build on both hosts before
starting the ignored test on both ranks.

```bash
cargo test --locked --release -p jaccl-rs-ffi --lib --no-run
cargo test --locked --release -p jaccl-rs-ffi --lib -- tests::output_initialization --exact --ignored --nocapture
```

Each rank reports 51 samples after five warm-ups for each operation and
output size (64 KiB, 4 MiB and 32 MiB). Each rank contributes half the
all-gather output. For receive, the ranks take turns receiving the entire
output. Buffers are reused and checked after each call.

Compare `call_ns` across alternating runs of both builds with the same
test harness. The timer includes any output initialization and peer wait.
The barrier, verification and reporting are outside the timer. Compare
receives by rank and all-gather by the slower rank on each trial.

The C receive path writes directly into caller storage. Mesh and routed
all-gather also skip the initial zero fill. Ring all-gather initializes
the buffer first because it forwards received pieces from that buffer.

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

Use the same benchmark code, toolchain and dependency versions for both
revisions. Set `CRITERION_HOME` to the same absolute path for both builds.

On the baseline revision, save the measurements.

```bash
cargo bench --locked -p jaccl-rs --bench reduce -- --save-baseline base
```

On the revision under test, compare the same operations and input sizes.

```bash
cargo bench --locked -p jaccl-rs --bench reduce -- --baseline base
```

#### Baselines without Criterion

For an older revision with the same reduction API but no benchmark, set
`BASE_REF` to the revision and run the following from the workspace root
instead of the baseline command above. The temporary source tree uses the
current benchmark, manifests and dependency versions.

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

The [two-rank runner](../crates/jaccl-rs/examples/bench/runner.rs) measures
mesh and ring collectives, barriers and send/receive round trips. It can
compare Rust revisions, native MLX JACCL, Rust calling MLX through a C ABI
and the MLX Python API.

Run the following commands on rank 0. The runner copies the executables
to rank 1 and starts both ranks. It needs non-interactive
SSH and SCP access. Each cable needs a reachable IPv4 address outside the
Thunderbolt Bridge.

On rank 0, set `PEER` to rank 1's SSH host and `RANK0_IP` to rank 0's reachable
IPv4 address. Set `A0` and `A1` to cable A's RDMA device names on ranks 0 and 1.
Use `B0` and `B1` for cable B. For one cable, omit `--b` and its arguments.

```bash
cargo build --locked --release --example bench
target/release/examples/bench mesh "$PEER" "$RANK0_IP" --a "$A0" "$A1" --b "$B0" "$B1"
target/release/examples/bench ring "$PEER" "$RANK0_IP" --a "$A0" "$A1" --b "$B0" "$B1"
```

The runner rotates through A, B and both cables (`split`), varying implementation
order across six rounds. The full sweep uses three warm-ups and 5–200 timed calls
per operation and size. Group setup, synchronization before each trial and
result checks are outside the timer.

For single calls, the Rust and native C++ drivers vary which operation runs
just before each measurement. In any 18 consecutive trials with all nine operations, each
operation appears twice in each position and follows each other operation
twice within trials. Transitions between trials and partial blocks are
unbalanced. The 1,000-call profile has 55 complete blocks and 10 extra
trials. Some large sizes in the full sweep have fewer than 18 trials.
Use the same driver revision for both builds when comparing libraries.
The mixed batch keeps its rotating order.

### Replaying results

Set `RUN_DIR` to the directory printed by the runner for the run you want
to inspect. Use the same runner build for replay.

```bash
target/release/examples/bench summarize "$RUN_DIR"
target/release/examples/bench distribution "$RUN_DIR"
target/release/examples/bench ranks "$RUN_DIR"
```

`distribution` reports the median of the six run p50s, the median of the
six run p99s, and the lowest and highest run p50. Each trial uses the larger
of the two rank samples. The p99 uses nearest rank and equals the maximum
for runs of fewer than 100 trials.

`ranks` reports arithmetic means across all matched trials from all six runs.
It shows each rank separately, the mean of both ranks, half the mean absolute
difference between ranks, and the mean of the per-trial maxima. The last
column is the sum of the preceding two, before rounding. For example, a
3 µs call on one rank and a 5 µs call on the other contribute 4 µs to the
pair mean and 1 µs to the half-gap.

Each rank starts its own timer when it leaves the barrier. Ranks can leave
at different times, carrying timing differences from one call into the next.
The gap can also reflect peer waiting or local work. The samples alone
cannot distinguish these causes. Use `distribution` for percentiles and
interpret changes near one clock tick with care.

The summary reports latency in µs and throughput in decimal GB/s.
Reductions use f32. Throughput counts input bytes per rank. In a two-rank
`sum_scatter`, each rank sends half its input, so input throughput can
exceed link bandwidth. For `send_recv`, latency covers a round trip and
throughput counts both messages. A barrier uses a one-byte all-sum.

### Mesh

Mesh stripes inputs of 512 KiB or more across both configured links.
For `sum_scatter`, the threshold applies to the output shard.

### Ring

The runner uses one connection per direction. With both cables, rank 0
uses A on the left and B on the right. Rank 1 reverses the order. Each
leg of a send/receive round trip uses one cable at a time.

### Sustained small messages

Measure barriers and 4 KiB payloads with 2,000 warm-up calls and 1,000
timed calls per operation. Replace the runner build command with the
following command.

```bash
cargo rustc -p jaccl-rs --release --locked --example bench -- --cfg jaccl_bench_small
```

Use the same flag for Rust baselines and the [FFI build](#comparison-options).
The native C++ executable reads the schedule from the runner. The Python
comparison supports the full mesh sweep only.

### Back-to-back mesh

Use `jaccl_bench_batch` in place of `jaccl_bench_small` in all Rust builds
and run the mesh benchmark. Each rank synchronizes once per batch, times
nine consecutive 4 KiB operations and checks the outputs afterward.
The mixed batch cycles through all nine operations, excluding the barrier.
Each run uses 2,000 warm-up batches and 1,000 timed batches. Latency is
reported in µs per batch.

### Single-wire allocations

The allocation profile counts Rust heap allocations on the calling thread.
It uses the [sustained schedule](#sustained-small-messages) with one link.
Setup, synchronization before each trial, buffer preparation and result
checks are outside the count. The counter excludes provider allocations
outside the Rust allocator and work on other threads.

```bash
cargo rustc -p jaccl-rs --release --locked --example bench -- --cfg jaccl_bench_alloc
target/release/examples/bench mesh "$PEER" "$RANK0_IP" --a "$A0" "$A1"
target/release/examples/bench ring "$PEER" "$RANK0_IP" --a "$A0" "$A1"
target/release/examples/bench distribution "$RUN_DIR"
```

Use the allocation build for replay and any Rust baseline. Raw counts have
an `alloc` suffix. Rebuild without this flag for timing or MLX comparisons.

### Comparison options

Append any combination of these options to the runner command. Each comparison
runs on both hosts with the same devices as the candidate.

| Option | Implementation |
| ---- | ---- |
| `--baseline PATH` | Saved Rust runner with the same schedule and output format |
| `--cpp target/jaccl_bench` | [Native MLX JACCL](../crates/jaccl-rs/examples/bench/jaccl_bench.cpp) |
| `--ffi target/jaccl_ffi_bench` | [Rust calling MLX JACCL](../crates/jaccl-rs/examples/bench/ffi.rs) |
| `--mlx python3 python3` | [MLX Python](../crates/jaccl-rs/examples/bench/mlx_bench.py) with MLX 0.32.4 and NumPy on both hosts, full mesh sweep only |

The Python timings include dispatch and `mx.eval` on the CPU stream.
The Python driver measures out-of-place reductions only. Specify the local
and remote interpreters in rank order. Use absolute paths if non-interactive
SSH selects a different environment.

Both native MLX comparisons require a C++20 toolchain and MLX headers on
the build host. Set `MLX` and `PEER_MLX` to the absolute paths of the `mlx`
package directories on ranks 0 and 1. Both hosts need `lib/libjaccl.dylib`
from MLX 0.32.4. If the paths match, omit the second `-rpath` in each link
command.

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

### Running ranks separately

Running `cargo run --release --locked --example bench` separately on each host
uses the [environment](hardware-setup.md#rank-environment) and reports rank 0 times only.
With two ranks and two devices, this standalone ring requests both devices
in each direction. Check the [queue-pair requirements](hardware-setup.md#topology-and-queue-pairs)
before using this configuration.

## Channel benchmarks

For hardware measurements, configure the [two-rank environment](hardware-setup.md#device-map)
on both hosts with one device per direction. Run the same command on both ranks.
See [zero-copy channels](registered-regions.md) for transfer paths, slot sizing
and buffer lifetimes.

### Channel round trips

Run [slot_latency](../crates/jaccl-rs/examples/slot_latency.rs) with the
two-rank environment above. Rank 0 requests and rank 1 replies. For
example, run the following on each host.

```bash
export JACCL_PAYLOADS=8192,32768 JACCL_TRIALS=64,2048
export JACCL_MAPPED=1
cargo run --locked --release --example slot_latency
```

- `JACCL_PAYLOADS` gives request and reply bytes. The default slots
  round each payload plus its header up to whole frames. Override with
  `JACCL_CHANNEL_SLOTS` in **reply,request** order.
- `JACCL_TRIALS` gives warm-up and measured counts. For 512 KiB each
  way, use `JACCL_CHANNEL_DEPTH=4` to fit the receive frame budget.
- Registered sends are the default. Set `JACCL_STAGED=1` for ordinary
  slice sends. Add `JACCL_STAGE_DMA=1` on Linux to give staging the TX
  mapping. Unset the flags to disable them. Compare [allocation policies](linux.md#choosing-the-channel-tx-mapping).

The first output line reports the slot sizes, whether the caller's
region can send directly and the number of in-slot deliveries. Staged
sends report `direct_tx=false` even with mapped staging. Check the
Linux driver's `mapped_tx` counter for physical DMA frames.

A comment gives the column names. Each data line gives two durations in nanoseconds. Rank 0 reports elapsed
time from submission through acquiring the reply lease, then submission
time alone. Rank 1 reports elapsed time from waiting through posting a
reply, then reply posting time alone. Its wait includes idle time. Each
rank fills the outgoing buffer before its timer and verifies the tag,
length and payload after it stops. Remote preparation and scheduling
can still affect the requester's time. Report rank 0 percentiles across
repeated runs with alternating build order. For effective round-trip
payload throughput divide the sum of both payloads by elapsed time.

### Channel latency under CPU contention

When waiting for a specific reply, a blocking caller polls for up to
1 ms from the first miss. It checks for progress once more before
yielding, in case the reply arrived while the caller was descheduled.
The channel lock is released between attempts. Operation deadlines and
cancellation still apply on every pass.

During that window the caller does not voluntarily yield its CPU to
other runnable threads. An urgent credit grant ends the window early
so the channel driver can unblock a segmented reply. All other blocking
waits keep their shorter spin count. In production, leave CPU capacity
for the polling thread. The scheduler can still preempt it.

Repeat the `slot_latency` comparison on an idle requester and with one
additional runnable CPU worker per logical processor on that host. Keep
the workers running through warm-up and measurement. Use the same
responder CPU placement and driver in both cases. Record p99 and the
count of exchanges over 500 µs for the 8 KiB / 32 KiB case. Report the
two workloads separately.

A short reply post followed by a long wait on rank 1 can mean rank 0
was delayed before starting its next request. To distinguish scheduling
from transport time, measure time spent yielding on the requester in a
separate diagnostic build. The two ranks' elapsed times alone cannot
identify the cause.

### Reassembly allocations

To check locally that ordered four-segment reassembly and delivery allocate
nothing after warm-up, run the allocation test with the fake transport.

```bash
RUSTFLAGS="--cfg jaccl_bench_alloc" cargo nextest run --locked -p jaccl-rs --lib -E 'test(ordered_reassembly_reuses_storage)'
```

### Comparing transfer paths

The [channel benchmark](../crates/jaccl-rs/examples/channel_bench.rs) reports
round-trip latency. Compare the plain and `into` series with the `region`
series from the zero-copy run. For multi-slot replies, `submit_into` can
avoid a final copy when claiming the assembled message.

```bash
cargo build --release --locked --example channel_bench
export JACCL_CHANNEL_PAIR=4096,16384,1000
export JACCL_CHANNEL_SLOTS=20480,8192
export JACCL_CHANNEL_DEPTH=8
unset JACCL_CHANNEL_ZERO_COPY
target/release/examples/channel_bench
JACCL_CHANNEL_ZERO_COPY=1 target/release/examples/channel_bench
```

- `JACCL_CHANNEL_PAIR` sets request bytes, reply bytes and iterations per round.
- `JACCL_CHANNEL_SLOTS` sets the receive slot sizes in rank order, reply first.
- `JACCL_CHANNEL_DEPTH` sets the number of receive slots per rank.
- `JACCL_CHANNEL_ZERO_COPY=1` on both ranks adds registered sends and leased receives.

The custom exchange runs six rounds with rotating path order. Both ranks
check the payload address against the receive arena. Compare the in-slot
and staged counts before interpreting the timings. These counts include
warm-ups. To include multi-slot transfers and two requests in flight, run
the default suite.

```bash
unset JACCL_CHANNEL_PAIR JACCL_CHANNEL_SLOTS JACCL_CHANNEL_DEPTH JACCL_CHANNEL_ZERO_COPY
target/release/examples/channel_bench
```

### Metal receive latency

The [two-rank example](../crates/jaccl-rs/examples/metal/main.rs) compares
reading a reply directly from a shared `MTLBuffer` (lease) with a CPU copy
to a second shared buffer (copy). Both paths use `submit_region`, `serve_lease`,
`reply` and `wait_lease`. The example rejects staged deliveries. A
[Metal kernel](../crates/jaccl-rs/examples/metal/verify.metal) checks every
word, including the sequence number at both ends of the reply.

Both times start before reclaiming and submitting the request. **Ready**
ends when the input is available to Metal. **GPU complete** includes command
encoding, dispatch, synchronization and validation. Reading in place
avoids a CPU payload copy. The example does not measure DRAM traffic.

```bash
cargo build --release --locked --example metal
export JACCL_CHANNEL_SLOTS=20480,8192
export JACCL_CHANNEL_DEPTH=8
JACCL_CHANNEL_PAIR=4096,16384,1000 target/release/examples/metal
```

Each payload must fit in one slot with its header. Use a reply of at least
two whole 32-bit words. The iteration count specifies pairs of measurements
per round. Rank 0 reports each round and the final medians in µs.

### Raw RDMA

Run the [region benchmark](../crates/jaccl-rs/examples/region_bench.rs) on both
hosts to measure registered memory without the channel header or credit protocol.
Its JSON output includes a deliberate frame-count mismatch on a separate queue
pair, receive ordering checks and round-trip timings.

```bash
cargo run --release --locked --example region_bench
```
