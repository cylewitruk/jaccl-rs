# jaccl-rs

Rust implementation of MLX's JACCL collective communication library for Apple silicon
Macs with Thunderbolt 5 RDMA. Supports mesh and ring collectives, point-to-point
transfers and request/reply channels. Built on
[librdma-rs](https://github.com/cylewitruk/librdma-rs). Only the optional native MLX
benchmarks require a C++ toolchain.

> **Unofficial.** This project is independent of Apple and the MLX project.

The collective wire format follows MLX 0.32.5. Interoperability tests use MLX 0.32.4
with either implementation as rank 0.

| Crate | Description |
| ---- | ---- |
| [`jaccl-rs`](crates/jaccl-rs) | Rust collectives and channels |
| [`jaccl-rs-ffi`](crates/jaccl-rs-ffi) | C ABI for C callers and Python's `ctypes` |

## Requirements

- Rust 1.100.1 (pinned in `rust-toolchain.toml`).
- macOS 26.2 or later on Apple silicon. For transfers between hosts, enable
  Thunderbolt 5 RDMA on each Mac as described in Apple's [TN3205][tn3205].

## Usage

Add the crate to your Rust project.

```bash
cargo add jaccl-rs
```

Set the [rank, device map and coordinator](#on-hardware) on each host.
Run the same sequence of collectives on every rank. See the
[Rust API documentation](https://docs.rs/jaccl-rs/latest/jaccl_rs/) for details.

```rust
use jaccl_rs::{Config, ReduceOp};

fn main() -> jaccl_rs::Result<()> {
    let mut group = jaccl_rs::init(&Config::from_env()?)?;
    let mut data = vec![1.0_f32; 1024];
    group.all_reduce_in_place(ReduceOp::Sum, &mut data)?;
    println!("Rank {} received a sum of {}", group.rank(), data[0]);
    Ok(())
}
```

| JACCL | jaccl-rs |
| ---- | ---- |
| side channel (TCP via rank 0, or a custom all-gather) | `TcpAllGather`, `AllGather` |
| `MeshGroup`, `RingGroup`, `init` | `MeshGroup`, `RingGroup`, `Group`, `init` |
| `all_sum` / `all_max` / `all_min` | `all_reduce` / `all_reduce_in_place` with `ReduceOp` |
| `all_gather`, `sum_scatter`, `send`, `recv`, `barrier` | same names |

Collectives stage messages in registered buffers, using 4 KiB frames on macOS 26.2 and
8 size classes from 4 KiB to 512 KiB on macOS 26.3 and later. Messages can exceed
Thunderbolt's 16,773,120-byte limit for a single transfer.

MLX's array adapter and group `split` are outside the Rust API.

### Timeouts and cancellation

Use `Config::with_setup_timeout` for connection setup, `Group::set_timeout` for
individual calls and `Group::abort_handle` for cancellation from another thread.
With `Config::with_abort_channel`, a peer failure or process exit aborts the group.
This requires jaccl-rs on every rank with the option enabled. Recreate the group
after a transfer failure, timeout or abort. An argument rejected before posting
leaves the group unchanged.

### Channels

`Channel` supports one-way messages, non-blocking submission, correlated replies
and credit-based flow control between two jaccl-rs processes. The receiver's slot
size determines segmentation. The maximum message length is `u32::MAX` bytes.

- `Channel::connect` uses the two-rank coordinator. `ChannelBuilder` accepts a
  control stream or a `Rendezvous` such as `TcpDial` or `TcpAccept`.
- `ChannelSet` connects multiple peers through a bootstrap `Store` and an
  `EdgeTransport`. `ChannelSet::from_config` hosts a `TcpStore` on rank 0.
  A `FailureDomain` propagates faults across channels.

For repeated transfers, [registered regions and receive leases](docs/registered-regions.md)
can avoid CPU payload copies on both ends. The guide covers slot sizing, fallback,
shared Metal buffers and benchmarks.

## On hardware

Assign each Thunderbolt interface a reachable IPv4 address outside the Thunderbolt
Bridge. Run `ibv_devices` on each Mac to list its RDMA devices. For example,
`rdma_en1` corresponds to network interface `en1`.

For two ranks, use the same `devices.json` on both hosts. Replace the example
names with the local device at each end of the cable. Entry `[i][j]` names
the device rank `i` uses to reach rank `j`.

```json
[[null, "rdma_en1"], ["rdma_en2", null]]
```

On both hosts, set `RANK0_IP` to rank 0's reachable IPv4 address. Use a distinct
`MLX_RANK` on each host and the same coordinator port. For a ring, set
`MLX_JACCL_RING=1` on both hosts. Leave it unset for mesh. Run the smoke test
from the repository root on both hosts.

```bash
export MLX_RANK=0  # Use 1 on the other host.
export MLX_IBV_DEVICES="$PWD/devices.json"
export MLX_JACCL_COORDINATOR="$RANK0_IP:12345"
cargo run --release --locked --example smoke
```

For interoperability testing, install MLX and NumPy on the MLX rank and run
`python3 crates/jaccl-rs/examples/mlx_peer.py` there in place of `smoke`.
Both programs verify the same collectives.

Rust also accepts `JACCL_RANK`, `JACCL_IBV_DEVICES`, `JACCL_COORDINATOR` and
`JACCL_RING`. These take precedence over their MLX equivalents.

### Topology and queue pairs

A mesh supports up to eight ranks. Each rank needs one queue pair per peer
per wire. A ring supports up to four connections per direction and needs
one queue pair per connection. Each channel uses one additional queue pair.

[TN3205][tn3205] lists a maximum of ten unreliable connection (UC) queue
pairs. The tested provider allowed three per process across groups and channels.

In a two-rank ring, both neighbours are the same peer. Listing two devices
for that peer makes `init` request four queue pairs per rank. The
[two-cable ring benchmark](docs/collective-benchmarks.md#ring) assigns one
device per direction, using two queue pairs per rank.

## Performance

Two ranks on an M4 Max and an M4 Pro running macOS 27.2.1 with 80 Gb/s Thunderbolt 5 links.
The one-link columns use cable A. Each collective cell shows **jaccl-rs / native
C++ JACCL** from MLX 0.32.4. The 4 KiB and 64 KiB columns show latency in **µs**.
The 64 MiB columns show throughput in **GB/s**.

The [runner](docs/collective-benchmarks.md#running-the-benchmarks) varies implementation
order across six rounds. Each run uses 3 warm-ups and 5–200 timed calls per size
and operation. Results are medians of six run medians, using the slower rank's
time per trial. Both ranks verify results outside the timer.
See [all sizes, both cables, Rust via FFI and MLX Python](docs/collective-benchmarks.md).
For 4 KiB messages, see [sustained latency](docs/collective-benchmarks.md#sustained-small-messages)
and [back-to-back mesh operations](docs/collective-benchmarks.md#back-to-back-mesh).

Reductions use f32. Throughput counts input bytes per rank in decimal GB/s.
Each rank sends half its input for `sum_scatter`, so input throughput can exceed link
bandwidth. For `send/recv`, sizes are per message, latency is round-trip time and
throughput counts both messages.

### Mesh collectives

Mesh uses both configured links from 512 KiB of input per rank. For `sum_scatter` the
threshold applies to the output shard, so two ranks need 1 MiB of input each.

| Operation (Rust / C++) | 4 KiB, 1 link | 64 KiB, 1 link | 64 MiB, 1 link | 64 MiB, 2 links |
| ---- | ---- | ---- | ---- | ---- |
| `all_gather` | 6.53 / 6.52 | 13.40 / 14.35 | 8.23 / 8.15 | 15.45 / 15.18 |
| `all_reduce_in_place` (sum) | 6.75 / 6.10 | 13.31 / 14.05 | 9.28 / 9.28 | 18.41 / 18.39 |
| `all_reduce` (sum) | 6.83 / 6.42 | 13.55 / 16.21 | 9.29 / 9.28 | 18.41 / 18.38 |
| `all_reduce_in_place` (min) | 6.78 / 6.40 | 13.68 / 15.40 | 9.28 / 9.28 | 18.41 / 18.39 |
| `all_reduce` (min) | 6.79 / 6.58 | 13.52 / 16.06 | 9.29 / 9.28 | 18.41 / 18.38 |
| `all_reduce_in_place` (max) | 6.73 / 6.52 | 13.42 / 15.45 | 9.28 / 9.28 | 18.41 / 18.38 |
| `all_reduce` (max) | 6.79 / 6.40 | 13.62 / 16.31 | 9.29 / 9.28 | 18.41 / 18.38 |
| `sum_scatter` | 6.19 / 5.73 | 8.71 / 9.65 | 16.58 / 16.26 | 31.07 / 30.18 |
| `send/recv` | 15.83 / 13.85 | 27.56 / 27.28 | 9.37 / 9.37 | 18.61 / 18.61 |

### Ring collectives

The runner builds a `RingGroup` with one left and one right connection per rank.
They share a cable for 1 link and use separate cables for 2 links. Each leg of a
`send/recv` round trip uses one cable.

| Operation (Rust / C++) | 4 KiB, 1 link | 64 KiB, 1 link | 64 MiB, 1 link | 64 MiB, 2 links |
| ---- | ---- | ---- | ---- | ---- |
| `all_gather` | 7.23 / 6.15 | 12.88 / 13.59 | 8.30 / 8.14 | 14.59 / 14.50 |
| `all_reduce_in_place` (sum) | 11.10 / 9.94 | 14.58 / 17.73 | 9.21 / 9.21 | 18.27 / 18.28 |
| `all_reduce` (sum) | 11.74 / 9.89 | 14.69 / 17.56 | 9.21 / 9.21 | 18.25 / 18.26 |
| `all_reduce_in_place` (min) | 11.42 / 9.83 | 14.58 / 17.84 | 9.21 / 9.21 | 18.27 / 18.28 |
| `all_reduce` (min) | 11.89 / 9.84 | 14.73 / 17.47 | 9.21 / 9.21 | 18.25 / 18.26 |
| `all_reduce_in_place` (max) | 11.71 / 9.90 | 14.55 / 17.68 | 9.21 / 9.21 | 18.27 / 18.28 |
| `all_reduce` (max) | 11.74 / 9.92 | 14.73 / 17.81 | 9.21 / 9.21 | 18.25 / 18.25 |
| `sum_scatter` | 7.07 / 5.74 | 8.48 / 8.57 | 18.39 / 18.38 | 36.36 / 36.35 |
| `send/recv` | 11.53 / 12.12 | 27.39 / 27.08 | 9.37 / 9.37 | 9.37 / 9.37 |

### Barrier latency

A one-byte all-sum on each rank, in µs (Rust / C++).

| Barrier (µs) | Cable A | Cable B | Both cables |
| ---- | ---- | ---- | ---- |
| Mesh | 5.75 / 5.17 | 5.83 / 5.25 | 5.50 / 6.57 |
| Ring | 11.66 / 9.18 | 11.28 / 9.44 | 11.57 / 9.79 |

### Channel latency

On one link, an 8 KiB request and 36 KiB reply took **14.50 µs** with registered
sends and leased receives, versus **19.05 µs** with copies. For 64-byte messages,
both paths took about 11 µs. See [channel benchmarks](docs/registered-regions.md#channel-benchmarks)
for the slot sizes, copy paths and reproduction commands.

The [Metal example](crates/jaccl-rs/examples/metal/main.rs) reads replies directly
from a shared receive slot and compares that with a CPU copy into a second
buffer. See [GPU timings and commands](docs/registered-regions.md#metal-receive-latency).

### Local reduction benchmarks

[Criterion](crates/jaccl-rs/benches/reduce.rs) measures in-place `reduce_into` and out-of-place
`reduce_to` for f32 sum, min and max on 64 KiB, 512 KiB and 4 MiB inputs. Throughput counts
one input slice per call. Setup and verification run outside the timer. No RDMA device is needed.

```bash
cargo bench --locked -p jaccl-rs --bench reduce
```

Append `-- --test` to check all 18 cases once. See
[comparing revisions](docs/collective-benchmarks.md#comparing-local-reductions)
for the Criterion baseline procedure.

## Building

Install [cargo-nextest](https://nexte.st/docs/installation/pre-built-binaries/)
for the test suite. Run these commands from the repository root.

```bash
cargo build --locked --workspace
cargo nextest run --locked --workspace --all-features
cargo test --locked --workspace --all-features --doc
```

The tests run collectives across in-process ranks on fake links that enforce
receive posting, matching frame counts and per-protection-domain registration.
No test opens an RDMA device.

### Developing against a local librdma-rs

`librdma-rs` comes from crates.io. To build against a local checkout instead, for example to
change it alongside this crate, add the following patch to `.cargo/config.toml`
(ignored by Git).

```toml
[patch.crates-io]
librdma-rs = { path = "../librdma-rs/crates/librdma-rs" }
librdma-sys = { path = "../librdma-rs/crates/librdma-sys" }
```

Remove the patch entries to return to the crates.io versions.

## License

Licensed under either of

- Apache License, Version 2.0 ([LICENSE-APACHE](LICENSE-APACHE))
- MIT license ([LICENSE-MIT](LICENSE-MIT))

at your option.

jaccl-rs is derived from MLX's JACCL, which is MIT-licensed; see [NOTICE](NOTICE).

Unless you explicitly state otherwise, any contribution intentionally submitted for inclusion
in the work by you, as defined in the Apache-2.0 license, shall be dual licensed as above,
without any additional terms or conditions.

[tn3205]: https://developer.apple.com/documentation/technotes/tn3205-low-latency-communication-with-rdma-over-thunderbolt
