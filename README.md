# jaccl-rs

Rust collectives and point-to-point channels over Thunderbolt RDMA.
Apple silicon Macs use [librdma-rs](https://github.com/cylewitruk/librdma-rs).
Linux hosts use the experimental [`tb_uc` driver][driver].

Mesh and ring collectives use the MLX JACCL 0.32.5 wire protocol.
Streaming gather, routing and channels require jaccl-rs on all ranks.

[driver]: https://github.com/cylewitruk/linux-thunderbolt-rdma/tree/726369b51582ef615c213479f34f714142706536

> **Unofficial.** This project is independent of Apple and the MLX project.

| Crate | Description |
| ---- | ---- |
| [`jaccl-rs`](crates/jaccl-rs) | Rust collectives and channels |
| [`jaccl-rs-ffi`](crates/jaccl-rs-ffi) | C ABI for C callers and Python's `ctypes` |

## Requirements

Use the same jaccl-rs version on every rank. The workspace pins Rust
1.100.1 in `rust-toolchain.toml`.

| Group | Host requirements | Setup |
| ---- | ---- | ---- |
| Apple silicon Macs | macOS 26.2 or later, Thunderbolt 5 RDMA enabled | [Mac setup](docs/hardware-setup.md) |
| Linux and Apple silicon Macs | `tb_uc` on Linux, macOS 26.3 or later with Thunderbolt 5 RDMA enabled | [Linux driver and device map](docs/linux.md) |

## Quick start

In your application, choose one dependency source.

```bash
cargo add jaccl-rs                                  # Published release
cargo add --path /path/to/jaccl-rs/crates/jaccl-rs  # Local checkout
```

For a release candidate, pin the exact version on every rank, for example
`cargo add 'jaccl-rs@=0.4.0-rc.1'`. Remove the pin when upgrading to stable.

[Configure the ranks, device map and coordinator](docs/hardware-setup.md#device-map),
then run this program on both jaccl-rs ranks. Each rank prints a sum of `2`.

```rust
use jaccl_rs::{Config, ReduceOp};

fn main() -> jaccl_rs::Result<()> {
    let mut group = jaccl_rs::init(&Config::from_env()?)?;
    let mut data = vec![1.0_f32; 1024];
    group.all_reduce_in_place(ReduceOp::Sum, &mut data)?;
    println!("Rank {} received a sum of {}", group.rank(), data[0]);
    group.close()
}
```

## Features

- **[Mesh and ring collectives](docs/hardware-setup.md#topology-and-queue-pairs)**
  support all-reduce (sum, min and max), all-gather, sum-scatter, barriers
  and point-to-point sends and receives.
- **[Cooperative routing](docs/routing.md)** supports point-to-point forwarding
  and collectives on sparse graphs between jaccl-rs ranks.
- **[MLX interoperability](docs/hardware-setup.md#mlx-interoperability)**
  lets Rust and MLX ranks participate in the same group. The Rust API
  excludes MLX's array adapter and group `split`.
- **Channels** support one-way messages, non-blocking submission,
  correlated replies and credit-based flow control between jaccl-rs peers.
  [Routed channel sets](docs/routing.md#asynchronous-channels) forward
  traffic across sparse graphs without application polling on relays.
  [Choose a CPU for the router](docs/routing.md#router-placement) outside
  the application's compute pool.
- **[Zero-copy channels](docs/registered-regions.md)** can send from registered
  memory and lease received payloads in place, including in
  [shared Metal buffers](docs/registered-regions.md#shared-metal-buffers).
- **[Device memory and direct transport](docs/device-memory.md)** support
  mapped Linux slots and streaming gather callbacks. On Linux, the
  experimental CUDA adapter stages transfers through pinned host memory.
  CUDA test coverage is limited to a CPU stand-in.
- **Timeouts and cancellation** let you bound setup and transfer times and
  cancel transfers from another thread. An optional abort channel propagates
  peer failures when every rank enables it.
- **Acknowledged shutdown** uses the setup connection. After matching all
  transfers, call `group.close()?` on every jaccl-rs rank, including idle
  ranks. Each rank waits for everyone to finish before releasing links and
  for everyone to release links before returning success. Set a group
  timeout to bound control waits. Use ordinary drop for local cleanup or
  with MLX peers.

On meshes with three or more ranks, floating-point reductions can vary
across calls due to receive order. All ranks agree within each all-reduce.

### Silent loss

UC sends can complete locally without reaching the receiver. When
all ranks [negotiate sequencing](docs/hardware-setup.md#sequence-negotiation),
a gap stops the group before it uses the mismatched payload. Check
`group.is_sequenced()` after setup. An MLX or pre-sequencing peer selects
the original format, where a later post can satisfy a missing receive.
Conflicting nonzero offers fail setup. A lost final post has no successor
to expose the gap.

Set a timeout on every rank. To confirm all ranks finished a matching
operation before using its output or starting the next transfer, enable
`config.with_abort_channel(true)` on all ranks and call
`group.control_barrier()?` after the operation. This adds a TCP round
trip through rank 0. All peers must support `control_barrier`.
The ordinary `barrier()` shares the data path.
Neither barrier checks payload integrity.

Channels check consecutive message IDs. Use deadlines and `close` to detect
an incomplete drain. A successful `flush` confirms only local completion.

## Reference results

Each cell shows **jaccl-rs / native C++** for [jaccl-rs at 7f2dec9][snapshot]
and MLX JACCL 0.32.4 on two Apple silicon Macs with 80 Gb/s Thunderbolt 5
links. Latency uses one link. Throughput counts input bytes per rank in
decimal GB/s. The benchmark record omits the macOS version.

| Topology | Operation | 4 KiB (µs) | 64 KiB (µs) | 64 MiB, 1 link (GB/s) | 64 MiB, 2 links (GB/s) |
| ---- | ---- | ---- | ---- | ---- | ---- |
| Mesh | `all_gather` | 6.53 / 6.52 | 13.40 / 14.35 | 8.23 / 8.15 | 15.45 / 15.18 |
| Mesh | `all_reduce` (sum) | 6.83 / 6.42 | 13.55 / 16.21 | 9.29 / 9.28 | 18.41 / 18.38 |
| Mesh | `send/recv` | 15.83 / 13.85 | 27.56 / 27.28 | 9.37 / 9.37 | 18.61 / 18.61 |
| Ring | `all_gather` | 7.23 / 6.15 | 12.88 / 13.59 | 8.30 / 8.14 | 14.59 / 14.50 |
| Ring | `all_reduce` (sum) | 11.74 / 9.89 | 14.69 / 17.56 | 9.21 / 9.21 | 18.25 / 18.26 |
| Ring | `send/recv` | 11.53 / 12.12 | 27.39 / 27.08 | 9.37 / 9.37 | 9.37 / 9.37 |

Results are medians of six run medians from the
[full sweep](docs/benchmarking.md#collectives). Each trial uses the slower
rank. All-reduce sums f32 values. Send/receive measures a round trip and
counts both messages.

[snapshot]: https://github.com/cylewitruk/jaccl-rs/commit/7f2dec9accdeed448e39912fd782c96fc3ef7f1e3863c9bc5e6999a61742d21c

## Documentation

- [Rust API](https://docs.rs/jaccl-rs/latest/jaccl_rs/) and [C API](crates/jaccl-rs-ffi/README.md)
- [Hardware setup and MLX interoperability](docs/hardware-setup.md)
- [Linux driver and device map](docs/linux.md)
- [Sparse groups and routed channels](docs/routing.md)
- [Device memory and mapped buffers](docs/device-memory.md)
- [Zero-copy channels and shared Metal buffers](docs/registered-regions.md)
- [Benchmarking and native MLX comparisons](docs/benchmarking.md)
- [Releasing both crates](docs/releasing.md)
- [Release notes and upgrades](CHANGELOG.md)

## Custom providers

Implement [`Link`](https://docs.rs/jaccl-rs/latest/jaccl_rs/trait.Link.html)
for the transport and `Backend` to open links. `Link::frozen_bytes` must
expose the entire frozen send buffer as a read-only slice, including
while a send is in flight.

## Building

Install [cargo-nextest](https://nexte.st/docs/installation/pre-built-binaries/)
for the test suite. Run these commands from the repository root.

```bash
cargo build --locked --workspace
cargo nextest run --locked --workspace --all-features
cargo test --locked --workspace --all-features --doc
```

The default test run needs no RDMA hardware. For a live link, run the
[connection check](docs/hardware-setup.md#verify-the-connection).

With the `fake` feature, `fabric.drop_send("a/b", 2)` drops the second
subsequent send from device `a/b` while completing it locally. Use unique
names per direction and check `pending_drops()` after the test. This
simulates loss of whole posts. Frame damage, DMA timing and controller
recovery require hardware.

Use the [collective simulator](docs/simulation.md) for deterministic
virtual time, mixed link rates, queue budgets and fault injection without
a second machine.

## License

Licensed under either of

- Apache License, Version 2.0 ([LICENSE-APACHE](LICENSE-APACHE))
- MIT license ([LICENSE-MIT](LICENSE-MIT))

at your option.

jaccl-rs is derived from MLX's JACCL, which is MIT-licensed; see [NOTICE](NOTICE).

Unless you explicitly state otherwise, any contribution intentionally submitted for inclusion
in the work by you, as defined in the Apache-2.0 license, shall be dual licensed as above,
without any additional terms or conditions.
