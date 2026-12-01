# jaccl-rs

Unofficial Rust-native port of MLX's JACCL: collective communication (all-reduce, all-gather,
reduce-scatter, send/recv) for Apple silicon Macs over RDMA on Thunderbolt 5 (macOS 26.2+).
Wire-compatible with JACCL as shipped in MLX 0.32.5, built on
[librdma-rs](https://github.com/cylewitruk/librdma-rs), with no C++ toolchain.

> **Unofficial.** Not affiliated with, endorsed by or supported by Apple or the MLX project.

**Status:** tested on two Thunderbolt 5 Macs, against itself and against MLX 0.32.4's JACCL
(mesh and ring, either side as rank 0). Large messages match JACCL's throughput, and small
messages have 3–4× lower latency than going through MLX.

| Crate | Description |
| ---- | ---- |
| [`jaccl-rs`](crates/jaccl-rs) | The port, as a Rust library. |
| [`jaccl-rs-ffi`](crates/jaccl-rs-ffi) | A C ABI over it (`libjaccl_rs_ffi.dylib`), for C callers and Python's `ctypes`. |

## Usage

```rust
use jaccl_rs::{Config, ReduceOp};

// JACCL_RANK, JACCL_IBV_DEVICES and JACCL_COORDINATOR (or the MLX_* names),
// as for MLX's `jaccl` backend.
let mut group = jaccl_rs::init(&Config::from_env()?)?;
let mut data = vec![1.0_f32; 1024];
group.all_reduce_in_place(ReduceOp::Sum, &mut data)?;
```

| JACCL | jaccl-rs |
| ---- | ---- |
| side channel (TCP via rank 0, or a custom all-gather) | `TcpAllGather`, `AllGather` |
| `MeshGroup`, `RingGroup`, `init` | `MeshGroup`, `RingGroup`, `Group`, `init` |
| `all_sum` / `all_max` / `all_min` | `all_reduce` / `all_reduce_in_place` with `ReduceOp` |
| `all_gather`, `sum_scatter`, `send`, `recv`, `barrier` | same names |

Messages are staged through registered buffers of JACCL's 8 size classes (4 KiB to 512 KiB),
so any length works, including beyond Thunderbolt's 16,773,120-byte message limit.

### Beyond JACCL

JACCL blocks indefinitely on a missing peer. jaccl-rs adds opt-in cancellation:

- `Group::set_timeout`: a per-call deadline.
- `Group::abort_handle`: abort from another thread.
- `Config::with_setup_timeout`: bound setup.
- `Config::with_abort_channel`: keep the TCP side channel open, so a fault on any rank, or its
  process exiting, aborts every rank. Every rank must enable it, so not with MLX ranks.

A failed, timed-out or aborted call poisons the group; form a new one.

`Channel` is a further jaccl-rs extension: point-to-point messages between two jaccl-rs ranks, with
requests and correlated replies, one-way messages, non-blocking submission and credit-based flow
control. See its module docs.

The `fake` feature provides an in-process transport for testing without RDMA hardware.

### Not ported

- MLX's `GroupImpl` adapter (array plumbing; MLX-side only) and group `split` (unsupported in
  JACCL too).
- JACCL's fixed thread pool: extra wires run on scoped threads per collective.

## Requirements

- macOS 26.2 or later on Apple silicon, with Thunderbolt 5 RDMA enabled between the hosts. See
  Apple's [TN3205][tn3205].
- Rust 1.100.1 (pinned in `rust-toolchain.toml`).

## Building

```bash
cargo nextest run
```

Unit and property tests run the collectives across in-process ranks on fake links that enforce
Thunderbolt's rules (sends wait for receives, matching frame counts, per-PD registration). No
test opens an RDMA device.

### Developing against a local librdma-rs

`librdma-rs` comes from crates.io. To build against a local checkout instead, for example to
change it alongside this crate, add a `.cargo/config.toml` (ignored by Git) that patches it:

```toml
[patch.crates-io]
librdma-rs = { path = "../librdma-rs/crates/librdma-rs" }
librdma-sys = { path = "../librdma-rs/crates/librdma-sys" }
```

Delete the file once the change is released.

### On hardware

`examples/smoke.rs` runs a fixed sequence of all-gathers, all-reduces and send/recv and verifies
the results; `examples/mlx_peer.py` runs the same sequence through MLX, so either side can be
JACCL:

```bash
# Every rank: the same environment as for MLX's jaccl backend.
export MLX_RANK=0 MLX_IBV_DEVICES=devices.json MLX_JACCL_COORDINATOR=172.31.251.1:12345
cargo run --release --example smoke             # jaccl-rs rank
python crates/jaccl-rs/examples/mlx_peer.py     # or an MLX rank
```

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
