# jaccl-rs

Unofficial Rust-native port of MLX's JACCL: collective communication (all-reduce, all-gather,
reduce-scatter, send/recv) for Apple silicon Macs over RDMA on Thunderbolt 5 (macOS 26.2+).
Wire-compatible with JACCL as shipped in MLX 0.32.5, built on
[librdma-rs](https://github.com/cylewitruk/librdma-rs), with no C++ toolchain.

> **Unofficial.** Not affiliated with, endorsed by or supported by Apple or the MLX project.

**Status:** tested on two Thunderbolt 5 Macs, against itself and against MLX 0.32.4's JACCL
(mesh and ring, either side as rank 0). Large messages match JACCL's throughput on one and two
links, and 4 KiB collectives take about 3× less time than through MLX; see
[Performance](#performance).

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

`Channel` is a further jaccl-rs extension: point-to-point messages between two jaccl-rs processes,
with requests and correlated replies, one-way messages, non-blocking submission and credit-based
flow control. Messages of any size (up to 4 GiB) travel as segments of the receiver's slot size, and
closing confirms delivery both ways. A reply can be written straight into memory the caller
chooses, such as an MLX array's buffer, as it arrives. See its module docs.

Channels also move messages without copies. Memory the caller registers once
(`Channel::register`), such as a Metal buffer in shared storage, is sent from in place
(`send_region`, `submit_region`, `reply_region`). In zero-copy mode (`ZeroCopy`, both ends
jaccl-rs 0.3 or later), a message that fits one receive slot is claimed where it landed, as a
`Lease` (`serve_lease`, `wait_lease`), and the receive slots can be the caller's memory too.
Thunderbolt needs a send and its receive to span the same number of 4 KiB frames, so size each
direction's slots for its messages: a short message costs its receiver's whole slot in frames.
Larger messages are copied through staging buffers, as before. `ChannelSet` doesn't set up
zero-copy mode yet. See [`docs/registered-regions.md`](docs/registered-regions.md).

`Channel::connect` pairs the two ranks of a two-rank config through its coordinator.
`ChannelBuilder` connects any two processes, in a job of any size or topology, over a control
stream you provide (a `TcpStream`, a `UnixStream`, or your own `ControlStream`, such as a
TLS-wrapped one) or one a `Rendezvous` establishes (`TcpDial`, `TcpAccept`). Identities and a
cancellable `SetupContext` are optional. Each channel uses one queue pair, and Apple's provider
allows 3 per process (shared with any group), so one process reaches at most 3 peers.

`ChannelSet` opens a process's channels to several peers as one operation with one agreed outcome:
every member commits, or every member fails (a member that voted to commit but couldn't learn the
outcome reports `Error::OutcomeUnknown`). Members find each other through a bootstrap `Store`
(`set` and `try_get` to implement your own: a launcher, etcd, Redis), with `MemoryStore`,
`ScopedStore` and `TcpStore` provided. `TcpStore` detects members that disappear, so the others
fail promptly instead of at a deadline. `ChannelSet::from_config` sets one up from a JACCL config,
with rank 0 hosting the store at the coordinator. Each edge's control stream is made by an
`EdgeTransport` (`TcpEdges` by default; implement it for Unix sockets, TLS or a launcher's
sockets). A `FailureDomain` makes channels share their fate: a fault on one aborts the others,
and each peer hears it.

The `fake` feature provides an in-process transport for testing without RDMA hardware.

### Not ported

- MLX's `GroupImpl` adapter (array plumbing; MLX-side only) and group `split` (unsupported in
  JACCL too).

## Performance

The tables report median timings, and throughput derived from them, from single runs between an
M4 Max and an M4 Pro MacBook Pro (macOS 27.2.1), each Thunderbolt 5 link at 80 Gb/s.

**Collectives** are measured on a 2-rank mesh against MLX 0.32.4's JACCL, over 5–200 iterations
after 3 warm-ups. Below 4 MiB, runs vary by about ±10%.

**Small messages** always use one link: as in JACCL, only collectives of 512 KiB or more are
split across links. The difference here is per-call overhead: MLX is timed from Python around
`mx.eval`, so its figures include MLX's Python and graph-evaluation cost per call.

| Collective | Size | jaccl-rs | MLX |
| ---- | ---- | ---- | ---- |
| `all_gather` | 4 KiB | 8.5 µs | 26.8 µs |
| `all_gather` | 64 KiB | 24.0 µs | 36.0 µs |
| `all_reduce` (sum, f32) | 4 KiB | 4.8 µs | 15.8 µs |
| `all_reduce` (sum, f32) | 64 KiB | 14.0 µs | 25.9 µs |

**Large messages** are split across every link. Throughput is bytes per rank over time:

| Collective | Size | jaccl-rs, 1 link | MLX, 1 link | jaccl-rs, 2 links | MLX, 2 links |
| ---- | ---- | ---- | ---- | ---- | ---- |
| `all_gather` | 512 KiB | 5.19 GB/s | 5.15 GB/s | 7.72 GB/s | 7.97 GB/s |
| `all_gather` | 4 MiB | 7.81 GB/s | 7.78 GB/s | 13.71 GB/s | 13.79 GB/s |
| `all_gather` | 64 MiB | 8.20 GB/s | 8.18 GB/s | 15.62 GB/s | 15.59 GB/s |
| `all_reduce` (sum, f32) | 512 KiB | 6.06 GB/s | 5.14 GB/s | 9.91 GB/s | 7.51 GB/s |
| `all_reduce` (sum, f32) | 4 MiB | 8.73 GB/s | 8.43 GB/s | 15.74 GB/s | 14.96 GB/s |
| `all_reduce` (sum, f32) | 64 MiB | 9.28 GB/s | 9.26 GB/s | 18.39 GB/s | 18.27 GB/s |

**Channels** are timed from Rust over one link, the M4 Max requesting and the M4 Pro replying:
sequential exchanges (2,000, 1,000 and 5, top to bottom) after 5 warm-ups. The reply is either
copied out when claimed, or written straight into the caller's buffer as it arrives
(`submit_into`).

| Request | Reply | Copied out | Straight into the buffer |
| ---- | ---- | ---- | ---- |
| 64 B | 64 B | 33.6 µs | 31.7 µs |
| 129 KiB | 1 MiB | 173 µs | 157 µs |
| 64 B | 134 MB | 16.4 ms (8.2 GB/s) | 14.3 ms (9.4 GB/s) |

With two of the 129 KiB / 1 MiB exchanges in flight and no work between them, a channel sustains
about 8,600 a second either way.

**Zero-copy** exchanges, from registered memory into a leased receive slot, against the same
channel's copying ways, with the M4 Pro requesting and slots sized for an 8 KiB request and a
36 KiB reply (3 and 10 frames; 2,000 exchanges, median and 99th percentile):

| Request | Reply | Copied out | Straight into the buffer | Zero-copy |
| ---- | ---- | ---- | ---- | ---- |
| 64 B | 64 B | 21.1 (29.6) µs | 15.1 (21.0) µs | 15.1 (19.1) µs |
| 8 KiB | 36 KiB | 20.8 (23.0) µs | 19.7 (24.5) µs | 14.5 (19.0) µs |

The zero-copy round trip is as fast as raw verbs between the two hosts, which move one frame less
each way without the channel's header (14.3 µs, `examples/region_bench.rs`).
Messages larger than a slot are copied either way, so they gain little: 129 KiB / 1 MiB took
156 µs, as into the buffer. With slots too large for the messages (33 and 17 frames), every
message pays for its receiver's whole slot, zero-copy or not: 8 KiB / 36 KiB then took 33.9 µs.

To reproduce, use the environment shown under [On hardware](#on-hardware), with each rank's own
`MLX_RANK`:

- **Collectives:** run `examples/bench.rs` (or `crates/jaccl-rs/examples/mlx_bench.py` for MLX)
  on every rank.
- **Channels:** run `cargo run --release --example channel_bench` on both hosts, with its default
  slot settings. Rank 0 measures and rank 1 serves. For zero-copy, set
  `JACCL_CHANNEL_ZERO_COPY=1 JACCL_CHANNEL_SLOTS=40960,12288` on both.

For collectives over two links:

- list both devices for each peer in the devices file, so that the nth device on each side is
  the same cable. For example:
  `[[null, ["rdma_en1", "rdma_en3"]], [["rdma_en2", "rdma_en1"], null]]`.
- give each link's interface an IPv4 address outside the Thunderbolt Bridge first. Without one,
  its RDMA device publishes no IPv4-mapped GID and cannot connect.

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
# Every rank: the same environment as for MLX's jaccl backend, with its own MLX_RANK.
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
