# Zero-copy channels

A registered send lets the RDMA device read the payload from the producer's
buffer. A receive lease lets the consumer read the payload where it arrived.
These are independent choices. They apply to Rust `Channel` operations.
Collectives use their own staging buffers.

## Choosing a transfer path

| Workload | API | Payload movement |
| ---- | ---- | ---- |
| Occasional messages or short-lived inputs | `submit` and `wait` | Copies the request into staging and the reply into the caller's slice |
| Fixed reply destination, including multi-slot replies | `exchange` or `submit_into` | Copies each received segment into the destination, avoiding a final copy on claim |
| Reusable output from a producer | `send_region`, `submit_region`, `reply_region` | Sends from a registered buffer when the payload fits one peer slot |
| Consumer can borrow the received bytes | `serve_lease`, `wait_lease` | Borrows the receive slot when available, otherwise borrows the assembled message |

Use registered buffers when the producer can write the payload in place and
reuse the registration. Copying an existing payload into a registered buffer
still costs a copy. For small messages, [slot size](#sizing-the-slots) can
matter more than the choice of API.

## Receiving in place

For two ranks, use `Channel::connect_zero_copy`. For a custom control stream
use `ChannelBuilder::zero_copy`. The peer must support short segments
(jaccl-rs 0.3 or later). Enable zero-copy mode on each rank that needs to
retain received slots. `ChannelSet` and the C ABI do not expose this mode.

This configuration fits an 8 KiB request and a 36 KiB reply in one slot
each. Rank 0 requests and rank 1 replies.

```rust
use jaccl_rs::{Channel, ChannelOptions, Config, RdmaBackend, ZeroCopy};

let config = Config::from_env()?;
let options = ChannelOptions {
    recv_slot_bytes: Some(if config.rank() == 0 { 40_960 } else { 12_288 }),
    recv_slots: 31,
    ..ChannelOptions::default()
};
let channel = Channel::connect_zero_copy(
    &mut RdmaBackend::new()?,
    &config,
    &options,
    &ZeroCopy::new(),
)?;
```

- Claim requests with `serve_lease` and replies with `wait_lease`. Both return a
  `Lease` that dereferences to the payload bytes. An ordinary `reply` can still
  land in the requester's original slot.
- Check `Lease::in_slot()` before using an arena offset. Multi-segment messages
  and arrivals beyond `ZeroCopy::max_held` use separate storage. Unclaimed
  messages count toward this limit, which defaults to `recv_slots - 1`.
- Drop a lease when the consumer finishes so the channel can repost the slot.
  Holding many leases reduces the credits available to the sender.
- For `submit_into`, follow the [destination lifetime contract](../crates/jaccl-rs/src/channel.rs).
  Claim a fitting reply with `wait` and an empty slice. A lease claim on an
  explicit destination copies the reply to release that destination.

### Shared Metal buffers

Use `ZeroCopy::recv_arena` to supply a dedicated shared allocation of at least
`recv_slots × recv_slot_bytes` bytes. Each slot starts with a 64-byte header.
The payload offset is the lease's address minus the arena base. Check
`in_slot()` first and handle a staged reply separately.

Keep the lease alive through GPU completion, including cancellation and error
paths. Only read the leased payload range. Other slots may have outstanding
receives. A GPU producer must finish writing its send buffer before posting it.

The [Metal example](../crates/jaccl-rs/examples/metal/gpu.rs) binds the arena
at the payload offset and waits for command completion before releasing the
lease. Use a separate buffer if the GPU needs the data longer than you can
afford to hold a receive slot.

## Sending from registered memory

1. Register initialized, stable memory once with `Channel::register`, supplying
   all channels that will send from it. Split the registration into disjoint
   parts for concurrent sends.
2. Call `channel.region_bytes(len)` to size a part for the peer. Allow for
   the header and padding. `None` means a multi-slot send, which uses staging.
3. Write the payload at `jaccl_rs::channel::HEADER_BYTES`. Pass the whole
   part and the payload length to the region send. The channel writes the
   header and clears the required padding.
4. Save the returned `Sent` handle. Use `channel.reclaim` on the sending
   channel or `Sent::try_reclaim` before reusing the part. On error,
   `RegionError::sent` retains the handle.

Both registration APIs are unsafe. Keep the allocation valid through
deregistration and access it only through the registered parts or leases.
The owner's destructor can run under the channel lock. It must not call
into a channel or drop a lease. See the [API contracts](../crates/jaccl-rs/src/channel/zero_copy.rs)
and [working example](../crates/jaccl-rs/examples/channel_bench.rs).

## Sizing the slots

Each rank sets its own receive slot size. Receives are consumed in posting
order. A message tag cannot select a different slot. Round the common payload
size plus the 64-byte header up to a multiple of 4,096 bytes. Set
`max_recv_payload` separately to cover the largest accepted message.

| Payload | Slot size | Frames per slot | Maximum receive slots |
| ---- | ---- | ---- | ---- |
| 64 B | 4,096 B | 1 | 32 |
| 8 KiB | 12,288 B | 3 | 32 |
| 36 KiB | 40,960 B | 10 | 32 |
| 1 MiB | 1,052,672 B | 257 | 3 |

The channel allows up to 32 slots and 1,023 posted receive frames in total,
subject to the provider's queue capacity. A send and its receive must span
the same number of frames. A registered send to a peer supporting short
segments posts at least `slot_bytes - 4096 + 1` bytes. Oversized slots can
therefore waste link bandwidth even without payload copies.

## Channel benchmarks

One Thunderbolt 5 link, M4 Max requesting and M4 Pro replying. Times are
round-trip µs, reported as the median of six round p50s. The first two paths
use a plain channel. A separate run uses registered sends and lease claims on
both ranks. The last column reports the observed in-slot share for that path
in both directions. Slot sizes are in rank order, reply first.

| Request / reply (B) | Slots (B) | Depth | Iterations per round | Copied | `submit_into` | Registered + leased | In slot |
| ---- | ---- | ---- | ---- | ---- | ---- | ---- | ---- |
| 64 / 64 | 4096,4096 | 31 | 2000 | 10.75 | 10.80 | 10.50 | 100% |
| 8192 / 36864 | 40960,12288 | 31 | 2000 | 19.05 | 18.85 | 14.50 | 100% |
| 12224 / 40896 | 40960,12288 | 31 | 1200 | 19.10 | 18.60 | 15.95 | 100% |
| 12225 / 40897 | 40960,12288 | 31 | 1200 | 35.30 | 34.30 | 35.75 | 0% |
| 132224 / 1049216 | 1052672,135168 | 3 | 400 | 186.20 | 172.55 | 140.55 | 100% |
| 132224 / 1049216 | 135168,69632 | 31 | 400 | 173.80 | 157.85 | 156.30 | 0% |
| 64 / 64 | 1052672,135168 | 3 | 300 | 141.25 | 141.50 | 143.80 | 100% |

Adding one byte in each direction at the slot limit forces both messages
through staging. With the larger slots in the last row, even a 64-byte
message occupies 33 request frames and 257 reply frames.

### Multi-slot replies

For large replies, `submit_into` can avoid the cost of copying the complete
message on claim. In a separate run of the [default channel suite](#running-the-benchmarks),
a 64-byte request and a 134,283,392-byte reply took 16.4 ms with `wait` and
14.3 ms with `submit_into` (8.2 and 9.4 GB/s). Each median covers five
exchanges after five warm-ups on a plain channel with 135,168-byte reply
slots and 69,632-byte request slots.

### Metal receive latency

The [two-rank example](../crates/jaccl-rs/examples/metal/main.rs) compares
reading a reply directly from a shared `MTLBuffer` (lease) with a CPU copy
to a second shared buffer (copy). Both paths use `submit_region`, `serve_lease`,
`reply` and `wait_lease`. The example rejects staged deliveries. A
[Metal kernel](../crates/jaccl-rs/examples/metal/verify.metal) checks every
word, including the sequence number at both ends of the reply.

Both times start before reclaiming and submitting the request. **Ready**
ends when the input is available to Metal. **GPU complete** includes command
encoding, dispatch, synchronization and validation. Times are in µs, reported
as the median of six round medians. Each round alternates the order of the
two paths for 100 warm-up pairs and 800 measured pairs.

| Request (B) | Reply | Reply slot | Ready, copy / lease | GPU complete, copy / lease |
| ---- | ---- | ---- | ---- | ---- |
| 16448 | 32 KiB | 36 KiB | 18.40 / 17.63 | 113.58 / 112.58 |
| 16448 | 32 KiB | 92 KiB | 24.67 / 24.02 | 121.41 / 119.45 |
| 16480 | 64 KiB | 92 KiB | 25.81 / 24.71 | 120.93 / 118.74 |
| 16512 | 88 KiB | 92 KiB | 28.63 / 27.21 | 126.37 / 123.46 |

Reading in place made the input ready sooner in all 24 rounds. GPU completion
times varied more between rounds than the 1–3 µs differences between the
reported medians. Treat those differences as indicative for this kernel.
Reading in place avoids one CPU read and one write per payload byte.
The benchmark does not measure DRAM traffic or concurrent GPU throughput.

Configure [two ranks](../README.md#on-hardware) on one link. Build on both
hosts, then run each row on both ranks before starting the next. The example
compiles the shader at startup. The Metal bindings are development dependencies.

```bash
cargo build --release --locked --example metal
export JACCL_CHANNEL_DEPTH=32
export JACCL_CHANNEL_SLOTS=36864,20480
JACCL_CHANNEL_PAIR=16448,32768,800 target/release/examples/metal
export JACCL_CHANNEL_SLOTS=94208,20480
JACCL_CHANNEL_PAIR=16448,32768,800 target/release/examples/metal
JACCL_CHANNEL_PAIR=16480,65536,800 target/release/examples/metal
JACCL_CHANNEL_PAIR=16512,90112,800 target/release/examples/metal
```

`JACCL_CHANNEL_PAIR` sets request bytes, reply bytes and measured pairs per
round. `JACCL_CHANNEL_SLOTS` sets reply and request slot bytes, respectively.
Each payload must fit with its header. Use a reply of at least two whole
32-bit words. Rank 0 prints one line per round and the final medians.

## Running the benchmarks

Configure the [two-rank environment](../README.md#on-hardware) on both hosts
with one device per direction. Run the same command on both ranks for each
measurement. Keep both hosts and the link idle.

```bash
cargo build --release --locked --example channel_bench
export JACCL_CHANNEL_PAIR=8192,36864,2000
export JACCL_CHANNEL_SLOTS=40960,12288
export JACCL_CHANNEL_DEPTH=31
unset JACCL_CHANNEL_ZERO_COPY
target/release/examples/channel_bench
JACCL_CHANNEL_ZERO_COPY=1 target/release/examples/channel_bench
```

`JACCL_CHANNEL_PAIR` sets request bytes, reply bytes and timed iterations.
Each path runs five warm-ups per round. Use the other rows' slot sizes,
depths and iteration counts to reproduce them. Compare the unlabeled and
`into` series from the plain run with the `region` series from the second
run. The in-slot and staged counts include warm-ups. Each rank checks the
lease address against the arena and the header offset.

For the full [channel suite](../crates/jaccl-rs/examples/channel_bench.rs),
including multi-slot transfers and two requests in flight, use the defaults.

```bash
unset JACCL_CHANNEL_PAIR JACCL_CHANNEL_SLOTS JACCL_CHANNEL_DEPTH JACCL_CHANNEL_ZERO_COPY
target/release/examples/channel_bench
```

### Raw RDMA

Run the [region benchmark](../crates/jaccl-rs/examples/region_bench.rs) on both
hosts to measure registered memory without the channel header or credit protocol.
Its JSON output includes a deliberate frame-count mismatch on a separate queue
pair, receive ordering checks and round-trip timings.

```bash
cargo run --release --locked --example region_bench
```

This separate one-link run used pre-posted receives and busy polling, with
the M4 Pro requesting and the M4 Max replying. The host roles are reversed
from the channel benchmark and the frame counts differ, so subtracting
these times from the channel results would not isolate channel overhead.

| Request | Reply | Median | p99 |
| ---- | ---- | ---- | ---- |
| 64 B | 64 B | 9.0 µs | 10.7 µs |
| 8 KiB | 36 KiB | 14.3 µs | 15.8 µs |
