# Zero-copy channels

On macOS a registered send lets the RDMA device read the payload from the producer's
buffer. A receive lease lets the consumer read the payload where it arrived.
These are independent choices. They apply to Rust `Channel` operations.
Collectives use their own staging buffers. On Linux the same ownership and
lease API avoids extra user-space staging. [Mapped buffers](linux.md#mapped-dma-buffers)
also avoid the kernel copy. Ordinary Linux registrations use copying I/O.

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

This configuration fits a 4 KiB request and a 16 KiB reply in one slot
each. Rank 0 requests and rank 1 replies.

```rust
use jaccl_rs::{Channel, ChannelOptions, Config, RdmaBackend, ZeroCopy};

let config = Config::from_env()?;
let options = ChannelOptions {
    recv_slot_bytes: Some(if config.rank() == 0 { 20_480 } else { 8_192 }),
    recv_slots: 8,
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
| 4 KiB | 8,192 B | 2 | 32 |
| 16 KiB | 20,480 B | 5 | 32 |
| 1 MiB | 1,052,672 B | 257 | 3 |

The channel allows up to 32 slots and 1,023 posted receive frames in total,
subject to the provider's queue capacity. A send and its receive must span
the same number of frames. Both staged and registered sends to peers supporting short
segments post at least `slot_bytes - 4096 + 1` bytes on Apple receivers
and `slot_bytes - 4096 + 13` on Linux receivers. Size the buffer with
`region_bytes` after setup. Oversized slots can waste link bandwidth
even without payload copies. Staged sends keep the original backing
registration and restore the whole slot on completion.

Credits for free receive slots and inbox entries can ride on the next
outgoing message. The driver schedules a separate grant after 100 µs
if needed. It can send sooner on a shortage, when half a window is owed,
or during drain. A waiting receiver expedites a grant when it has seen
the peer use the last advertised receive or inbox entry.

On Apple senders, round the backing registration up to whole 4 KiB
frames. A 32,769-byte payload plus its 64-byte header failed with a
local protection error at an exact 32,833-byte registration. Registering
36,864 bytes passed with the same wire length. This was observed on a
mixed link with both copied and mapped Linux receives.

See the [channel benchmarks](benchmarking.md#channel-benchmarks) for
transfer path comparisons, [Metal receive latency](benchmarking.md#metal-receive-latency)
and [raw RDMA measurements](benchmarking.md#raw-rdma).
