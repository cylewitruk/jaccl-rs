# Zero-copy channels

Register a send buffer to let a producer write the payload in place.
Lease a receive slot to let a consumer read the payload before the
channel reposts the slot. Either choice works independently.

On macOS the device accesses registered memory directly. On Linux use
[mapped buffers](linux.md#mapped-dma-buffers) for direct DMA.
Ordinary Linux registrations still copy through the kernel. For
collectives, see [device memory](device-memory.md).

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

Enable receive leases on each rank that needs to hold a slot.

| Connection | Enable receive leases |
| ---- | ---- |
| Two ranks with a coordinator | `Channel::connect_zero_copy` |
| Custom control stream | `ChannelBuilder::zero_copy` |
| Direct or routed channel set | `with_leases(true)` on the set builder |
| [C API](../crates/jaccl-rs-ffi/README.md#registered-channels-and-mapped-collectives) | `JACCL_RS_MAPPED` in the channel options or set flags |

On a [routed channel](routing.md#asynchronous-channels), the lease
borrows a logical receive slot. A router can copy data between that
slot and a physical link.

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
frames to avoid local protection errors on partial final frames.
For example, reserve 36,864 bytes for a 32,769-byte payload plus its
64-byte header. Use `region_bytes` to account for the peer's slot size
and padding before rounding.

See the [channel benchmarks](benchmarking.md#channel-benchmarks) for
transfer path comparisons, [Metal receive latency](benchmarking.md#metal-receive-latency)
and [raw RDMA measurements](benchmarking.md#raw-rdma).
