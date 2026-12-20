# Device memory and direct transport

Application buffers can live on a device with no CPU address. Transport
slots must be CPU-accessible so jaccl-rs can read and write the protocol
headers and payload. Whether a link can use DMA on a particular slot
depends on its registration.

## Choosing a path

| Application | Rust API | Where the bytes move |
| ---- | ---- | ---- |
| Collectives on host slices | Standard `Group` operations | Through reusable registered slots, with reductions on the CPU |
| Produce and consume gather chunks in place | `Group::all_gather_with` | Callbacks borrow transport slots on the first wire |
| Gather from or into device memory | `Group::all_gather_memory` | `Source` and `Sink` move bytes between the allocation and the same streaming slots |
| Reuse channel buffers | `allocate_region`, `submit_region`, `wait_lease` | A direct link can send from eligible regions and deliver a single segment in its receive slot |
| Use device memory with channels | `Channel::fill_region`, `Lease::copy_to` | The adapter fills a send region or consumes a leased payload |

For shared Metal storage, [bind the leased range](registered-regions.md#shared-metal-buffers)
and keep the lease through GPU completion. For discrete GPUs, the
[experimental CUDA adapter](#experimental-cuda-adapter) stages through
pinned host memory. Never pass a device pointer to a host registration API.

## Contract

The application owns the source and destination. The link controls posted
ranges until completion. A receive slot can be reused as soon as its
callback returns or its lease is released.

- `Source::read_into` fills the entire borrowed slice from the given
  offset. Order the read after any work that produces the bytes.
- `Sink::write_from` consumes the slice at the given destination offset.
  Chunks can arrive out of order. `Sink::enqueue_from` may defer work on
  private storage until `finish`.
- Finish every use of a borrowed slot before returning, even on error.
  Order subsequent device consumers after the transfer completes.

See the [memory traits](../crates/jaccl-rs/src/memory.rs) for the full
callback contract.

## Streaming all-gather

All ranks must use jaccl-rs, select the streaming protocol and supply the
same byte count per rank. Mixing protocols or lengths can hang the group
or silently desynchronize later collectives.

Implement `Gather` and call `all_gather_with(bytes, &mut callbacks)`.
`produce` fills a local chunk and `consume` receives the source rank and
rank-local byte offset, including for the local contribution. Callbacks
run serially on the calling thread. A deadline cannot interrupt them.
An error after the protocol starts aborts the local group. A peer can
still finish successfully before it learns of the error.

Use `all_gather_memory(&mut source, &mut destination)` for a rank-major
result. Each rank contributes `source.byte_len()` bytes. The destination
needs at least that many bytes times the group size. The adapter writes
each chunk at `rank * source.byte_len() + offset` and calls `finish` to
drain queued writes.

### Posting and credit

- **Mesh** preposts up to two receives per source and sends one chunk per
  peer per round. It drains the round and replenishes lookahead receives
  before the next send. A peer can get one chunk ahead.
- **Two-rank ring with sequencing and all size classes** preposts the
  entire exchange for 1 byte through 64 KiB. The [wire schedule](hardware-setup.md#sequence-negotiation)
  selects one or both directions. The local consumer reads each slice
  before the provider takes ownership. All active directions complete
  and pass validation before the first remote callback. No credits or
  slot refills are needed. Late peers rely on the same UC startup
  behavior as ordinary collectives.
- **Extended two-rank window** is experimental. On both ranks use all size
  classes and `config.with_prefer_ring(true).with_stream_window(StreamWindow::Extended)`.
  Check `group.has_extended_stream_window()` after setup.
  From 65,537 through 2,097,120 bytes per rank the ring preposts every
  receive, produces and sends each slice, then consumes the local slices
  while sends are in flight. Remote callbacks start after all completions
  pass validation. Larger calls [refill four 256 KiB slots](hardware-setup.md#sequence-negotiation)
  without credits. Local and remote callbacks interleave in increasing
  offset order per rank. Each remote slice is verified before delivery.
  If a later slice fails, the consumer may already have seen a valid prefix.
  Validate late receivers on the target hardware before relying on this mode.
- **Other ring transfers** send data right and credits left. Post a data
  receive before granting credit. Wait for the right neighbour's credit
  and post the next credit receive before sending. Two data slots and
  two 4 KiB credit slots bound the pipeline. Sequenced credits use 1 KiB
  of the slot. Legacy credits use all 4 KiB.
- **[Routed groups](routing.md#work-per-operation)** broadcast each source
  over its own tree. Relays retain chunks needed by delayed branches.
  Consumers need no readback path.

With the [hardware environment](hardware-setup.md) configured, run this
on both ranks to check the extended schedule and a delayed receiver.
It fails if the group did not negotiate the window.

```sh
cargo run --locked --release -p jaccl-rs --example conformance -- window
```

## Channels

Enable receive leases with `Channel::connect_zero_copy`,
`ChannelBuilder::zero_copy` or `with_leases(true)` on a channel set.

1. Allocate a send arena once. Split it into disjoint regions for
   concurrent sends. Check `Channel::direct_send` for the registration and
   `Channel::region_bytes` for the payload. A multi-slot send uses staging.
2. Fill the region in place or call `Channel::fill_region` with a `Source`.
   Pass the returned payload length to the region send.
3. Reclaim the region before reuse. A failed send can return a handle in
   `RegionError::sent` that still needs reclaiming.
4. Keep each receive lease until the consumer finishes. Check
   `Lease::in_slot()` before using an arena offset. Reassembled messages
   and deliveries beyond the lease budget use separate storage.

[Routed channels](routing.md#asynchronous-channels) copy between logical
and physical slots. See [registered regions](registered-regions.md) for
slot sizing and the [C API](../crates/jaccl-rs-ffi/README.md#registered-channels-and-mapped-collectives)
for library-owned regions and leases. C pointer calls finish using caller
memory before returning. A C lease can outlive its channel handle. Never
access an in-flight region until reclaim succeeds.

## Linux mappings

Set `RdmaBackend::with_mapped_buffers(true)` before opening links.
Collectives map both directions before queue activation. Channels map
receives and leave the single transmit mapping available for a caller
arena. To use it for staging instead, select
[`with_mapped_staging(true)`](linux.md#choosing-the-channel-tx-mapping).
A requested mapping that cannot fit fails setup or allocation.

With all eight size classes, one collective pipeline uses two slots per
class, or 510 frames of 4 KiB each. Each mapped arena can hold up to
1,023 frames, subject to driver capacity.

| Topology | Transmit frames per link | Receive frames per link |
| ---- | ----: | ----: |
| Mesh | 1,020 on the link to the lowest-numbered peer, 510 on the others | 1,020 |
| Ring | 510 | 510 |
| Routed group | 510 | 510 with one neighbour, 1,020 with more |

A mesh keeps the shared send slot frozen until every peer finishes
reading it. The owning link can DMA from that slot. Other Linux links
use copying writes. Scatter sends and all receives have link-local slots.

## Experimental CUDA adapter

On Linux, initialize the CUDA driver and context, then use
[`CudaBuffer::from_raw`](../crates/jaccl-rs/src/cuda.rs) on the context
thread. Keep the context current, the allocation live and the stream
valid until the wrapper is dropped. Order all access on that stream and
read only initialized bytes. The Linux Thunderbolt driver maps system
RAM and cannot import a GPU allocation.

Each wrapper reuses two pinned host chunks of up to 512 KiB each.
Downloads synchronize before CPU access. Gather uploads can overlap
network traffic until the two chunks need reuse or the gather finishes.
Only private scratch is exposed to outstanding CUDA operations.

After a CUDA error, stop using the affected allocation until the context
is quiescent. A failed stream synchronization disables the wrapper and
leaks its pinned scratch because the driver may still be using it.
Tests use a CPU stand-in for the CUDA driver. GPU hardware is unverified.
