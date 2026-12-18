# Device memory and direct transport

A transfer has two separate owners. The producer owns its application
allocation, which may be opaque device memory. The link owns its posted
ranges until completion. Only a CPU-accessible range provides a Rust slice.

## Contract

- A source fills a bounded destination range. A sink consumes a bounded
  source range. Both finish using the borrowed range before returning,
  including on failure. Device implementations order these operations
  after producer work and before subsequent consumers on the device stream.
- A host-visible transport slot holds framing and payload. The link decides
  whether each slot can be posted directly. Host visibility, device identity
  and direct DMA eligibility are separate properties.
- Linux maps RX before activation, submits explicit receives and recycles
  only completed slots. TX slots stay frozen until every reader finishes.
  Check direct eligibility per link.
- Collective pools keep the existing JACCL wire schedule and reduction order.
  Applications can produce and consume chunks directly in the registered
  slots with a separate streaming gather. The ring still needs forwarding.
- The C surface keeps pointer calls synchronous with respect to caller
  memory. Explicit region owners, reclaimable sends and leases carry the
  longer lifetimes. C callers must never access an in-flight range.

## Discrete GPUs

A stream-ordered copy through pinned host memory works without a peer DMA
route. Use reusable staging allocations. A controller mapping is not proof
of a CUDA registration. A direct GPU path would additionally require a
device-specific peer mapping, revocation synchronized with pending work,
and ordering between GPU work and external DMA. Keep that path unadvertised
until hardware demonstrates those properties.

The Linux service currently allocates coherent system RAM for the
Thunderbolt controller. It has no import path for a GPU allocation.
A [DMA-BUF importer](https://docs.kernel.org/driver-api/dma-buf.html)
would need to attach the export to the controller's actual DMA device,
map its scatterlist and verify controller reachability and frame alignment.
It must quiesce in-flight descriptors before detaching, including on link
loss. Both directions need explicit [CUDA ordering](https://docs.nvidia.com/cuda/gpudirect-rdma/index.html#synchronization-and-memory-ordering).
Never pass a device pointer to a host registration function.

### Experimental CUDA adapter

Tests exercise the transfer protocol with a CPU stand-in for the CUDA
driver. GPU validation is still pending.

On Linux, wrap live allocations with `CudaBuffer::from_raw` on their
context thread. Use `Group::all_gather_memory`, `Channel::fill_region`
and `Lease::copy_to`. The caller retains the device allocation and
stream. Each wrapper owns up to 1 MiB of page-locked scratch.
Downloads fence before host access. Gather uploads can overlap network
work. Two private chunks share one fence before reuse or return.
A failed fence quarantines the wrapper and leaks its scratch because
completion is unknown. Outstanding CUDA operations never target the
borrowed transport slot.

## Choosing a path

| API | Application access | Transport work |
| ---- | ---- | ---- |
| Standard collectives | Host slices | Stage input and output, optionally in mapped slots |
| `all_gather_with` | Produce and consume inside slots | One wire, ring forwarding copies to the outgoing link |
| `all_gather_memory` | `Source` and `Sink` | Same streaming protocol, adapter moves the bytes |
| `allocate_region`, `submit_region`, `wait_lease` | Reusable host ranges | Direct when eligible and within one peer slot |

On Linux, select `RdmaBackend::with_mapped_buffers(true)` before opening
links. Use `Channel::connect_zero_copy` or `ChannelBuilder::zero_copy`
for receive leases, or `with_leases(true)` for a channel set. Allocate
the TX arena once. Check `Channel::direct_send` for its registration and
`region_bytes` for the requested payload. Reclaim before reuse, including
when a post returns a region error. Drop a lease only after the consumer
has finished reading. The producer and consumer of a streaming gather
run on the calling thread. All ranks must choose the same protocol and
byte count. Mismatches may silently desynchronize later collectives.
Use bounded timeouts and the abort channel for peer failures.

## Allocation and scheduling

1. Permit TX mapping before INIT in the driver. Carve each direction's
   arena in slot order before INIT. One pipeline uses 2 × 255 frames per
   link with all size classes. Mesh needs two pipelines (1,020 frames),
   ring one. Both the kernel and provider limit an arena to 1,023 frames
   on the target. An explicit mapped request fails setup if it cannot fit.
   Ordinary mode stays available. Never mix mapped and ordinary RX slots.
2. Keep can_post separate from direct-send eligibility. Mesh fanout freezes
   one slot for all peers. Its owning link uses direct DMA, other Linux
   links can post that slot by write. Per-peer scatter and all RX slots
   are local to their links. No cross-controller address assumptions.
3. Streaming gather is a jaccl-rs operation on one wire. Every rank opts in.
   It consumes slots synchronously with rank and offset before reuse, and
   forwards via a local TX slot on a ring. Errors after entry abort the
   group. Existing MLX-compatible collectives retain their scheduling.
4. Only host-visible transport buffers implement the link buffer contract.
   Device inputs and outputs use Source and Sink with a synchronous borrow,
   on the calling thread. No asynchronous user of a slot may survive its
   callback. Async CUDA operations use separate owned pinned scratch and
   finish before host access. Deadlines cannot preempt callbacks. Device
   adapters cover registered messages and single-wire streaming gather.
   Reductions stay on the host.
   Compare ordinary and mapped CPU timings before changing defaults.
5. C uses library-owned ranges, with an explicit idle or in-flight state.
   Errors retain ownership. Reclaim must succeed before access returns.
   Lease lifetime is independent of the C channel handle. No user free
   callbacks run on transport workers.

### Posting and credit

- Mesh preposts two receives per source. Send one chunk per peer, then
  drain every completion before advancing. Repost the next lookahead
  before sending the next chunk. A peer can get at most one chunk ahead.
- Ring forwards right. After posting a data receive, send a one-frame
  credit left. Use two data and two credit slots, with the reverse
  direction's two existing 4 KiB receive slots for credits. Refill
  credit receives before data sends. This trades bidirectional bandwidth
  for bounded skew and in-place application access. Wait for the credit from the right before
  sending data.
  Prepost the following credit receive before releasing this send, so
  the receiver can acknowledge once it consumes the slot. The initial
  control frame uses the same UC startup semantics as a regular group.
- Collective and channel links are distinct. Only collective links map
  both pools during setup. In channels, Linux staging uses ordinary TX
  writes. One library-owned arena can use the entire TX mapping after
  setup, independently of staging storage. Split it into disjoint regions
  for concurrent sends. Oversize or duplicate mappings return an error.
