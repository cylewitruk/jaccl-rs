# Registered regions: messages without copies

A channel stages every message through its own registered buffers: the sender copies the payload in, the receiver copies it out. Registered regions let a caller send from, and receive into, memory it owns and registered once, such as a Metal buffer in shared storage. Neither side copies.

## What the hardware allows

Measured between an M4 Pro and an M4 Max (macOS 27.2), one Thunderbolt 5 link, unless TN3205 says so:

| Fact | Consequence |
| ---- | ---- |
| UC queue pairs with sends and receives (two-sided) | No one-sided writes are needed: a send lands in the receive that the receiver posted |
| A send lands in the receiver's **next** posted receive, in posting order | The receiver decides where a message lands, not the sender. A tag can't steer it |
| A send and its receive span the same number of 4 KiB frames (TN3205); 3 frames into 33 fail at the receiver (status 1) | A short message can't use a large slot: it is padded to the slot's frames, or slots are sized for their messages |
| A send shorter than its receive, of the same frames, lands, and its length is reported exactly, also below a frame | A receiver knows a message's length without a whole slot being sent |
| One scatter/gather entry per request (`create_qp` fails for more) | A header and its payload are next to each other in the sender's memory, and in the receiver's slot |
| Asked for 32 requests per queue, the provider grants 1,023: its queues are sized in frames | The channel posts at most 32 requests each way, within the frames granted |
| Messages are at most 16,773,120 bytes | Longer messages are split, as before |
| Memory is registered per protection domain; each link has its own | A region is registered on every link that uses it, once |
| Registering pins pages and maps them; it is slow. Registering after a queue pair reached INIT works | Once per memory, at setup or later, never per message |
| At most 3 queue pairs per process (TN3205 documents 10) | Size classes can't each have a queue pair |

## What was built

### Links

`Link` gained registration (breaking: trait methods without defaults):

| Piece | What it does |
| ---- | ---- |
| `Link::register` (unsafe) | Registers caller-owned memory with every given link, once per protection domain, as one buffer. An owner value stands for the memory: dropped once every part is gone and the memory deregistered, leaked if that fails |
| `Link::split`, `Link::unsplit` | Cut a buffer into owned parts, and rejoin neighbours |
| `Link::can_post` | Whether a buffer is registered with a link's protection domain |
| `Link::posted_frames` | The frames each queue takes posted at once, as the provider granted them |

A registered part is a buffer like any other: posting it hands it to the link until its completion is polled (a frozen send, until every clone is dropped). On `RdmaLink` this is librdma-rs's tracked queue pair and `RegisteredBuf::register_external`, so the NIC never touches memory the caller can reach, and a queue pair whose destroy fails leaks its posted buffers rather than freeing them. Completions carry the bytes received.

### Channels

| Piece | What it does |
| ---- | ---- |
| `Channel::register` (unsafe) | Registers memory with one or more channels' links |
| `send_region`, `submit_region`, `reply_region` | Send from a registered part: `HEADER_BYTES` for the header, which the channel writes, then the payload. A message that fits one of the peer's slots is sent in place, padded with zeros to span the slot's frames; a larger one is copied through staging buffers |
| `Sent`, `Channel::reclaim` | The part, held until the NIC is done, then returned whole. Errors carry it too |
| `Channel::region_bytes` | The bytes a part needs for a message: header, payload and padding |
| `ZeroCopy`, `Channel::connect_zero_copy`, `ChannelBuilder::zero_copy` | Zero-copy mode: a one-segment message stays in its receive slot until claimed |
| `ZeroCopy::recv_arena` (unsafe) | Receive slots in the caller's memory, registered at setup and cut into slots from its start |
| `ZeroCopy::max_held` | Slots that may hold a message at once, unclaimed or leased; by default all but one |
| `Lease`, `serve_lease`, `wait_lease` | A message claimed where it is: its slot, posted again when the lease is dropped, or the channel's own buffer, handed over |

The receive ring keeps one slot size per direction: each rank sizes its own slots (`recv_slot_bytes`), so a lead's slots fit replies and a helper's fit requests. Slots are consumed in posting order and posted again as leases are released, in any order: the peer never needs to know which slot is next, only that one is posted (credit).

A message that doesn't fit one slot, or arrives while `max_held` slots are held, is copied out and its slots posted again at once, as without zero-copy mode. Held slots never include the last posted receive, so the peer can always make progress.

The copying claims (`serve`, `wait`, `exchange`) work in zero-copy mode too, copying out of the slot; `submit_into` replies are written into their destination as before.

### Negotiation

A segment shorter than its slot is new on the wire: a 0.2 receiver faults on one. The setup hello carries a flags byte, which 0.2 leaves zero and ignores: from 0.3 on, every rank sets "accepts short segments". A rank in zero-copy mode refuses a peer without the flag at setup (`Error::Protocol`). A rank not in zero-copy mode connects to either; it sends whole slots, as 0.2 does, except for sends from registered memory to a peer with the flag. `Group` traffic, and so MLX compatibility, is unchanged.

### Safety

- A registered part is owned: the caller can't touch it while posted. `Sent` returns it once its send completed (or the channel was dropped), whole, so it can be reused. A send that fails to post, or whose deadline passes while its padding is zeroed, hands it back at once. `reclaim` refuses a `Sent` from another channel, whose completion it would never see.
- A lease owns its slot; dropping it after the channel faulted or was dropped just frees it. A slot isn't posted again on a faulted channel.
- A lease claim of a `submit_into` reply copies it out of its destination and releases the destination, as every other claim does.
- A send from registered memory zeroes its padding, and a lease shows only the payload: no stale bytes leave a host, nor reach a caller.
- `Channel::register` locks the channels it is given in a fixed order, so concurrent registrations can't deadlock. A memory's owner may be dropped inside a channel's call (when its last part is released), so its `Drop` must not call into the channel.
- `submit_into` releases its destination when an unwind passes through it after the request was committed, also outside the channel's lock (a panicking fault hook).
- A peer short of credit while this rank holds slots asks for credit (NUDGE). If nothing arrives and only a release can help, the driver waits for one (polling every 100 µs for a segment still in flight) instead of spinning, and the release grants credit at once.

### Not built

- `ChannelSet` doesn't set up zero-copy mode; `ChannelBuilder` and `Channel::connect_zero_copy` do.
- The C ABI (`jaccl-rs-ffi`) doesn't expose registered regions or leases.

### Size classes: not built

Several slot sizes per direction would let small and large messages each use slots of their size. But a send lands in the next posted receive, whatever its size, so the sender would have to know the receiver's posting order, which leases released in any order change. Each class would need a queue pair of its own, and a process has 3. Instead, size each direction's slots for its common messages. The trade-off, measured: a 16.9 MB request took 3.5 ms with 3-frame slots against 2.1 ms with 17-frame ones, while a 64-byte round trip took 15 µs against 34 µs.

## Using it from an inference engine

- Metal allocations come from large shared buffers. The engine registers each with every channel that sends from it, once (`Channel::register`).
- A request is a header, then the activations, in one part: the router's output is written behind `HEADER_BYTES`, so the send needs no copy.
- The receive slots are a shared Metal buffer (`ZeroCopy::recv_arena`). The GPU reads the activations where they landed, at the lease's address.
- A slot, and a send's part, stay reserved until the NIC is done, and until the GPU is: a lease or a `Sent` is dropped or reclaimed only after the GPU's work on it completed, also when an exchange fails or is cancelled.

## Measured

`examples/region_bench.rs`: raw verbs on caller-owned memory, an M4 Pro (rank 0) and an M4 Max, busy polling:

| Test | Result |
| ---- | ---- |
| 3 frames into a receive of 3, both ways | Bytes, lengths and posting order right |
| 3 frames into a receive of 33 | The send completes; the receive fails (status 1) |
| 4 messages of 1,000 to 12,288 bytes, receives posted out of address order | Each landed in the next posted receive; lengths as sent, also below a frame |
| 8 KiB request, 36 KiB reply | 14.3 µs median, 15.8 at p99, 12.1 at best, a round trip |
| 64 B each way | 9.0 µs median, 10.7 at p99 |

`examples/channel_bench.rs`, the M4 Pro requesting, the M4 Max replying, sequential exchanges (2,000; 1,000 for 129 KiB / 1 MiB; 10 and 5 for the largest), median and p99 in µs. The same channel, in zero-copy mode, times each exchange three ways: copied in and out, written straight into the caller's buffer, and from registered memory into a leased slot. A plain channel (not in zero-copy mode) is timed copying too.

Slots sized for 8 KiB / 36 KiB (3 and 10 frames):

| Exchange | Copied | Into the buffer | Zero-copy | Plain channel, copied |
| ---- | ---- | ---- | ---- | ---- |
| 64 B / 64 B | 21.1 (29.6) | 15.1 (21.0) | 15.1 (19.1) | 22.0 (33.8) |
| 8 KiB / 36 KiB | 20.8 (23.0) | 19.7 (24.5) | 14.5 (19.0) | 21.9 (27.8) |
| 129 KiB / 1 MiB | 175 (203) | 159 (197) | 156 (180) | 174 (210) |
| 16.9 MB / 64 B | 3,530 | | 3,140 | 3,521 |
| 64 B / 134 MB | 16,983 | 14,369 | 14,909 | 16,993 |

Slots of 33 and 17 frames (the benchmark's defaults):

| Exchange | Copied | Into the buffer | Zero-copy | Plain channel, copied |
| ---- | ---- | ---- | ---- | ---- |
| 64 B / 64 B | 39.3 (91.5) | 32.0 (41.7) | 34.1 (69.0) | 38.9 (54.0) |
| 8 KiB / 36 KiB | 37.2 (56.5) | 37.5 (73.6) | 33.9 (53.0) | 36.9 (42.8) |
| 129 KiB / 1 MiB | 172 (197) | 157 (184) | 155 (185) | 174 (202) |
| 16.9 MB / 64 B | 2,079 | | 1,847 | 2,060 |
| 64 B / 134 MB | 16,600 | 14,343 | 14,579 | 16,668 |

- A zero-copy round trip through the channel is as fast as raw verbs (14.5 against 14.3 µs), though the raw benchmark moves one frame less each way (2 and 9 frames, without the channel's header): the channel's framing and credits cost little.
- Frames dominate small messages: with slots too large, every message pays for its receiver's whole slot, zero-copy or not.
- Messages larger than a slot are copied either way. Zero-copy then saves only the receiver's last copy, as a lease of the reassembled message (16.9 MB: 3.1 against 3.5 ms).
- Pipelined exchanges (two 129 KiB / 1 MiB in flight) are the same all three ways, about 8,700 a second.
- With the receive slots in the benchmark's own memory (`ZeroCopy::recv_arena`, page-aligned), zero-copy exchanges took the same: 14.8 (21.4) µs for 64 B / 64 B and 14.4 (20.5) µs for 8 KiB / 36 KiB.

## Open questions

- Whether a Metal buffer's shared storage registers like other memory, and stays coherent for the GPU without extra steps.
- How many registered regions a protection domain allows, and how large: a 134 MB region registered fine.
