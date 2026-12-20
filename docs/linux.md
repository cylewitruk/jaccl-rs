# Linux and macOS over Thunderbolt

Use the same jaccl-rs version on all ranks. Linux groups require
jaccl-rs 0.4.0 or later. Use macOS 26.3 or later on Apple silicon
and [enable RDMA](hardware-setup.md) on the Mac.
On each Linux host, install the experimental `tb_uc` kernel module from
[linux-thunderbolt-rdma at `726369b`](https://github.com/cylewitruk/linux-thunderbolt-rdma/tree/726369b51582ef615c213479f34f714142706536).

## Install the Linux driver

```bash
git clone https://github.com/cylewitruk/linux-thunderbolt-rdma.git
cd linux-thunderbolt-rdma
git switch --detach 726369b51582ef615c213479f34f714142706536
```

Follow the driver's [build and signing instructions](https://github.com/cylewitruk/linux-thunderbolt-rdma/blob/726369b51582ef615c213479f34f714142706536/README.md#build-on-linux)
for the running kernel, then [load the module](https://github.com/cylewitruk/linux-thunderbolt-rdma/blob/726369b51582ef615c213479f34f714142706536/README.md#connect-a-mac).
Grant the application read and write access to the matching `/dev/tbuc-*`
device. This revision provides end-to-end credits in both directions and
the `UC_DEPTH` ioctl (0x7545). jaccl-rs uses the device directly. The
driver repository's reference adapter and a verbs daemon are unnecessary.

## Configure a pair

Applications can use the published crate. To run the examples below,
check out the same jaccl-rs release tag on both hosts and run the
commands from the root of that checkout.

Give the two Thunderbolt IP interfaces reachable IPv4 addresses. For
example, with Linux as rank 0, save the following as `devices.json` on
both hosts, substituting the actual device names and Linux interface IP.

```json
[[null, "/dev/tbuc-0-1.1@192.0.2.1"], ["rdma_en2", null]]
```

The Linux address supplies the IPv4-mapped GID for that cable. The Mac
uses its local verbs device. The device matrix selects the provider's
local endpoint for each directed edge. The TCP coordinator carries setup
and optional aborts. Collective payloads travel on UC queues.

If firmware supports only one tunnel, IP and UC cannot share it.
See the driver's experimental `allow_hop8` option before trying this
configuration. Retain the per-cable GIDs, move the coordinator to a
separate network, and expect to need physical access for recovery.

Run on both hosts with the same mode, setting `JACCL_RANK=1` on the Mac.

```bash
export JACCL_RANK=0
export JACCL_IBV_DEVICES="$PWD/devices.json"
export JACCL_COORDINATOR=192.0.2.1:5000
cargo run --locked --release -p jaccl-rs --example conformance -- group
```

- `group` checks ordinary and streaming gathers, in-place and out-of-place reductions, sum-scatter,
  neighbour messages and barriers. Set `JACCL_RING=1` on every rank for
  a ring. `smoke` checks the same operations with smaller inputs.
  `custom` exercises `init_with`.
- `channels` checks a full channel set with segmented messages and replies.
  Set `JACCL_RS_ROUTED=1` on all ranks to exercise [asynchronous
  routing](routing.md#asynchronous-channels) across sparse devices.
- `regions` checks registered request and reply storage, leases and
  reassembly on two ranks. Set `JACCL_MAP_RECV=1 JACCL_MAP_SEND=1` on
  Linux to exercise both mappings in this example. Set
  `JACCL_CHANNEL_SLOTS=36864,36864` on both hosts for nine single-slot
  messages per direction, including a 32,769-byte payload.
- `relay` explicitly forwards tagged channel messages along consecutive
  ranks in both directions. Each intermediate rank checks the bytes.

## Mapped DMA buffers

The pinned module supports `UC_POST_RX` and `UC_SEND` on x86-64 Linux.
Each direction is optional. The example flags above affect only
the conformance binary. Rust applications select the mappings directly.

```rust
// Before INIT, using an opened Linux link and a channel rendezvous.
let rx = link.map_recv(options.recv_slots * slot_bytes)?;
let channel = Channel::builder(device, options)
    .zero_copy(ZeroCopy::new().recv_buffer(rx))
    .connect_opened(link, rendezvous, &cx)?;

// Once connected, size for a payload fitting one remote slot.
let bytes = channel.region_bytes(payload_len).expect("single slot");
let mut tx = channel.map_send(bytes)?;
produce_into(&mut tx[HEADER_BYTES..][..payload_len]);
let sent = channel.send_region(tag, tx, payload_len, deadline)?;
let tx = channel.reclaim(sent, deadline)?;
```

Set `options.recv_slot_bytes` to `Some(slot_bytes)`. Map once per
direction per link, up to 1,023 frames. The RX mmap offset is one host
page. Only 4 KiB page hardware has been tested. Larger host pages require
a driver that accepts the rounded VMA at maximum depth. Split TX at 4 KiB boundaries
for concurrent sends. Unaligned TX starts and ordinary registrations
use writes. RX accepts only whole frames from that link's RX mapping.
Keep the lease while reading. Its slot returns to the queue after release.

### Choosing the channel TX mapping

Linux offers one transmit arena per link. Choose how to use it when
opening the channel. The staging flag does not change receive allocation.

| Sending pattern | Linux backend | Data path |
| ---- | ---- | ---- |
| Reusable single-slot producer buffers | `with_mapped_buffers(true)` | Mapped receives. Allocate one caller TX arena with `Channel::allocate_region` and split it into frame-aligned ranges |
| Ordinary slices or segmented sends | `with_mapped_staging(true)` | The channel copies into its own mapped slots and posts them directly to the controller |
| Both flags | `with_mapped_buffers(true).with_mapped_staging(true)` | Mapped receives and mapped staging. Caller regions use ordinary host storage |

Staging reserves the TX mapping at setup. The pinned module supports
this before connection. Setup fails if the request cannot be honored.
A later explicit `map_send` cannot claim the mapping again. A single-slot
region allocated in this mode uses
a copying write. Check `Channel::direct_send` for the actual registration.
Keep the default staging policy for producers that fill a mapped region
in place. In C use [the channel flags](../crates/jaccl-rs-ffi/README.md#registered-channels-and-mapped-collectives).

The kernel reports `mapped_tx` frames and `mapped_rx` mode on close.
With caller-owned TX and 36 KiB slots the two-host check used direct DMA for all 81 frames
each way. With 8 KiB slots it sent 14 frames directly and staged 14
for two segmented messages. Reassembly, exhausted lease budgets and
multi-peer fanout can still copy. Mapped collective pools use the
same pre-connection TX mapping support.

```rust
let mut backend = RdmaBackend::new()?.with_mapped_buffers(true);
let mut group = Group::connect(&mut backend, &config, SizeClasses::detect())?;
group.all_gather_with(bytes_per_rank, &mut callbacks)?;
```

Set `JACCL_MAPPED=1` on Linux for the environment-driven `bench` example
or `conformance group`. Leave it unset for ordinary I/O. Use
`JACCL_RS_MAPPED` in the [C API](../crates/jaccl-rs-ffi/README.md).
See [device memory](device-memory.md) for staging and synchronization.
See [registration sizing](registered-regions.md#sizing-the-slots).

## Topology and limits

A mesh needs an edge for every pair. A ring needs both neighbours.
A device list adds parallel wires. Two queue pairs on one cable share
its bandwidth. Reserve endpoints on a shared cable in matching order.
The two-rank ring opens opposite directions first at opposite ends.
Separate processes racing to claim the same cable can fail setup.

The mixed path was checked on Apple silicon and x86-64 Ubuntu with a
40 Gb/s link. Linux uses size classes up to 512 KiB, matching macOS 26.3
and later. A custom group can select `SizeClasses::FrameOnly` explicitly
on both ends. Use a setup timeout and a group deadline to bound UC faults.

Call `Group::close` on all jaccl-rs ranks after matching all operations.
This keeps receive queues live through the last transfer, releases Linux
links before Apple links and confirms release over the setup connection.
A successful close cannot guarantee that firmware will reopen a tunnel.

In two-host checks, a three-rank mesh and a four-rank
ring used two physical queues to the Mac and the Linux software controller
(`/dev/tbuc-loop@127.0.0.1`) for edges between colocated Linux ranks.
To reproduce, use the same matrix on both sides. For a three-rank mesh,
run `group 2 0 1` on Linux and `group` at rank 2 on macOS. For a four-rank
ring, connect neighbours only and use `group 3 2 0 1` on Linux and `group`
at rank 3 on macOS. The extra arguments name the remote rank and local
ranks in cable reservation order. Use the same ring setting on both hosts.

Raw Apple sends ending in 1–12 bytes of a final 4 KiB frame have stalled
on this pair. Collectives send whole slots. Linux channel receivers request
a 13-byte minimum final frame for in-place sends. Always size these with
`Channel::region_bytes`. Raw `Link` calls have no padding protocol.

## Three hosts on two cables

A Linux endpoint, an Apple silicon middle host and an Apple silicon
endpoint passed `relay` on a line with ranks 0, 1, 2. Use null entries
for non-neighbours and an IP coordinator reachable from all three.

A second check folded a four-rank ring over the line. Assign the
middle host ranks 1 and 3. Give each endpoint two edges on its own
cable. Set `JACCL_RING=1` everywhere. Run `smoke` at ranks 0 and 2
and `smoke right 1 3` on the middle host with `JACCL_RANK=1`. The middle
host reserves the right edges first to match the endpoints' left edges.
Every edge crosses a cable. This tests ring collectives across both
links. A three-host full mesh needs the third cable. For one rank per host, use
[cooperative routing](routing.md). The routed protocol requires jaccl-rs
on every rank.
