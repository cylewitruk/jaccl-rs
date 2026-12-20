# Linux and macOS over Thunderbolt

Use the same Linux-capable jaccl-rs revision on every rank.
On each Apple silicon Mac, [enable RDMA](hardware-setup.md#enable-rdma)
on macOS 26.3 or later. Each Linux host needs the experimental
[`tb_uc` kernel module][driver]. The hardware configuration covered here
uses x86-64 Linux with 4 KiB pages.

[driver]: https://github.com/cylewitruk/linux-thunderbolt-rdma/tree/726369b51582ef615c213479f34f714142706536

## Install the Linux driver

Use driver revision [`726369b`][driver]. It provides end-to-end credits in
both directions, the `UC_DEPTH` ioctl (0x7545) and mapped send and receive
buffers.

```bash
git clone https://github.com/cylewitruk/linux-thunderbolt-rdma.git
cd linux-thunderbolt-rdma
git switch --detach 726369b51582ef615c213479f34f714142706536
```

Follow the driver's [build and signing instructions](https://github.com/cylewitruk/linux-thunderbolt-rdma/blob/726369b51582ef615c213479f34f714142706536/README.md#build-on-linux)
for the running kernel, then [load the module](https://github.com/cylewitruk/linux-thunderbolt-rdma/blob/726369b51582ef615c213479f34f714142706536/README.md#connect-a-mac).
Grant the application read and write access to the matching `/dev/tbuc-*`
device. jaccl-rs opens it directly. No verbs daemon or separate
userspace adapter is required.

## Configure a pair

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

On single-tunnel firmware, IP and UC cannot share the tunnel. Read the
[driver limitations](https://github.com/cylewitruk/linux-thunderbolt-rdma/blob/726369b51582ef615c213479f34f714142706536/docs/abi.md#single-tunnel-controllers)
before using the experimental `allow_hop8` option. Retain the per-cable
GIDs and move the coordinator to a separate network. Recovery can
require physical access.

## Check the connection

From the jaccl-rs repository root, start the same conformance mode on
both ranks. Set `JACCL_RANK=1` on the Mac and use the Linux host's
coordinator address on both.

```bash
export JACCL_RANK=0
export JACCL_IBV_DEVICES="$PWD/devices.json"
export JACCL_COORDINATOR=192.0.2.1:5000
cargo run --locked --release -p jaccl-rs --example conformance -- group
```

Each process prints `PASS` with its mode and rank on success. Replace
`group` in the command to select another check.

| Mode | What it checks |
| ---- | ---- |
| `group` | Ordinary and streaming gathers, reductions, sum-scatter, point-to-point messages and barriers |
| `smoke` | The same operations with smaller inputs |
| `custom` | Group setup with `init_with` and a custom side channel |
| `channels` | Segmented requests and replies between all ranks |
| `regions` | Registered storage, receive leases and reassembly on two ranks |
| `relay` | Tagged messages in both directions along a line of ranks, with byte checks at each hop |

Set `JACCL_RING=1` on all ranks to select a ring. For `channels` on a
sparse graph, set `JACCL_RS_ROUTED=1` everywhere to use
[asynchronous routing](routing.md#asynchronous-channels).

For `regions`, set `JACCL_MAP_RECV=1 JACCL_MAP_SEND=1` on Linux to map
both directions. Set `JACCL_CHANNEL_SLOTS=36864,36864` on both hosts
to fit each of the nine payloads (up to 32,769 bytes) in a single slot.
The default 8 KiB slots exercise segmentation.

## Mapped DMA buffers

Linux maps receive and transmit buffers independently. The conformance
flags above configure the example. In Rust, map the receive arena before
connecting the channel and size sends for the negotiated peer slot.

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
page. On larger pages, the driver must accept a page-rounded mapping at
maximum depth. Split TX at 4 KiB boundaries for concurrent sends.
Unaligned TX starts and ordinary registrations use writes. RX accepts
only whole frames from that link's RX mapping.
Keep the lease while reading. Its slot returns to the queue after release.

### Choosing the channel TX mapping

Linux offers one transmit arena per link. Choose how to use it when
opening the channel. The staging flag does not change receive allocation.

| Sending pattern | Linux backend | Data path |
| ---- | ---- | ---- |
| Reusable single-slot producer buffers | `with_mapped_buffers(true)` | Mapped receives. Allocate one caller TX arena with `Channel::allocate_region` and split it into frame-aligned ranges |
| Ordinary slices or segmented sends | `with_mapped_staging(true)` | The channel copies into its own mapped slots and posts them directly to the controller |
| Both flags | `with_mapped_buffers(true).with_mapped_staging(true)` | Mapped receives and mapped staging. Caller regions use ordinary host storage |

Mapped staging reserves the TX arena during setup. If the mapping fails,
setup fails. While staging owns the arena, `map_send` cannot claim it
and sends from caller-owned regions use copying writes. Leave mapped
staging off for producers that fill a mapped region in place.

Use `Channel::direct_send` to check a registration. On close, the kernel
reports the mapped transmit frame count (`mapped_tx`) and receive mode
(`mapped_rx`). Reassembly, exhausted lease budgets and multi-peer fanout
can still require copies. For C, see [channel flags](../crates/jaccl-rs-ffi/README.md#registered-channels-and-mapped-collectives).

### Mapped collectives

Enable mapped buffers before connecting the group. The backend reserves
the collective pools during setup.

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

Linux uses size classes up to 512 KiB, matching macOS 26.3 and later.
A custom group can select `SizeClasses::FrameOnly` explicitly
on both ends. Use a setup timeout and a group deadline to bound UC faults.

Call `Group::close` on all jaccl-rs ranks after matching all operations.
This keeps receive queues live through the last transfer, releases Linux
links before Apple links and confirms release over the setup connection.
A successful close cannot guarantee that firmware will reopen a tunnel.

For raw Apple sends to Linux, avoid final frames of 1–12 bytes. These
transfers can stall. Legacy collectives send whole frames. [Sequenced
collectives](hardware-setup.md#sequence-negotiation) send 16-byte multiples
and post whole-frame receives, including in the RX mapping. Short sequenced
sends are not yet validated on Linux hardware. Linux channel receivers
request a minimum of 13 bytes in the last frame for in-place sends.
Use `Channel::region_bytes` for sizing. Raw `Link` calls have no padding
protocol.

## Multiple ranks on two hosts

Use two physical queues to the Mac and the Linux software controller
(`/dev/tbuc-loop@127.0.0.1`) for edges between local Linux ranks. Load
`tb_uc_loop` alongside the hardware module. Give all processes the same
device matrix. Pass the following arguments after `--` in the
[conformance command](#check-the-connection).

| Topology | Linux arguments | Mac arguments | Ring setting on both hosts |
| ---- | ---- | ---- | ---- |
| Three-rank mesh | `group 2 0 1` | `group` at rank 2 | Unset `JACCL_RING` |
| Four-rank ring | `group 3 2 0 1` | `group` at rank 3 | Set `JACCL_RING=1` |

On the host running multiple ranks, set `JACCL_IBV_DEVICES` and
`JACCL_COORDINATOR` explicitly. The local launcher reads these names
directly. Set `JACCL_RANK` to any local rank because `Config::from_env`
runs before the launcher reads the positional arguments.

The first number after `group` identifies the remote rank. The remaining
numbers specify local ranks in cable reservation order. Include only
neighbour edges in a ring matrix.

## Three hosts on two cables

Connect a Linux host to a Mac and that Mac to a second Mac. Use a
coordinator address reachable from all three hosts. Set matrix entries
for non-neighbours to `null`. Run the following modes with the
[conformance command](#check-the-connection), passing each mode and
its arguments after `--`.

- **Line.** Assign ranks 0, 1 and 2 in cable order. Run `relay` on each
  rank for explicit forwarding. Use [cooperative routing](routing.md)
  for collectives with one rank per host.
- **Four-rank ring.** Assign ranks 0 and 2 to the endpoints and ranks 1
  and 3 to the middle Mac. Give each endpoint two edges on its cable.
  Set `JACCL_RING=1` everywhere. Run `smoke` on the endpoints and
  `smoke right 1 3` on the middle Mac with `JACCL_RANK=1`. The middle
  host reserves the right edges first to match the endpoints' left edges.

A three-host full mesh requires a third cable between the endpoints.
