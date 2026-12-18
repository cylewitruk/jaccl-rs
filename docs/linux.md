# Linux and macOS over Thunderbolt

Build the same checkout on both hosts. Enable [RDMA](hardware-setup.md)
on the Mac and load the separately built `tb_uc` module from `linux-thunderbolt-rdma`
on Linux. Use a build with end-to-end credits on TX and RX and
the `UC_DEPTH` ioctl (0x7545). The Linux
provider uses the service character device directly. No verbs daemon is
needed. The application needs read and write access to its device.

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

If firmware supports only one tunnel, IP and UC cannot share it.
See the driver's experimental `allow_hop8` option before trying this
configuration. Retain the per-cable GIDs, move the coordinator to a
separate network, and expect to need physical access for recovery.

Run on both hosts with the same mode, setting `JACCL_RANK=1` on the Mac.

```bash
export JACCL_RANK=0
export JACCL_IBV_DEVICES="$PWD/devices.json"
export JACCL_COORDINATOR=192.0.2.1:5000
cargo run --locked --release -p jaccl-rs --example smoke
```

## Mapped DMA buffers

Use the development module with `UC_POST_RX` and `UC_SEND` on x86-64
Linux. Each direction is optional. Rust applications select the mappings directly.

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

Staging reserves the TX mapping at setup. It requires a driver with
pre-connection TX mapping support. Setup fails if the request cannot
be honored. A later explicit `map_send`
cannot claim it again. A single-slot region allocated in this mode uses
a copying write. Check `Channel::direct_send` for the actual registration.
Keep the default staging policy for producers that fill a mapped region
in place. In C use [the channel flags](../crates/jaccl-rs-ffi/README.md#registered-channels-and-mapped-collectives).

The kernel reports `mapped_tx` frames and `mapped_rx` mode on close.
With caller-owned TX and 36 KiB slots the two-host check used direct DMA for all 81 frames
each way. With 8 KiB slots it sent 14 frames directly and staged 14
for two segmented messages. Reassembly, exhausted lease budgets and
multi-peer fanout can still copy. For mapped collective pools use the
development driver supporting TX mapping before connection.

```rust
let mut backend = RdmaBackend::new()?.with_mapped_buffers(true);
let mut group = Group::connect(&mut backend, &config, SizeClasses::detect())?;
group.all_gather_with(bytes_per_rank, &mut callbacks)?;
```

Set `JACCL_MAPPED=1` on Linux for the environment-driven `bench` example
for a direct pair. Leave it unset for ordinary I/O. Use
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

Raw Apple sends ending in 1–12 bytes of a final 4 KiB frame have stalled
on this pair. Collectives send whole slots. Linux channel receivers request
a 13-byte minimum final frame for in-place sends. Always size these with
`Channel::region_bytes`. Raw `Link` calls have no padding protocol.
