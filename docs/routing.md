# Routing

Routing connects jaccl-rs ranks over a sparse graph. Only physical
neighbours open queue pairs. Each rank supplies the same connected graph
of at least two ranks, with a local device at both ends of each edge and
`null` everywhere else. This example connects four ranks in a line.

```json
[
  [null, "a", null, null],
  ["b", null, "c", null],
  [null, "d", null, "e"],
  [null, null, "f", null]
]
```

Replace the names with your [local devices](hardware-setup.md#device-map).
Setup uses the first device per edge and computes minimum-hop trees,
visiting equal-cost neighbours in rank order. All ranks must agree on
framing. Payloads travel over RDMA.

| Use | API | Relay work |
| ---- | ---- | ---- |
| Collectives or ordered transfers | [Routed group](#cooperative-transfers) in Rust or C | Each rank participates in collectives and explicitly forwards point-to-point transfers on its path |
| Independent messages and replies | [Routed channel set](#asynchronous-channels) in Rust | One worker per rank continuously polls and forwards |

## Cooperative transfers

Enable routing on every rank with `config.with_routing(true)`, set
`JACCL_RS_ROUTED=1` for `Config::from_env`, or pass the `JACCL_RS_ROUTED`
flag to `jaccl_rs_init` in C. Routing takes precedence over ring preference.

Call collectives in the same order on every rank. For an individual
transfer the endpoints call `send` and `recv`. Every intermediate rank
calls `forward` with the same endpoints and byte count. Ranks outside
the path can call it too. In C use `jaccl_rs_forward`.

```rust
fn transfer(group: &mut jaccl_rs::Group, data: &mut [u8]) -> jaccl_rs::Result<()> {
    match group.rank() {
        0 => group.send(data, 3),
        3 => group.recv(data, 0),
        _ => group.forward(0, 3, data.len()),
    }
}
```

Issue transfers that share a link in the same order at both ends.
A single global order is sufficient. There are no data headers, routing
threads or automatic retries. Mismatched lengths or ordering can hang
or silently misdeliver data. Set timeouts and enable the abort channel
to bound waits on peer failures. Call `group.close()?` on every rank
after matching all operations.

### Work per operation

- **Point-to-point.** Relays pipeline chunks of up to 64 KiB. They can
  submit a completed receive directly to the outgoing queue while
  receiving the next chunk. Private per-link mappings require a copy
  between registered slots.
- **All-gather.** Each source broadcasts one copy per edge of its own
  tree. Sends and receives overlap. Relays save chunks when competing
  branches delay forwarding beyond the next wave. Streaming consumers
  need no readback path.
- **All-reduce and barrier.** The root minimizes the maximum hop count,
  with ties broken by lowest rank. Each node folds its contribution
  first, then its children in ascending rank order. If all deepest leaves
  lie in one branch, that branch and the rest of the tree exchange partial
  reductions simultaneously. Both ends use the root's half as the left
  operand.
- **Sum-scatter.** Each shard reduces toward its owner without broadcasting
  the result. Its tree and floating-point order can differ from all-reduce.

A different topology can change floating-point results. Use all-gather
and an application-defined fold for a prescribed arithmetic order.

## Asynchronous channels

Use `ChannelSet::from_config` and `connect_routed` on every rank. Agree on
a coordinator and generation, changing the generation between attempts.
List logical peers in both directions. The device matrix describes
physical links only. Transit ranks can have no logical peers and must
still connect and close with the set.

This example exchanges one request and reply between the endpoints of
the four-rank line. Both relay applications enter close immediately.

```rust
use jaccl_rs::{ChannelOptions, ChannelSet, Config, RdmaBackend, SetupContext};
use std::time::{Duration, Instant};

fn exchange(config: &Config, generation: u64) -> jaccl_rs::Result<()> {
    let deadline = || Some(Instant::now() + Duration::from_secs(30));
    let mut builder = ChannelSet::from_config(config, generation).with_leases(true);
    let rank = config.rank();
    if rank == 0 || rank == 3 {
        let options = ChannelOptions {
            max_recv_payload: 8192,
            ..ChannelOptions::default()
        };
        builder = builder.peer((3 - rank) as u64, options);
    }

    let mut backend = RdmaBackend::new()?
        .with_mapped_buffers(true)
        .with_mapped_staging(true);
    let set = builder.connect_routed(&mut backend, &SetupContext::new(deadline(), None))?;
    if rank == 0 {
        let peer = set.channel(3).unwrap();
        let ticket = peer.submit(7, b"ping", deadline())?;
        assert_eq!(&*peer.wait_lease(ticket, deadline())?, b"pong");
    } else if rank == 3 {
        let peer = set.channel(0).unwrap();
        let msg = peer.serve_lease(deadline())?;
        peer.reply(msg.request().unwrap(), msg.tag(), b"pong", deadline())?;
    }
    set.close(deadline())
}
```

Rank 0 binds the coordinator address. To let the system choose the port,
bind a `TcpListener` first and give it to rank 0's builder with
`ConfigSetBuilder::listener`. Configure every rank, including rank 0, with
that port at an IP address of rank 0 that all of them can reach.

Each logical channel has its own tickets, tags, receive window and inbox.
Use the ordinary nonblocking, polling and blocking channel methods.
`connect` and the C channel API open direct connections. The
[examples](#check-a-line) select `connect_routed` when `JACCL_RS_ROUTED`
is set.

All channels in the set share a failure domain. Keep the TCP coordinator
and pairwise control connections reachable through close. One-way streams
can return cumulative credits over RDMA. TCP carries fallback grants,
cancellation and drain control.

Call `set.close` after finishing local application work. Allow time for
other ranks to finish and for the final drain. Workers keep forwarding
until all logical pairs drain. Physical peers then confirm delivery and
Linux releases its queues first. A timeout or dropping a live set aborts
the set.

### Sizing shared links

Each logical segment travels as one physical message. The outer tag
identifies the directed pair. Each direction sizes its slots for the
largest segment using that hop, including both 64-byte headers. All
flows in that direction share a FIFO and at most 1,023 posted frames.
The effective logical slot is limited to 1,022 frames to leave room for
the outer header.

A near-4 MiB slot allows only one packet in flight and forces relay
copies. For large messages, try `recv_slot_bytes: Some(64 * 1024)` with
a larger `max_recv_payload`. If no wider flow shares the hop, each packet
uses at most 17 frames and the hop can post 32 slots. Smaller slots
trade more segments for less padding and deeper queues.

Relays can hold a receive lease while staging the next send. Endpoints
copy between logical and physical slots even with registered regions and
leases. [Mapped Linux staging](linux.md#choosing-the-channel-tx-mapping)
avoids the kernel copy.

### Router placement

Budget one continuously polling thread per routed set on each rank,
including idle relays. `connect_routed` uses the scheduler's default
placement. For local placement, use `connect_routed_with_init`. Each
rank can choose independently. The callback runs once on the router
before any rank reports ready. An error fails setup across the set.
Keep it short and independent of peer progress. A blocked callback can
outlast the setup deadline.

On Linux, choose a logical CPU from `affinity::allowed_cpus()?`. Replace
the connection call above with the following, using the chosen ID as
`router_cpu`.

```rust
use jaccl_rs::affinity;

let cx = SetupContext::new(deadline(), None);
let set = builder.connect_routed_with_init(&mut backend, &cx, move || {
    affinity::pin_current(router_cpu)
})?;
```

CPU IDs can be sparse. The router inherits the setup thread's affinity,
so connect before restricting that thread to its own compute CPU.
Exclude the router CPU from the compute pool and check which logical
CPUs share a physical core. Pinning the router leaves other threads
free to run there.

For a placement comparison, set `JACCL_ROUTER_CPU` on Linux in the
`routed_channels` example. This variable is local to the example. For
an application with a CPU pool, compare compute alone, an echo and a
request doing the same computation. Hold the compute mask, slot sizes,
power policy and warmup fixed while varying placement. Compare a full
pool with one fewer worker and check median and p99 latency under load.
With multiple outstanding requests, report wall time per completion
separately from request latency.

## Check a line

Number ranks in cable order. Set the [rank environment](hardware-setup.md#rank-environment)
and `JACCL_RS_ROUTED=1` everywhere. For [Linux](linux.md#configure-a-pair)
mapped queues set `JACCL_MAPPED=1` there and add `JACCL_STAGE_DMA=1`
for mapped channel staging. Run each command on all ranks from the
workspace root.

```bash
cargo run --locked --release -p jaccl-rs --example conformance -- smoke
cargo run --locked --release -p jaccl-rs --example conformance -- group
cargo run --locked --release -p jaccl-rs --example conformance -- channels
cargo run --locked --release -p jaccl-rs --example route_bench
cargo run --locked --release -p jaccl-rs --example routed_channels -- 8192
```

- `smoke` checks group operations with small inputs. `group` includes
  multi-slot transfers. `channels` tests concurrent all-pairs traffic.
- [`route_bench`](../crates/jaccl-rs/examples/route_bench.rs) compares
  application receive and send at each relay (staged) with `forward` on
  the same queue pairs. Round-trip time (RTT) includes the same payload
  in both directions. Collective sizes are per rank.
- [`routed_channels`](../crates/jaccl-rs/examples/routed_channels.rs)
  measures batches of one and eight request/reply pairs between rank 0
  and the last rank, then 256 one-way sends through a final acknowledgement.
  Batch GB/s counts application bytes both ways. Stream GB/s counts only
  the one-way payload. For a direct two-rank control, unset
  `JACCL_RS_ROUTED` on both ranks.

## Reference results

The samples below identify the topology and workload. Exact software
and firmware revisions are unavailable.

### Three-host line

The line ran from an x86-64 Linux endpoint through an Apple silicon relay
to an Apple silicon endpoint over 40 and 80 Gb/s links. Linux used mapped
slots. Each latency is the median of three rank 0 medians from
`route_bench`, with 8 warmups and 64 timed calls per operation per run.

| KiB | Staged RTT (µs) | Forwarded RTT (µs) | All-gather (µs) | u32 sum all-reduce (µs) |
| ---- | ----: | ----: | ----: | ----: |
| 2 | 25.53 | 21.72 | 13.08 | 13.02 |
| 8 | 32.03 | 25.71 | 14.21 | 14.07 |
| 32 | 61.84 | 46.46 | 37.73 | 33.87 |
| 128 | 143.82 | 118.63 | 109.99 | 105.50 |

These short runs used normal desktop load. At 8 KiB several p95s reached
roughly 1 ms, including in separate two-rank mesh controls.

### Four-host line

Two x86-64 Linux endpoints connected through two Apple silicon relays.
In cable order the links negotiated 40, 80 and 20 Gb/s. Both Linux
endpoints used mapped queues and one tunnel each. The 40 Gb/s link
does not require the single-tunnel setup.

#### Reproduce the setup

Path 8 is experimental. Keep physical access for recovery. Test both
directions after idle and check the Linux kernel log for errors before
relying on a reopened link.

1. [Enable RDMA on the Macs](hardware-setup.md#enable-rdma) and check
   each link with [Thunderbolt IP](linux.md#configure-a-pair). Keep the
   Mac ports outside Thunderbolt Bridge with their IPv4 addresses in
   place. Use a separate network for management and the TCP coordinator.
2. Free path 8 from IP at both ends of each Linux link. For this setup,
   bring the Linux Thunderbolt IP interfaces down and keep them
   administratively down through close. Load `tb_uc` with the experimental
   `allow_hop8=1` parameter, which applies to all ports. Check for
   `connected input=8 output=8` in both Linux driver logs on connection.
3. Save the same matrix on every host. Substitute the local device names.
   Keep the Linux cable address after `@` as the IPv4-mapped GID even
   while the interface is down.

```json
[
  [null, "/dev/tbuc-0-1.1@192.0.2.1", null, null],
  ["rdma_en2", null, "rdma_en3", null],
  [null, "rdma_en1", null, "rdma_en2"],
  [null, null, "/dev/tbuc-1-1.1@192.0.2.9", null]
]
```

Set `JACCL_IBV_DEVICES` to the matrix file and `JACCL_COORDINATOR` to
rank 0's separate network address and port. Use the [line checks](#check-a-line)
with the mapped settings above. To cover all 12 directed point-to-point
pairs with `conformance -- group`, run once in cable order and once
with the two relay ranks swapped. Permute both matrix axes and update
`JACCL_RANK` on each relay. Each run tests both neighbours in cyclic
rank order, including the wraparound pair.

Restore cable order for benchmarks and the [four-rank C client](../crates/jaccl-rs-ffi/examples/routed.c).
The client takes the rank, matrix JSON and coordinator as arguments
and checks multi-slot forwarding in both directions.

#### Results

Smoke, conformance, C client and timing runs on one attachment all
closed with zero pending sends on both Linux endpoints.

Each latency is the median of three rank 0 medians from `route_bench`,
with 8 warmups and 64 timed calls per operation per run. The first
link identifies the starting endpoint. RTT covers three hops each way.

| First link | KiB | Staged RTT (µs) | Forwarded RTT (µs) | All-gather (µs) | u32 sum all-reduce (µs) |
| ---- | ----: | ----: | ----: | ----: | ----: |
| 40 Gb/s | 2 | 43.56 | 34.73 | 24.57 | 22.30 |
| 40 Gb/s | 8 | 58.06 | 43.88 | 31.43 | 28.83 |
| 40 Gb/s | 32 | 117.26 | 91.10 | 87.70 | 63.06 |
| 40 Gb/s | 128 | 309.85 | 227.34 | 242.22 | 186.46 |
| 20 Gb/s | 2 | 50.15 | 36.72 | 24.34 | 22.77 |
| 20 Gb/s | 8 | 60.44 | 43.39 | 33.90 | 29.52 |
| 20 Gb/s | 32 | 133.86 | 90.61 | 76.27 | 69.18 |
| 20 Gb/s | 128 | 309.00 | 227.71 | 242.24 | 186.78 |

At 8 KiB the highest per-run forwarded RTT p95 was 69.82 µs. With the
40 Gb/s end first, the 32 KiB all-gather medians ranged from 69.37 to
123.61 µs. These samples give no latency guarantee.

**Reconnect limitation.** A passing smoke test does not guarantee
progress after reconnect or reboot. On one Linux endpoint connected
at 20 Gb/s, two first-barrier timeouts each left one pending transmit
and no completed frames. The cause is unknown. Check both directions
after reconnecting.

#### Asynchronous measurements

On the same four-host topology, both relay applications entered close
while the endpoints exchanged 8 KiB messages. Linux used mapped receives
and transmit staging. Each cell is the median of three runs. Batch times
use the per-run median of 64 batches after 8 warmups. Each request and
each reply carried 8 KiB.

| First link | Request/reply RTT (µs) | Eight pairs in flight, batch time (µs) | One-way GB/s |
| ---- | ----: | ----: | ----: |
| 40 Gb/s | 60.16 | 94.72 | 1.819 |
| 20 Gb/s | 61.01 | 100.69 | 1.358 |

Single-pair medians ranged from 57.28 to 63.49 µs across the six short
runs on one attachment.
