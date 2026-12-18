# Routing

Every rank supplies the same connected graph. Put a local device at each
end of a physical edge, and `null` everywhere else. A line with two
relays looks like this (replace the names with real devices).

```json
[
  [null, "a", null, null],
  ["b", null, "c", null],
  [null, "d", null, "e"],
  [null, null, "f", null]
]
```

For groups, select `config.with_routing(true)`, set `JACCL_RS_ROUTED=1` with
`Config::from_env`, or pass `JACCL_RS_ROUTED` to `jaccl_rs_init`.
All ranks must use jaccl-rs and the same framing. Routing takes precedence
over ring preference and uses the first device per edge. Existing mesh and
ring modes keep their own multi-wire scheduling and MLX support.

## Cooperative transfers

All ranks call collectives in the same order. For an individual transfer
the endpoints call `send` and `recv`. Every intermediate must call
`forward` with the same endpoints and byte count. Ranks outside the path
can call it too. The equivalent C function is `jaccl_rs_forward`.

```rust
# fn transfer(group: &mut jaccl_rs::Group, data: &mut [u8]) -> jaccl_rs::Result<()> {
match group.rank() {
    0 => group.send(data, 3),
    3 => group.recv(data, 0),
    _ => group.forward(0, 3, data.len()),
}
# }
```

Use a common operation order for transfers sharing a link. A single global
order across ranks is sufficient. There are no data headers, routing threads
or automatic retries. Mismatched lengths or ordering can hang or silently
misdeliver data. Set timeouts and enable the abort channel to bound failures.

## Asynchronous channels

Use `ChannelSet::from_config(...).connect_routed(...)` in Rust. Each
rank lists its **logical** peers. The device matrix describes only
physical links. Every logical pair must list each other. Transit ranks
can have no logical peers. They still connect and close with the set.

```rust
use jaccl_rs::{ChannelOptions, ChannelSet, Config, RdmaBackend, SetupContext};
use std::time::{Duration, Instant};

let config = Config::from_env()?;
let deadline = || Some(Instant::now() + Duration::from_secs(30));
let mut builder = ChannelSet::from_config(&config, 1).with_leases(true);
for rank in 0..config.size() {
    if rank != config.rank() {
        builder = builder.peer(rank as u64, ChannelOptions {
            max_recv_payload: 8192,
            ..ChannelOptions::default()
        });
    }
}
let mut backend = RdmaBackend::new()?.with_mapped_buffers(true).with_mapped_staging(true);
let set = builder.connect_routed(&mut backend, &SetupContext::new(deadline(), None))?;
if config.rank() == 0 {
    let peer = set.channel((config.size() - 1) as u64).unwrap();
    let ticket = peer.try_submit(7, b"ping")?;
    assert_eq!(&*peer.wait_lease(ticket, deadline())?, b"pong");
} else if config.rank() == config.size() - 1 {
    let peer = set.channel(0).unwrap();
    let msg = peer.serve_lease(deadline())?;
    peer.reply(msg.request().unwrap(), msg.tag(), b"pong", deadline())?;
}
set.close(deadline())?;
# Ok::<(), jaccl_rs::Error>(())
```

A worker on each rank continuously polls one queue pair per neighbour.
It uses one CPU thread even when idle. Relays need no application calls
to forward data. Each logical channel has its own tickets, tags, receive
window and inbox. It uses the ordinary nonblocking, polling and blocking
channel methods. All channels in the set share a failure domain.

The worker sends each logical segment as one physical message. The outer
tag identifies the directed pair. Each direction sizes its slots for
the largest segment taking that hop, including both 64-byte headers.
The effective logical slot is at most 1,022 frames, even if a larger
slot is requested, to leave room for the outer header.

Size slots for the traffic sharing each direction. All flows there
share a FIFO and a limit of 1,023 posted frames. A near-4 MiB slot
reduces the pipeline to one packet, forces relay copies and slows even
small messages. For example, set `recv_slot_bytes` to 64 KiB with a
larger `max_recv_payload` to segment large messages. With no wider flow,
each hop then needs at most 17 frames per packet and can post 32 slots.
Smaller slots trade extra segments for less padding and deeper queues.

A relay can hold a receive lease while staging the next send. Endpoints
use host slots, including for registered regions and leases. Mapped Linux
staging avoids the kernel copy. The routed path still copies between
logical and physical slots.

Keep the TCP coordinator and pairwise control connections reachable
until close. A one-way stream can return cumulative credits over RDMA
while TCP provides fallback grants, cancellation and drain control.
After all logical pairs drain, the workers stop, physical peers confirm
delivery and Linux releases its queues first. Dropping a live set aborts
it. A rank can enter close while forwarding for other ranks, after it has
finished its own application work. Its close deadline must cover the
remaining application work on other ranks as well as the final drain.

Ordinary `connect` and the C channel API still open direct connections.
The examples select `connect_routed` when `JACCL_RS_ROUTED=1` is set.
With the [device matrix below](#reproduce-the-setup), run the same command
on every rank. For Linux mapped staging set both `JACCL_MAPPED=1` and
`JACCL_STAGE_DMA=1`.

```bash
cargo run --locked --release -p jaccl-rs --example conformance -- channels
cargo run --locked --release -p jaccl-rs --example routed_channels -- 8192
```

The first command checks concurrent all-pairs traffic. The second runs
between rank zero and the last rank. It measures batches of one and
eight request/reply pairs, then 256 one-way sends through a final
acknowledgement. Batch GB/s counts application bytes both ways. Stream
GB/s counts only the one-way payload. For a direct two-rank control,
unset `JACCL_RS_ROUTED` on both ranks.

### Router placement

Budget one continuously polling thread per routed set, including on
relay-only ranks. `connect_routed` keeps the scheduler's default placement.
To apply a local policy, use `connect_routed_with_init`. Each rank may
choose independently. The callback runs on the router once before the set
reports ready. Return an error to reject setup across the set. Keep the
callback short and independent of peer progress. A blocked callback can
outlast the setup deadline.

On Linux, choose a logical CPU from `affinity::allowed_cpus()?` using the
application's local topology. Pass the chosen ID to the router and leave
it out of the application's compute pool.

```rust
use jaccl_rs::affinity;

let set = builder.connect_routed_with_init(backend, cx, move || {
    affinity::pin_current(router_cpu)
})?;
```

CPU IDs can be sparse. The router inherits the setup thread's affinity,
so connect before restricting that thread to its own compute CPU. Pinning
the router leaves other threads free to run there. Check which logical
CPUs share physical cores. Two busy siblings can still contend.

For a placement comparison, set `JACCL_ROUTER_CPU` to a permitted logical
CPU ID on the Linux ranks of the `routed_channels` example. The variable
is local to that example. The Rust startup hook also accepts a scheduler
callback on other platforms. Direct channels and cooperative collectives
do not start this router.

For an application with a CPU pool, measure under simultaneous load.

1. Compare compute alone, an echo, and a request that does the same
   computation. Hold the compute mask fixed while varying router placement.
2. Compare one fewer worker with a full pool. Try a short spin before
   parking idle compute workers, then continuous spin for bursts. Check
   p99 as well as median latency. Keep the router polling in both cases.
3. Start with one outstanding request for latency. Try two for throughput,
   measuring wall time per completion separately from request latency.
   Keep the same slot sizes, power policy and warmup across runs.

### Asynchronous measurements

On the [four-host line](#four-host-qualification), both relay
applications entered collective close while the endpoints exchanged
8 KiB messages. Workers continued forwarding until the endpoints
finished. Linux used mapped receives and transmit staging.

| First link | Request/reply RTT (µs) | Eight pairs in flight, batch time (µs) | One-way GB/s |
| ---- | ----: | ----: | ----: |
| 40 Gb/s | 60.16 | 94.72 | 1.819 |
| 20 Gb/s | 61.01 | 100.69 | 1.358 |

Each value is the median of three runs. Batch times use the per-run
median of 64 batches after eight warmups. Each reply carries 8 KiB.
Single-pair medians ranged from 57.28 to 63.49 µs across the six runs.
These are short tests on one attachment. Both all-pairs conformance
runs and all six timing sessions closed with zero Linux sends pending.

## Work per operation

Setup checks both directions of every edge, exchanges destinations and
precomputes minimum-hop trees. Equal-cost neighbours are visited by rank.
All links have equal cost. Queue pairs open only between neighbours.

- **Point-to-point.** Relays can submit a completed registered receive
  directly to the outgoing queue while receiving the next chunk. The
  relayed path pipelines up to 64 KiB per chunk. Providers with private
  per-link mappings copy between registered slots. No payload traverses
  the TCP coordinator.
- **All-gather.** Each origin broadcasts over its own tree. The schedule
  carries one copy per tree edge, with concurrent sends and receives.
  A relay saves a chunk only when competing branches delay forwarding
  beyond the next wave. Streaming consumers never need to supply readback.
- **All-reduce and barrier.** The lowest-rank center of minimum maximum
  distance anchors a tree. When one branch contains all deepest leaves,
  its two halves exchange partial reductions simultaneously. Each node
  folds its contribution then children in ascending rank order. The
  center half is the left operand in the final exchange.
- **Sum-scatter.** Each shard reduces toward its owner without broadcasting
  the result. Its tree and floating-point order can differ from all-reduce.

A different topology can change floating-point results. Use all-gather
and an application-defined fold for a prescribed arithmetic order.

## Check a line

Number ranks in cable order. Set the [standard environment](linux.md)
and `JACCL_RS_ROUTED=1` everywhere, with `JACCL_MAPPED=1` for mapped
Linux queues. Run the same command on each rank.

```sh
cargo run --locked --release -p jaccl-rs --example conformance -- smoke
cargo run --locked --release -p jaccl-rs --example route_bench
```

Use `group` in place of `smoke` for multi-slot conformance. The
[example C client](../crates/jaccl-rs-ffi/examples/routed.c) exercises
a four-rank line, including multi-slot forwarding in both directions.

### Measured on three hosts

One x86-64 Linux endpoint, an Apple silicon relay and an Apple silicon
endpoint. The first cable negotiated 40 Gb/s, the second 80 Gb/s.
Linux used mapped slots. Each cell is the median of three rank-zero
medians in microseconds, 8 warmups and 64 calls per run. RTT includes
the return payload. Collective sizes are per rank. Staged RTT uses
application receive and send at the relay, on the same queue pairs.

| KiB | Staged RTT | Forwarded RTT | All-gather | u32 sum all-reduce |
| ---- | ---- | ---- | ---- | ---- |
| 2 | 25.53 | 21.72 | 13.08 | 13.02 |
| 8 | 32.03 | 25.71 | 14.21 | 14.07 |
| 32 | 61.84 | 46.46 | 37.73 | 33.87 |
| 128 | 143.82 | 118.63 | 109.99 | 105.50 |

Short runs under normal desktop load. At 8 KiB several p95s reached
roughly 1 ms, including in separate two-rank mesh controls. The medians
do not establish a tail-latency guarantee.

### Four-host qualification

Two x86-64 Linux endpoints exchanged data through two Apple silicon
relays. In cable order the links negotiated 40, 80 and 20 Gb/s. We used
mapped queues and the same single-tunnel setup at both ends to keep the
test configuration consistent. The 40 Gb/s link need not be limited to
one tunnel.

#### Reproduce the setup

Path 8 is experimental. Keep physical access for recovery. Before relying
on a reopened link, test both directions after idle and check the Linux
kernel log for errors.

1. [Enable RDMA on the Macs](hardware-setup.md#enable-rdma) and check
   each link with [Thunderbolt IP](linux.md#configure-a-pair). Keep the
   Mac ports outside Thunderbolt Bridge with their IPv4 addresses in
   place. Use a separate network for management and the TCP coordinator.
2. On each Linux endpoint, bring the Thunderbolt IP interface down and
   check that it stays administratively down. Load `tb_uc` with the
   experimental `allow_hop8=1` parameter to let UC use path 8, normally
   reserved for Thunderbolt IP. The option applies to all ports. Keep IP
   down on those Linux interfaces until the sessions close. Both ends
   must release path 8 from IP. In this run we changed only the Linux
   interfaces. Both Linux drivers logged `connected input=8 output=8`
   on opening the RDMA connections.
3. Save the same matrix on every host. Substitute the local device names
   and retain each Linux cable address after `@` as the IPv4-mapped GID,
   even while the interface is down. In this example the first relay
   uses `rdma_en2` toward rank 0 and `rdma_en3` toward the second relay.

```json
[
  [null, "/dev/tbuc-0-1.1@192.0.2.1", null, null],
  ["rdma_en2", null, "rdma_en3", null],
  [null, "rdma_en1", null, "rdma_en2"],
  [null, null, "/dev/tbuc-1-1.1@192.0.2.9", null]
]
```

Set `JACCL_IBV_DEVICES` to the matrix file, `JACCL_RS_ROUTED=1` on all
ranks and `JACCL_MAPPED=1` on Linux. Use rank zero's separate network
address for `JACCL_COORDINATOR`. To test all 12 directed point-to-point
pairs, run `cargo run --locked --release -p jaccl-rs --example conformance -- group`
in cable order from either end. Then swap the two relay ranks and repeat,
permuting both matrix axes and updating `JACCL_RANK` on each relay.
Each run sends to both neighbours in cyclic rank order, including the
wraparound pair. Restore cable order for `route_bench` and the C client.

#### Results

All 13 sessions on one attachment closed successfully, including the C
client, four smoke runs, two full conformance runs and six timing runs.
Two smoke runs placed a relay at rank zero so that each host took that
role at least once. Both Linux drivers reported zero pending sends at
every close.

Each row below gives the median of three rank-zero medians in µs for
one starting end of the line. The first link identifies rank zero.
Each run used 8 warmups and 64 timed calls per operation. RTT covers
three hops each way with the same payload size in both directions.
Collective sizes are per rank.

| First link | KiB | Staged RTT | Forwarded RTT | All-gather | u32 sum all-reduce |
| ---- | ----: | ----: | ----: | ----: | ----: |
| 40 Gb/s | 2 | 43.56 | 34.73 | 24.57 | 22.30 |
| 40 Gb/s | 8 | 58.06 | 43.88 | 31.43 | 28.83 |
| 40 Gb/s | 32 | 117.26 | 91.10 | 87.70 | 63.06 |
| 40 Gb/s | 128 | 309.85 | 227.34 | 242.22 | 186.46 |
| 20 Gb/s | 2 | 50.15 | 36.72 | 24.34 | 22.77 |
| 20 Gb/s | 8 | 60.44 | 43.39 | 33.90 | 29.52 |
| 20 Gb/s | 32 | 133.86 | 90.61 | 76.27 | 69.18 |
| 20 Gb/s | 128 | 309.00 | 227.71 | 242.24 | 186.78 |

At 8 KiB the highest per-run forwarded RTT p95 was 69.82 µs. Timings
varied across runs. With the 40 Gb/s end first, the 32 KiB all-gather
medians ranged from 69.37 to 123.61 µs. These samples give no latency
guarantee.

Reopening on a working attachment does not establish reliability after
reconnect or reboot. An earlier setup with another Linux endpoint on
the 20 Gb/s link passed smoke but twice timed out at the first benchmark
barrier, once after a cable reconnect. That endpoint logged one pending
TX and no completed frames on both attempts. The cause remains unknown.
