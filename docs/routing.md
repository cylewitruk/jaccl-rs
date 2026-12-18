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
