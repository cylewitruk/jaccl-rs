# Hardware setup

Connect two Apple silicon Macs with a Thunderbolt 5 cable. Run one
process per Mac. Rank 0 hosts the TCP coordinator and rank 1 connects
to it.

For a mixed group, see [Linux and macOS](linux.md).

## Enable RDMA

On both Macs, enable RDMA over Thunderbolt as described in Apple's
[TN3205](https://developer.apple.com/documentation/technotes/tn3205-low-latency-communication-with-rdma-over-thunderbolt).
Assign each Thunderbolt interface a reachable IPv4 address outside the
Thunderbolt Bridge. Run `ibv_devices` on each Mac to find the RDMA device
for its end of the cable.

## Device map

Save the same `devices.json` on both hosts. Replace the placeholders with
the names from `ibv_devices`. Entry `[i][j]` names the device rank `i` uses
to reach rank `j`. The diagonal is `null` because a rank never connects
to itself.

```json
[[null, "<rank-0-device>"], ["<rank-1-device>", null]]
```

## Rank environment

In each shell, change to the directory containing `devices.json` and set
`RANK0_IP` to rank 0's reachable IPv4 address. Use the same coordinator
address and port on both hosts and a different rank on each.

```bash
export MLX_RANK=0  # Set to 1 on the other host.
export MLX_IBV_DEVICES="$PWD/devices.json"
export MLX_JACCL_COORDINATOR="$RANK0_IP:12345"
```

For a mesh, unset `MLX_JACCL_RING`, `JACCL_RING` and `JACCL_RS_ROUTED`.
For a ring, leave `JACCL_RS_ROUTED` unset and run
`export MLX_JACCL_RING=1` on both hosts.

`Config::from_env()` also accepts `JACCL_RANK`, `JACCL_IBV_DEVICES`,
`JACCL_COORDINATOR` and `JACCL_RING`. These take precedence over their MLX
equivalents. The ring and routing flags are enabled by their presence,
even if their value is `0`.

## Verify the connection

From the repository root, run the [smoke example](../crates/jaccl-rs/examples/smoke.rs)
on both hosts in the configured shells. Each rank waits for its peer and
reports each check. Both processes should print `all checks passed`.

```bash
cargo run --release --locked --example smoke
```

### MLX interoperability

Use a mesh or ring with matching framing on both ranks. Install MLX 0.32.5
and NumPy on one host. Run the
[MLX peer](../crates/jaccl-rs/examples/mlx_peer.py) there instead of the Rust
example, using the same `MLX_*` environment.

```bash
python3 crates/jaccl-rs/examples/mlx_peer.py
```

| JACCL | jaccl-rs |
| ---- | ---- |
| TCP side channel or custom all-gather | `TcpAllGather`, `AllGather` |
| `MeshGroup`, `RingGroup`, `init` | `MeshGroup`, `RingGroup`, `Group`, `init` |
| `all_sum`, `all_max`, `all_min` | `all_reduce` or `all_reduce_in_place` with `ReduceOp` |
| `all_gather`, `sum_scatter`, `send`, `recv`, `barrier` | Same names |

## Wire compatibility

Both ranks must agree on framing. macOS 26.2 uses 4 KiB frames. On macOS
26.3 and later, JACCL uses eight buffer sizes from 4 KiB to 512 KiB.
Collectives split large messages across multiple transfers.

### Sequence negotiation

Mesh, ring and routed groups reuse the two 32-bit all-gathers in the
[MLX 0.32.5 setup barrier](https://github.com/ml-explore/mlx/blob/v0.32.5/mlx/distributed/jaccl/lib/jaccl/rdma.h#L432-L436).
The first word offers a protocol version (`JS1`) and a mode in four ASCII bytes.

| Offer | Mode | When used |
| ---- | ---- | ---- |
| `JS1S` | Standard | All size classes by default |
| `JS1F` | Frame-only | 4 KiB frames only |
| `JS1E` | Extended | Two-rank rings with all classes and `Config::with_stream_window(StreamWindow::Extended)` |

Outside a two-rank ring with all size classes, the extended setting has
no effect. Only streaming all-gather differs between standard and extended mode.

Each rank repeats a unanimous offer in the second round, otherwise it
sends zero. MLX and pre-sequencing peers send zero twice and ignore both
results. A zero offer selects legacy framing for the group. Conflicting
nonzero offers or inconsistent confirmations fail setup.

Each direction of each sequenced connection counts posts from one, including
point-to-point traffic, relay hops and streaming credits. Each post ends
with a little-endian `u64`. Meshes with more than two ranks reserve one word
per rank, with rank zero last, so one immutable buffer serves all destinations.

Sends use a prefix of an existing registration. The receiver posts whole
4 KiB frames, checks the exact completed length and verifies its word at the
end of the received prefix before using the payload. This adds no TCP
round trip per operation.

Post sizes depend on the payload of each per-wire slice, before padding.
The wire limit, including the trailer, is 512 KiB with all classes, 64 KiB
for relayed point-to-point traffic and 4 KiB in frame-only mode.
A non-streaming ring uses the 4 KiB limit when two such slots suffice
(up to 8,176 payload bytes). Streaming ring credits use a 1 KiB send
and a 4 KiB receive. Legacy credits occupy a whole frame.

With all classes enabled, a sequenced two-rank ring streams 1 through
65,536 bytes without credits. Send right only for inputs up to 4,096 bytes
or when the entire input plus its 8-byte trailer occupies five through
eight frames (16,377 through 32,760 input bytes). Otherwise send the first
half (rounded up) right and the remainder left. Both posts use the same
wire length, sized for the first half.

Extended mode also skips credits for 65,537 through 2,097,120 bytes per rank.
Use two slices through 1,048,560 bytes and four above it. Divide the input
by the slice count, round up and shorten only the last slice. Alternate
right and left starting at slot zero, advancing the slot after each pair.
Use the first slice's wire length throughout.

Above 2,097,120 bytes, extended mode streams without credits using a rolling
window. For `b` bytes, let `n = ceil(b / 262136)` and round
`ceil(b / n) + 8` up to a multiple of 16 for the wire length.
Subtract 8 from that length for the slice stride. Fill the stride on
every post except the last, zeroing unused bytes before the trailer.
For example, 2,097,121 bytes use nine posts with a 233,016-byte stride.

Alternate directions and cycle through four slots. Prepost four receives
and send two slices. For each zero-based slice `i`, wait for its send and
verified receive, deliver the remote slice, post receive `i + 4`, then
send slice `i + 2`. Skip indices past the end. Receipt of `i` proves that
the peer already posted its receive for `i + 2`.

Other streaming gathers and routed groups size posts by the wire limit.

For other collectives with all classes enabled, choose a target payload
per post from the first matching row.

| Operation | Payload per slice | Target |
| ---- | ---- | ---- |
| Mesh | 6 KiB to below 32 KiB | Half the slice |
| Ring gather or point-to-point | 15 KiB through 32 KiB | Half the slice |
| Ring point-to-point | Above 64 KiB | Balance over one post per 64 KiB rounded up, capped at one per 48 KiB rounded down |
| Gather | Above 1 MiB | Whole slice |
| Other cases | Above 64 KiB | Balance over one post per 64 KiB, rounding the post count up |
| Other cases | Through 64 KiB | Whole slice |

If the target plus trailer exceeds the wire limit, divide the target
evenly across the fewest posts that fit. Round up to a byte (at least one), add the trailer
and round up to 16 bytes. Fill that capacity on each post, zeroing unused
payload bytes before the trailer.

For example, a two-rank mesh sends 4,096 bytes in one 4,112-byte request.
An 8 KiB reduction uses two such requests. A 512 KiB reduction uses eight
65,552-byte requests. With exactly two ring ranks, both neighbours are the
same peer. Sequenced all-reduce can therefore use both directions from
8 KiB through 32 KiB on one wire without changing operand order.
See [streaming gather measurements](benchmarking.md#sequenced-collectives).

Call order, operation and length must still match. Sequencing detects gaps
without retransmission or delivery acknowledgements. It does not check payload
integrity. A missing final post still requires a timeout.

## Topology and queue pairs

| Topology | Queue pairs per rank | Topology limit |
| ---- | ---- | ---- |
| Mesh | `(ranks - 1) × wires` | 8 ranks |
| Ring | `2 × wires` | 4 connections per direction |
| Channel | 1 per channel | Subject to provider capacity |

A wire connects a mesh rank to every peer or a ring rank to both neighbours.
The provider's queue-pair limit can be lower than the topology allows.
For provider errors opening a collective link, `Error::CollectiveSetup`
includes the required queue-pair count and the original error. Count all
groups and channels in the process against the provider limit.
For example, a three-rank mesh with two wires needs four queue pairs per rank.

In a two-rank ring, both neighbours are the same peer. Listing two devices
for that peer makes `init` request four queue pairs per rank. The
[two-cable ring benchmark](benchmarking.md#ring) assigns one
device per direction, using two queue pairs per rank.
