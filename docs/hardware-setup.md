# Hardware setup

This guide connects two Apple silicon Macs over one Thunderbolt 5 cable.
Each Mac runs one process, identified by its rank (0 or 1). Rank 0 hosts
the TCP coordinator.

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

For a mesh, leave `MLX_JACCL_RING` unset. For a ring, run
`export MLX_JACCL_RING=1` on both hosts.

`Config::from_env()` also accepts `JACCL_RANK`, `JACCL_IBV_DEVICES`,
`JACCL_COORDINATOR` and `JACCL_RING`. These take precedence over their MLX
equivalents. Unset both ring variables when switching back to mesh.

## Verify the connection

From the repository root, run the [smoke example](../crates/jaccl-rs/examples/smoke.rs)
on both hosts in the configured shells. Each rank waits for its peer and
reports the result of each check.

```bash
cargo run --release --locked --example smoke
```

### MLX interoperability

Install MLX and NumPy on one host. Run the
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
