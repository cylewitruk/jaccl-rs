# jaccl-rs-ffi

The C ABI for [jaccl-rs](../../README.md) provides blocking JACCL collectives on
host buffers, per-call timeouts and cancellation for C and Python's `ctypes`.
See [`include/jaccl_rs.h`](include/jaccl_rs.h) for the full contract.

```bash
cargo build --release -p jaccl-rs-ffi    # target/release/libjaccl_rs_ffi.dylib
```

Linux builds `target/release/libjaccl_rs_ffi.so`. Use the same header and
[per-rank device names](../../docs/linux.md) as the Rust API.

## Sparse groups

Set `JACCL_RS_ROUTED` on every rank to use [cooperative routing](../../docs/routing.md).
Collectives use the standard group functions. For point-to-point messages,
each intermediate calls `jaccl_rs_forward` with the source, destination and
matching length. See [the four-rank example](examples/routed.c).

## Registered channels and mapped collectives

Set `JACCL_RS_MAPPED` on group or channel set flags. For a single
channel use `options.reserved`. Allocate send regions as one batch with
`jaccl_rs_regions_new`. Fill, post and reclaim each region independently.
A reusable lease exposes a read-only view until release. The streaming
gather callbacks expose registered slots directly for the duration of a
call. The ordinary gather, typed all-reduce and sum-scatter use host
arrays. Reductions take initialized, aligned buffers and element counts.
Only all-reduce accepts identical input and output pointers.

For ordinary or segmented sends, `JACCL_RS_MAPPED_STAGING` reserves the
single Linux TX mapping for channel staging. It can be combined with
`JACCL_RS_MAPPED` for receive leases. Set the flags in `options.reserved`
for open and connect_fd, or on the whole local set for set_open. With
mapped staging, caller regions use host storage. Leave staging off for
direct single-slot sends from caller-owned regions. The staging flag
has no effect on macOS and is invalid for groups.

Run [the C hardware check](examples/mapped.c) on both ranks from the
workspace root after the release build. Set `JACCL_RANK` and
`JACCL_COORDINATOR` as in [hardware setup](../../docs/linux.md).
Choose the same mode on both ranks, one of `mesh`, `ring`, `channel`, `set`,
`staging` or `staging-set`.

```bash
cc -std=c11 -O2 -Icrates/jaccl-rs-ffi/include crates/jaccl-rs-ffi/examples/mapped.c \
  -Ltarget/release -ljaccl_rs_ffi -Wl,-rpath,"$PWD/target/release" -o target/release/mapped-c
target/release/mapped-c "$JACCL_RANK" "$(cat devices.json)" "$JACCL_COORDINATOR" mesh
```

## Semantics

- **One call at a time per group.** A second data call on a group while one runs returns
  `JACCL_RS_ERR_BUSY`. `jaccl_rs_rank`, `jaccl_rs_size`, `jaccl_rs_check` and the abort-handle
  functions can run concurrently with data calls.
- **Collective shutdown.** After matching all transfers, call
  `jaccl_rs_close(group, timeout_ns)` on every jaccl-rs rank. Stop all concurrent
  use first. The call consumes the group even on error. Use `jaccl_rs_free`
  instead for local cleanup or with MLX peers. Never call both on one handle.
  The timeout applies to the handshake. A blocked provider destructor can
  still delay return.
- **Group recovery.** `JACCL_RS_ERR_INVALID` and `JACCL_RS_ERR_BUSY` leave the group
  unchanged. A transfer failure, timeout or abort stops the group. A caught panic
  returns `JACCL_RS_ERR_INTERNAL` and aborts the group. Use `jaccl_rs_check` to
  check its state. Free a stopped group before forming a new one.
- **Timeouts.** A negative timeout waits indefinitely. Zero sets an immediate
  deadline for group setup, transfers and barriers. A transfer or barrier
  timeout stops the group.
- **Abort.** `jaccl_rs_abort` (through a handle from `jaccl_rs_abort_handle_new`) wakes calls
  blocked in the group. With `JACCL_RS_ABORT_CHANNEL` on every rank, it also aborts the peers.
  A transfer failure, timeout or process exit on any rank also aborts its peers.
- **What abort doesn't cover.** A silent network partition needs a timeout, and a stuck call
  inside the provider still needs a process-level watchdog.
- **Setup.** `jaccl_rs_init` blocks until every rank connects, bounded by `setup_timeout_ns`.
  A watchdog can't abort it, because no handle exists yet.
- **Running alongside MLX.** A two-rank mesh with one device per peer uses one
  queue pair per rank. Count both groups against the
  [provider limit](../../docs/hardware-setup.md#topology-and-queue-pairs). Give each group its
  own coordinator port and form the groups in the same order on every rank.
- **Exact lengths.** `jaccl_rs_recv` must be given the exact length the peer sends, because
  message framing depends on it. For variable-size messages, send a fixed-size header first.

## Channels

`jaccl_rs_channel_*` provides point-to-point messages between two jaccl-rs processes: requests with
correlated replies, one-way messages and non-blocking submission, for interleaving streams.

The C ABI version is 1. Both ends must use the same channel protocol version
(`jaccl_rs_channel_version()`, currently 2). Channels accept concurrent calls.

Use the `jaccl_rs_channel_` prefix for the functions below. When loading the
library dynamically, check for `connect_fd` and `set_open` by symbol.

- Use **`open`** with a two-rank device matrix and the TCP coordinator.
  This supports jaccl-rs 0.2.0 peers.
- Use **`connect_fd`** with a connected stream socket (TCP, Unix or a
  `socketpair`). The peer receives `local_id`. If set, `expected_peer_id` must
  match the peer's ID. Use `UINT64_MAX` to omit either ID. The library takes
  ownership of the descriptor and closes it on failure or channel teardown.
- Use **`set_open`** to connect to several peers with one agreed outcome. Every
  rank of the device matrix calls it with the same `generation` (new for each attempt), and rank 0
  hosts the set's store at the coordinator. Invalid arguments fail every rank together, except a
  bad `rank`, `devices_json` or `coordinator`, which return at once (the others then fail at their
  deadline). `OUTCOME_UNKNOWN` means this rank voted to commit but couldn't learn the outcome. With
  `JACCL_RS_CHANNEL_SET_SHARED_FAILURE`, a fault on one channel aborts the others.
  Give every rank a finite timeout. If rank 0 has already returned, a late
  rank retries its join until the deadline.

| Call | Use |
| ---- | ---- |
| `submit` | Posts a whole request and returns a ticket. `timeout_ns` 0 posts all of it at once or nothing (`WOULD_BLOCK`). |
| `recv` | Claims a ticket's reply with its length. `TRUNCATED` reports the size needed and keeps it. |
| `serve` / `reply` | The serving side: next request (or one-way message), and its answer. |
| `send` | One-way message. |
| `exchange` | `submit` then `recv` under one deadline, for callers with nothing to overlap. `*ticket` stays 0 unless any of the request was sent. |
| `poll` | Up to `max` unclaimed arrivals, each reported once. `CLOSED` once the peer is gone and nothing is left. |
| `submit_into` | Writes the reply into a chosen buffer as it arrives. Claim it with `recv(ticket, NULL, 0)`. See the header for the buffer lifetime. |
| `detach` | Releases a `submit_into` buffer and leaves the reply claimable. |
| `flush` | Waits until everything posted so far has been sent. |
| `close` | Closes and frees the channel once both sides confirm delivery. `free` uses a 1 s bound. |

- **Sizes.** Each rank sets the largest message it receives (`max_recv_payload`) and its receive
  slot size (`recv_slot_bytes`). A message travels as one or more segments, each one whole slot of
  the peer's, so a small message costs one slot on the wire. Choose slots so the common largest
  message is a whole number of segments, and enough slots (`recv_slots`, up to 32) to hold the
  messages in flight. The channel limits `recv_slots × slot frames` to 1,023
  frames of 4 KiB, subject to the provider's queue capacity. Larger
  messages stream through the window as credit returns.
- **Nonblocking calls.** With `timeout_ns` set to zero, `submit`, `submit_into`, `send`,
  `reply`, `recv`, `serve` and `flush` can return `WOULD_BLOCK` without stopping the
  channel. `exchange` rejects zero. `close` always consumes the handle.
- **Timeouts.** A `recv` on a posted request that times out poisons the channel, as does a `submit`,
  `send` or `reply` timing out after part of its message was sent. An idle `serve`, or a call still
  waiting before anything was sent, does not.
- **Resources.** Each channel uses one queue pair, a control connection and a
  driver thread. Groups and channels share the process's queue-pair budget.

## Hardware check

Run the [ctypes check](examples/hardware_check.py) from the workspace root on
both ranks with the same [device map and coordinator](../../docs/hardware-setup.md#device-map).
Each group or channel uses the next port above the coordinator's base port.

```bash
python3 crates/jaccl-rs-ffi/examples/hardware_check.py "$MLX_RANK" "$MLX_IBV_DEVICES" \
  target/release/libjaccl_rs_ffi.dylib "$MLX_JACCL_COORDINATOR" \
  basic abort timeout busy recreate channel_basic channel_interleave channel_abort channel_close
```

Run `death` separately because rank 1 exits. The `coexist` scenario also
requires MLX and NumPy. Keep the MLX coordinator port separate from the FFI ports.

## Python

```python
import ctypes
import os
from pathlib import Path

import numpy

lib = ctypes.CDLL("target/release/libjaccl_rs_ffi.dylib")
group_p = ctypes.c_void_p
lib.jaccl_rs_init.argtypes = [ctypes.c_int32, ctypes.c_char_p, ctypes.c_char_p,
                              ctypes.c_uint32, ctypes.c_int64, ctypes.POINTER(group_p)]
lib.jaccl_rs_all_gather.argtypes = [group_p, ctypes.c_void_p, ctypes.c_size_t,
                                    ctypes.c_void_p, ctypes.c_size_t, ctypes.c_int64]
lib.jaccl_rs_size.argtypes = [group_p]
lib.jaccl_rs_last_error.restype = ctypes.c_char_p
lib.jaccl_rs_free.argtypes = [group_p]
lib.jaccl_rs_free.restype = None

ABORT_CHANNEL = 1 << 1
group = group_p()
rank = int(os.environ["MLX_RANK"])
devices = Path(os.environ["MLX_IBV_DEVICES"]).read_bytes()
address = os.environ["MLX_JACCL_COORDINATOR"].encode()
status = lib.jaccl_rs_init(rank, devices, address, ABORT_CHANNEL,
                           30_000_000_000, ctypes.byref(group))
if status != 0:
    raise RuntimeError(lib.jaccl_rs_last_error().decode())

try:
    src = numpy.full(4096, rank, dtype=numpy.uint8)
    out = numpy.empty(lib.jaccl_rs_size(group) * src.nbytes, dtype=numpy.uint8)
    status = lib.jaccl_rs_all_gather(group, src.ctypes.data, src.nbytes,
                                     out.ctypes.data, out.nbytes, 30_000_000_000)
    if status != 0:
        raise RuntimeError(lib.jaccl_rs_last_error().decode())
finally:
    lib.jaccl_rs_free(group)
```
