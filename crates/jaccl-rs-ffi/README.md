# jaccl-rs-ffi

The [jaccl-rs](../../README.md) C ABI exposes group collectives,
point-to-point transfers and asynchronous channels to C and Python.
See [`include/jaccl_rs.h`](include/jaccl_rs.h) for signatures,
buffer lifetimes and error codes.

```bash
cargo build --release --locked -p jaccl-rs-ffi
```

The library is `target/release/libjaccl_rs_ffi.dylib` on macOS and
`target/release/libjaccl_rs_ffi.so` on Linux. Use the same header on
both platforms. For a prerelease, build the library and take the header
from the same prerelease tag. See [Mac setup](../../docs/hardware-setup.md) and
[Linux setup](../../docs/linux.md) for device names.

## Sparse groups

Pass `JACCL_RS_ROUTED` to `jaccl_rs_init` on every rank for
[cooperative routing](../../docs/routing.md). C channels use direct links.
Collectives use the standard group functions. For point-to-point messages,
each intermediate calls `jaccl_rs_forward` with the source, destination and
matching length. See [the four-rank example](examples/routed.c).

## Registered channels and mapped collectives

| Call | Where to set `JACCL_RS_MAPPED` | Effect |
| ---- | ---- | ---- |
| `jaccl_rs_init` | `flags` | Use mapped collective buffers on Linux |
| `jaccl_rs_channel_open` or `jaccl_rs_channel_connect_fd` | `options.reserved` | Enable receive leases and request Linux DMA buffers |
| `jaccl_rs_channel_set_open` | `flags` | Apply the channel settings to the whole local set |

- **Send regions.** Allocate a batch with `jaccl_rs_regions_new`. Fill each
  region through `jaccl_rs_region_data`. The pointer expires at post or
  free. Call `jaccl_rs_region_reclaim` after each post, including failed
  posts, before accessing the data again.
- **Receive leases.** Allocate a reusable handle with `jaccl_rs_lease_new`.
  Pass a reply ticket to `jaccl_rs_lease_take` or zero for an incoming
  request or one-way message. The view is read-only until release or
  free. `in_slot == 0` indicates a copy due to reassembly or slot pressure.
  Call `jaccl_rs_lease_release` before reusing the handle.
- **Linux staging.** For ordinary or segmented sends, set
  `JACCL_RS_MAPPED_STAGING` in the same channel field. Staging reserves the
  TX mapping, so caller regions use host storage. Leave it off for direct
  single-slot sends from mapped regions. Combine it with `JACCL_RS_MAPPED`
  for receive leases. The staging flag has no effect on macOS and is
  invalid for groups.

Streaming gather exposes registered slots for the duration of each
callback. Ordinary gather, typed all-reduce and sum-scatter use host
arrays. Reductions take initialized, aligned buffers and element counts.
Only all-reduce accepts identical input and output pointers.

Run [the C hardware check](examples/mapped.c) on both ranks from the
workspace root after the release build. Set `JACCL_RANK` and
`JACCL_COORDINATOR` as in [rank setup](../../docs/hardware-setup.md#rank-environment).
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
- **Abort.** Get an abort handle with `jaccl_rs_abort_handle_new`.
  Calling `jaccl_rs_abort` wakes blocked group calls. Enable
  `JACCL_RS_ABORT_CHANNEL` on every rank to propagate aborts, transfer
  failures, timeouts and process exits to peers. Silent network partitions
  need a timeout. A blocked provider call needs a process-level watchdog.
- **Setup.** `jaccl_rs_init` blocks until every rank connects, bounded by `setup_timeout_ns`.
  A watchdog can't abort it, because no handle exists yet.
- **Running alongside MLX.** A two-rank mesh with one device per peer uses one
  queue pair per rank. Count both groups against the
  [provider limit](../../docs/hardware-setup.md#topology-and-queue-pairs). Give each group its
  own coordinator port and form the groups in the same order on every rank.
- **Exact lengths.** `jaccl_rs_recv` must be given the exact length the peer sends, because
  message framing depends on it. For variable-size messages, send a fixed-size header first.

## Channels

Channels support concurrent requests with correlated replies, one-way
messages and nonblocking submission. Calls on one channel can run
concurrently from multiple threads. Stop all use before closing or
freeing the handle.

The C ABI version is 1. Both ends must use channel protocol 2
(`jaccl_rs_channel_version()`).

Use the `jaccl_rs_channel_` prefix for the functions below. When loading the
library dynamically, check for `connect_fd` and `set_open` by symbol.

- Use **`open`** with a two-rank device matrix and the TCP coordinator.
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

- **Sizes.** Set `max_recv_payload` to the largest accepted message.
  Each segment spans the frame count of a peer receive slot
  (`recv_slot_bytes`), including a 64-byte header. Registered sends can
  pad to that frame count without filling the entire slot. Choose
  `recv_slots` for the desired concurrency, up to 32 slots and a total
  of 1,023 frames of 4 KiB, subject to provider capacity. Larger messages
  stream through the window as credit returns.
- **Nonblocking calls.** With `timeout_ns` set to zero, `submit`, `submit_into`, `send`,
  `reply`, `recv`, `serve` and `flush` can return `WOULD_BLOCK` without stopping the
  channel. A message that can never fit in the send window in one
  attempt returns `JACCL_RS_ERR_INVALID` with a zero timeout.
  `exchange` rejects zero. `close` always consumes the handle.
- **Timeouts.** A `recv` on a posted request that times out poisons the channel, as does a `submit`,
  `send` or `reply` timing out after part of its message was sent. An idle `serve`, or a call still
  waiting before anything was sent, does not.
- **Resources.** Each channel uses one queue pair, a control connection and a
  driver thread. Groups and channels share the process's queue-pair budget.

## Hardware check

Run the [ctypes check](examples/hardware_check.py) from the workspace root on
both ranks with the same [device map and coordinator](../../docs/hardware-setup.md#device-map).
Each group or channel uses the next port above the coordinator's base port.
On Linux, use the `.so` path in place of the `.dylib` path.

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
import sys
from pathlib import Path

import numpy

suffix = "dylib" if sys.platform == "darwin" else "so"
lib = ctypes.CDLL(f"target/release/libjaccl_rs_ffi.{suffix}")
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
