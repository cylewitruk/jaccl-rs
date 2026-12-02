# jaccl-rs-ffi

C ABI for [jaccl-rs](../../README.md): blocking JACCL collectives on host buffers, with per-call
timeouts and abort, for C callers and Python's `ctypes`. The contract is
[`include/jaccl_rs.h`](include/jaccl_rs.h).

```bash
cargo build --release -p jaccl-rs-ffi    # target/release/libjaccl_rs_ffi.dylib
```

## Semantics

- **One call at a time per group.** A second data call on a group while one runs returns
  `JACCL_RS_ERR_BUSY`. `jaccl_rs_rank`, `jaccl_rs_size`, `jaccl_rs_check` and the abort-handle
  functions work from any thread at any time.
- **Faults poison the group.** A call that fails, times out or is aborted leaves the group
  unusable: later calls return the same status. Free it, then form a new one.
- **Timeouts.** Each call takes `timeout_ns`; a negative value waits indefinitely. When a call
  runs under an overall deadline, pass the time remaining.
- **Abort.** `jaccl_rs_abort` (through a handle from `jaccl_rs_abort_handle_new`) wakes calls
  blocked in the group. With `JACCL_RS_ABORT_CHANNEL` on every rank, it also aborts the peers.
  So does a timeout or failure on any rank, or its process exiting.
- **What abort doesn't cover.** A silent network partition needs a timeout, and a stuck call
  inside the provider still needs a process-level watchdog.
- **Setup.** `jaccl_rs_init` blocks until every rank connects, bounded by `setup_timeout_ns`.
  A watchdog can't abort it, because no handle exists yet.
- **Beside MLX's own JACCL group.** Apple allows 3 queue pairs per process. A 2-rank mesh with
  one device per pair (one wire) uses 1 queue pair, protection domain and completion queue. Give
  each group its own coordinator port, and form the groups in the same order on every rank.
- **Exact lengths.** `jaccl_rs_recv` must be given the exact length the peer sends, because
  message framing depends on it. For variable-size messages, send a fixed-size header first.

## Channels

`jaccl_rs_channel_*` provides point-to-point messages between two jaccl-rs processes: requests with
correlated replies, one-way messages and non-blocking submission, for interleaving streams.

Check `jaccl_rs_channel_version()`; the ABI version stays 1. Version 2 adds messages larger than one
receive slot, `flush` and `close`. Both ends must run the same channel version: version 2 rejects a
version 1 peer at setup. Unlike groups, channels are thread-safe.

Open channels in one of three ways:

- **`open`:** the two ranks of a two-rank device matrix, through the TCP coordinator. Compatible
  with jaccl-rs 0.2.0 peers.
- **`connect_fd`:** any two processes, over a connected stream socket you hand over (TCP, Unix or
  a `socketpair`), with optional ids: `local_id` is announced to the peer, and
  `expected_peer_id` must match the peer's. `UINT64_MAX` means none. The library owns the fd from
  the call on: a failed call closes it, and a channel keeps it until it's closed or freed. It was
  added without changing the channel version, so detect it by its symbol.
- **`set_open`:** this rank's channels to several peers, as one set with one agreed outcome. Every
  rank of the device matrix calls it with the same `generation` (new for each attempt), and rank 0
  hosts the set's store at the coordinator. Invalid arguments fail every rank together, except a
  bad `rank`, `devices_json` or `coordinator`, which return at once (the others then fail at their
  deadline). `OUTCOME_UNKNOWN` means this rank voted to commit but couldn't learn the outcome. With
  `JACCL_RS_CHANNEL_SET_SHARED_FAILURE`, the set's channels share their fate: a fault on one aborts
  the others. Give every rank a finite timeout: a rank starting after rank 0 returned retries its
  join until then. Also detect it by its symbol.

| Call | Use |
| ---- | ---- |
| `submit` | Posts a whole request and returns a ticket. `timeout_ns` 0 posts all of it at once or nothing (`WOULD_BLOCK`). |
| `recv` | Claims a ticket's reply with its length. `TRUNCATED` reports the size needed and keeps it. |
| `serve` / `reply` | The serving side: next request (or one-way message), and its answer. |
| `send` | One-way message. |
| `exchange` | `submit` then `recv` under one deadline, for callers with nothing to overlap. `*ticket` stays 0 unless any of the request was sent. |
| `poll` | Up to `max` unclaimed arrivals, each reported once. `CLOSED` once the peer is gone and nothing is left. |
| `submit_into` | `submit`, with the reply written into a buffer you choose as it arrives (an MLX array's memory, say). Claim it with `recv(ticket, NULL, 0)`; see the header for when the buffer is free again. |
| `detach` | Releases a `submit_into` buffer without claiming; the reply stays claimable. |
| `flush` | Waits until everything posted so far has been sent. |
| `close` | Closes and frees the channel once both sides confirm delivery; `free` does this with a 1 s bound. |

- **Sizes:** each rank sets the largest message it receives (`max_recv_payload`) and its receive
  slot size (`recv_slot_bytes`). A message travels as one or more segments, each one whole slot of
  the peer's, so a small message costs one slot on the wire. Choose slots so the common largest
  message is a whole number of segments, and enough slots (`recv_slots`, up to 32) to hold the
  messages in flight. Apple's provider accepts at most 1,023 4 KiB frames posted per direction, so
  `recv_slots × slot frames` must stay within that (31 slots of 132 KiB, for example). Larger
  messages stream through the window as credit returns.
- **Timeouts:** a `recv` on a posted request that times out poisons the channel, as does a `submit`,
  `send` or `reply` timing out after part of its message was sent. An idle `serve`, or a call still
  waiting before anything was sent, does not.
- **Resources:** a channel uses one queue pair, plus the always-on control connection for credit,
  aborts and closing, and a driver thread. Apple's provider allows 3 queue pairs per process,
  shared with any group, so one process reaches at most 3 peers.

## Hardware check

`examples/hardware_check.py` runs scenarios through `ctypes` on two hosts:

- **Groups:** all-gathers and latency, abort, timeout, `BUSY`, recreating groups, a peer process
  exiting, and coexisting with MLX's own JACCL group in one process.
- **Channels:** request/reply round trips, interleaved tickets, abort and close.

It also serves as a reference binding.

## Python

```python
import ctypes

lib = ctypes.CDLL("libjaccl_rs_ffi.dylib")  # CDLL releases the GIL during calls
group_p = ctypes.c_void_p
lib.jaccl_rs_init.argtypes = [ctypes.c_int32, ctypes.c_char_p, ctypes.c_char_p,
                              ctypes.c_uint32, ctypes.c_int64, ctypes.POINTER(group_p)]
lib.jaccl_rs_all_gather.argtypes = [group_p, ctypes.c_void_p, ctypes.c_size_t,
                                    ctypes.c_void_p, ctypes.c_size_t, ctypes.c_int64]
lib.jaccl_rs_abort_handle_new.argtypes = [group_p]
lib.jaccl_rs_abort_handle_new.restype = ctypes.c_void_p
lib.jaccl_rs_abort.argtypes = [ctypes.c_void_p, ctypes.c_char_p]
lib.jaccl_rs_last_error.restype = ctypes.c_char_p
lib.jaccl_rs_free.argtypes = [group_p]

ABORT_CHANNEL = 1 << 1
group = group_p()
devices = open("devices.json", "rb").read()
status = lib.jaccl_rs_init(rank, devices, b"172.31.251.1:12400", ABORT_CHANNEL,
                           30_000_000_000, ctypes.byref(group))
if status != 0:
    raise RuntimeError(lib.jaccl_rs_last_error().decode())

abort = lib.jaccl_rs_abort_handle_new(group)  # for the watchdog thread

src = numpy.ascontiguousarray(frame, dtype=numpy.uint8)
out = numpy.empty(size * src.nbytes, dtype=numpy.uint8)
status = lib.jaccl_rs_all_gather(group, src.ctypes.data, src.nbytes,
                                 out.ctypes.data, out.nbytes, remaining_ns)
```
