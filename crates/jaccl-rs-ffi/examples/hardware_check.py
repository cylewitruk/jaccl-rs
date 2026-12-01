"""Hardware check of libjaccl_rs_ffi through ctypes, and a reference binding.

Both ranks run the same scenarios in order, each on a fresh group with the
abort channel, at ports after <base port> on rank 0's Thunderbolt address
(172.31.251.1 here; edit `init` for yours). Scenarios: basic (all-gathers and
latency), abort, timeout, busy, recreate, death (rank 1 exits; run it alone)
and coexist (beside MLX's own JACCL group; set MLX_RANK, MLX_IBV_DEVICES and
MLX_JACCL_COORDINATOR on another port, with mlx and numpy installed).

usage: python hardware_check.py <rank> <devices.json> <dylib> <base port> <scenario...>
"""

import ctypes
import os
import statistics
import sys
import threading
import time

rank = int(sys.argv[1])
devices = open(sys.argv[2], "rb").read()
lib = ctypes.CDLL(sys.argv[3])
base_port = int(sys.argv[4])
scenarios = sys.argv[5:]

G = ctypes.c_void_p
lib.jaccl_rs_init.argtypes = [ctypes.c_int32, ctypes.c_char_p, ctypes.c_char_p, ctypes.c_uint32,
                              ctypes.c_int64, ctypes.POINTER(G)]
lib.jaccl_rs_all_gather.argtypes = [G, ctypes.c_void_p, ctypes.c_size_t, ctypes.c_void_p,
                                    ctypes.c_size_t, ctypes.c_int64]
lib.jaccl_rs_send.argtypes = [G, ctypes.c_void_p, ctypes.c_size_t, ctypes.c_int32, ctypes.c_int64]
lib.jaccl_rs_recv.argtypes = [G, ctypes.c_void_p, ctypes.c_size_t, ctypes.c_int32, ctypes.c_int64]
lib.jaccl_rs_check.argtypes = [G]
lib.jaccl_rs_abort_handle_new.argtypes = [G]
lib.jaccl_rs_abort_handle_new.restype = ctypes.c_void_p
lib.jaccl_rs_abort.argtypes = [ctypes.c_void_p, ctypes.c_char_p]
lib.jaccl_rs_abort_handle_free.argtypes = [ctypes.c_void_p]
lib.jaccl_rs_free.argtypes = [G]
lib.jaccl_rs_last_error.restype = ctypes.c_char_p

OK, INVALID, TIMEOUT, ABORTED, FAILED, BUSY = 0, -1, -2, -3, -4, -5
WOULD_BLOCK, TRUNCATED, CLOSED = -8, -9, -10
ABORT_CHANNEL = 1 << 1
NAMES = {0: "OK", -1: "INVALID", -2: "TIMEOUT", -3: "ABORTED", -4: "FAILED", -5: "BUSY",
         -8: "WOULD_BLOCK", -9: "TRUNCATED", -10: "CLOSED"}


class ChannelOptions(ctypes.Structure):
    _fields_ = [("size", ctypes.c_uint32), ("recv_slots", ctypes.c_uint32), ("inbox", ctypes.c_uint32),
                ("send_slots", ctypes.c_uint32), ("max_outstanding", ctypes.c_uint32),
                ("reserved", ctypes.c_uint32), ("max_recv_payload", ctypes.c_uint64)]


class ChannelEvent(ctypes.Structure):
    _fields_ = [("kind", ctypes.c_uint32), ("reserved", ctypes.c_uint32), ("ticket", ctypes.c_uint64),
                ("tag", ctypes.c_uint64), ("len", ctypes.c_uint64)]


C = ctypes.c_void_p
u64p, sizep = ctypes.POINTER(ctypes.c_uint64), ctypes.POINTER(ctypes.c_size_t)
lib.jaccl_rs_channel_version.restype = ctypes.c_uint32
lib.jaccl_rs_channel_open.argtypes = [ctypes.c_int32, ctypes.c_char_p, ctypes.c_char_p,
                                      ctypes.POINTER(ChannelOptions), ctypes.c_int64, ctypes.POINTER(C)]
lib.jaccl_rs_channel_submit.argtypes = [C, ctypes.c_uint64, ctypes.c_void_p, ctypes.c_size_t,
                                        ctypes.c_int64, u64p]
lib.jaccl_rs_channel_reply.argtypes = [C, ctypes.c_uint64, ctypes.c_uint64, ctypes.c_void_p,
                                       ctypes.c_size_t, ctypes.c_int64]
lib.jaccl_rs_channel_recv.argtypes = [C, ctypes.c_uint64, ctypes.c_void_p, ctypes.c_size_t,
                                      ctypes.c_int64, sizep, u64p]
lib.jaccl_rs_channel_serve.argtypes = [C, ctypes.c_void_p, ctypes.c_size_t, ctypes.c_int64, sizep,
                                       u64p, u64p]
lib.jaccl_rs_channel_poll.argtypes = [C, ctypes.POINTER(ChannelEvent), ctypes.c_uint32,
                                      ctypes.POINTER(ctypes.c_uint32)]
lib.jaccl_rs_channel_check.argtypes = [C]
lib.jaccl_rs_channel_abort_handle_new.argtypes = [C]
lib.jaccl_rs_channel_abort_handle_new.restype = ctypes.c_void_p
lib.jaccl_rs_channel_free.argtypes = [C]
port = base_port


def say(*args):
    print(f"[rank {rank}]", *args, flush=True)


def init():
    global port
    port += 1
    group = G()
    status = lib.jaccl_rs_init(rank, devices, f"172.31.251.1:{port}".encode(), ABORT_CHANNEL,
                               30_000_000_000, ctypes.byref(group))
    if status != OK:
        raise SystemExit(f"init failed: {NAMES.get(status)} {lib.jaccl_rs_last_error().decode()}")
    return group


def buf(n, fill=0):
    data = bytearray([fill]) * n
    return data, (ctypes.c_char * max(n, 1)).from_buffer(data) if n else None


def all_gather(group, payload, timeout_ns=-1):
    src, src_c = buf(len(payload))
    src[:] = payload
    out, out_c = buf(2 * len(payload))
    status = lib.jaccl_rs_all_gather(group, ctypes.addressof(src_c) if src_c else None, len(payload),
                                     ctypes.addressof(out_c) if out_c else None, len(out), timeout_ns)
    return status, bytes(out)


def recv(group, n, src, timeout_ns=-1):
    out, out_c = buf(n)
    return lib.jaccl_rs_recv(group, ctypes.addressof(out_c), n, src, timeout_ns)


def expect(name, got, want):
    ok = got == want
    say(f"{name}: {NAMES.get(got, got)} ({'ok' if ok else f'EXPECTED {NAMES.get(want)}'})",
        "" if ok or got == OK else lib.jaccl_rs_last_error().decode())
    if not ok:
        sys.exit(1)


def payload(r, n):
    """Rank r's distinct bytes for an n-byte all-gather."""
    return bytes((i * 7 + r * 13 + i // 4096) % 251 for i in range(n))


def basic():
    group = init()
    for n in [1, 4096, 65_536, 1_000_003, 16_773_121]:
        status, out = all_gather(group, payload(rank, n))
        expect(f"all_gather {n} B", status, OK)
        if out != payload(0, n) + payload(1, n):
            say("MISMATCH: the gathered bytes differ from both ranks' payloads")
            sys.exit(1)
    for n in [64, 16_384, 81_920]:
        src, src_c = buf(n, rank)
        out, out_c = buf(2 * n)
        times = []
        for _ in range(2000 if n < 1000 else 500):
            start = time.perf_counter()
            status = lib.jaccl_rs_all_gather(group, ctypes.addressof(src_c), n, ctypes.addressof(out_c),
                                             2 * n, 1_000_000_000)
            times.append(time.perf_counter() - start)
            assert status == OK, NAMES.get(status)
        say(f"latency all_gather {n} B via ctypes: median {statistics.median(times) * 1e6:.1f} us, "
            f"p99 {sorted(times)[int(len(times) * 0.99)] * 1e6:.1f} us")
    lib.jaccl_rs_free(group)


def abort():
    group = init()
    start = time.monotonic()
    if rank == 1:
        handle = lib.jaccl_rs_abort_handle_new(group)
        timer = threading.Timer(0.3, lambda: lib.jaccl_rs_abort(handle, b"rank one gave up"))
        timer.start()
        expect("own recv after own abort", recv(group, 64, 0), ABORTED)
        timer.join()  # every call using the handle returns before it's freed
        lib.jaccl_rs_abort_handle_free(handle)
    else:
        expect("recv woken by the peer's abort", recv(group, 64, 1), ABORTED)
        say(f"  after {time.monotonic() - start:.3f}s: {lib.jaccl_rs_last_error().decode()}")
    expect("check", lib.jaccl_rs_check(group), ABORTED)
    lib.jaccl_rs_free(group)


def timeout():
    group = init()
    if rank == 0:
        expect("recv with a 200 ms timeout", recv(group, 64, 1, 200_000_000), TIMEOUT)
    else:
        start = time.monotonic()
        expect("recv woken by the peer's timeout", recv(group, 64, 0), ABORTED)
        say(f"  after {time.monotonic() - start:.3f}s: {lib.jaccl_rs_last_error().decode()}")
    lib.jaccl_rs_free(group)


def busy():
    group = init()
    if rank == 0:
        result = {}
        worker = threading.Thread(target=lambda: result.setdefault("first", recv(group, 64, 1)))
        worker.start()
        time.sleep(0.2)
        expect("second call while one runs", recv(group, 64, 1), BUSY)
        handle = lib.jaccl_rs_abort_handle_new(group)
        lib.jaccl_rs_abort(handle, b"done")
        worker.join()
        expect("first call after abort", result["first"], ABORTED)
        lib.jaccl_rs_abort_handle_free(handle)
    else:
        expect("recv until the peer aborts", recv(group, 64, 0), ABORTED)
    lib.jaccl_rs_free(group)


def recreate():
    for i in range(3):
        group = init()
        status, _ = all_gather(group, bytes([rank]) * 4096)
        expect(f"group {i + 1}/3 all_gather", status, OK)
        lib.jaccl_rs_free(group)


def death():
    group = init()
    if rank == 1:
        say("exiting without freeing the group")
        os._exit(0)
    start = time.monotonic()
    expect("recv when the peer process exits", recv(group, 64, 1), ABORTED)
    say(f"  after {time.monotonic() - start:.3f}s: {lib.jaccl_rs_last_error().decode()}")
    lib.jaccl_rs_free(group)


def coexist():
    import mlx.core as mx
    import numpy as np
    mlx_group = mx.distributed.init(backend="jaccl", strict=True)

    def mlx_gather(tag):
        out = mx.distributed.all_gather(mx.array(np.full(4096, rank + tag, dtype=np.uint8)),
                                        group=mlx_group, stream=mx.cpu)
        mx.eval(out)
        ok = np.array_equal(np.asarray(out), np.concatenate([np.full(4096, r + tag, np.uint8) for r in range(2)]))
        say(f"MLX all_gather ({tag}): {'ok' if ok else 'MISMATCH'}")
        if not ok:
            sys.exit(1)

    mlx_gather(10)
    group = init()
    status, out = all_gather(group, bytes([rank]) * 4096)
    expect("jaccl-rs all_gather beside MLX", status, OK)
    mlx_gather(20)
    handle = lib.jaccl_rs_abort_handle_new(group)
    lib.jaccl_rs_abort(handle, b"recreate")
    lib.jaccl_rs_abort_handle_free(handle)
    lib.jaccl_rs_free(group)
    mlx_gather(30)
    group = init()
    status, _ = all_gather(group, bytes([rank]) * 65_536)
    expect("jaccl-rs all_gather after abort and re-init", status, OK)
    lib.jaccl_rs_free(group)
    mlx_gather(40)


REQUEST, REPLY = 16 << 10, 80 << 10


def open_channel():
    """Rank 0 (the requester) receives replies; rank 1 receives requests."""
    global port
    port += 1
    options = ChannelOptions(size=ctypes.sizeof(ChannelOptions),
                             max_recv_payload=REPLY if rank == 0 else REQUEST)
    channel = C()
    status = lib.jaccl_rs_channel_open(rank, devices, f"172.31.251.1:{port}".encode(),
                                       ctypes.byref(options), 30_000_000_000, ctypes.byref(channel))
    if status != OK:
        raise SystemExit(f"channel open failed: {NAMES.get(status)} {lib.jaccl_rs_last_error().decode()}")
    return channel


def submit(channel, tag, data, timeout_ns=-1):
    ticket = ctypes.c_uint64()
    status = lib.jaccl_rs_channel_submit(channel, tag, data, len(data), timeout_ns, ctypes.byref(ticket))
    return status, ticket.value


def claim(channel, ticket, out, timeout_ns=-1):
    n, tag = ctypes.c_size_t(), ctypes.c_uint64()
    status = lib.jaccl_rs_channel_recv(channel, ticket, out, len(out), timeout_ns, ctypes.byref(n),
                                       ctypes.byref(tag))
    return status, n.value, tag.value


def serve(channel, out, timeout_ns=-1):
    n, tag, request = ctypes.c_size_t(), ctypes.c_uint64(), ctypes.c_uint64()
    status = lib.jaccl_rs_channel_serve(channel, out, len(out), timeout_ns, ctypes.byref(n),
                                        ctypes.byref(tag), ctypes.byref(request))
    return status, n.value, tag.value, request.value


def channel_basic():
    """dmlx's phase-1.5 shape: a 16 KiB request, an 80 KiB reply, verified."""
    channel = open_channel()
    say(f"channel protocol {lib.jaccl_rs_channel_version()}")
    requests = [payload(i, REQUEST) for i in range(4)]
    replies = [payload(100 + i, REPLY) for i in range(4)]
    buf = ctypes.create_string_buffer(REPLY)
    times = []
    for i in range(1000):
        if rank == 0:
            start = time.perf_counter()
            status, ticket = submit(channel, i, requests[i % 4])
            assert status == OK, NAMES.get(status)
            status, n, tag = claim(channel, ticket, buf)
            times.append(time.perf_counter() - start)
            assert status == OK and tag == i and buf.raw[:n] == replies[i % 4], (NAMES.get(status), tag)
        else:
            status, n, tag, request = serve(channel, buf)
            assert status == OK and request != 0 and buf.raw[:n] == requests[tag % 4], NAMES.get(status)
            status = lib.jaccl_rs_channel_reply(channel, request, tag, replies[tag % 4], REPLY, -1)
            assert status == OK, NAMES.get(status)
    if rank == 0:
        times.sort()
        say(f"request {REQUEST} B + reply {REPLY} B round trip: median {times[len(times) // 2] * 1e6:.1f} us, "
            f"p99 {times[int(len(times) * 0.99)] * 1e6:.1f} us (1000 verified)")
    lib.jaccl_rs_channel_free(channel)


def channel_interleave():
    """Two outstanding tickets; replies in reverse order, claimed through poll."""
    channel = open_channel()
    buf = ctypes.create_string_buffer(REPLY)
    if rank == 0:
        tickets = {}
        for stream in (0, 1):
            status, ticket = submit(channel, stream, payload(stream, REQUEST))
            expect(f"submit stream {stream}", status, OK)
            tickets[ticket] = stream
        events, count, claimed = (ChannelEvent * 4)(), ctypes.c_uint32(), []
        while len(claimed) < 2:
            assert lib.jaccl_rs_channel_poll(channel, events, 4, ctypes.byref(count)) == OK
            for event in events[:count.value]:
                status, n, tag = claim(channel, event.ticket, buf, 0)
                ok = status == OK and buf.raw[:n] == payload(50 + tickets[event.ticket], REPLY)
                claimed.append((tickets[event.ticket], ok))
        say(f"replies claimed in order {[stream for stream, _ in claimed]}, all verified: {all(ok for _, ok in claimed)}")
        if claimed != [(1, True), (0, True)]:
            sys.exit(1)
    else:
        served = [serve(channel, buf) for _ in range(2)]
        for status, _, tag, request in reversed(served):
            expect(f"reply to stream {tag}", lib.jaccl_rs_channel_reply(
                channel, request, tag, payload(50 + tag, REPLY), REPLY, -1), OK)
    lib.jaccl_rs_channel_free(channel)


def channel_abort():
    channel = open_channel()
    buf = ctypes.create_string_buffer(REPLY)
    if rank == 0:
        status, ticket = submit(channel, 0, b"no reply")
        start = time.monotonic()
        expect("recv woken by the peer's abort", claim(channel, ticket, buf)[0], ABORTED)
        say(f"  after {time.monotonic() - start:.3f}s: {lib.jaccl_rs_last_error().decode()}")
    else:
        serve(channel, buf)
        handle = lib.jaccl_rs_channel_abort_handle_new(channel)
        timer = threading.Timer(0.2, lambda: lib.jaccl_rs_abort(handle, b"pro gave up"))
        timer.start()
        timer.join()
        lib.jaccl_rs_abort_handle_free(handle)
        expect("check after own abort", lib.jaccl_rs_channel_check(channel), ABORTED)
    lib.jaccl_rs_channel_free(channel)


def channel_close():
    channel = open_channel()
    buf = ctypes.create_string_buffer(REPLY)
    if rank == 0:
        status, ticket = submit(channel, 0, b"no reply")
        expect("recv when the peer closes", claim(channel, ticket, buf)[0], CLOSED)
    else:
        serve(channel, buf)
        time.sleep(0.2)
    lib.jaccl_rs_channel_free(channel)


for scenario in scenarios:
    say(f"== {scenario}")
    globals()[scenario]()
say("all scenarios passed")
