"""MLX side of `examples/smoke.rs`: the same collectives, in the same order.

Run on the MLX ranks with the same MLX_RANK / MLX_IBV_DEVICES /
MLX_JACCL_COORDINATOR (and MLX_JACCL_RING) environment as the jaccl-rs ranks:

    python examples/mlx_peer.py
"""

import time

import mlx.core as mx
import numpy as np

GATHER_SIZES = [1, 4095, 4096, 65_537, 524_288, 16_773_121, 40_000_000]
REDUCE_LEN = 1_000_003
P2P_LEN = 3_000_001


def pattern(rank, n):
    i = np.arange(n, dtype=np.int64)
    return ((i * 131 + rank * 17 + i // 4096) % 251).astype(np.uint8)


def values(rank):
    i = np.arange(REDUCE_LEN, dtype=np.int64)
    return (i * 7919 + rank * 104_729) % 1_000_003 - 500_000


def floats(rank):
    i = np.arange(REDUCE_LEN, dtype=np.int64)
    return ((i % 1000).astype(np.float32) * np.float32(0.25) + np.float32(rank)).astype(np.float32)


def check(name, ok, start):
    print(f"{name}: {'ok' if ok else 'MISMATCH'} in {time.monotonic() - start:.4f}s", flush=True)
    if not ok:
        raise SystemExit(f"{name} mismatch")


def main():
    group = mx.distributed.init(backend="jaccl", strict=True)
    rank, size = group.rank(), group.size()
    print(f"rank {rank} of {size}", flush=True)
    cpu = mx.cpu

    for n in GATHER_SIZES:
        start = time.monotonic()
        out = mx.distributed.all_gather(mx.array(pattern(rank, n)), group=group, stream=cpu)
        mx.eval(out)
        expected = np.concatenate([pattern(r, n) for r in range(size)])
        check(f"all_gather {n} B", np.array_equal(np.asarray(out), expected), start)

    start = time.monotonic()
    out = mx.distributed.all_sum(mx.array(values(rank)), group=group, stream=cpu)
    mx.eval(out)
    check("all_sum i64", np.array_equal(np.asarray(out), sum(values(r) for r in range(size))), start)

    start = time.monotonic()
    out = mx.distributed.all_sum(mx.array(floats(rank)), group=group, stream=cpu)
    mx.eval(out)
    expected = floats(0)
    for r in range(1, size):
        expected = expected + floats(r)
    check("all_sum f32", np.array_equal(np.asarray(out), expected), start)

    if size >= 2 and rank < 2:
        start = time.monotonic()
        peer = 1 - rank
        if rank == 0:
            mx.eval(mx.distributed.send(mx.array(pattern(0, P2P_LEN)), peer, group=group, stream=cpu))
            got = mx.distributed.recv((P2P_LEN,), mx.uint8, peer, group=group, stream=cpu)
            mx.eval(got)
        else:
            got = mx.distributed.recv((P2P_LEN,), mx.uint8, peer, group=group, stream=cpu)
            mx.eval(got)
            mx.eval(mx.distributed.send(mx.array(pattern(1, P2P_LEN)), peer, group=group, stream=cpu))
        check("send/recv", np.array_equal(np.asarray(got), pattern(peer, P2P_LEN)), start)

    # jaccl-rs's barrier: an all-sum of one byte.
    mx.eval(mx.distributed.all_sum(mx.zeros((1,), dtype=mx.uint8), group=group, stream=cpu))
    print(f"rank {rank}: all checks passed", flush=True)


if __name__ == "__main__":
    main()
