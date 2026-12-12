"""MLX JACCL counterpart to the Rust collective benchmark."""

import os
import signal
import sys
import tempfile
import time

import mlx.core as mx
import numpy as np

SIZES = (4, 64, 512, 1024, 4096, 16384, 32768, 65536)
WARMUP = 3


def trials(kib):
    """Match the Rust runner's measured calls per size."""
    return max(5, min(200, (256 << 10) // max(kib, 1)))


def init():
    """Initialize from JACCL environment variables or the SSH runner's arguments."""
    if len(sys.argv) == 1:
        return mx.distributed.init(backend="jaccl", strict=True)
    _, mode, rank, coordinator, devices = sys.argv
    if mode != "mesh":
        raise ValueError("the MLX comparison requires mesh")
    signal.alarm(60)
    with tempfile.NamedTemporaryFile(mode="w") as file:
        file.write(devices)
        file.flush()
        os.environ.pop("MLX_JACCL_RING", None)
        os.environ.update(MLX_RANK=rank, MLX_IBV_DEVICES=file.name, MLX_JACCL_COORDINATOR=coordinator)
        return mx.distributed.init(backend="jaccl", strict=True)


def main():
    """Time synchronized CPU collectives and validate results after mx.eval."""
    group = init()
    rank, size = group.rank(), group.size()
    cpu = mx.cpu
    zero = mx.zeros((1,), dtype=mx.uint8, stream=cpu)
    mx.eval(zero)
    results = []

    def barrier():
        """Match jaccl-rs's one-byte all-sum."""
        mx.eval(mx.distributed.all_sum(zero, group=group, stream=cpu))

    def exchange(x):
        """Exchange one payload each way between the first two ranks."""
        if rank == 0:
            mx.eval(mx.distributed.send(x, 1, group=group, stream=cpu))
            return mx.distributed.recv_like(x, 1, group=group, stream=cpu)
        if rank == 1:
            received = mx.distributed.recv_like(x, 0, group=group, stream=cpu)
            mx.eval(received)
            mx.eval(mx.distributed.send(x, 0, group=group, stream=cpu))
            return received
        return x

    for trial in range(-WARMUP, trials(0)):
        barrier()
        start = time.perf_counter_ns()
        barrier()
        ns = time.perf_counter_ns() - start
        if trial >= 0:
            results.append((0, trial, "barrier", ns))

    for kib in SIZES:
        n = kib * 1024 // 4
        i = np.arange(n, dtype=np.int32)
        rows = np.stack([((i * (r + 1) + 17 * r) % 251).astype(np.float32) for r in range(size)])
        x = mx.array(rows[rank])
        mx.eval(x)
        total = rows.sum(axis=0)
        operations = [
            ("out_of_place", mx.distributed.all_sum, total),
            ("all_gather", mx.distributed.all_gather, rows.ravel()),
            ("min", mx.distributed.all_min, rows.min(axis=0)),
            ("max", mx.distributed.all_max, rows.max(axis=0)),
            ("send_recv", exchange, rows[1 - rank if rank < 2 else rank]),
        ]
        if n % size == 0:
            operations.insert(1, ("sum_scatter", mx.distributed.sum_scatter, total.reshape(size, -1)[rank]))
        for trial in range(-WARMUP, trials(kib)):
            for name, op, expected in operations:
                barrier()
                start = time.perf_counter_ns()
                result = op(x) if op is exchange else op(x, group=group, stream=cpu)
                mx.eval(result)
                ns = time.perf_counter_ns() - start
                if not np.array_equal(np.asarray(result), expected):
                    raise ValueError(f"{name} rank {rank} KiB {kib} trial {trial} mismatch")
                if trial >= 0:
                    results.append((kib, trial, name, ns))
            operations.append(operations.pop(0))
    barrier()
    if len(sys.argv) > 1:
        for sample in results:
            print(*sample)
    elif rank == 0:
        print("KiB operation us GB/s")
        rows = {}
        for kib, _, name, ns in results:
            rows.setdefault((kib, name), []).append(ns)
        for (kib, name), times in sorted(rows.items()):
            ns = np.median(times)
            count = kib * 1024 * (2 if name == "send_recv" else 1)
            rate = f"{count / ns:.2f}" if count else "-"
            print(f"{kib} {name} {ns / 1000:.2f} {rate}")


if __name__ == "__main__":
    main()
