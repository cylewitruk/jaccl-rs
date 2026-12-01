"""MLX counterpart of `examples/bench.rs`: same sizes, warm-up, median, min and max."""

import time

import mlx.core as mx

SIZES = [4 << 10, 64 << 10, 512 << 10, 4 << 20, 16 << 20, 32 << 20, 64 << 20]
WARMUP = 3


def iters(n):
    return max(5, min(200, (256 << 20) // n))


def bench(name, op, n, rank):
    samples = []
    for _ in range(WARMUP + iters(n)):
        start = time.perf_counter()
        mx.eval(op())
        samples.append(time.perf_counter() - start)
    timed = sorted(samples[WARMUP:])
    t = timed[len(timed) // 2]
    if rank == 0:
        print(
            f"{name:<12} {n:>10} B  {t * 1e6:>10.1f} us  {n / t / 1e9:>7.2f} GB/s"
            f"  (min {timed[0] * 1e6:.1f} us, max {timed[-1] * 1e6:.1f} us)",
            flush=True,
        )


def main():
    group = mx.distributed.init(backend="jaccl", strict=True)
    rank, cpu = group.rank(), mx.cpu
    barrier = lambda: mx.eval(mx.distributed.all_sum(mx.zeros((1,), dtype=mx.uint8), group=group, stream=cpu))
    for n in SIZES:
        x = mx.full((n,), rank, dtype=mx.uint8)
        mx.eval(x)
        barrier()
        bench("all_gather", lambda: mx.distributed.all_gather(x, group=group, stream=cpu), n, rank)
    for n in SIZES:
        x = mx.ones((n // 4,), dtype=mx.float32)
        mx.eval(x)
        barrier()
        bench("all_sum f32", lambda: mx.distributed.all_sum(x, group=group, stream=cpu), n, rank)


if __name__ == "__main__":
    main()
