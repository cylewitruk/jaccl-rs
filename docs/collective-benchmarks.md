# JACCL collective benchmarks

Two ranks on an M4 Max and M4 Pro running macOS 27.2.1 over Thunderbolt 5.
**Rust** runs jaccl-rs. **C++** calls MLX 0.32.4's `libjaccl` directly.
**Rust → C++** uses the Rust timer and buffers with a C ABI shim to the same
MLX library. All three use preallocated buffers, identical inputs, operation
order and cable assignments. Group setup, synchronization before each trial
and result checks are outside the timer.

See [running the benchmarks](#running-the-benchmarks) for hardware setup,
native comparisons and [Criterion baselines](#comparing-local-reductions).

The 4 KiB and 64 KiB columns show latency in **µs**. All larger sizes show **GB/s** (decimal).
Reductions use f32. Sizes are per rank. For `send/recv`, sizes are per message, latency
is round-trip time and throughput counts both messages. Results are medians of six run
medians using the slower rank's time per trial.

Barrier and 4 KiB latency vary with warm-up. The full sweep uses three warm-ups.
See [sustained small messages](#sustained-small-messages) for steady-state latency.

## Barrier latency

The barrier is a one-byte all-sum. Times are in µs.

| Topology | API | Cable A | Cable B | Both cables |
| ---- | ---- | ---- | ---- | ---- |
| Mesh | Rust | 5.75 | 5.83 | 5.50 |
| Mesh | C++ | 5.17 | 5.25 | 6.57 |
| Mesh | Rust → C++ | 5.92 | 5.48 | 6.04 |
| Ring | Rust | 11.66 | 11.28 | 11.57 |
| Ring | C++ | 9.18 | 9.44 | 9.79 |
| Ring | Rust → C++ | 10.01 | 9.40 | 10.02 |

## Mesh

Mesh stripes inputs of 512 KiB or more across both configured links.
For `sum_scatter`, the threshold applies to the output shard.

### Cable A

| Operation | API | 4 KiB | 64 KiB | 512 KiB | 1 MiB | 4 MiB | 16 MiB | 32 MiB | 64 MiB |
| ---- | ---- | ---- | ---- | ---- | ---- | ---- | ---- | ---- | ---- |
| `all_gather` | Rust | 6.53 | 13.40 | 6.94 | 7.96 | 8.93 | 8.41 | 8.29 | 8.23 |
| `all_gather` | C++ | 6.52 | 14.35 | 6.47 | 7.31 | 8.08 | 8.10 | 8.12 | 8.15 |
| `all_gather` | Rust → C++ | 7.05 | 14.27 | 6.49 | 7.31 | 8.08 | 8.09 | 8.12 | 8.15 |
| `all_reduce_in_place` (sum) | Rust | 6.75 | 13.31 | 6.60 | 7.41 | 8.75 | 9.17 | 9.25 | 9.28 |
| `all_reduce_in_place` (sum) | C++ | 6.10 | 14.05 | 5.89 | 7.18 | 8.67 | 9.15 | 9.23 | 9.28 |
| `all_reduce_in_place` (sum) | Rust → C++ | 7.10 | 13.89 | 5.90 | 7.19 | 8.66 | 9.15 | 9.23 | 9.28 |
| `all_reduce` (sum) | Rust | 6.83 | 13.55 | 6.48 | 7.40 | 8.75 | 9.18 | 9.25 | 9.29 |
| `all_reduce` (sum) | C++ | 6.42 | 16.21 | 5.79 | 7.10 | 8.65 | 9.15 | 9.24 | 9.28 |
| `all_reduce` (sum) | Rust → C++ | 7.17 | 16.14 | 5.80 | 7.11 | 8.65 | 9.15 | 9.23 | 9.28 |
| `all_reduce_in_place` (min) | Rust | 6.78 | 13.68 | 6.57 | 7.37 | 8.75 | 9.17 | 9.25 | 9.28 |
| `all_reduce_in_place` (min) | C++ | 6.40 | 15.40 | 5.82 | 7.15 | 8.66 | 9.15 | 9.24 | 9.28 |
| `all_reduce_in_place` (min) | Rust → C++ | 6.98 | 15.14 | 5.82 | 7.15 | 8.66 | 9.16 | 9.24 | 9.28 |
| `all_reduce` (min) | Rust | 6.79 | 13.52 | 6.46 | 7.40 | 8.75 | 9.18 | 9.25 | 9.29 |
| `all_reduce` (min) | C++ | 6.58 | 16.06 | 5.76 | 7.14 | 8.65 | 9.15 | 9.24 | 9.28 |
| `all_reduce` (min) | Rust → C++ | 6.98 | 15.97 | 5.78 | 7.11 | 8.65 | 9.14 | 9.24 | 9.28 |
| `all_reduce_in_place` (max) | Rust | 6.73 | 13.42 | 6.59 | 7.36 | 8.74 | 9.17 | 9.24 | 9.28 |
| `all_reduce_in_place` (max) | C++ | 6.52 | 15.45 | 5.80 | 7.17 | 8.65 | 9.15 | 9.23 | 9.28 |
| `all_reduce_in_place` (max) | Rust → C++ | 6.90 | 15.27 | 5.82 | 7.13 | 8.65 | 9.14 | 9.23 | 9.28 |
| `all_reduce` (max) | Rust | 6.79 | 13.62 | 6.46 | 7.40 | 8.76 | 9.17 | 9.25 | 9.29 |
| `all_reduce` (max) | C++ | 6.40 | 16.31 | 5.77 | 7.11 | 8.65 | 9.15 | 9.24 | 9.28 |
| `all_reduce` (max) | Rust → C++ | 6.91 | 16.19 | 5.79 | 7.11 | 8.65 | 9.15 | 9.24 | 9.28 |
| `sum_scatter` | Rust | 6.19 | 8.71 | 12.47 | 13.20 | 16.86 | 17.46 | 16.83 | 16.58 |
| `sum_scatter` | C++ | 5.73 | 9.65 | 11.81 | 12.30 | 15.35 | 16.27 | 16.22 | 16.26 |
| `sum_scatter` | Rust → C++ | 6.79 | 9.71 | 11.83 | 12.36 | 15.35 | 16.26 | 16.19 | 16.26 |
| `send/recv` | Rust | 15.83 | 27.56 | 7.15 | 8.13 | 9.05 | 9.31 | 9.35 | 9.37 |
| `send/recv` | C++ | 13.85 | 27.28 | 7.15 | 8.14 | 9.05 | 9.31 | 9.35 | 9.37 |
| `send/recv` | Rust → C++ | 14.40 | 27.59 | 7.16 | 8.14 | 9.05 | 9.31 | 9.35 | 9.37 |

### Cable B

| Operation | API | 4 KiB | 64 KiB | 512 KiB | 1 MiB | 4 MiB | 16 MiB | 32 MiB | 64 MiB |
| ---- | ---- | ---- | ---- | ---- | ---- | ---- | ---- | ---- | ---- |
| `all_gather` | Rust | 6.84 | 13.33 | 6.93 | 7.96 | 8.94 | 8.41 | 8.29 | 8.23 |
| `all_gather` | C++ | 6.42 | 14.19 | 6.49 | 7.31 | 8.08 | 8.09 | 8.13 | 8.15 |
| `all_gather` | Rust → C++ | 7.04 | 14.10 | 6.48 | 7.31 | 8.08 | 8.09 | 8.12 | 8.15 |
| `all_reduce_in_place` (sum) | Rust | 7.16 | 13.23 | 6.60 | 7.43 | 8.75 | 9.17 | 9.24 | 9.28 |
| `all_reduce_in_place` (sum) | C++ | 6.30 | 13.69 | 5.91 | 7.20 | 8.68 | 9.15 | 9.24 | 9.28 |
| `all_reduce_in_place` (sum) | Rust → C++ | 6.72 | 13.74 | 5.90 | 7.19 | 8.67 | 9.15 | 9.23 | 9.28 |
| `all_reduce` (sum) | Rust | 7.00 | 13.40 | 6.48 | 7.40 | 8.76 | 9.18 | 9.25 | 9.29 |
| `all_reduce` (sum) | C++ | 6.52 | 15.98 | 5.81 | 7.12 | 8.66 | 9.15 | 9.24 | 9.28 |
| `all_reduce` (sum) | Rust → C++ | 6.80 | 15.79 | 5.80 | 7.10 | 8.65 | 9.15 | 9.24 | 9.28 |
| `all_reduce_in_place` (min) | Rust | 6.67 | 13.54 | 6.58 | 7.38 | 8.75 | 9.17 | 9.24 | 9.28 |
| `all_reduce_in_place` (min) | C++ | 6.55 | 15.03 | 5.86 | 7.16 | 8.67 | 9.15 | 9.24 | 9.28 |
| `all_reduce_in_place` (min) | Rust → C++ | 7.06 | 14.94 | 5.83 | 7.15 | 8.67 | 9.15 | 9.24 | 9.28 |
| `all_reduce` (min) | Rust | 6.96 | 13.56 | 6.46 | 7.41 | 8.76 | 9.17 | 9.25 | 9.29 |
| `all_reduce` (min) | C++ | 6.74 | 15.77 | 5.79 | 7.17 | 8.65 | 9.15 | 9.24 | 9.28 |
| `all_reduce` (min) | Rust → C++ | 7.10 | 15.65 | 5.79 | 7.11 | 8.65 | 9.15 | 9.24 | 9.28 |
| `all_reduce_in_place` (max) | Rust | 6.88 | 13.40 | 6.60 | 7.36 | 8.74 | 9.16 | 9.25 | 9.28 |
| `all_reduce_in_place` (max) | C++ | 6.75 | 15.18 | 5.83 | 7.19 | 8.66 | 9.15 | 9.23 | 9.28 |
| `all_reduce_in_place` (max) | Rust → C++ | 7.09 | 15.16 | 5.81 | 7.14 | 8.65 | 9.14 | 9.23 | 9.28 |
| `all_reduce` (max) | Rust | 6.71 | 13.62 | 6.48 | 7.40 | 8.76 | 9.18 | 9.25 | 9.29 |
| `all_reduce` (max) | C++ | 6.59 | 16.06 | 5.80 | 7.11 | 8.66 | 9.14 | 9.24 | 9.28 |
| `all_reduce` (max) | Rust → C++ | 7.23 | 15.95 | 5.79 | 7.11 | 8.65 | 9.14 | 9.23 | 9.28 |
| `sum_scatter` | Rust | 6.12 | 8.54 | 12.50 | 13.26 | 16.87 | 17.47 | 16.82 | 16.57 |
| `sum_scatter` | C++ | 6.02 | 9.58 | 11.86 | 12.32 | 15.34 | 16.26 | 16.21 | 16.27 |
| `sum_scatter` | Rust → C++ | 6.44 | 9.58 | 11.85 | 12.33 | 15.34 | 16.27 | 16.21 | 16.27 |
| `send/recv` | Rust | 16.83 | 27.65 | 7.15 | 8.14 | 9.04 | 9.31 | 9.35 | 9.37 |
| `send/recv` | C++ | 14.50 | 27.46 | 7.16 | 8.14 | 9.05 | 9.31 | 9.35 | 9.37 |
| `send/recv` | Rust → C++ | 15.24 | 27.40 | 7.16 | 8.14 | 9.05 | 9.31 | 9.35 | 9.37 |

### Both cables

| Operation | API | 4 KiB | 64 KiB | 512 KiB | 1 MiB | 4 MiB | 16 MiB | 32 MiB | 64 MiB |
| ---- | ---- | ---- | ---- | ---- | ---- | ---- | ---- | ---- | ---- |
| `all_gather` | Rust | 6.09 | 13.40 | 10.83 | 12.40 | 16.39 | 15.97 | 15.57 | 15.45 |
| `all_gather` | C++ | 7.50 | 14.10 | 10.08 | 11.51 | 14.78 | 14.93 | 15.05 | 15.18 |
| `all_gather` | Rust → C++ | 7.17 | 14.21 | 10.07 | 11.51 | 14.79 | 14.93 | 15.05 | 15.18 |
| `all_reduce_in_place` (sum) | Rust | 6.70 | 13.23 | 10.60 | 12.06 | 15.88 | 17.83 | 18.20 | 18.41 |
| `all_reduce_in_place` (sum) | C++ | 7.41 | 13.67 | 9.38 | 10.56 | 15.51 | 17.71 | 18.15 | 18.39 |
| `all_reduce_in_place` (sum) | Rust → C++ | 7.50 | 13.77 | 9.37 | 10.60 | 15.49 | 17.72 | 18.15 | 18.39 |
| `all_reduce` (sum) | Rust | 6.59 | 13.40 | 10.42 | 11.85 | 15.84 | 17.83 | 18.20 | 18.41 |
| `all_reduce` (sum) | C++ | 7.21 | 15.82 | 9.33 | 10.42 | 15.46 | 17.72 | 18.14 | 18.38 |
| `all_reduce` (sum) | Rust → C++ | 7.03 | 16.01 | 9.32 | 10.44 | 15.45 | 17.72 | 18.15 | 18.39 |
| `all_reduce_in_place` (min) | Rust | 6.33 | 13.48 | 10.56 | 11.98 | 15.83 | 17.82 | 18.21 | 18.41 |
| `all_reduce_in_place` (min) | C++ | 7.44 | 14.95 | 9.46 | 10.45 | 15.46 | 17.72 | 18.14 | 18.39 |
| `all_reduce_in_place` (min) | Rust → C++ | 6.96 | 15.06 | 9.47 | 10.44 | 15.47 | 17.72 | 18.14 | 18.38 |
| `all_reduce` (min) | Rust | 6.52 | 13.58 | 10.40 | 11.84 | 15.82 | 17.83 | 18.20 | 18.41 |
| `all_reduce` (min) | C++ | 7.76 | 15.69 | 9.30 | 10.45 | 15.46 | 17.72 | 18.14 | 18.38 |
| `all_reduce` (min) | Rust → C++ | 7.07 | 15.90 | 9.31 | 10.44 | 15.46 | 17.72 | 18.14 | 18.38 |
| `all_reduce_in_place` (max) | Rust | 6.51 | 13.25 | 10.59 | 12.02 | 15.84 | 17.83 | 18.20 | 18.41 |
| `all_reduce_in_place` (max) | C++ | 7.42 | 14.97 | 9.29 | 10.48 | 15.46 | 17.71 | 18.14 | 18.38 |
| `all_reduce_in_place` (max) | Rust → C++ | 7.02 | 15.21 | 9.29 | 10.46 | 15.46 | 17.71 | 18.14 | 18.38 |
| `all_reduce` (max) | Rust | 6.44 | 13.65 | 10.42 | 11.86 | 15.83 | 17.84 | 18.20 | 18.41 |
| `all_reduce` (max) | C++ | 7.44 | 16.01 | 9.32 | 10.41 | 15.48 | 17.73 | 18.15 | 18.38 |
| `all_reduce` (max) | Rust → C++ | 7.00 | 16.10 | 9.31 | 10.44 | 15.47 | 17.73 | 18.14 | 18.38 |
| `sum_scatter` | Rust | 5.82 | 8.50 | 12.62 | 21.05 | 28.51 | 34.14 | 31.78 | 31.07 |
| `sum_scatter` | C++ | 6.78 | 9.54 | 12.02 | 19.57 | 26.12 | 29.74 | 30.07 | 30.18 |
| `sum_scatter` | Rust → C++ | 6.60 | 9.58 | 12.01 | 19.50 | 26.13 | 29.74 | 30.11 | 30.20 |
| `send/recv` | Rust | 14.79 | 27.73 | 11.39 | 12.83 | 16.64 | 18.16 | 18.44 | 18.61 |
| `send/recv` | C++ | 16.49 | 27.31 | 11.49 | 12.86 | 16.64 | 18.16 | 18.44 | 18.61 |
| `send/recv` | Rust → C++ | 14.80 | 27.47 | 11.47 | 12.86 | 16.65 | 18.16 | 18.44 | 18.61 |

## Ring

The runner uses one connection per side, or two queue pairs per rank. With both
cables, rank 0 uses A on the left and B on the right. Rank 1 reverses the order.
Each leg of a `send/recv` round trip uses one cable at a time, so adding a
second cable does not double point-to-point throughput.

### Cable A

| Operation | API | 4 KiB | 64 KiB | 512 KiB | 1 MiB | 4 MiB | 16 MiB | 32 MiB | 64 MiB |
| ---- | ---- | ---- | ---- | ---- | ---- | ---- | ---- | ---- | ---- |
| `all_gather` | Rust | 7.23 | 12.88 | 7.35 | 7.69 | 8.83 | 8.82 | 8.47 | 8.30 |
| `all_gather` | C++ | 6.15 | 13.59 | 6.66 | 7.02 | 7.97 | 8.10 | 8.12 | 8.14 |
| `all_gather` | Rust → C++ | 6.48 | 13.65 | 6.66 | 7.02 | 7.97 | 8.11 | 8.12 | 8.13 |
| `all_reduce_in_place` (sum) | Rust | 11.10 | 14.58 | 7.23 | 7.72 | 8.30 | 9.01 | 9.14 | 9.21 |
| `all_reduce_in_place` (sum) | C++ | 9.94 | 17.73 | 6.67 | 7.13 | 8.28 | 9.01 | 9.14 | 9.21 |
| `all_reduce_in_place` (sum) | Rust → C++ | 10.15 | 17.50 | 6.67 | 7.13 | 8.29 | 9.01 | 9.14 | 9.21 |
| `all_reduce` (sum) | Rust | 11.74 | 14.69 | 7.16 | 7.64 | 8.23 | 9.00 | 9.13 | 9.21 |
| `all_reduce` (sum) | C++ | 9.89 | 17.56 | 6.47 | 7.06 | 8.22 | 8.99 | 9.13 | 9.21 |
| `all_reduce` (sum) | Rust → C++ | 10.09 | 17.21 | 6.46 | 7.05 | 8.22 | 8.99 | 9.14 | 9.21 |
| `all_reduce_in_place` (min) | Rust | 11.42 | 14.58 | 7.20 | 7.71 | 8.30 | 9.01 | 9.14 | 9.21 |
| `all_reduce_in_place` (min) | C++ | 9.83 | 17.84 | 6.62 | 7.12 | 8.28 | 9.01 | 9.14 | 9.21 |
| `all_reduce_in_place` (min) | Rust → C++ | 10.49 | 17.67 | 6.63 | 7.12 | 8.28 | 9.01 | 9.14 | 9.21 |
| `all_reduce` (min) | Rust | 11.89 | 14.73 | 7.14 | 7.64 | 8.24 | 9.00 | 9.13 | 9.21 |
| `all_reduce` (min) | C++ | 9.84 | 17.47 | 6.46 | 7.07 | 8.23 | 8.99 | 9.13 | 9.21 |
| `all_reduce` (min) | Rust → C++ | 10.39 | 17.10 | 6.47 | 7.04 | 8.23 | 8.99 | 9.13 | 9.21 |
| `all_reduce_in_place` (max) | Rust | 11.71 | 14.55 | 7.21 | 7.72 | 8.30 | 9.02 | 9.15 | 9.21 |
| `all_reduce_in_place` (max) | C++ | 9.90 | 17.68 | 6.61 | 7.13 | 8.28 | 9.01 | 9.14 | 9.21 |
| `all_reduce_in_place` (max) | Rust → C++ | 10.19 | 17.46 | 6.61 | 7.12 | 8.28 | 9.01 | 9.14 | 9.21 |
| `all_reduce` (max) | Rust | 11.74 | 14.73 | 7.15 | 7.64 | 8.24 | 9.00 | 9.13 | 9.21 |
| `all_reduce` (max) | C++ | 9.92 | 17.81 | 6.47 | 7.06 | 8.23 | 9.00 | 9.13 | 9.21 |
| `all_reduce` (max) | Rust → C++ | 10.31 | 17.19 | 6.46 | 7.05 | 8.22 | 8.99 | 9.13 | 9.21 |
| `sum_scatter` | Rust | 7.07 | 8.48 | 12.64 | 13.81 | 16.05 | 17.86 | 18.20 | 18.39 |
| `sum_scatter` | C++ | 5.74 | 8.57 | 12.65 | 13.77 | 16.02 | 17.85 | 18.21 | 18.38 |
| `sum_scatter` | Rust → C++ | 6.05 | 8.58 | 12.61 | 13.77 | 16.02 | 17.85 | 18.20 | 18.38 |
| `send/recv` | Rust | 11.53 | 27.39 | 7.15 | 8.13 | 9.04 | 9.31 | 9.35 | 9.37 |
| `send/recv` | C++ | 12.12 | 27.08 | 7.18 | 8.15 | 9.05 | 9.31 | 9.35 | 9.37 |
| `send/recv` | Rust → C++ | 12.89 | 26.97 | 7.17 | 8.14 | 9.05 | 9.31 | 9.35 | 9.37 |

### Cable B

| Operation | API | 4 KiB | 64 KiB | 512 KiB | 1 MiB | 4 MiB | 16 MiB | 32 MiB | 64 MiB |
| ---- | ---- | ---- | ---- | ---- | ---- | ---- | ---- | ---- | ---- |
| `all_gather` | Rust | 6.90 | 12.94 | 7.35 | 7.69 | 8.83 | 8.82 | 8.46 | 8.30 |
| `all_gather` | C++ | 6.14 | 13.73 | 6.66 | 7.01 | 7.96 | 8.11 | 8.13 | 8.14 |
| `all_gather` | Rust → C++ | 6.15 | 13.65 | 6.66 | 7.02 | 7.97 | 8.11 | 8.12 | 8.14 |
| `all_reduce_in_place` (sum) | Rust | 10.52 | 14.56 | 7.22 | 7.72 | 8.30 | 9.02 | 9.14 | 9.21 |
| `all_reduce_in_place` (sum) | C++ | 9.85 | 17.52 | 6.66 | 7.12 | 8.28 | 9.01 | 9.14 | 9.21 |
| `all_reduce_in_place` (sum) | Rust → C++ | 9.84 | 17.28 | 6.65 | 7.12 | 8.29 | 9.01 | 9.14 | 9.21 |
| `all_reduce` (sum) | Rust | 11.22 | 14.73 | 7.15 | 7.65 | 8.24 | 9.00 | 9.13 | 9.21 |
| `all_reduce` (sum) | C++ | 9.83 | 17.42 | 6.46 | 7.04 | 8.22 | 8.99 | 9.13 | 9.21 |
| `all_reduce` (sum) | Rust → C++ | 9.76 | 16.71 | 6.46 | 7.05 | 8.22 | 8.99 | 9.13 | 9.21 |
| `all_reduce_in_place` (min) | Rust | 10.56 | 14.62 | 7.19 | 7.71 | 8.30 | 9.01 | 9.14 | 9.21 |
| `all_reduce_in_place` (min) | C++ | 9.85 | 17.79 | 6.61 | 7.11 | 8.28 | 9.01 | 9.14 | 9.21 |
| `all_reduce_in_place` (min) | Rust → C++ | 9.94 | 17.39 | 6.61 | 7.12 | 8.28 | 9.01 | 9.14 | 9.21 |
| `all_reduce` (min) | Rust | 11.15 | 14.71 | 7.14 | 7.65 | 8.24 | 9.00 | 9.13 | 9.21 |
| `all_reduce` (min) | C++ | 9.88 | 17.31 | 6.46 | 7.05 | 8.22 | 9.00 | 9.13 | 9.21 |
| `all_reduce` (min) | Rust → C++ | 9.92 | 16.79 | 6.45 | 7.05 | 8.22 | 8.99 | 9.13 | 9.21 |
| `all_reduce_in_place` (max) | Rust | 11.08 | 14.57 | 7.20 | 7.72 | 8.30 | 9.02 | 9.15 | 9.21 |
| `all_reduce_in_place` (max) | C++ | 9.88 | 17.45 | 6.62 | 7.12 | 8.29 | 9.01 | 9.14 | 9.21 |
| `all_reduce_in_place` (max) | Rust → C++ | 9.91 | 17.33 | 6.59 | 7.12 | 8.28 | 9.01 | 9.14 | 9.21 |
| `all_reduce` (max) | Rust | 11.19 | 14.75 | 7.14 | 7.65 | 8.24 | 9.00 | 9.13 | 9.21 |
| `all_reduce` (max) | C++ | 9.88 | 17.50 | 6.46 | 7.04 | 8.23 | 8.99 | 9.13 | 9.21 |
| `all_reduce` (max) | Rust → C++ | 9.92 | 16.78 | 6.45 | 7.05 | 8.22 | 8.99 | 9.13 | 9.21 |
| `sum_scatter` | Rust | 6.67 | 8.50 | 12.62 | 13.82 | 16.05 | 17.86 | 18.21 | 18.39 |
| `sum_scatter` | C++ | 5.84 | 8.62 | 12.70 | 13.72 | 16.01 | 17.86 | 18.20 | 18.38 |
| `sum_scatter` | Rust → C++ | 5.90 | 8.58 | 12.56 | 13.76 | 16.02 | 17.84 | 18.20 | 18.38 |
| `send/recv` | Rust | 11.03 | 27.20 | 7.14 | 8.13 | 9.04 | 9.31 | 9.35 | 9.37 |
| `send/recv` | C++ | 12.52 | 27.02 | 7.18 | 8.15 | 9.05 | 9.31 | 9.35 | 9.37 |
| `send/recv` | Rust → C++ | 12.17 | 27.04 | 7.18 | 8.15 | 9.05 | 9.31 | 9.35 | 9.37 |

### Both cables

| Operation | API | 4 KiB | 64 KiB | 512 KiB | 1 MiB | 4 MiB | 16 MiB | 32 MiB | 64 MiB |
| ---- | ---- | ---- | ---- | ---- | ---- | ---- | ---- | ---- | ---- |
| `all_gather` | Rust | 6.95 | 10.61 | 11.17 | 12.04 | 16.37 | 14.72 | 14.61 | 14.59 |
| `all_gather` | C++ | 6.29 | 10.96 | 9.99 | 10.63 | 13.65 | 14.34 | 14.44 | 14.50 |
| `all_gather` | Rust → C++ | 6.38 | 10.83 | 10.00 | 10.63 | 13.66 | 14.34 | 14.44 | 14.50 |
| `all_reduce_in_place` (sum) | Rust | 10.56 | 14.06 | 9.92 | 11.16 | 14.23 | 17.31 | 17.94 | 18.27 |
| `all_reduce_in_place` (sum) | C++ | 10.21 | 14.99 | 9.97 | 11.04 | 14.36 | 17.35 | 17.95 | 18.28 |
| `all_reduce_in_place` (sum) | Rust → C++ | 10.28 | 14.56 | 9.96 | 11.04 | 14.35 | 17.35 | 17.95 | 18.28 |
| `all_reduce` (sum) | Rust | 11.27 | 14.45 | 9.67 | 10.85 | 14.06 | 17.22 | 17.87 | 18.25 |
| `all_reduce` (sum) | C++ | 10.25 | 14.71 | 9.63 | 10.83 | 14.18 | 17.26 | 17.89 | 18.26 |
| `all_reduce` (sum) | Rust → C++ | 10.38 | 14.40 | 9.63 | 10.82 | 14.17 | 17.25 | 17.89 | 18.26 |
| `all_reduce_in_place` (min) | Rust | 10.44 | 14.23 | 9.85 | 11.13 | 14.23 | 17.30 | 17.93 | 18.27 |
| `all_reduce_in_place` (min) | C++ | 10.10 | 15.12 | 9.95 | 10.96 | 14.33 | 17.33 | 17.94 | 18.28 |
| `all_reduce_in_place` (min) | Rust → C++ | 10.44 | 14.44 | 9.95 | 10.96 | 14.34 | 17.33 | 17.94 | 18.28 |
| `all_reduce` (min) | Rust | 10.99 | 14.42 | 9.65 | 10.87 | 14.06 | 17.22 | 17.88 | 18.25 |
| `all_reduce` (min) | C++ | 10.17 | 14.73 | 9.59 | 10.86 | 14.18 | 17.25 | 17.90 | 18.26 |
| `all_reduce` (min) | Rust → C++ | 10.46 | 14.25 | 9.58 | 10.82 | 14.18 | 17.26 | 17.89 | 18.25 |
| `all_reduce_in_place` (max) | Rust | 11.19 | 14.12 | 9.87 | 11.16 | 14.25 | 17.31 | 17.94 | 18.27 |
| `all_reduce_in_place` (max) | C++ | 10.22 | 15.00 | 9.83 | 11.02 | 14.34 | 17.34 | 17.94 | 18.28 |
| `all_reduce_in_place` (max) | Rust → C++ | 10.51 | 14.35 | 9.84 | 11.01 | 14.35 | 17.35 | 17.95 | 18.28 |
| `all_reduce` (max) | Rust | 11.21 | 14.49 | 9.63 | 10.87 | 14.06 | 17.22 | 17.88 | 18.25 |
| `all_reduce` (max) | C++ | 10.21 | 14.90 | 9.54 | 10.82 | 14.18 | 17.26 | 17.89 | 18.25 |
| `all_reduce` (max) | Rust → C++ | 10.53 | 14.28 | 9.57 | 10.83 | 14.18 | 17.25 | 17.89 | 18.25 |
| `sum_scatter` | Rust | 6.61 | 8.19 | 17.44 | 20.24 | 26.91 | 33.94 | 35.50 | 36.36 |
| `sum_scatter` | C++ | 5.85 | 7.46 | 18.89 | 20.78 | 27.14 | 33.99 | 35.52 | 36.35 |
| `sum_scatter` | Rust → C++ | 5.75 | 7.33 | 18.91 | 20.81 | 27.10 | 33.99 | 35.51 | 36.38 |
| `send/recv` | Rust | 10.73 | 27.25 | 7.14 | 8.12 | 9.04 | 9.30 | 9.35 | 9.37 |
| `send/recv` | C++ | 11.92 | 26.97 | 7.16 | 8.14 | 9.05 | 9.31 | 9.35 | 9.37 |
| `send/recv` | Rust → C++ | 12.52 | 27.11 | 7.16 | 8.15 | 9.05 | 9.31 | 9.35 | 9.37 |

## Sustained small messages

A separate run measures barriers and 4 KiB payloads with 2,000 warm-up calls and
1,000 timed calls per operation. Each cell shows **Rust / C++ / Rust → C++** in µs.
The two-rank schedule and aggregation match the full sweep.

To reproduce, use the [hardware commands](#running-the-benchmarks)
with `--cfg jaccl_bench_small` added after `--` in the FFI build. Replace the final
`cargo build` with the command below. Use the resulting runner for both measurement
and `summarize`. The C++ executable reads the schedule from the runner. Any Rust
baseline needs the same build flag. The Python comparison uses the full sweep only.

```bash
cargo rustc -p jaccl-rs --release --locked --example bench -- --cfg jaccl_bench_small
```

### Mesh latency

| Operation | Cable A | Cable B | Both cables |
| ---- | ---- | ---- | ---- |
| Barrier | 4.98 / 4.94 / 5.00 | 4.96 / 4.92 / 4.83 | 5.10 / 4.90 / 5.04 |
| `all_gather` | 4.65 / 4.88 / 4.96 | 4.71 / 4.92 / 5.08 | 4.62 / 4.73 / 4.96 |
| `all_reduce_in_place` (sum) | 5.06 / 4.94 / 5.00 | 5.06 / 4.77 / 4.98 | 5.04 / 4.69 / 4.96 |
| `all_reduce` (sum) | 5.08 / 4.88 / 4.85 | 5.08 / 4.96 / 4.88 | 5.04 / 4.79 / 4.84 |
| `all_reduce_in_place` (min) | 4.69 / 4.80 / 5.02 | 4.73 / 4.79 / 5.19 | 4.67 / 4.69 / 5.00 |
| `all_reduce` (min) | 4.77 / 4.86 / 5.02 | 4.77 / 4.96 / 5.15 | 4.73 / 4.77 / 5.00 |
| `all_reduce_in_place` (max) | 4.96 / 4.75 / 4.96 | 4.98 / 4.79 / 5.17 | 5.00 / 4.67 / 4.94 |
| `all_reduce` (max) | 4.69 / 4.73 / 4.96 | 4.69 / 4.73 / 5.17 | 4.65 / 4.60 / 4.96 |
| `sum_scatter` | 4.58 / 4.60 / 4.58 | 4.60 / 4.65 / 4.62 | 4.58 / 4.54 / 4.56 |
| `send/recv` | 10.23 / 10.77 / 11.08 | 10.75 / 10.04 / 11.67 | 10.77 / 10.58 / 11.15 |

### Ring latency

| Operation | Cable A | Cable B | Both cables |
| ---- | ---- | ---- | ---- |
| Barrier | 7.33 / 7.23 / 7.19 | 7.38 / 7.33 / 7.23 | 7.48 / 7.50 / 7.52 |
| `all_gather` | 5.15 / 5.00 / 5.02 | 5.21 / 5.04 / 5.04 | 5.29 / 5.19 / 5.19 |
| `all_reduce_in_place` (sum) | 7.83 / 7.98 / 7.96 | 7.90 / 8.02 / 7.98 | 7.96 / 8.15 / 8.21 |
| `all_reduce` (sum) | 8.25 / 7.94 / 7.98 | 8.31 / 8.00 / 7.96 | 8.33 / 8.21 / 8.25 |
| `all_reduce_in_place` (min) | 7.75 / 7.67 / 7.69 | 7.83 / 7.75 / 7.75 | 7.92 / 8.00 / 8.06 |
| `all_reduce` (min) | 8.10 / 7.73 / 7.77 | 8.15 / 7.83 / 7.79 | 8.12 / 8.06 / 8.08 |
| `all_reduce_in_place` (max) | 8.19 / 7.79 / 7.81 | 8.19 / 7.90 / 7.81 | 8.17 / 8.12 / 8.10 |
| `all_reduce` (max) | 8.21 / 7.81 / 7.85 | 8.29 / 7.92 / 7.85 | 8.27 / 8.12 / 8.15 |
| `sum_scatter` | 5.67 / 5.19 / 5.23 | 5.71 / 5.31 / 5.27 | 5.71 / 5.26 / 5.25 |
| `send/recv` | 8.73 / 9.10 / 9.46 | 8.75 / 9.07 / 9.60 | 8.73 / 9.00 / 9.15 |

## Back-to-back mesh

Each cell shows **Rust / C++ / Rust → C++**, in µs per batch of nine 4 KiB
operations. Both ranks synchronize once, time the batch, then check all nine
outputs. The mixed batch rotates through the nine operations in the mesh latency
table, excluding the barrier. A round trip sends 4 KiB in each direction.
With both cables configured, these messages still use the first link.

| Batch | Cable A | Cable B | Both configured |
| ---- | ---- | ---- | ---- |
| Mixed | 43.23 / 44.86 / 43.52 | 44.24 / 44.50 / 43.65 | 45.17 / 43.42 / 43.50 |
| Nine `send/recv` round trips | 90.58 / 104.40 / 103.52 | 91.13 / 104.41 / 102.69 | 94.21 / 103.02 / 102.53 |

Use the [sustained run](#sustained-small-messages) commands with
`jaccl_bench_batch` in place of `jaccl_bench_small` in both Rust builds. Rebuild the
C++ driver from the same checkout. Each run uses 2,000 warm-up batches and 1,000
timed batches per row. Replay with the same Rust runner.

## MLX Python mesh

These tables show a separate mesh run of MLX 0.32.4's JACCL backend on the CPU
stream. Timings include Python dispatch and `mx.eval`. The Python driver measures
out-of-place reductions only. The one-byte all-sum used for the barrier took
32.65 µs on cable A, 30.88 µs on cable B and 34.18 µs with both cables configured.

### Cable A

| Operation | 4 KiB | 64 KiB | 512 KiB | 1 MiB | 4 MiB | 16 MiB | 32 MiB | 64 MiB |
| ---- | ---- | ---- | ---- | ---- | ---- | ---- | ---- | ---- |
| `all_gather` | 19.27 | 26.27 | 5.45 | 6.52 | 7.74 | 8.05 | 8.11 | 8.16 |
| `all_sum` | 19.62 | 26.77 | 5.10 | 6.53 | 8.37 | 9.06 | 9.19 | 9.25 |
| `all_min` | 19.82 | 27.36 | 4.97 | 6.46 | 8.35 | 9.05 | 9.18 | 9.25 |
| `all_max` | 19.35 | 27.46 | 5.00 | 6.46 | 8.35 | 9.06 | 9.18 | 9.25 |
| `sum_scatter` | 19.53 | 21.42 | 8.85 | 10.47 | 14.28 | 15.82 | 16.17 | 16.26 |
| `send/recv` | 39.04 | 50.08 | 6.11 | 7.37 | 8.74 | 9.20 | 9.30 | 9.35 |

### Cable B

| Operation | 4 KiB | 64 KiB | 512 KiB | 1 MiB | 4 MiB | 16 MiB | 32 MiB | 64 MiB |
| ---- | ---- | ---- | ---- | ---- | ---- | ---- | ---- | ---- |
| `all_gather` | 19.02 | 26.54 | 5.44 | 6.52 | 7.73 | 8.04 | 8.11 | 8.16 |
| `all_sum` | 18.73 | 26.88 | 5.11 | 6.55 | 8.36 | 9.06 | 9.18 | 9.25 |
| `all_min` | 18.73 | 27.34 | 4.98 | 6.46 | 8.35 | 9.06 | 9.18 | 9.25 |
| `all_max` | 18.93 | 27.54 | 5.00 | 6.47 | 8.34 | 9.06 | 9.18 | 9.25 |
| `sum_scatter` | 18.89 | 21.58 | 8.90 | 10.44 | 14.29 | 15.80 | 16.14 | 16.27 |
| `send/recv` | 37.39 | 50.26 | 6.12 | 7.38 | 8.73 | 9.20 | 9.30 | 9.35 |

### Both cables

| Operation | 4 KiB | 64 KiB | 512 KiB | 1 MiB | 4 MiB | 16 MiB | 32 MiB | 64 MiB |
| ---- | ---- | ---- | ---- | ---- | ---- | ---- | ---- | ---- |
| `all_gather` | 18.78 | 26.28 | 8.26 | 9.90 | 13.75 | 14.76 | 15.07 | 15.44 |
| `all_sum` | 18.72 | 26.68 | 7.75 | 9.32 | 14.75 | 17.45 | 17.69 | 18.14 |
| `all_min` | 18.91 | 27.28 | 7.67 | 9.23 | 14.67 | 17.47 | 17.68 | 18.14 |
| `all_max` | 18.83 | 27.67 | 7.72 | 9.22 | 14.65 | 17.44 | 17.69 | 18.13 |
| `sum_scatter` | 18.74 | 21.53 | 9.01 | 16.01 | 23.76 | 28.63 | 29.34 | 30.32 |
| `send/recv` | 36.98 | 50.29 | 8.97 | 11.04 | 15.73 | 17.83 | 18.24 | 18.50 |

## Running the benchmarks

Run from the workspace root with both machines and links idle. The
[two-rank runner](../crates/jaccl-rs/examples/bench/runner.rs) copies the executables
to rank 1 and starts both ranks. It needs non-interactive SSH and SCP access.
Each cable needs a reachable IPv4 address outside the Thunderbolt Bridge.

On rank 0, set `PEER` to rank 1's SSH host and `RANK0_IP` to rank 0's reachable
IPv4 address. Set `A0` and `A1` to cable A's RDMA device names on ranks 0 and 1.
Use `B0` and `B1` for cable B. For one cable, omit `--b` and its arguments.

```bash
cargo build --locked --release --example bench
target/release/examples/bench mesh "$PEER" "$RANK0_IP" --a "$A0" "$A1" --b "$B0" "$B1"
target/release/examples/bench ring "$PEER" "$RANK0_IP" --a "$A0" "$A1" --b "$B0" "$B1"
```

The runner rotates through A, B and both cables (`split`), varying implementation
order across six rounds. The full sweep uses three warm-ups and 5–200 timed calls
per operation and size. Replay the printed directory with the same runner build.

```bash
target/release/examples/bench summarize "$RUN_DIR"
```

### Comparison options

Append any combination of these options to the runner command. Each comparison
runs on both hosts with the same devices as the candidate.

| Option | Implementation |
| ---- | ---- |
| `--baseline PATH` | Saved Rust runner with the same schedule and output format |
| `--cpp target/jaccl_bench` | [Native MLX JACCL](../crates/jaccl-rs/examples/bench/jaccl_bench.cpp) |
| `--ffi target/jaccl_ffi_bench` | [Rust calling MLX JACCL](../crates/jaccl-rs/examples/bench/ffi.rs) |
| `--mlx python3 python3` | [MLX Python](../crates/jaccl-rs/examples/bench/mlx_bench.py) with MLX 0.32.4 and NumPy on both hosts, full mesh sweep only |

The published native runs also included a Rust baseline in the rotation.
The tables show only the candidate, C++ and Rust → C++ results. To reproduce
the four-build order, put `--baseline PATH` before `--cpp` in the command below.

For Python, specify the local and remote interpreters in rank order. Use absolute
paths if non-interactive SSH selects a different environment.

For either native MLX comparison, set `MLX` and `PEER_MLX` to the absolute paths of
the `mlx` package directories on ranks 0 and 1. Both need `lib/libjaccl.dylib` from
MLX 0.32.4. The build host also needs the C++20 headers. If the paths match,
omit the second `-rpath` in each link command.

```bash
mkdir -p target
examples=crates/jaccl-rs/examples/bench
inc="$MLX/include/mlx/distributed/jaccl/lib"
clang++ -std=c++20 -O3 -DNDEBUG -isystem "$inc" \
  "$examples/jaccl_bench.cpp" -L"$MLX/lib" -ljaccl \
  -Wl,-rpath,"$MLX/lib" -Wl,-rpath,"$PEER_MLX/lib" -o target/jaccl_bench
clang++ -std=c++20 -O3 -DNDEBUG -isystem "$inc" \
  -c "$examples/ffi.cpp" -o target/jaccl_ffi.o
cargo rustc -p jaccl-rs --release --locked --example bench -- --cfg jaccl_bench_ffi \
  -C link-arg="$PWD/target/jaccl_ffi.o" -L native="$MLX/lib" -l dylib=jaccl -l dylib=c++ \
  -C link-arg=-Wl,-rpath,"$MLX/lib" -C link-arg=-Wl,-rpath,"$PEER_MLX/lib"
cp target/release/examples/bench target/jaccl_ffi_bench
cargo build --release --locked --example bench
target/release/examples/bench mesh "$PEER" "$RANK0_IP" \
  --a "$A0" "$A1" --b "$B0" "$B1" --cpp target/jaccl_bench --ffi target/jaccl_ffi_bench
```

Replace `mesh` with `ring` to reproduce the [ring cable pairing](#ring).
Running `cargo run --release --locked --example bench` separately on each host
uses the [environment](../README.md#on-hardware) and reports rank 0 times only.
With two ranks and two devices, this standalone ring requests both devices
in each direction. Its four queue pairs per rank exceed the
[tested provider limit](../README.md#topology-and-queue-pairs).

### Comparing local reductions

The [Criterion benchmark](../crates/jaccl-rs/benches/reduce.rs) measures CPU
reductions without RDMA. To compare the implementation before
[#16](https://github.com/cylewitruk/jaccl-rs/issues/16), use the same benchmark,
toolchain and dependency versions in both builds. The commands below export the
baseline source into a temporary directory under `target` and share only the
Criterion results directory between the two builds.

```bash
mkdir -p target
base=$(mktemp -d "$PWD/target/reduce-base.XXXXXXXX")
git archive 504730a | tar -x -C "$base"
cp Cargo.toml Cargo.lock "$base/"
cp crates/jaccl-rs/Cargo.toml "$base/crates/jaccl-rs/"
cp -R crates/jaccl-rs/benches "$base/crates/jaccl-rs/"
# The current manifest also declares the Metal example.
cp -R crates/jaccl-rs/examples/{metal,support} "$base/crates/jaccl-rs/examples/"
export CRITERION_HOME="$PWD/target/criterion"
(
  cd "$base"
  cargo bench --locked -p jaccl-rs --bench reduce -- --save-baseline base
)
cargo bench --locked -p jaccl-rs --bench reduce -- --baseline base
```

For two revisions that both include the benchmark, use `--save-baseline base`
on the first and `--baseline base` on the second with the same `CRITERION_HOME`.
Compare the same operation and size. Decimal GB/s counts one input slice per call.
