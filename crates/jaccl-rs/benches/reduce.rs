//! Local f32 reduction kernels, with input preparation outside the timed interval.
//! See `docs/benchmarking.md` for Criterion baselines.

use std::hint::black_box;

use criterion::{BatchSize, BenchmarkId, Criterion, Throughput, criterion_group, criterion_main};
use jaccl_rs::ReduceOp;

/// Compare in-place and out-of-place reductions with runtime operation selection.
fn reductions(c: &mut Criterion) {
    for op in [ReduceOp::Sum, ReduceOp::Min, ReduceOp::Max] {
        let mut group = c.benchmark_group(format!("f32/{op:?}"));
        for kib in [64, 512, 4096] {
            let bytes = kib * 1024;
            let len = bytes / size_of::<f32>();
            let a: Vec<_> = (0..251_u8).cycle().take(len).map(f32::from).collect();
            let b: Vec<_> = (0..193_u8).cycle().take(len).map(f32::from).collect();
            let mut acc = a.clone();
            let mut out = vec![f32::NAN; len];
            op.reduce_into(&mut acc, &b);
            op.reduce_to(&mut out, &a, &b);
            assert_eq!(acc, out);

            group.throughput(Throughput::BytesDecimal(bytes as u64));
            let size = format!("{kib}KiB");
            // Give both kernels a freshly populated destination on every iteration.
            let setup = || (black_box(op), a.clone());
            group.bench_function(BenchmarkId::new("reduce_into", &size), |bencher| {
                bencher.iter_batched_ref(
                    setup,
                    |(op, dst)| {
                        op.reduce_into(dst, &b);
                        black_box(dst.as_slice());
                    },
                    BatchSize::PerIteration,
                );
            });
            group.bench_function(BenchmarkId::new("reduce_to", &size), |bencher| {
                bencher.iter_batched_ref(
                    setup,
                    |(op, dst)| {
                        op.reduce_to(dst, &a, &b);
                        black_box(dst.as_slice());
                    },
                    BatchSize::PerIteration,
                );
            });
        }
        group.finish();
    }
}

criterion_group!(benches, reductions);
criterion_main!(benches);
