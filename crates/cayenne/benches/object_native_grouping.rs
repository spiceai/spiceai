// Copyright 2026 The Spice.ai OSS Authors
// SPDX-License-Identifier: Apache-2.0

//! Real native buffering: three child actions plus the parent's source position.
//! The child is last in partition-ID order at every size.
//! Setup, pending cleanup and sample storage are excluded from each timed buffer.
#![expect(
    clippy::expect_used,
    reason = "benchmark failures must abort measurement"
)]
use cayenne::{
    catalog::with_deferred_commits, metastore::object_native::grouping_bench::GroupingBench,
};
use criterion::{BenchmarkId, Criterion, criterion_group, criterion_main};
use std::time::{Duration, Instant};

fn grouping(c: &mut Criterion) {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("runtime");
    let mut group = c.benchmark_group("object_native_grouping");
    group
        .sample_size(20)
        .warm_up_time(Duration::from_secs(1))
        .measurement_time(Duration::from_secs(3));
    for partitions in [1, 64, 1024, 4096] {
        let fixture = runtime
            .block_on(GroupingBench::new(partitions))
            .expect("native dataset");
        let mut samples = Vec::with_capacity(10_000);
        runtime.block_on(with_deferred_commits(async {
            for _ in 0..10_000 {
                let start = Instant::now();
                fixture.buffer().await.expect("buffer");
                let elapsed = start.elapsed();
                fixture.reset().await;
                samples.push(elapsed);
            }
        }));
        samples.sort_unstable();
        println!(
            "TAIL partitions={partitions} samples=10000 p99_ns={} p999_ns={}",
            samples[9899].as_nanos(),
            samples[9989].as_nanos()
        );
        group.bench_with_input(
            BenchmarkId::from_parameter(partitions),
            &fixture,
            |b, fixture| {
                b.iter_custom(|iterations| {
                    runtime.block_on(with_deferred_commits(async {
                        let mut elapsed = Duration::ZERO;
                        for _ in 0..iterations {
                            let start = Instant::now();
                            fixture.buffer().await.expect("buffer");
                            elapsed += start.elapsed();
                            fixture.reset().await;
                        }
                        elapsed
                    }))
                });
            },
        );
    }
    group.finish();
}
criterion_group!(benches, grouping);
criterion_main!(benches);
