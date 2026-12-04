// Copyright 2026 The Spice.ai OSS Authors
// SPDX-License-Identifier: Apache-2.0

//! Copying the state published for reads, applying one record and publishing
//! the result, at 1, 64, 1024 and 4096 partitions of one parent, through the
//! real paths: a replica following one record, the writer adopting one
//! partition another executor registered, and the writer applying its own
//! record while a read holds the published state. A copy shares the state's
//! collections, so each step should cost what its record changes, not grow
//! with the partition count. Each sample restores the state outside
//! measurement, so every sample does the same work.
#![expect(
    clippy::expect_used,
    reason = "benchmark failures must abort measurement"
)]
use cayenne::metastore::object_native::grouping_bench::{CopyStep, GroupingBench};
use criterion::{BenchmarkId, Criterion, criterion_group, criterion_main};
use std::time::Duration;

const SAMPLES: usize = 10_000;

fn follow_copy(c: &mut Criterion) {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("runtime");
    let mut group = c.benchmark_group("object_native_follow_copy");
    group
        .sample_size(20)
        .warm_up_time(Duration::from_secs(1))
        .measurement_time(Duration::from_secs(3));
    for partitions in [1, 64, 1024, 4096] {
        let fixture = runtime
            .block_on(GroupingBench::new(partitions))
            .expect("native dataset");
        for (name, step) in [
            ("follow", CopyStep::Follow),
            ("register", CopyStep::Register),
            ("apply_held", CopyStep::ApplyHeld),
        ] {
            let mut samples: Vec<Duration> = runtime.block_on(async {
                let mut samples = Vec::with_capacity(SAMPLES);
                for _ in 0..SAMPLES {
                    samples.push(fixture.copy_step(step).await.expect("copy step"));
                }
                samples
            });
            samples.sort_unstable();
            println!(
                "TAIL {name} partitions={partitions} samples={SAMPLES} p50_ns={} p99_ns={} p999_ns={}",
                samples[SAMPLES / 2 - 1].as_nanos(),
                samples[SAMPLES * 99 / 100 - 1].as_nanos(),
                samples[SAMPLES * 999 / 1000 - 1].as_nanos()
            );
            group.bench_with_input(BenchmarkId::new(name, partitions), &step, |b, &step| {
                b.iter_custom(|iterations| {
                    runtime.block_on(async {
                        let mut elapsed = Duration::ZERO;
                        for _ in 0..iterations {
                            elapsed += fixture.copy_step(step).await.expect("copy step");
                        }
                        elapsed
                    })
                });
            });
        }
    }
    group.finish();
}
criterion_group!(benches, follow_copy);
criterion_main!(benches);
