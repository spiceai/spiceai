/*
Copyright 2026 The Spice.ai OSS Authors

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

     https://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

//! What storing a JSON column's frequent keys costs a write.
//!
//! Over 1M generated OpenTelemetry-like log attribute documents (Utf8, 8,192-row
//! batches, as a write receives them), reports:
//!  1. the time to choose the stored keys and answers from a write's head;
//!  2. the time to compute the stored columns, per row and per batch (P99 and
//!     P99.9 over every batch of `JSON_SHRED_STORE_PASSES` passes, default 80),
//!     single-threaded, for the key columns alone and for the key and answer
//!     columns, the two arms interleaved batch by batch with their order
//!     alternating;
//!  3. the stored columns' size against the JSON column's, in memory and as
//!     Vortex files written with the default strategy, key columns and answer
//!     columns apart;
//!  4. what encoding the stored columns costs, and reading them back: the
//!     stored key and answer columns of every 32,768 rows (an inline flush's)
//!     written as one Vortex file with each strategy Cayenne has written them
//!     with (an append's light level, a compaction's full cascade, and their own
//!     scheme set), the process CPU time and wall time of the write and of
//!     reading the file back into Arrow, per file P99 and P99.9 over
//!     `JSON_SHRED_STORE_ENCODE_PASSES` passes (default 32: 1,024 files per
//!     strategy), the strategies interleaved file by file with their order
//!     rotating, and each strategy's bytes.
//!
//! Run with `cargo bench -p cayenne --bench json_shred_store`.

#![allow(
    clippy::expect_used,
    clippy::cast_precision_loss,
    clippy::too_many_lines,
    clippy::cast_possible_truncation,
    clippy::cast_sign_loss
)]

use std::fmt::Write as _;
use std::hint::black_box;
use std::sync::Arc;
use std::time::{Duration, Instant};

use arrow::array::{ArrayRef, RecordBatch, StringBuilder};
use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use cayenne::json_shred::StoredJsonKeys;
use criterion::{Criterion, Throughput};

const ROWS: usize = 1 << 20;
const BATCH_ROWS: usize = 8192;

/// Passes over every batch per arm (`JSON_SHRED_STORE_PASSES`, default 80: over
/// 10,000 batches per arm, for a P99.9).
fn passes() -> usize {
    std::env::var("JSON_SHRED_STORE_PASSES")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(80)
}

/// A small seeded generator, so every run measures the same documents.
struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        // xorshift64*
        self.0 ^= self.0 >> 12;
        self.0 ^= self.0 << 25;
        self.0 ^= self.0 >> 27;
        self.0.wrapping_mul(0x2545_F491_4F6C_DD1D)
    }

    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }
}

const METHODS: [&str; 4] = ["GET", "POST", "PUT", "DELETE"];
const STATUSES: [u64; 6] = [200, 201, 204, 404, 500, 503];
const AGENTS: [&str; 3] = [
    "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0 Safari/537.36",
    "curl/8.5.0",
    "okhttp/4.12.0",
];

/// One attributes document of an HTTP service's request log: the keys every
/// request carries, and keys only some carry.
fn attributes(rng: &mut Rng) -> String {
    let mut doc = format!(
        r#"{{"http.request.method":"{}","url.path":"/api/v1/items/{}","http.response.status_code":{},"duration_ms":{},"client.address":"10.0.{}.{}","server.address":"api.example.com","user_agent.original":"{}","trace.sampled":{}"#,
        METHODS[usize::try_from(rng.below(4)).expect("fits")],
        rng.below(200),
        STATUSES[usize::try_from(rng.below(6)).expect("fits")],
        rng.below(5000),
        rng.below(256),
        rng.below(256),
        AGENTS[usize::try_from(rng.below(3)).expect("fits")],
        rng.below(2) == 0,
    );
    if rng.below(10) < 3 {
        doc.push_str(r#","error.type":"timeout""#);
    }
    if rng.below(10) < 2 {
        write!(
            doc,
            r#","db.statement":"SELECT * FROM items WHERE id = {} AND tenant = 'tenant-{}'""#,
            rng.below(1_000_000),
            rng.below(50)
        )
        .expect("writing to a String cannot fail");
    }
    doc.push('}');
    doc
}

fn batches() -> (SchemaRef, Vec<RecordBatch>) {
    let schema = Arc::new(Schema::new(vec![Field::new(
        "attributes",
        DataType::Utf8,
        true,
    )]));
    let mut rng = Rng(20_261_126);
    let batches = (0..ROWS / BATCH_ROWS)
        .map(|_| {
            let mut builder = StringBuilder::with_capacity(BATCH_ROWS, BATCH_ROWS * 320);
            for _ in 0..BATCH_ROWS {
                builder.append_value(attributes(&mut rng));
            }
            RecordBatch::try_new(
                Arc::clone(&schema),
                vec![Arc::new(builder.finish()) as ArrayRef],
            )
            .expect("batch")
        })
        .collect();
    (schema, batches)
}

/// The size of `batches` written as one Vortex file with the default strategy.
fn vortex_bytes(batches: &[RecordBatch]) -> usize {
    use vortex::VortexSessionDefault;
    use vortex::array::stream::ArrayStreamAdapter;
    use vortex::arrow::ArrowSessionExt;
    use vortex::buffer::ByteBufferMut;
    use vortex::file::WriteOptionsSessionExt;

    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("runtime");
    runtime.block_on(async {
        let session = vortex_session::VortexSession::default();
        let schema = batches[0].schema();
        let arrow = session.arrow();
        let dtype = arrow.from_arrow_schema(&schema).expect("dtype");
        let chunks: Vec<_> = batches
            .iter()
            .map(|batch| arrow.from_arrow_record_batch(batch.clone(), &schema))
            .collect();
        drop(arrow);
        let stream = ArrayStreamAdapter::new(dtype, futures::stream::iter(chunks));
        let mut file = ByteBufferMut::empty();
        session
            .write_options()
            .write(&mut file, stream)
            .await
            .expect("write");
        file.len()
    })
}

fn percentile(sorted: &[Duration], percent: f64) -> Duration {
    let rank = ((sorted.len() as f64) * percent / 100.0).ceil() as usize;
    sorted[rank.clamp(1, sorted.len()) - 1]
}

fn report(schema: &SchemaRef, batches: &[RecordBatch]) -> StoredJsonKeys {
    let candidates = StoredJsonKeys::candidates(schema, schema);
    let started = Instant::now();
    let stored = StoredJsonKeys::choose(schema, &candidates, &batches[..1]).expect("keys");
    let choose = started.elapsed();
    let keys_only = stored.without_answers();
    let file_schema = stored.file_schema(schema);
    let keys_file_schema = keys_only.file_schema(schema);
    println!(
        "chose {} keys and {} answers from {BATCH_ROWS} rows in {choose:?}: {:?}, {:?}",
        stored.keys(schema).len(),
        stored.answers(schema).len(),
        stored.keys(schema),
        stored.answers(schema)
    );

    let passes = passes();
    let mut arms = [
        ("keys", Vec::with_capacity(passes * batches.len())),
        ("keys+answers", Vec::with_capacity(passes * batches.len())),
    ];
    let mut written = Vec::with_capacity(batches.len());
    for pass in 0..passes {
        for (index, batch) in batches.iter().enumerate() {
            for turn in 0..2 {
                let arm = (pass + index + turn) % 2;
                let started = Instant::now();
                let out = if arm == 0 {
                    keys_only.append(batch, &keys_file_schema)
                } else {
                    stored.append(batch, &file_schema)
                }
                .expect("append");
                arms[arm].1.push(started.elapsed());
                if pass == 0 && arm == 1 {
                    written.push(out);
                } else {
                    black_box(out);
                }
            }
        }
    }
    for (label, samples) in &mut arms {
        let total: Duration = samples.iter().sum();
        samples.sort_unstable();
        println!(
            "extract {label:<12}: {:.1} ns/row over {} rows x {passes} passes; per {BATCH_ROWS}-row batch P99 {:?}, P99.9 {:?}, max {:?} ({} samples)",
            total.as_nanos() as f64 / (ROWS * passes) as f64,
            ROWS,
            percentile(samples, 99.0),
            percentile(samples, 99.9),
            samples[samples.len() - 1],
            samples.len()
        );
    }

    let keys = stored.keys(schema).len();
    let columns = |from: usize, to: usize| -> Vec<RecordBatch> {
        written
            .iter()
            .map(|batch| {
                batch
                    .project(&(from..to).collect::<Vec<_>>())
                    .expect("project")
            })
            .collect()
    };
    let memory = |batches: &[RecordBatch]| -> usize {
        batches
            .iter()
            .map(|batch| {
                batch
                    .columns()
                    .iter()
                    .map(|column| column.get_array_memory_size())
                    .sum::<usize>()
            })
            .sum()
    };
    let width = file_schema.fields().len();
    let json_only = columns(0, 1);
    let key_columns = columns(1, 1 + keys);
    let answer_columns = columns(1 + keys, width);
    let (json_bytes, key_bytes, answer_bytes) = (
        memory(&json_only),
        memory(&key_columns),
        memory(&answer_columns),
    );
    let json_file = vortex_bytes(&json_only);
    let key_file = vortex_bytes(&key_columns);
    let answer_file = vortex_bytes(&answer_columns);
    let before_file = vortex_bytes(&columns(0, 1 + keys));
    let after_file = vortex_bytes(&columns(0, width));
    println!(
        "size in memory: JSON {json_bytes} B, key columns {key_bytes} B ({:.1}%), answer columns {answer_bytes} B ({:.1}%)",
        key_bytes as f64 * 100.0 / json_bytes as f64,
        answer_bytes as f64 * 100.0 / json_bytes as f64,
    );
    println!(
        "size as Vortex files: JSON {json_file} B, key columns {key_file} B ({:.1}%), answer columns {answer_file} B ({:.1}%); JSON with key columns {before_file} B, with key and answer columns {after_file} B (+{:.1}%)",
        key_file as f64 * 100.0 / json_file as f64,
        answer_file as f64 * 100.0 / json_file as f64,
        (after_file as f64 - before_file as f64) * 100.0 / before_file as f64,
    );
    for (position, (column, key, answer)) in stored.answers(schema).iter().enumerate() {
        let one = columns(1 + keys + position, 2 + keys + position);
        println!(
            "  {} answers of {column}.{key}: {} B as a Vortex file",
            answer.function_name(),
            vortex_bytes(&one)
        );
    }
    encode_costs(&stored, &file_schema, &written);
    stored
}

/// The process's CPU time so far, user and system, every thread.
fn process_cpu() -> Duration {
    let mut usage = std::mem::MaybeUninit::<libc::rusage>::zeroed();
    // SAFETY: `usage` is a valid rusage for the call to fill.
    let rc = unsafe { libc::getrusage(libc::RUSAGE_SELF, usage.as_mut_ptr()) };
    assert_eq!(rc, 0, "getrusage");
    // SAFETY: getrusage filled it.
    let usage = unsafe { usage.assume_init() };
    let time = |t: libc::timeval| {
        Duration::new(
            u64::try_from(t.tv_sec).expect("seconds"),
            u32::try_from(t.tv_usec).expect("microseconds") * 1000,
        )
    };
    time(usage.ru_utime) + time(usage.ru_stime)
}

/// Section 4: encodes the stored columns of `written` (rows of `file_schema`,
/// the JSON column first) 32,768 rows to a file with each strategy, and reads
/// each file back.
fn encode_costs(stored: &StoredJsonKeys, file_schema: &SchemaRef, written: &[RecordBatch]) {
    use cayenne::__bench_write_strategy::{
        AUTO_LIGHT_LEVEL, FULL_LEVEL, full_strategy_builder_for, write_strategy_for,
    };
    use cayenne::metadata::CompressionStrategy;
    use vortex::VortexSessionDefault;
    use vortex::array::VortexSessionExecute;
    use vortex::array::stream::{ArrayStreamAdapter, ArrayStreamExt};
    use vortex::arrow::ArrowSessionExt;
    use vortex::buffer::ByteBufferMut;
    use vortex::file::{OpenOptionsSessionExt, WriteOptionsSessionExt};
    use vortex_session::VortexSession;

    const FILE_BATCHES: usize = 32_768 / BATCH_ROWS;
    let passes: usize = std::env::var("JSON_SHRED_STORE_ENCODE_PASSES")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(32);
    let columns: Vec<usize> = (1..file_schema.fields().len()).collect();
    let files: Vec<Vec<RecordBatch>> = written
        .chunks(FILE_BATCHES)
        .map(|chunk| {
            chunk
                .iter()
                .map(|batch| batch.project(&columns).expect("project"))
                .collect()
        })
        .collect();
    let names: Vec<&str> = stored.column_names().collect();
    let btrblocks = CompressionStrategy::Btrblocks;
    let arms: [(&str, VortexSession); 3] = [
        (
            "an append's light level",
            VortexSession::default().set(
                write_strategy_for(AUTO_LIGHT_LEVEL, &btrblocks, []).expect("a light strategy"),
            ),
        ),
        (
            "a compaction's full cascade",
            VortexSession::default().set(full_strategy_builder_for(&btrblocks)),
        ),
        (
            "their own scheme set",
            VortexSession::default().set(
                write_strategy_for(FULL_LEVEL, &btrblocks, names.iter().copied())
                    .expect("the stored columns' strategy"),
            ),
        ),
    ];
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .expect("runtime");
    let mut write_cpu = vec![Vec::new(); arms.len()];
    let mut write_wall = vec![Vec::new(); arms.len()];
    let mut read_cpu = vec![Vec::new(); arms.len()];
    let mut read_wall = vec![Vec::new(); arms.len()];
    let mut bytes = vec![0_usize; arms.len()];
    for pass in 0..passes {
        for (index, file) in files.iter().enumerate() {
            for turn in 0..arms.len() {
                let arm = (pass + index + turn) % arms.len();
                let session = &arms[arm].1;
                let (cpu, started) = (process_cpu(), Instant::now());
                let buffer = runtime.block_on(async {
                    let schema = file[0].schema();
                    let arrow = session.arrow();
                    let dtype = arrow.from_arrow_schema(&schema).expect("dtype");
                    let chunks: Vec<_> = file
                        .iter()
                        .map(|batch| arrow.from_arrow_record_batch(batch.clone(), &schema))
                        .collect();
                    drop(arrow);
                    let stream = ArrayStreamAdapter::new(dtype, futures::stream::iter(chunks));
                    let mut buffer = ByteBufferMut::empty();
                    session
                        .write_options()
                        .write(&mut buffer, stream)
                        .await
                        .expect("write");
                    buffer.freeze()
                });
                write_wall[arm].push(started.elapsed());
                write_cpu[arm].push(process_cpu().saturating_sub(cpu));
                if pass == 0 {
                    bytes[arm] += buffer.len();
                }
                let (cpu, started) = (process_cpu(), Instant::now());
                let read = runtime.block_on(async {
                    let array = session
                        .open_options()
                        .open_buffer(buffer)
                        .expect("open")
                        .scan()
                        .expect("scan")
                        .into_array_stream()
                        .expect("stream")
                        .read_all()
                        .await
                        .expect("read");
                    let mut ctx = session.create_execution_ctx();
                    session
                        .arrow()
                        .execute_arrow(array, None, &mut ctx)
                        .expect("to arrow")
                });
                read_wall[arm].push(started.elapsed());
                read_cpu[arm].push(process_cpu().saturating_sub(cpu));
                black_box(read);
            }
        }
    }
    let rows = written.iter().map(RecordBatch::num_rows).sum::<usize>();
    for (arm, (name, _)) in arms.iter().enumerate() {
        println!(
            "stored columns of {rows} rows with {name}: {} B as {} files",
            bytes[arm],
            files.len()
        );
        for (what, samples) in [
            ("write CPU", &mut write_cpu[arm]),
            ("write wall", &mut write_wall[arm]),
            ("read CPU", &mut read_cpu[arm]),
            ("read wall", &mut read_wall[arm]),
        ] {
            samples.sort_unstable();
            println!(
                "  {what:<10} per {}-row file: P99 {:?}, P99.9 {:?}, max {:?} ({} samples)",
                FILE_BATCHES * BATCH_ROWS,
                percentile(samples, 99.0),
                percentile(samples, 99.9),
                samples[samples.len() - 1],
                samples.len()
            );
        }
    }
}

fn main() {
    let (schema, batches) = batches();
    let stored = report(&schema, &batches);
    let file_schema = stored.file_schema(&schema);

    let mut criterion = Criterion::default().configure_from_args();
    let mut group = criterion.benchmark_group("json_shred_store");
    group.throughput(Throughput::Elements(BATCH_ROWS as u64));
    group.bench_function("append_8192_rows", |b| {
        let mut next = 0;
        b.iter(|| {
            let batch = &batches[next % batches.len()];
            next += 1;
            black_box(stored.append(batch, &file_schema).expect("append"))
        });
    });
    group.finish();
    criterion.final_summary();
}
