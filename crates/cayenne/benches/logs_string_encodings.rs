/*
Copyright 2024-2026 The Spice.ai OSS Authors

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

//! Which encodings the string columns of an OpenTelemetry logs table get, and what
//! a substring search over its `body` costs in each.
//!
//! The rows are shaped like the OTLP logs the runtime's sink stores: per record a
//! severity (INFO 80%, WARN 12%, ERROR 6%, DEBUG 2%), a templated body (an ERROR is
//! `"<METHOD> <path> <status> upstream timeout after <n>ms"` 40% of the time, so
//! about 2.4% of bodies hold `timeout`), five record attributes as a JSON object,
//! and the attributes of one of 24 pods, repeated across an export of 1,000 records.
//!
//! `LOGS_ENCODINGS_MODE=paths` (the default) writes them to a Cayenne table the way
//! a logs sink does: appends inlined at the stream-append caps, an inline flush per
//! 131,072 rows, then the small-file compaction and the full rewrite. After each it
//! prints, per column of the files the step wrote, the encoding trees its chunks
//! have, with how many chunks have each, and the files' sizes.
//!
//! `LOGS_ENCODINGS_MODE=like` writes the `body` column alone as Vortex files, one per
//! scheme set (the delta tier's Zstd, the full default cascade, the default without
//! `OnPair`, FSST only, `OnPair` only), and times `count(*) WHERE body LIKE '%timeout%'`
//! over each, the sets in turn for `LOGS_ENCODINGS_REPS` rounds, on
//! `LOGS_ENCODINGS_PARTITIONS` partitions (one by default); `LOGS_ENCODINGS_ONLY`
//! keeps the sets whose names start with it. It prints each
//! file's size, its encodings, the matches, and the P90/P99/P99.9 wall and CPU time
//! per row.
//!
//! Run with `cargo bench -p cayenne --bench logs_string_encodings`.

#![allow(
    clippy::expect_used,
    clippy::cast_precision_loss,
    clippy::too_many_lines
)]

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use arrow::array::{
    ArrayRef, Int32Array, RecordBatch, StringBuilder, TimestampNanosecondArray, UInt32Array,
};
use arrow::datatypes::{DataType, Field, Schema, SchemaRef, TimeUnit};
use cayenne::metadata::{CreateTableOptions, VortexConfig};
use cayenne::{CayenneCatalog, CayenneTableProvider, LastSmallFileCompactPath, MetadataCatalog};
use datafusion::datasource::TableProvider;
use datafusion::datasource::memory::MemorySourceConfig;
use datafusion::logical_expr::dml::InsertOp;
use datafusion::physical_plan::collect;
use datafusion::prelude::SessionContext;

/// A small seeded generator, so every run writes the same records.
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

    fn pick<'a, T>(&mut self, items: &'a [T]) -> &'a T {
        &items[usize::try_from(self.below(items.len() as u64)).expect("fits")]
    }
}

const SERVICES: [(&str, &str); 6] = [
    ("api-gateway", "edge"),
    ("checkout", "shop"),
    ("payments", "shop"),
    ("inventory", "shop"),
    ("search", "discovery"),
    ("auth", "identity"),
];
const REPLICAS: usize = 4;
const NODES: usize = 6;
const PATHS: [(&str, &str); 7] = [
    ("GET", "/api/v1/orders"),
    ("POST", "/api/v1/orders"),
    ("GET", "/api/v1/cart"),
    ("POST", "/api/v1/payments"),
    ("GET", "/api/v1/search"),
    ("POST", "/api/v1/login"),
    ("GET", "/health"),
];
const RECORDS_PER_EXPORT: usize = 1_000;

/// One pod's resource: its service name and its attributes as the sink stores
/// them, a JSON object with sorted keys.
fn resource(index: usize) -> (String, String) {
    let (service, namespace) = SERVICES[index / REPLICAS % SERVICES.len()];
    let replica = index % REPLICAS;
    let pod = format!(
        "{service}-{:08x}-{replica}",
        u32::try_from(service.len() * 2_654_435_761 % (1 << 32)).expect("fits")
    );
    let node = index % NODES;
    (
        service.to_string(),
        format!(
            r#"{{"cloud.region":"us-west-2","k8s.container.name":"{service}","k8s.namespace.name":"{namespace}","k8s.node.name":"node-{node}","k8s.pod.name":"{pod}","service.name":"{service}","service.version":"1.42.0"}}"#
        ),
    )
}

fn schema() -> SchemaRef {
    let timestamp = DataType::Timestamp(TimeUnit::Nanosecond, Some("UTC".into()));
    Arc::new(Schema::new(vec![
        Field::new("timestamp", timestamp.clone(), false),
        Field::new("observed_timestamp", timestamp, true),
        Field::new("severity_number", DataType::Int32, true),
        Field::new("severity_text", DataType::Utf8, true),
        Field::new("body", DataType::Utf8, true),
        Field::new("attributes", DataType::Utf8, true),
        Field::new("trace_id", DataType::Utf8, true),
        Field::new("span_id", DataType::Utf8, true),
        Field::new("flags", DataType::UInt32, true),
        Field::new("service_name", DataType::Utf8, true),
        Field::new("resource_attributes", DataType::Utf8, true),
        Field::new("scope_name", DataType::Utf8, true),
        Field::new("scope_version", DataType::Utf8, true),
        Field::new("scope_attributes", DataType::Utf8, true),
    ]))
}

/// The severity, body and record attributes of one log record.
fn record(rng: &mut Rng) -> (&'static str, i32, String, String) {
    let (severity, number) = match rng.below(100) {
        0..80 => ("INFO", 9),
        80..92 => ("WARN", 13),
        92..98 => ("ERROR", 17),
        _ => ("DEBUG", 5),
    };
    let (method, path) = *rng.pick(&PATHS);
    let (status, duration, body) = match severity {
        "ERROR" => {
            let status = *rng.pick(&[500, 502, 503, 504]);
            let duration = 1_000 + rng.below(4_001);
            let body = if rng.below(10) < 4 {
                format!("{method} {path} {status} upstream timeout after {duration}ms")
            } else {
                format!("{method} {path} {status} failed: connection reset by peer")
            };
            (status, duration, body)
        }
        "WARN" => {
            let status = *rng.pick(&[200, 429]);
            let duration = 500 + rng.below(2_001);
            let body = format!("{method} {path} {status} slow request took {duration}ms");
            (status, duration, body)
        }
        _ => {
            let status = *rng.pick(&[200, 200, 200, 201, 204, 304, 404]);
            let duration = 1 + rng.below(250);
            (
                status,
                duration,
                format!("{method} {path} {status} in {duration}ms"),
            )
        }
    };
    let attributes = format!(
        r#"{{"duration_ms":{duration},"http.request.method":"{method}","http.response.status_code":{status},"url.path":"{path}","user.id":"user-{}"}}"#,
        rng.below(100_000)
    );
    (severity, number, body, attributes)
}

/// `exports` exports of [`RECORDS_PER_EXPORT`] records as one batch, timestamps from
/// `first_ns`.
fn exports(schema: &SchemaRef, rng: &mut Rng, exports: usize, first_ns: i64) -> RecordBatch {
    let rows = exports * RECORDS_PER_EXPORT;
    let mut timestamps = Vec::with_capacity(rows);
    let mut numbers = Vec::with_capacity(rows);
    let mut severities = StringBuilder::new();
    let mut bodies = StringBuilder::new();
    let mut attributes = StringBuilder::new();
    let mut trace_ids = StringBuilder::new();
    let mut span_ids = StringBuilder::new();
    let mut services = StringBuilder::new();
    let mut resources = StringBuilder::new();
    let mut scope_names = StringBuilder::new();
    let mut scope_versions = StringBuilder::new();
    let mut scope_attributes = StringBuilder::new();
    let pods = SERVICES.len() * REPLICAS;
    for export in 0..exports {
        let (service, resource_attributes) =
            resource(usize::try_from(rng.below(pods as u64)).expect("fits"));
        for record_index in 0..RECORDS_PER_EXPORT {
            let row = i64::try_from(export * RECORDS_PER_EXPORT + record_index).expect("fits");
            timestamps.push(first_ns + row);
            let (severity, number, body, attrs) = record(rng);
            numbers.push(number);
            severities.append_value(severity);
            bodies.append_value(body);
            attributes.append_value(attrs);
            let trace = format!("{:016x}{:016x}", rng.next(), rng.next());
            span_ids.append_value(&trace[..16]);
            trace_ids.append_value(trace);
            services.append_value(&service);
            resources.append_value(&resource_attributes);
            scope_names.append_value("cbench-rally");
            scope_versions.append_value("1");
            scope_attributes.append_value("{}");
        }
    }
    let utc = |values: Vec<i64>| -> ArrayRef {
        Arc::new(TimestampNanosecondArray::from(values).with_timezone("UTC"))
    };
    RecordBatch::try_new(
        Arc::clone(schema),
        vec![
            utc(timestamps.clone()),
            utc(timestamps),
            Arc::new(Int32Array::from(numbers)),
            Arc::new(severities.finish()),
            Arc::new(bodies.finish()),
            Arc::new(attributes.finish()),
            Arc::new(trace_ids.finish()),
            Arc::new(span_ids.finish()),
            Arc::new(UInt32Array::from(vec![0; rows])),
            Arc::new(services.finish()),
            Arc::new(resources.finish()),
            Arc::new(scope_names.finish()),
            Arc::new(scope_versions.finish()),
            Arc::new(scope_attributes.finish()),
        ],
    )
    .expect("batch")
}

/// Every `.vortex` file under `dir`, with its size.
fn vortex_files(dir: &Path) -> BTreeMap<PathBuf, u64> {
    let mut files = BTreeMap::new();
    let mut pending = vec![dir.to_path_buf()];
    while let Some(dir) = pending.pop() {
        let Ok(entries) = std::fs::read_dir(&dir) else {
            continue;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            if path.is_dir() {
                pending.push(path);
            } else if path.extension().is_some_and(|ext| ext == "vortex") {
                files.insert(
                    path,
                    entry.metadata().map(|meta| meta.len()).unwrap_or_default(),
                );
            }
        }
    }
    files
}

/// Per column of the Vortex file at `path`: each distinct encoding tree its
/// chunks have (lengths and sizes left out), with how many chunks have it.
async fn column_encodings(path: &Path) -> BTreeMap<String, BTreeMap<String, usize>> {
    use futures::StreamExt;
    use vortex::VortexSessionDefault;
    use vortex::file::OpenOptionsSessionExt;

    let bytes = tokio::fs::read(path).await.expect("read the file");
    let session = vortex_session::VortexSession::default();
    let file = session
        .open_options()
        .open_buffer(vortex::buffer::ByteBuffer::from(bytes))
        .expect("open the file");
    let stream = file
        .scan()
        .expect("scan")
        .into_array_stream()
        .expect("stream");
    futures::pin_mut!(stream);
    let mut columns: BTreeMap<String, BTreeMap<String, usize>> = BTreeMap::new();
    while let Some(chunk) = stream.next().await {
        let chunk = chunk.expect("chunk");
        let tree = chunk.display_tree().to_string();
        // Children of the root at two spaces of indent are the columns; deeper
        // lines belong to the column above them.
        let mut current: Option<(String, Vec<String>)> = None;
        let finish =
            |current: Option<(String, Vec<String>)>,
             columns: &mut BTreeMap<String, BTreeMap<String, usize>>| {
                if let Some((name, lines)) = current {
                    *columns
                        .entry(name)
                        .or_default()
                        .entry(lines.join(" / "))
                        .or_default() += 1;
                }
            };
        for line in tree.lines().skip(1) {
            let depth = line.len() - line.trim_start().len();
            let text = line.trim();
            if text.starts_with("metadata:")
                || text.starts_with("buffer:")
                || text.starts_with("stats:")
            {
                continue;
            }
            let summary = encoding_summary(text);
            if depth == 2 {
                finish(current.take(), &mut columns);
                let (name, rest) = text.split_once(": ").unwrap_or((text, ""));
                current = Some((name.to_string(), vec![encoding_summary(rest)]));
            } else if let Some((_, lines)) = current.as_mut() {
                lines.push(format!("{}{summary}", " ".repeat((depth - 2) / 2)));
            }
        }
        finish(current.take(), &mut columns);
    }
    columns
}

/// `vortex.fsst(utf8?, len=8192) nbytes=…` as `vortex.fsst`, keeping a child's
/// role (`codes: vortex.primitive`).
fn encoding_summary(text: &str) -> String {
    let (role, rest) = match text.split_once(": ") {
        Some((role, rest)) if !role.contains('(') => (Some(role), rest),
        _ => (None, text),
    };
    let encoding = rest.split('(').next().unwrap_or(rest).trim();
    match role {
        Some(role) => format!("{role}: {encoding}"),
        None => encoding.to_string(),
    }
}

/// Prints the encodings of the files under `dir` that hold data no earlier step
/// wrote: a new path that is a hard link to a file seen before (a subset
/// rewrite links the files it keeps) is not new.
async fn print_new_files(step: &str, dir: &Path, seen: &mut BTreeMap<u64, PathBuf>) {
    use std::os::unix::fs::MetadataExt;

    let files = vortex_files(dir);
    let mut new: Vec<(PathBuf, u64)> = Vec::new();
    for (path, size) in &files {
        let inode = std::fs::metadata(path).expect("stat").ino();
        if seen.insert(inode, path.clone()).is_none() {
            new.push((path.clone(), *size));
        }
    }
    println!(
        "== {step}: {} new files, {} bytes",
        new.len(),
        new.iter().map(|(_, size)| size).sum::<u64>()
    );
    let mut merged: BTreeMap<String, BTreeMap<String, usize>> = BTreeMap::new();
    for (path, _) in &new {
        for (column, trees) in column_encodings(path).await {
            for (tree, chunks) in trees {
                *merged
                    .entry(column.clone())
                    .or_default()
                    .entry(tree)
                    .or_default() += chunks;
            }
        }
    }
    for (column, trees) in merged {
        for (tree, chunks) in trees {
            println!("  {column}: {chunks} chunks: {tree}");
        }
    }
}

async fn append(table: &CayenneTableProvider, batch: RecordBatch) {
    let ctx = SessionContext::new();
    let schema = batch.schema();
    let input = MemorySourceConfig::try_new_exec(&[vec![batch]], schema, None).expect("input");
    let plan = table
        .insert_into(&ctx.state(), input, InsertOp::Append)
        .await
        .expect("plan the append");
    collect(plan, ctx.task_ctx()).await.expect("append");
}

/// The logs sink's table configuration: appends inlined at the stream-append
/// caps, flushed only when this run says, compacted at `trigger_files` files.
fn logs_config(trigger_files: usize) -> VortexConfig {
    VortexConfig {
        inline_max_rows: 32_768,
        inline_max_bytes: 64 * 1024 * 1024,
        inline_max_buffer_bytes: 64 * 1024 * 1024,
        inline_flush_max_rows: i64::MAX,
        inline_flush_max_segments: i64::MAX,
        inline_flush_max_bytes: i64::MAX,
        compaction_trigger_files: trigger_files,
        compaction_max_files_per_pick: trigger_files,
        compaction_max_levels: 1,
        compaction_background_interval_ms: 0,
        ..VortexConfig::default()
    }
}

async fn write_paths() {
    let temp_dir = tempfile::tempdir().expect("temp dir");
    let data_path = temp_dir.path().join("data");
    std::fs::create_dir_all(&data_path).expect("data dir");
    let db_path = temp_dir.path().join("logs.db");
    let catalog = Arc::new(
        CayenneCatalog::new(format!("sqlite://{}", db_path.to_string_lossy())).expect("catalog"),
    );
    catalog.init().await.expect("catalog init");
    let schema = schema();
    let ctx = SessionContext::new();
    let table = CayenneTableProvider::create_table(
        Arc::clone(&catalog) as Arc<dyn MetadataCatalog>,
        CreateTableOptions {
            table_name: "otel_logs".to_string(),
            schema: Arc::clone(&schema),
            primary_key: vec![],
            on_conflict: None,
            base_path: data_path.to_string_lossy().to_string(),
            partition_column: None,
            vortex_config: VortexConfig {
                // A cold tier, to show whether a keyless table can reach it.
                cold_tier_location: Some(format!(
                    "file://{}",
                    temp_dir.path().join("cold").to_string_lossy()
                )),
                cold_tier_background_interval_ms: 0,
                ..logs_config(4)
            },
        },
        ctx.runtime_env(),
    )
    .await
    .expect("create the table");
    let mut rng = Rng(20_261_128);
    let mut seen = BTreeMap::new();
    let mut next_ns = 1_764_000_000_000_000_000_i64;
    // No compaction runs until the four flushes are written.
    let held = table.hold_compaction().await;
    // Four flushes of 131,072 rows, each of 16 appends of 8 exports.
    for flush in 0..4 {
        for _ in 0..16 {
            append(&table, exports(&schema, &mut rng, 8, next_ns)).await;
            next_ns += 8_000;
        }
        table
            .checkpoint_inlined_data()
            .await
            .expect("flush the inline rows");
        print_new_files(&format!("inline flush {flush}"), &data_path, &mut seen).await;
    }
    drop(held);
    let (start, cpu_start) = (Instant::now(), process_cpu_time());
    let ran = table.maybe_compact_small_files().await.expect("compaction");
    table
        .drain_in_flight_maintenance()
        .await
        .expect("drain maintenance");
    println!(
        "compaction ran: {ran}, path {:?}, {:.0} ms wall, {:.0} ms CPU",
        table.last_small_file_compact_path(),
        start.elapsed().as_secs_f64() * 1_000.0,
        process_cpu_time().saturating_sub(cpu_start).as_secs_f64() * 1_000.0
    );
    assert_eq!(
        table.last_small_file_compact_path(),
        LastSmallFileCompactPath::Subset
    );
    print_new_files("small-file compaction", &data_path, &mut seen).await;
    let (start, cpu_start) = (Instant::now(), process_cpu_time());
    assert!(
        table.force_full_compaction().await.expect("full rewrite"),
        "the full rewrite must commit"
    );
    println!(
        "full rewrite: {:.0} ms wall, {:.0} ms CPU",
        start.elapsed().as_secs_f64() * 1_000.0,
        process_cpu_time().saturating_sub(cpu_start).as_secs_f64() * 1_000.0
    );
    print_new_files("full rewrite", &data_path, &mut seen).await;
    std::fs::create_dir_all(temp_dir.path().join("cold")).expect("cold dir");
    let promoted = table.promote_warm_to_cold().await;
    println!("move to the cold tier: {promoted:?}");
    print_new_files("cold tier", &temp_dir.path().join("cold"), &mut seen).await;
}

/// The scheme sets the `like` mode writes `body` with.
fn scheme_sets() -> Vec<(&'static str, vortex::file::WriteStrategyBuilder)> {
    use vortex::array::ArrayId;
    use vortex::editions::{ComponentKind, EditionSessionExt};
    use vortex::utils::aliases::hash_set::HashSet;
    use vortex_btrblocks::schemes::string;
    use vortex_btrblocks::{BtrBlocksCompressorBuilder, SchemeExt};
    use vortex_session::VortexSession;

    let permitted: HashSet<ArrayId> = {
        use vortex::VortexSessionDefault;
        VortexSession::default()
            .enabled_component_ids(ComponentKind::Array)
            .into_iter()
            .collect()
    };
    let strategy = |builder: BtrBlocksCompressorBuilder| {
        vortex::file::WriteStrategyBuilder::default()
            .with_btrblocks_builder(builder.retain_allowed_encodings(&permitted))
            .with_data_block_max_bytes(Some(4 << 20))
    };
    let only = |scheme: &'static dyn vortex_btrblocks::Scheme| {
        BtrBlocksCompressorBuilder::empty().with_new_scheme(scheme)
    };
    vec![
        ("zstd (delta tier)", strategy(only(&string::ZstdScheme))),
        (
            "full default",
            strategy(BtrBlocksCompressorBuilder::default()),
        ),
        (
            "default without onpair",
            strategy(
                BtrBlocksCompressorBuilder::default().exclude_schemes([string::OnPairScheme.id()]),
            ),
        ),
        ("fsst only", strategy(only(&string::FSSTScheme))),
        ("onpair only", strategy(only(&string::OnPairScheme))),
    ]
}

/// The CPU time, user and system, this process has used.
fn process_cpu_time() -> Duration {
    // SAFETY: `getrusage` fills the `rusage` it is given and reads nothing else.
    let usage = unsafe {
        let mut usage: libc::rusage = std::mem::zeroed();
        assert_eq!(libc::getrusage(libc::RUSAGE_SELF, &raw mut usage), 0);
        usage
    };
    let time = |value: libc::timeval| {
        Duration::from_secs(u64::try_from(value.tv_sec).expect("non-negative"))
            + Duration::from_micros(u64::try_from(value.tv_usec).expect("non-negative"))
    };
    time(usage.ru_utime) + time(usage.ru_stime)
}

/// The value at quantile `per_mille / 1000` of sorted `values`, or `None` with
/// fewer than ten samples beyond it.
fn quantile(sorted: &[f64], per_mille: usize) -> Option<f64> {
    let beyond = sorted.len() * (1000 - per_mille) / 1000;
    if beyond < 10 {
        return None;
    }
    let index = (sorted.len() * per_mille).div_ceil(1000).saturating_sub(1);
    sorted.get(index).copied()
}

async fn like_scans() {
    use vortex::VortexSessionDefault;
    use vortex::array::stream::ArrayStreamAdapter;
    use vortex::arrow::ArrowSessionExt;
    use vortex::buffer::ByteBufferMut;
    use vortex::file::WriteOptionsSessionExt;

    let rows = env("LOGS_ENCODINGS_ROWS", 1 << 20);
    let reps = env("LOGS_ENCODINGS_REPS", 1_000);
    let temp_dir = tempfile::tempdir().expect("temp dir");
    let schema = schema();
    let body_schema = Arc::new(Schema::new(vec![Field::new("body", DataType::Utf8, true)]));
    let mut rng = Rng(20_261_128);
    let mut batches = Vec::new();
    let mut written = 0;
    while written < rows {
        let batch = exports(&schema, &mut rng, 8, 0);
        written += batch.num_rows();
        batches.push(
            RecordBatch::try_new(
                Arc::clone(&body_schema),
                vec![Arc::clone(batch.column_by_name("body").expect("body"))],
            )
            .expect("body batch"),
        );
    }
    let rows: usize = batches.iter().map(RecordBatch::num_rows).sum();

    // One partition: the time is the scan's decode and match, not the spread of a
    // small file over many cores.
    let partitions = env("LOGS_ENCODINGS_PARTITIONS", 1);
    let ctx = SessionContext::new_with_config(
        datafusion::prelude::SessionConfig::new().with_target_partitions(partitions),
    );
    let mut plans = Vec::new();
    let only = std::env::var("LOGS_ENCODINGS_ONLY").ok();
    for (name, strategy) in scheme_sets()
        .into_iter()
        .filter(|(name, _)| only.as_deref().is_none_or(|only| name.starts_with(only)))
    {
        let session = vortex_session::VortexSession::default();
        let arrow = session.arrow();
        let dtype = arrow.from_arrow_schema(&body_schema).expect("dtype");
        let chunks: Vec<_> = batches
            .iter()
            .map(|batch| arrow.from_arrow_record_batch(batch.clone(), &body_schema))
            .collect();
        drop(arrow);
        let stream = ArrayStreamAdapter::new(dtype, futures::stream::iter(chunks));
        let mut buffer = ByteBufferMut::empty();
        let encode_start = Instant::now();
        session
            .write_options()
            .with_strategy(strategy.build())
            .write(&mut buffer, stream)
            .await
            .expect("write the file");
        let encode = encode_start.elapsed();
        let dir = temp_dir
            .path()
            .join(name.replace(' ', "_").replace(['(', ')'], ""));
        std::fs::create_dir_all(&dir).expect("dir");
        let path = dir.join("body.vortex");
        let bytes = buffer.freeze();
        std::fs::write(&path, bytes.as_ref() as &[u8]).expect("store the file");
        let encodings = column_encodings(&path).await;
        let mut summary: Vec<String> = Vec::new();
        for trees in encodings.values() {
            for (tree, chunks) in trees {
                summary.push(format!("{chunks}x {tree}"));
            }
        }
        let table = format!("t_{}", plans.len());
        ctx.register_listing_table(
            &table,
            format!("file://{}/", dir.to_string_lossy()),
            datafusion::datasource::listing::ListingOptions::new(Arc::new(
                vortex_datafusion::VortexFormat::new(vortex_session::VortexSession::default()),
            ))
            .with_file_extension(".vortex"),
            Some(Arc::clone(&body_schema)),
            None,
        )
        .await
        .expect("register the file");
        let sql = format!("SELECT count(*) FROM {table} WHERE body LIKE '%timeout%'");
        println!(
            "{name}: {} B for {rows} rows ({:.2} B/row), encoded in {:.0} ms; {}",
            bytes.len(),
            bytes.len() as f64 / rows as f64,
            encode.as_secs_f64() * 1_000.0,
            summary.join("; ")
        );
        plans.push((name, sql, Vec::new(), Vec::new()));
    }

    let count = |batches: &[RecordBatch]| -> i64 {
        batches
            .iter()
            .map(|batch| {
                batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<arrow::array::Int64Array>()
                    .expect("count")
                    .value(0)
            })
            .sum()
    };
    let mut expected: Option<i64> = None;
    for round in 0..=reps {
        for (_, sql, walls, cpus) in &mut plans {
            // A physical plan runs once (its scan hands out its files as it reads
            // them), so each round plans the query again, untimed.
            let plan = ctx
                .sql(sql)
                .await
                .expect("plan")
                .create_physical_plan()
                .await
                .expect("physical plan");
            let cpu_start = process_cpu_time();
            let start = Instant::now();
            let result = collect(plan, ctx.task_ctx()).await.expect("run the scan");
            let wall = start.elapsed();
            let cpu = process_cpu_time().saturating_sub(cpu_start);
            let matches = count(&result);
            assert_eq!(*expected.get_or_insert(matches), matches, "{sql}");
            assert!(matches > 0, "{sql} matched nothing");
            // The first round warms the caches and is not counted.
            if round > 0 {
                walls.push(wall.as_secs_f64() * 1e9 / rows as f64);
                cpus.push(cpu.as_secs_f64() * 1e9 / rows as f64);
            }
        }
    }
    let show =
        |value: Option<f64>| value.map_or_else(|| "n/a".to_string(), |ns| format!("{ns:.2}"));
    for (name, _, walls, cpus) in &mut plans {
        let count = expected.unwrap_or_default();
        for (metric, values) in [("wall", &mut *walls), ("cpu", &mut *cpus)] {
            values.sort_by(f64::total_cmp);
            println!(
                "{name} {metric} ns/row: samples={} p90={} p99={} p99.9={} max={} matches={count}",
                values.len(),
                show(quantile(values, 900)),
                show(quantile(values, 990)),
                show(quantile(values, 999)),
                show(values.last().copied()),
            );
        }
    }
}

fn env(name: &str, default: usize) -> usize {
    std::env::var(name)
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(default)
}

fn main() {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .expect("runtime");
    match std::env::var("LOGS_ENCODINGS_MODE").as_deref() {
        Ok("like") => runtime.block_on(like_scans()),
        _ => runtime.block_on(write_paths()),
    }
}
