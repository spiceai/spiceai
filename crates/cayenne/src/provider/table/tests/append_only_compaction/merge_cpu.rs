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

//! Run alone with `cargo test --release -p cayenne --lib small_file_merge_cpu -- --ignored --nocapture`.
//! The same committed inputs feed every pass. Time through the last upload, before publication.

use super::*;
use crate::provider::compaction::Tier;
use arrow::array::{AsArray, StringBuilder, UInt64Array};
use arrow::compute::{cast, concat_batches, take_record_batch};
use datafusion::prelude::{col, lit};
use futures::StreamExt;
use std::time::Instant;
use telemetry::metrics_reader::MetricsReader;
use vortex::VortexSessionDefault;
use vortex::array::VortexSessionExecute;
use vortex::arrow::ExecuteArrowExt;
use vortex::file::OpenOptionsSessionExt;
use vortex_session::VortexSession;

const FILES: usize = 32;
const ROWS_PER_FILE: u64 = 36_864;
const SYNTHETIC_RUNS: u64 = 2 * FILES as u64;
const ROUNDS: usize = 7;

fn logs(schema: &SchemaRef, run: u64) -> RecordBatch {
    let mut scopes = StringBuilder::new();
    let mut bodies = StringBuilder::new();
    let mut severity = StringBuilder::new();
    let mut attributes = StringBuilder::new();
    let mut timestamps =
        TimestampNanosecondArray::builder(usize::try_from(ROWS_PER_FILE).expect("rows"));
    for row in 0..ROWS_PER_FILE {
        // Interleave runs within every tenant so their time ranges overlap.
        let tenant = row % 64;
        // Split each synthetic file by alternating complete tenant cycles.
        let original_row = (2 * (row / 64) + run / FILES as u64) * 64 + tenant;
        let id = original_row * FILES as u64 + run % FILES as u64;
        let trace = hash_index::hash_key_128(&id.to_le_bytes());
        let request = hash_index::hash_key_128(&trace.to_le_bytes());
        let item = hash_index::hash_key_128(&request.to_le_bytes());
        let elapsed = item % 100_000;
        let (status, level) = match trace % 20 {
            0 => (503, "ERROR"),
            1 | 2 => (404, "WARN"),
            _ => (200, "INFO"),
        };
        scopes.append_value(format!("tenant-{tenant:02}"));
        timestamps.append_value(i64::try_from(id * 1_500_000).expect("time within the hour"));
        bodies.append_value(format!(
            "completed GET /api/v1/items/{item:032x} status={status} duration_us={elapsed} request_id={request:032x} trace_id={trace:032x} upstream=inventory"
        ));
        severity.append_value(level);
        // Only the merged head, sorted by tenant, has a majority of rows with zone.
        let zone = if tenant < 16 { r#","zone":"west""# } else { "" };
        let retry = if request.is_multiple_of(5) {
            r#","retry":true"#
        } else {
            ""
        };
        attributes.append_value(format!(
            r#"{{"method":"GET","status":{status},"duration_us":{elapsed},"service":"inventory","host":"node-{}","bytes":{}{zone}{retry}}}"#,
            request % 128, trace % 1_000_000
        ));
    }
    RecordBatch::try_new(
        Arc::clone(schema),
        vec![
            Arc::new(scopes.finish()),
            Arc::new(timestamps.finish()),
            Arc::new(bodies.finish()),
            Arc::new(severity.finish()),
            Arc::new(attributes.finish()),
        ],
    )
    .expect("log batch")
}

fn synthetic_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("scope_name", DataType::Utf8, false),
        Field::new(
            "timestamp",
            DataType::Timestamp(TimeUnit::Nanosecond, None),
            false,
        ),
        Field::new("body", DataType::Utf8, false),
        Field::new("severity_text", DataType::Utf8, false),
        Field::new("attributes", DataType::Utf8, false),
    ]))
}

const HIDDEN: &str = "__cayenne_json_key:";

async fn decode(bytes: Vec<u8>) -> RecordBatch {
    let batch = decode_all(bytes).await;
    let visible = batch
        .schema()
        .fields()
        .iter()
        .enumerate()
        .filter_map(|(i, f)| (!f.name().starts_with(HIDDEN)).then_some(i))
        .collect::<Vec<_>>();
    batch.project(&visible).expect("table columns")
}

async fn decode_all(bytes: Vec<u8>) -> RecordBatch {
    let session = VortexSession::default();
    let file = session
        .open_options()
        .open_buffer(bytes)
        .expect("open logs");
    let stream = file
        .scan()
        .expect("scan logs")
        .into_array_stream()
        .expect("chunks");
    futures::pin_mut!(stream);
    let mut batches = Vec::new();
    while let Some(chunk) = stream.next().await {
        let mut ctx = session.create_execution_ctx();
        let array = chunk
            .expect("log chunk")
            .execute_arrow(None, &mut ctx)
            .expect("decode logs");
        let batch = RecordBatch::from(array.as_struct().clone());
        batches.push(batch);
    }
    let batch = concat_batches(&batches[0].schema(), &batches).expect("logs in file order");
    assert_eq!(batch.num_rows() as u64, file.row_count());
    batch
}

#[expect(
    clippy::cast_precision_loss,
    reason = "Only used for benchmark reporting"
)]
fn number(n: u64) -> f64 {
    n as f64
}

async fn log_table(schema: SchemaRef) -> PlacedTable {
    configured_log_table(
        schema,
        VortexConfig {
            sort_columns: vec!["scope_name".into(), "timestamp".into()],
            ..one_file_per_append()
        },
    )
    .await
}

async fn configured_log_table(schema: SchemaRef, config: VortexConfig) -> PlacedTable {
    PlacedTable::with_partition_key(
        "logs",
        config,
        schema,
        vec![PartitionKeyField {
            name: "hour".into(),
            expression: "date_trunc('hour', timestamp)".into(),
            expr: datafusion::functions::expr_fn::date_trunc(lit("hour"), col("timestamp")),
        }],
    )
    .await
}

const TERMS: [&str; 7] = [
    "error",
    "ERROR",
    "Error",
    "status=503",
    "warn",
    "404",
    "500",
];

#[derive(Default)]
struct Counts {
    rows: i64,
    matches: [i64; TERMS.len()],
}

struct Queries {
    cases: [QueryCase; 2],
    reader: MetricsReader,
}

impl Queries {
    async fn measure(&mut self, table: Arc<CayenneTableProvider>, dataset: &str) {
        for case in &mut self.cases {
            case.measure(&table, dataset, &self.reader).await;
        }
    }
}

fn kept_rows(reader: &MetricsReader) -> u64 {
    use opentelemetry_sdk::metrics::data::{
        AggregatedMetrics, MetricData, ResourceMetrics, ScopeMetrics,
    };
    use opentelemetry_sdk::metrics::reader::MetricReader as _;
    let mut metrics = ResourceMetrics::default();
    reader.collect(&mut metrics).expect("collect open ranges");
    let mut rows = 0;
    for metric in metrics.scope_metrics().flat_map(ScopeMetrics::metrics) {
        if metric.name() == "cayenne_open_row_range_rows_total"
            && let AggregatedMetrics::U64(MetricData::Sum(sum)) = metric.data()
        {
            for point in sum.data_points() {
                if point
                    .attributes()
                    .any(|a| a.key.as_str() == "outcome" && a.value.as_str() == "kept")
                {
                    rows += point.value();
                }
            }
        }
    }
    rows
}

// DataFusion counts an open per byte-range split, including repeated opens of a file.
fn files_opened(plan: &dyn ExecutionPlan) -> usize {
    if let Some(count) = plan.metrics().and_then(|m| m.sum_by_name("files_opened")) {
        return count.as_usize();
    }
    plan.children()
        .iter()
        .map(|p| files_opened(p.as_ref()))
        .sum()
}

// Text decompression calls that a build with a counting Zstd decoder appends to
// VX_COUNT_FILE: frames, values, requested rows, compressed and uncompressed bytes.
fn text_decoded() -> [u64; 6] {
    let mut total = [0; 6];
    if let Some(bytes) = std::env::var_os("VX_COUNT_FILE").and_then(|path| std::fs::read(path).ok())
    {
        for call in bytes.as_chunks::<40>().0 {
            total[0] += 1;
            for (sum, value) in total[1..].iter_mut().zip(call.as_chunks::<8>().0) {
                *sum += u64::from_le_bytes(*value);
            }
        }
    }
    total
}

fn query_only() -> bool {
    std::env::var_os("MERGE_BENCH_QUERY_ONLY").is_some()
}

// Chunk sizes of the text column and the encodings of its first chunk.
async fn describe_text(provider: &CayenneTableProvider, dataset: &str) {
    let listed = list_current(provider).await;
    let (path, _) = &listed.files[0];
    let bytes = provider
        .read_data_file_bytes(&listed.snapshot_id, path)
        .await
        .expect("read file");
    let session = VortexSession::default();
    let file = session.open_options().open_buffer(bytes).expect("open");
    if let Some(dir) = std::env::var_os("MERGE_BENCH_LAYOUT_DIR") {
        std::fs::write(
            std::path::Path::new(&dir).join(format!("{dataset}.txt")),
            file.footer()
                .layout()
                .display_tree_verbose(true)
                .to_string(),
        )
        .expect("write layout");
    }
    let stream = file
        .scan()
        .expect("scan")
        .with_projection(
            vortex::expr::col("body")
                .bind(file.dtype())
                .expect("bind body"),
        )
        .into_array_stream()
        .expect("chunks");
    futures::pin_mut!(stream);
    let mut rows = Vec::new();
    while let Some(chunk) = stream.next().await {
        let chunk = chunk.expect("chunk");
        if rows.is_empty() {
            println!("text {dataset}\n{}", chunk.display_tree_encodings_only());
        }
        rows.push(chunk.len());
    }
    println!(
        "text {dataset} files={} scan_chunks={} rows={:?}",
        listed.files.len(),
        rows.len(),
        &rows[..rows.len().min(12)]
    );
}

struct QueryCase {
    // A tenth of the tenant's time span, and the matches the first data set returned.
    window: Option<[datafusion::scalar::ScalarValue; 2]>,
    later_matches: BTreeMap<&'static str, i64>,
    tenant: &'static str,
    default_cpu: [Option<f64>; 7],
    scope: String,
    term: &'static str,
    rows: i64,
    matches: i64,
}

impl QueryCase {
    // Count directly from the input so all SQL scans have an independent oracle.
    fn observe(counts: &mut BTreeMap<String, Counts>, batch: &RecordBatch) {
        let scopes = batch
            .column_by_name("scope_name")
            .expect("scope")
            .as_string::<i32>();
        let bodies = batch
            .column_by_name("body")
            .expect("body")
            .as_string::<i32>();
        for (scope, body) in scopes.iter().zip(bodies.iter()) {
            let Some(scope) = scope else { continue };
            let count = counts.entry(scope.to_owned()).or_default();
            count.rows += 1;
            if let Some(body) = body {
                for (i, term) in TERMS.iter().enumerate() {
                    count.matches[i] += i64::from(body.contains(term));
                }
            }
        }
    }

    fn from_counts(counts: BTreeMap<String, Counts>) -> [Self; 2] {
        let mut tenants: Vec<_> = counts.into_iter().collect();
        assert!(tenants.len() >= 2, "need two tenants");
        // Stable ties keep the largest tenant and give a distinct lower median.
        tenants.sort_by_key(|(_, c)| c.rows);
        let median = (tenants.len() - 1) / 2;
        let largest = tenants.pop().expect("largest tenant");
        [
            ("largest", largest),
            ("median", tenants.swap_remove(median)),
        ]
        .map(|(tenant, (scope, count))| {
            let (term, matches) = TERMS
                .into_iter()
                .zip(count.matches)
                .find(|(_, n)| *n > 0 && *n < count.rows)
                .expect("selective body substring");
            Self {
                tenant,
                window: None,
                later_matches: BTreeMap::new(),
                default_cpu: [None; 7],
                scope,
                term,
                rows: count.rows,
                matches,
            }
        })
    }

    async fn measure(
        &mut self,
        table: &Arc<CayenneTableProvider>,
        dataset: &str,
        reader: &MetricsReader,
    ) {
        use datafusion::scalar::ScalarValue;
        let ctx = table.create_session_context();
        ctx.register_table("logs", Arc::clone(table) as Arc<dyn TableProvider>)
            .expect("register logs");
        describe_text(table, dataset).await;
        if self.window.is_none() {
            let batches = ctx
                .sql("SELECT min(timestamp), max(timestamp) FROM logs WHERE scope_name = $1")
                .await
                .expect("plan span")
                .with_param_values(vec![ScalarValue::from(self.scope.as_str())])
                .expect("bind scope")
                .collect()
                .await
                .expect("time span");
            let [low, high] = [0, 1]
                .map(|i| ScalarValue::try_from_array(batches[0].column(i), 0).expect("time bound"));
            let number = |v: &ScalarValue| match v.cast_to(&DataType::Int64) {
                Ok(ScalarValue::Int64(Some(v))) => v,
                other => panic!("time bound: {other:?}"),
            };
            let (from, span) = (number(&low), number(&high) - number(&low));
            self.window = Some([from + span * 45 / 100, from + span * 55 / 100].map(|t| {
                ScalarValue::Int64(Some(t))
                    .cast_to(&low.data_type())
                    .expect("window bound")
            }));
        }
        let like = "SELECT count(*) FROM logs WHERE scope_name = $1 AND body LIKE $2";
        let like_window = "SELECT count(*) FROM logs WHERE scope_name = $1 AND body LIKE $2 AND timestamp >= $3 AND timestamp < $4";
        let like_last = "SELECT count(*) FROM logs WHERE scope_name = $1 AND timestamp >= $3 AND timestamp < $4 AND body LIKE $2";
        for (baseline, (kind, sql, expected)) in self.default_cpu.iter_mut().zip([
            ("like", like, self.matches),
            ("like_refill", like, self.matches),
            (
                "scope",
                "SELECT count(*) FROM logs WHERE scope_name = $1",
                self.rows,
            ),
            ("window_refill", like_window, -1),
            ("window_last_refill", like_last, -1),
            (
                "and_refill",
                "SELECT count(*) FROM logs WHERE scope_name = $1 AND body LIKE $2 AND body LIKE '%e%'",
                -1,
            ),
            (
                "or_refill",
                "SELECT count(*) FROM logs WHERE scope_name = $1 AND (body LIKE $2 OR body LIKE '%timeout%')",
                -1,
            ),
        ]) {
            let mut params = vec![ScalarValue::from(self.scope.as_str())];
            if kind != "scope" {
                params.push(ScalarValue::from(format!("%{}%", self.term)));
            }
            if sql.contains("$3") {
                params.extend(self.window.clone().expect("time window"));
            }
            let mut expected = (expected >= 0).then_some(expected).or_else(|| self.later_matches.get(kind).copied());
            let mut decoded = [0; 6];
            let mut wall = [0.0; 20];
            let mut cpu = [0.0; 20];
            let mut before = table.predicate_cache_counters();
            let mut kept_before = 0;
            let mut opens = 0;
            for i in 0..22 {
                if i == 2 {
                    before = table.predicate_cache_counters();
                    kept_before = kept_rows(reader);
                    decoded = text_decoded();
                }
                // A repeated LIKE can reuse matching positions instead of reading text.
                if kind.ends_with("refill") {
                    table.drop_predicate_cache_entries();
                }
                let start_cpu = process_cpu();
                let start = Instant::now();
                let frame = ctx
                    .sql(sql)
                    .await
                    .expect("plan count")
                    .with_param_values(params.clone())
                    .expect("bind filters");
                let task = Arc::new(frame.task_ctx());
                let plan = frame.create_physical_plan().await.expect("plan scan");
                let batches = datafusion::physical_plan::collect(Arc::clone(&plan), task)
                    .await
                    .expect("scan logs");
                let elapsed = start.elapsed().as_secs_f64();
                let used = process_cpu() - start_cpu;
                assert_eq!(batches.len(), 1);
                let result = batches[0]
                    .column(0)
                    .as_primitive::<arrow::datatypes::Int64Type>();
                let expected = *expected.get_or_insert(result.value(0));
                assert_eq!(result, &Int64Array::from(vec![expected]));
                if i >= 2 {
                    wall[i - 2] = elapsed * 1e3;
                    cpu[i - 2] = used * 1e3;
                    opens += files_opened(plan.as_ref());
                }
            }
            let after = table.predicate_cache_counters();
            let hits = after.hits - before.hits;
            let reused = after.rows_reused - before.rows_reused;
            let now = text_decoded();
            let expected = expected.expect("counted");
            self.later_matches.insert(kind, expected);
            if kind.ends_with("refill") {
                assert_eq!((hits, reused), (0, 0));
            }
            let [calls, frames, values, asked, packed, text] =
                std::array::from_fn(|i| number(now[i] - decoded[i]) / 20.0);
            let mut sorted = cpu;
            sorted.sort_by(f64::total_cmp);
            println!(
                "decode {dataset} {kind} tenant={} calls={calls} frames={frames} values={values} asked_rows={asked} packed_bytes={packed} text_bytes={text} cpu_median_ms={:.3}",
                self.tenant,
                f64::midpoint(sorted[9], sorted[10])
            );
            let mean = cpu.iter().sum::<f64>() / 20.0;
            if dataset == "Default" {
                *baseline = Some(mean);
            }
            let ratio = mean / baseline.expect("Default measured first");
            let kept = kept_rows(reader) - kept_before;
            assert!(
                opens > 0 && kept > 0,
                "missing scan metrics for {dataset} {kind}"
            );
            println!(
                "query {dataset} {kind} term={} count={expected} n=20 hits={hits} reused={reused} wall_mean_ms={:.6} wall_max_ms={:.6} cpu_mean_ms={mean:.6} cpu_max_ms={:.6} tenant={} cpu_vs_default={ratio:.6} file_split_opens={:.2} open_rows_kept={:.2}",
                self.term,
                wall.iter().sum::<f64>() / 20.0,
                wall.into_iter().fold(0.0, f64::max),
                cpu.into_iter().fold(0.0, f64::max),
                self.tenant,
                number(opens as u64) / 20.0,
                number(kept) / 20.0
            );
        }
    }
}

// Publish only the mid-size files in an isolated table so SQL uses the normal
// catalog and scan without replacing the small files shared across rounds.
async fn query_table(
    writer: &CayenneTableProvider,
    mid: &str,
    files: &[SnapshotFile],
) -> Arc<CayenneTableProvider> {
    let table = log_table(writer.table_schema()).await.provider;
    let snapshot = table.get_current_snapshot_id();
    let prefix = table
        .data_files_prefix(&snapshot)
        .expect("prefix")
        .expect("placed table");
    let store = &table.require_object_store().expect("table store").store;
    let mut records = files.to_vec();
    for file in &mut records {
        let bytes = writer
            .read_data_file_bytes(mid, &file.file_path)
            .await
            .expect("mid-size file");
        let path = CayenneTableProvider::manifest_file_location(&prefix, &file.file_path);
        file.e_tag = store
            .put(&path, bytes.into())
            .await
            .expect("publish file")
            .e_tag;
        table.table_id().clone_into(&mut file.table_id);
        file.snapshot_id.clone_from(&snapshot);
    }
    table
        .catalog()
        .upsert_current_snapshot_files(table.table_id(), &snapshot, &records)
        .await
        .expect("publish mid-size files");
    table.publish_current_snapshot_files_changed().await;
    assert_eq!(list_current(&table).await.files.len(), files.len());
    Arc::new(table)
}

fn table_batch(batch: &RecordBatch, schema: &SchemaRef) -> RecordBatch {
    let columns = batch
        .columns()
        .iter()
        .zip(schema.fields())
        .map(|(array, field)| cast(array, field.data_type()).expect("cast to table type"))
        .collect();
    RecordBatch::try_new(Arc::clone(schema), columns).expect("log run")
}

// Append one group at a time without a sort key. Read back each file to catch
// a writer splitting the group or changing the order of its sorted runs.
async fn joined_table(source: &CayenneTableProvider, listed: &Listed) -> Arc<CayenneTableProvider> {
    let schema = source.table_schema();
    let table = configured_log_table(
        Arc::clone(&schema),
        VortexConfig {
            stream_publish_interval_ms: 0,
            write_concurrency: Some(1),
            target_vortex_file_size_mb: 2048,
            ..one_file_per_append()
        },
    )
    .await
    .provider;
    let guard = table.compaction_lock.write().await;
    let mut previous = Vec::new();
    for group in listed.files.as_chunks::<FILES>().0 {
        let mut batches = Vec::with_capacity(FILES);
        for (path, _) in group {
            let bytes = source
                .read_data_file_bytes(&listed.snapshot_id, path)
                .await
                .expect("small file");
            batches.push(table_batch(&decode(bytes).await, &schema));
        }
        let joined = concat_batches(&schema, &batches).expect("join sorted runs");
        drop(batches);
        insert_batch(&table, joined.clone()).await;
        let current = list_current(&table).await;
        assert_eq!(current.files.len(), previous.len() + 1);
        let (path, size) = current
            .files
            .iter()
            .find(|&f| !previous.contains(f))
            .expect("joined file");
        let bytes = table
            .read_data_file_bytes(&current.snapshot_id, path)
            .await
            .expect("read joined file");
        assert!(
            table_batch(&decode(bytes).await, &schema) == joined,
            "joined rows changed order"
        );
        println!(
            "joined runs={FILES} rows={} bytes={size}",
            joined.num_rows()
        );
        previous = current.files;
    }
    release_compaction_quiet(&table, guard).await;
    Arc::new(table)
}

async fn inputs() -> (PlacedTable, usize, u64, bool, [QueryCase; 2]) {
    let real = if let Some(path) = std::env::var_os("MERGE_BENCH_LOG_FILE") {
        let bytes = tokio::fs::read(path).await.expect("read log file");
        let len = bytes.len() as u64;
        let batch = decode(bytes).await;
        println!(
            "source bytes={len} bytes/row={:.2} decoded_schema={}",
            number(len) / number(batch.num_rows() as u64),
            batch.schema()
        );
        Some(batch)
    } else {
        None
    };
    let schema = real.as_ref().map_or_else(synthetic_schema, |batch| {
        Arc::new(Schema::new(
            batch
                .schema()
                .fields()
                .iter()
                .map(|field| {
                    if matches!(field.data_type(), DataType::Utf8View | DataType::LargeUtf8) {
                        Arc::new(field.as_ref().clone().with_data_type(DataType::Utf8))
                    } else {
                        Arc::clone(field)
                    }
                })
                .collect::<Vec<_>>(),
        ))
    });
    let rows = real
        .as_ref()
        .map_or(ROWS_PER_FILE * SYNTHETIC_RUNS, |b| b.num_rows() as u64);
    let groups = (2..=8)
        .min_by_key(|g| (rows / ((g * FILES) as u64)).abs_diff(47_000))
        .expect("group count");
    let runs = groups * FILES;
    assert!(rows >= runs as u64);
    println!(
        "table_schema={schema} rows={rows} groups={groups} runs={runs} rows/run={}",
        rows / runs as u64
    );

    let placed = log_table(Arc::clone(&schema)).await;
    let mut counts = BTreeMap::new();
    // Appends can schedule their own merge even with the periodic worker idle.
    let guard = placed.provider.compaction_lock.write().await;
    let mut ingest_cpu = 0.0;
    for run in 0..runs {
        let batch = if let Some(data) = &real {
            let indices = UInt64Array::from_iter_values((run as u64..rows).step_by(runs));
            let run = take_record_batch(data, &indices).expect("round-robin run");
            table_batch(&run, &schema)
        } else {
            logs(&schema, run as u64)
        };
        QueryCase::observe(&mut counts, &batch);
        let start = process_cpu();
        insert_batch(&placed.provider, batch).await;
        ingest_cpu += process_cpu() - start;
    }
    println!("ingest cpu_s={ingest_cpu:.3} runs={runs}");

    release_compaction_quiet(&placed.provider, guard).await;
    (
        placed,
        runs,
        rows,
        real.is_some(),
        QueryCase::from_counts(counts),
    )
}

fn process_cpu() -> f64 {
    let mut usage = std::mem::MaybeUninit::<libc::rusage>::uninit();
    // SAFETY: RUSAGE_SELF fills the entire rusage on success.
    let usage = unsafe {
        assert_eq!(libc::getrusage(libc::RUSAGE_SELF, usage.as_mut_ptr()), 0);
        usage.assume_init()
    };
    let seconds = |t: libc::timeval| {
        Duration::new(
            u64::try_from(t.tv_sec).expect("seconds"),
            u32::try_from(t.tv_usec).expect("micros") * 1000,
        )
        .as_secs_f64()
    };
    seconds(usage.ru_utime) + seconds(usage.ru_stime)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Arm {
    Default,
    NoJsonKeys,
    StringViews,
    LightFirst,
    ReuseKeys,
    LightFirstReuseKeys,
}

async fn check_files(
    provider: &CayenneTableProvider,
    snapshot: &str,
    files: &[(String, u64)],
    keys: Option<usize>,
) -> u64 {
    use json_shred::JsonAnswer::{Int, Str};
    let expected = [
        ("method", Str),
        ("status", Int),
        ("duration_us", Int),
        ("service", Str),
        ("host", Str),
        ("bytes", Int),
        ("zone", Str),
    ];
    let session = VortexSession::default();
    let mut rows = 0;
    for (name, size) in files {
        let bytes = provider
            .read_data_file_bytes(snapshot, name)
            .await
            .expect("read Vortex file");
        assert_eq!(bytes.len() as u64, *size);
        let file = session
            .open_options()
            .open_buffer(bytes)
            .expect("open Vortex file");
        rows += file.row_count();
        let fields = file.dtype().as_struct_fields();
        let stored = fields
            .names()
            .iter()
            .filter(|name| {
                let name: &str = name.as_ref();
                name.starts_with(HIDDEN)
                    && name
                        .split(':')
                        .nth(2)
                        .is_some_and(|s| s.parse::<usize>().is_ok())
            })
            .count();
        if let Some(keys) = keys {
            assert_eq!(stored, keys);
            assert_eq!(
                fields.nfields(),
                provider.table_schema().fields().len() + keys * 2
            );
        }
        if keys.is_none() || keys == Some(0) {
            println!(
                "file rows={} bytes={size} stored_keys={stored} tier={:?}",
                file.row_count(),
                Tier::classify(*size, &provider.context.compaction_picker_config().tiers)
            );
        }
        for field in provider.table_schema().fields() {
            assert!(fields.find(field.name()).is_some(), "{}", field.name());
        }
        for &(key, answer) in &expected[..keys.unwrap_or_default()] {
            let text = json_shred::hidden_column_name("attributes", key);
            let typed = json_shred::hidden_answer_column_name("attributes", key, answer);
            assert!(fields.find(&text).is_some(), "{text}");
            assert!(fields.find(&typed).is_some(), "{typed}");
        }
    }
    rows
}

async fn check_merge_plan(
    provider: &CayenneTableProvider,
    snapshot: &str,
    files: &CapturedSnapshotFiles,
) {
    let ordering = SortedScanOrdering::Runs {
        order: provider
            .sorted_file_order(&provider.table_schema())
            .expect("sort order"),
        max_partitions: crate::provider::sorted_runs::MAX_REWRITE_SORTED_RUNS,
    };
    let state = provider.create_compaction_session_context().state();
    let carried = if provider.merge_reuse_json_keys {
        let cache = state.runtime_env().cache_manager.get_file_metadata_cache();
        let hits = files
            .files
            .iter()
            .filter(|file| {
                let meta = &file.object_meta;
                cache.get(&meta.location).is_some_and(|entry| {
                    entry.is_valid_for(meta)
                        && entry
                            .file_metadata
                            .as_any()
                            .is::<vortex_datafusion::CachedVortexMetadata>()
                })
            })
            .count();
        let carried = provider
            .merge_json_keys(&state, files)
            .await
            .expect("read input keys");
        println!(
            "carried={} cached_footers={hits}/{}",
            carried.len(),
            files.files.len()
        );
        assert!(!carried.is_empty(), "benchmark requires reuse");
        carried
    } else {
        Vec::new()
    };
    let (plans, _, _) = provider
        .plan_subset_merge_groups(
            &state,
            snapshot,
            &ordering,
            &provider.subset_rewrite_order(),
            std::slice::from_ref(files),
            &carried,
        )
        .await
        .expect("plan the merge");
    let expected = if provider.merge_string_views {
        DataType::Utf8View
    } else {
        DataType::Utf8
    };
    for name in ["body", "scope_name"] {
        assert_eq!(
            plans[0]
                .schema()
                .field_with_name(name)
                .expect("log field")
                .data_type(),
            &expected
        );
    }
    assert_eq!(plans[0].name(), "SortPreservingMergeExec");
    assert!(
        !plan_sorts(&plans[0]),
        "every input must already be a sorted run"
    );
}

struct Group {
    files: CapturedSnapshotFiles,
    rows: u64,
}

#[derive(Clone, Copy, Default)]
struct Sample {
    cpu: f64,
    wall: f64,
    input: u64,
    output: u64,
    peak_reserved: usize,
}

impl Sample {
    fn per_mb(self) -> f64 {
        self.cpu * 1e6 / number(self.input)
    }
}

async fn merge(
    writer: &CayenneTableProvider,
    tier: Tier,
    source: &str,
    output: &str,
    groups: &[Group],
    keys: Option<usize>,
    mut compare: Option<&mut Option<RecordBatch>>,
) -> Sample {
    let mut sample = Sample::default();
    let mut rows = 0;
    for (index, group) in groups.iter().enumerate() {
        check_merge_plan(writer, source, &group.files).await;
        let bytes = group.files.files.iter().map(|f| f.object_meta.size).sum();
        let pass = SubsetEncode {
            tier,
            picked_files: group.files.clone(),
            picked_bytes: bytes,
            picked_row_count: Some(group.rows),
            positions_applied: 0,
            layout: None,
            scan_snapshot_id: source,
            new_snapshot_id: output,
        };
        let reads = writer.json_key_stored_reads();
        let runtime = writer.create_compaction_session_context().runtime_env();
        let mut tick = tokio::time::interval(Duration::from_millis(10));
        let start_cpu = process_cpu();
        let start = Instant::now();
        let encode = writer.encode_subset_rewrite(pass);
        tokio::pin!(encode);
        let result = loop {
            tokio::select! {
                result = &mut encode => break result.expect("merge"),
                _ = tick.tick() => sample.peak_reserved = sample.peak_reserved.max(runtime.memory_pool.reserved()),
            }
        };
        sample.wall += start.elapsed().as_secs_f64();
        sample.cpu += process_cpu() - start_cpu;
        if writer.merge_reuse_json_keys {
            assert!(
                writer.json_key_stored_reads() > reads,
                "merge must read stored keys"
            );
        }
        sample.input += bytes;
        assert_eq!(result.rows_written, group.rows);
        if tier == Tier::Small {
            assert_eq!(
                writer.uncommitted_files.files(output).len(),
                index + 1,
                "one output per first merge"
            );
        }
        if let Some(reference) = compare.take() {
            let name = &writer.uncommitted_files.files(output)[0].0;
            let batch = decode(
                writer
                    .read_data_file_bytes(output, name)
                    .await
                    .expect("first group"),
            )
            .await;
            assert_eq!(batch.num_rows() as u64, group.rows);
            if writer.merge_string_views || writer.merge_reuse_json_keys {
                let baseline = reference.as_ref().expect("Default runs first");
                assert!(baseline == &batch, "decoded rows must match in order");
                println!(
                    "views={} reuse={} light={} equals Default in order: {} rows",
                    writer.merge_string_views,
                    writer.merge_reuse_json_keys,
                    writer.light_first_merge,
                    batch.num_rows()
                );
            } else {
                *reference = Some(batch);
            }
        }
        rows += group.rows;
    }
    let files = writer.uncommitted_files.files(output);

    assert_eq!(check_files(writer, output, &files, keys).await, rows);
    sample.output = files.iter().map(|(_, size)| size).sum();
    sample
}

async fn run_arm(
    provider: &CayenneTableProvider,
    source: &str,
    groups: &[Group],
    real: bool,
    arm: Arm,
    compare: Option<&mut Option<RecordBatch>>,
    mut query: Option<&mut Queries>,
) -> [Sample; 2] {
    let mut writer = provider.clone_for_write();
    writer.merge_string_views = arm == Arm::StringViews;
    writer.light_first_merge = matches!(arm, Arm::LightFirst | Arm::LightFirstReuseKeys);
    writer.merge_reuse_json_keys = matches!(arm, Arm::ReuseKeys | Arm::LightFirstReuseKeys);
    writer.test_skip_json_shred = arm == Arm::NoJsonKeys;
    let keys = if writer.test_skip_json_shred {
        Some(0)
    } else {
        (!real).then_some(if writer.merge_reuse_json_keys { 6 } else { 7 })
    };
    let mid = uuid::Uuid::now_v7().to_string();
    let last = uuid::Uuid::now_v7().to_string();
    let first = merge(&writer, Tier::Small, source, &mid, groups, keys, compare).await;

    // Use the writer's actual file records so the second scan sees sorted runs.
    let manifest = writer
        .uniform_snapshot_manifest_rows(&mid, 0, 0)
        .await
        .expect("first merge records");
    if let Some(query) = query.as_deref_mut() {
        let table = query_table(&writer, &mid, &manifest).await;
        query.measure(table, &format!("{arm:?}")).await;
    }
    let prefix = writer
        .data_files_prefix(&mid)
        .expect("data prefix")
        .expect("placed table");
    let inputs = CayenneTableProvider::manifest_files_as_partitioned_files(
        &prefix,
        manifest,
        writer.check_file_etags,
    );
    assert_eq!(inputs.len(), groups.len());
    assert!(inputs.iter().all(|f| file_partition_tags(f).is_some()));
    let final_group = Group {
        files: groups[0].files.narrowed_to(inputs),
        rows: groups.iter().map(|g| g.rows).sum(),
    };
    let second = merge(&writer, Tier::Mid, &mid, &last, &[final_group], keys, None).await;
    assert_eq!(second.input, first.output);
    if query_only()
        && arm == Arm::Default
        && let Some(query) = query
    {
        let manifest = writer
            .uniform_snapshot_manifest_rows(&last, 0, 0)
            .await
            .expect("last merge records");
        let table = query_table(&writer, &last, &manifest).await;
        query.measure(table, "Final").await;
    }
    for snapshot in [&mid, &last] {
        writer
            .discard_uncommitted_snapshot(snapshot)
            .await
            .expect("release output");
    }
    [first, second]
}

fn median(mut values: [f64; ROUNDS]) -> f64 {
    values.sort_by(f64::total_cmp);
    values[ROUNDS / 2]
}

fn spread(values: [f64; ROUNDS]) -> String {
    let mean = values.iter().sum::<f64>() / number(ROUNDS as u64);
    let min = values.into_iter().fold(f64::INFINITY, f64::min);
    let max = values.into_iter().fold(0.0, f64::max);
    format!("{:.6} {mean:.6} [{min:.6}, {max:.6}]", median(values))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "release benchmark using process-wide CPU time"]
async fn small_file_merge_cpu() {
    let (placed, runs, rows, real, cases) = inputs().await;
    let reader = MetricsReader::new_cumulative();
    opentelemetry::global::set_meter_provider(
        opentelemetry_sdk::metrics::SdkMeterProvider::builder()
            .with_reader(reader.clone())
            .build(),
    );
    let mut query = Queries { cases, reader };
    let small = Arc::new(placed.provider);
    let provider = small.as_ref();
    println!(
        "light_level={} full_level={}",
        crate::provider::delta_encoding::AUTO_LIGHT_LEVEL,
        crate::provider::delta_encoding::FULL_LEVEL
    );
    let listed = list_current(provider).await;
    assert_eq!(listed.files.len(), runs);
    assert!(provider.passes_stay_within_one_merge());
    provider.test_merge_groups.store(1, Ordering::Release);
    provider
        .context
        .test_wide_last_merge
        .store(true, Ordering::Release);
    assert!(
        provider
            .context
            .compaction_picker_config()
            .tiers
            .wide_last_merge
    );
    println!(
        "forced tiers={:?}",
        provider.context.compaction_picker_config().tiers
    );
    let mut groups = Vec::new();
    for batch in listed.files.as_chunks::<FILES>().0 {
        let pick = whole_set(batch);
        let (files, _, shapes) = provider
            .committed_rows_named(&listed.snapshot_id, &pick.paths, &[])
            .await
            .expect("capture files")
            .expect("all files committed");
        assert_eq!(files.files.len(), FILES);
        assert!(files.files.iter().all(|f| file_partition_tags(f).is_some()));
        let count = check_files(provider, &listed.snapshot_id, batch, (!real).then_some(6)).await;
        let mut recorded = 0;
        for shape in shapes.expect("committed file shapes") {
            let (n, _) = shape.expect("committed row count");
            assert!((rows / runs as u64..=rows.div_ceil(runs as u64)).contains(&n));
            recorded += n;
        }
        assert_eq!(count, recorded);
        groups.push(Group { files, rows: count });
    }
    assert_eq!(groups.iter().map(|g| g.rows).sum::<u64>(), rows);
    let bytes = whole_set(&listed.files).total_bytes;
    println!(
        "input files={runs} rows={rows} bytes={bytes} bytes/row={:.2}",
        number(bytes) / number(rows)
    );
    let millions = number(rows) / 1e6;
    let arms = [
        Arm::Default,
        Arm::NoJsonKeys,
        Arm::StringViews,
        Arm::LightFirst,
        Arm::ReuseKeys,
        Arm::LightFirstReuseKeys,
    ];
    let mut samples = [arms.map(|_| [Sample::default(); 2]); ROUNDS];
    let mut reference = None;
    for (round, results) in samples.iter_mut().enumerate() {
        for offset in 0..arms.len() {
            let index = (round + offset) % arms.len();
            let arm = arms[index];
            if query_only() && (round > 0 || !matches!(arm, Arm::Default | Arm::LightFirst)) {
                continue;
            }
            println!("merging {arm:?} round={}", round + 1);
            let compare = (round == 0
                && matches!(
                    arm,
                    Arm::Default | Arm::StringViews | Arm::ReuseKeys | Arm::LightFirstReuseKeys
                ))
            .then_some(&mut reference);
            let sql =
                (round == 0 && matches!(arm, Arm::Default | Arm::LightFirst)).then_some(&mut query);
            results[index] = run_arm(
                provider,
                &listed.snapshot_id,
                &groups,
                real,
                arm,
                compare,
                sql,
            )
            .await;
            if round == 0 && arm == Arm::Default {
                // The merge writes to a private snapshot. The inputs are still unmerged.
                query.measure(Arc::clone(&small), "Small").await;
                if !query_only() {
                    query
                        .measure(joined_table(provider, &listed).await, "Joined")
                        .await;
                }
            }
            if round == 0 && arm == Arm::LightFirstReuseKeys {
                reference = None;
            }
            for (stage, s) in results[index].iter().enumerate() {
                println!(
                    "round={} {arm:?} stage={} input={} output={} wall_s={:.6} cpu_s={:.6} cpu_s/MB={:.9} cpu_s/Mrows={:.6} peak_reserved_bytes={} plan=SortPreservingMergeExec",
                    round + 1,
                    stage + 1,
                    s.input,
                    s.output,
                    s.wall,
                    s.cpu,
                    s.per_mb(),
                    s.cpu / millions,
                    s.peak_reserved
                );
            }
        }
    }
    if query_only() {
        return;
    }
    println!("median mean [min, max], n={ROUNDS}, MB=1000000 bytes");
    let total = |i: usize| samples.map(|r| r[i][0].cpu + r[i][1].cpu);
    for (index, arm) in arms.into_iter().enumerate() {
        for stage in 0..2 {
            let runs = samples.map(|round| round[index][stage]);
            println!(
                "{arm:?} stage={} input={} output={} wall_s={} cpu_s={} cpu_s/MB={} cpu_s/Mrows={}",
                stage + 1,
                spread(runs.map(|s| number(s.input))),
                spread(runs.map(|s| number(s.output))),
                spread(runs.map(|s| s.wall)),
                spread(runs.map(|s| s.cpu)),
                spread(runs.map(Sample::per_mb)),
                spread(runs.map(|s| s.cpu / millions))
            );
        }
        let delta = 100.0 * (median(total(index)) / median(total(0)) - 1.0);
        println!(
            "{arm:?} total_cpu_s={} cpu_delta={delta:+.2}%",
            spread(total(index))
        );
    }
}

async fn json_results(table: Arc<dyn TableProvider>, rewrite: bool) -> RecordBatch {
    use datafusion::execution::session_state::SessionStateBuilder;

    let mut builder = SessionStateBuilder::new().with_default_features();
    if rewrite {
        builder = builder.with_optimizer_rule(Arc::new(json_shred::CayenneJsonKeyRewrite::new()));
    }
    let mut state = builder.build();
    datafusion_functions_json::register_all(&mut state).expect("register JSON functions");
    let ctx = SessionContext::new_with_state(state);
    ctx.register_table("logs", table).expect("register logs");
    let batches = ctx
        .sql(
            r#"SELECT timestamp, json_get_int("Doc", 'Key') AS i,
        json_get_str("Doc", 'Key') AS s, json_get_bool("Doc", 'Flag') AS b,
        json_get_float("Doc", 'Rate') AS f, json_get_str("Doc", 'Tag') AS tag,
        json_get_int("Doc", 'Key', 'nested') AS n
        FROM logs ORDER BY timestamp"#,
        )
        .await
        .expect("plan JSON query")
        .collect()
        .await
        .expect("read JSON results");
    concat_batches(&batches[0].schema(), &batches).expect("query rows")
}

fn check_hidden(batch: &RecordBatch, expected: &RecordBatch, case: usize) {
    use json_shred::{JsonAnswer, hidden_answer_column_name, hidden_column_name, top_level_value};

    let docs = cast(batch.column(2), &DataType::Utf8).expect("documents");
    let mut checked = 0;
    for key in ["Key", "Flag", "Rate", "Tag"] {
        if let Some(text) = batch.column_by_name(&hidden_column_name("Doc", key)) {
            let values = StringArray::from_iter(
                docs.as_string::<i32>()
                    .iter()
                    .map(|doc| doc.and_then(|doc| top_level_value(doc, key))),
            );
            assert_eq!(
                cast(text, &DataType::Utf8)
                    .expect("stored text")
                    .as_string::<i32>(),
                &values,
                "case {case}, key {key}"
            );
            checked += 1;
        }
    }
    for (key, answer, index) in [
        ("Key", JsonAnswer::Int, 1),
        ("Key", JsonAnswer::Str, 2),
        ("Flag", JsonAnswer::Bool, 3),
        ("Rate", JsonAnswer::Float, 4),
        ("Tag", JsonAnswer::Str, 5),
    ] {
        let name = hidden_answer_column_name("Doc", key, answer);
        if let Some(typed) = batch.column_by_name(&name) {
            let result = expected.column(index);
            assert_eq!(
                &cast(typed, result.data_type()).expect("stored answer"),
                result,
                "case {case}, {name}"
            );
            checked += 1;
        }
    }
    assert_eq!(
        checked + 3,
        batch.num_columns(),
        "case {case}, unchecked columns"
    );
    assert!(checked > 0);
}

async fn check_key_reuse(case: usize, first: Vec<Option<&str>>, second: Vec<Option<&str>>) {
    let schema = Arc::new(Schema::new(vec![
        Field::new("scope_name", DataType::Utf8, false),
        Field::new(
            "timestamp",
            DataType::Timestamp(TimeUnit::Nanosecond, None),
            false,
        ),
        Field::new("Doc", DataType::Utf8, true),
    ]));
    let provider = log_table(Arc::clone(&schema)).await.provider;
    let guard = provider.compaction_lock.write().await;
    let mut rows = 0_i64;
    let mut inputs = Vec::new();
    for docs in [first, second] {
        let end = rows + i64::try_from(docs.len()).expect("file rows");
        let input = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(StringArray::from(vec!["same"; docs.len()])),
                Arc::new(TimestampNanosecondArray::from_iter_values(rows..end)),
                Arc::new(StringArray::from(docs)),
            ],
        )
        .expect("input");
        rows = end;
        insert_batch(&provider, input.clone()).await;
        inputs.push(input);
    }
    release_compaction_quiet(&provider, guard).await;
    let listed = list_current(&provider).await;
    assert_eq!(listed.files.len(), 2);
    let pick = whole_set(&listed.files);
    let (files, _, _) = provider
        .committed_rows_named(&listed.snapshot_id, &pick.paths, &[])
        .await
        .expect("capture")
        .expect("committed inputs");
    let original = concat_batches(&schema, &inputs).expect("ordered input");
    let oracle = Arc::new(
        datafusion::datasource::MemTable::try_new(Arc::clone(&schema), vec![inputs])
            .expect("oracle"),
    );
    let expected = json_results(oracle, false).await;
    assert_eq!(expected.num_rows(), original.num_rows());
    for reuse in [false, true] {
        let mut writer = provider.clone_for_write();
        writer.merge_reuse_json_keys = reuse;
        let output = uuid::Uuid::now_v7().to_string();
        let before = writer.json_key_stored_reads();
        let answers = writer.json_key_stored_answer_reads();
        writer
            .encode_subset_rewrite(SubsetEncode {
                tier: Tier::Small,
                picked_files: files.clone(),
                picked_bytes: pick.total_bytes,
                picked_row_count: Some(original.num_rows() as u64),
                positions_applied: 0,
                layout: None,
                scan_snapshot_id: &listed.snapshot_id,
                new_snapshot_id: &output,
            })
            .await
            .expect("merge");
        let reused = reuse && case != 5;
        assert_eq!(
            writer.json_key_stored_reads() > before,
            reused,
            "case {case}, text reads"
        );
        assert_eq!(
            writer.json_key_stored_answer_reads() > answers,
            reused,
            "case {case}, answer reads"
        );
        let records = writer
            .uniform_snapshot_manifest_rows(&output, 0, 0)
            .await
            .expect("merge records");
        assert_eq!(records.len(), 1);
        let batch = decode_all(
            writer
                .read_data_file_bytes(&output, &records[0].file_path)
                .await
                .expect("merged file"),
        )
        .await;
        assert_eq!(
            table_batch(&batch, &schema),
            original,
            "case {case}, table rows"
        );
        check_hidden(&batch, &expected, case);
        if reused {
            let key =
                json_shred::hidden_answer_column_name("Doc", "Key", json_shred::JsonAnswer::Int);
            assert!(
                batch.column_by_name(&key).is_some(),
                "case {case}, carried integer answer"
            );
        }
        let table = query_table(&writer, &output, &records).await;
        let results = json_results(Arc::clone(&table) as Arc<dyn TableProvider>, true).await;
        assert_eq!(results, expected, "case {case}, JSON query");
        assert!(
            table.json_key_stored_reads() > 0,
            "case {case}, query reads"
        );
    }
}

#[tokio::test]
async fn merge_reuse_json_keys_matches_recomputation() {
    let all = Some(r#"{"Key":1,"Flag":true,"Rate":2.5,"Tag":"a"}"#);
    let key = Some(r#"{"Key":42}"#);
    check_key_reuse(1, vec![all; 12], vec![all; 4]).await;
    // The second file has a real value for a key too rare for it to store.
    check_key_reuse(
        2,
        vec![key; 12],
        vec![key, Some("{}"), Some("{}"), Some("{}")],
    )
    .await;
    check_key_reuse(3, vec![key; 12], vec![Some(r#"{"Key":"17"}"#); 4]).await;
    let mut edge = vec![key; 64];
    edge.extend([
        Some(r#"{"Key":null}"#),
        Some(r#"{"Key":{"nested":3}}"#),
        Some(r#"{"Key":4,"Key":5}"#),
        Some(r#"{"Key":[1,oops]}"#),
        Some("{bad"),
        Some("[]"),
        None,
    ]);
    check_key_reuse(4, vec![key; 12], edge).await;
    check_key_reuse(5, vec![all; 12], vec![key; 4]).await;
}
