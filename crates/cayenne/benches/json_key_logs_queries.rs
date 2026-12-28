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

//! Logs queries over JSON columns, and the writes that store their key columns,
//! as one build of Cayenne runs them: for comparing two builds, run alternately
//! sample by sample.
//!
//! The table holds logs-like rows with a `severity_text` and a `service_name`
//! column (the service the row's resource attributes name; NULL in 2% of rows)
//! and an `attributes` and a `resource_attributes` JSON column. Uses only APIs every
//! build with stored JSON key columns has, so the same file runs against an
//! older build. Each mode prints the encoding trees of the columns of the files
//! it writes (the load; a flush; a compaction's output).
//!
//! - `JSON_KEY_BENCH=queries` (the default): writes `JSON_KEY_ROWS` rows (default
//!   4,194,304) in one append (`JSON_KEY_LOAD=overwrite`: one overwrite, which
//!   encodes as a compaction does), uncompacted, then runs seven queries
//!   `JSON_KEY_SAMPLES` times each (default 10,000), in a session with
//!   `CayenneJsonKeyRewrite`: paths by status code, logs per pod, the 99th
//!   percentile duration, the 99th percentile duration of each service, the
//!   count of errors, which reads no JSON column, and, grouping on the
//!   `service_name` column, the logs of each service and the 99th percentile
//!   duration of each.
//!   Reports P99, P99.9, max and min of each query's wall time and process CPU
//!   time (every thread) with the sample count (`JSON_KEY_ONLY` runs only the
//!   queries whose names start with it), a hash of
//!   each query's rows (exact aggregates for the percentile, whose approximation
//!   may merge in any order), whether the plan reads answer columns, and, planned
//!   again once the query has run, the types each of its aggregates groups on and
//!   whether any groups on a dictionary.
//! - `JSON_KEY_BENCH=writes`: `JSON_KEY_SAMPLES` (default 1,000) inline flushes
//!   of 32,768 rows, each preceded by the inline appends it flushes, on tables
//!   renewed every 100 flushes; then as many samples of four appends of 16,384
//!   rows to a new table whose compaction trigger they reach, and that compaction.
//!   Reports P99, P99.9 and max of wall time and of process CPU time (user and
//!   system, every thread) per flush and per appends-and-compaction, and the
//!   bytes of the files each writes. `JSON_KEY_WRITES=flushes` runs only the
//!   flushes, `JSON_KEY_WRITES=compactions` only the appends and compactions.
//!
//! Builds compare sample by sample when each runs as its own process and they
//! take turns in a ring: `JSON_KEY_TURN_IN` names this process's FIFO (`mkfifo`)
//! and `JSON_KEY_TURN_OUT` the next one's; each sample waits for a byte on its in
//! and writes one to its out when done, and the process started with
//! `JSON_KEY_TURN_FIRST=1` takes the first turn. Measuring starts once all
//! `JSON_KEY_PROCESSES` processes have marked themselves ready in
//! `JSON_KEY_READY_DIR`. `JSON_KEY_LABEL` names the build in the report.
//!
//! Run with `cargo bench -p cayenne --bench json_key_logs_queries`.

#![allow(
    clippy::expect_used,
    clippy::cast_precision_loss,
    clippy::cast_possible_truncation,
    clippy::cast_sign_loss,
    clippy::cast_possible_wrap
)]

use std::fs::File;
use std::hash::{Hash, Hasher};
use std::hint::black_box;
use std::io::{Read, Write};
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

use arrow::array::{RecordBatch, StringArray};
use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use arrow::util::display::array_value_to_string;
use cayenne::json_shred::CayenneJsonKeyRewrite;
use cayenne::metadata::{CreateTableOptions, VortexConfig};
use cayenne::{CayenneCatalog, CayenneTableProvider, MetadataCatalog};
use datafusion::datasource::TableProvider;
use datafusion::datasource::memory::MemorySourceConfig;
use datafusion::execution::session_state::SessionStateBuilder;
use datafusion::logical_expr::dml::InsertOp;
use datafusion::physical_plan::displayable;
use datafusion::prelude::{SessionConfig, SessionContext};

/// A small seeded generator, so every run writes the same rows.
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
const SERVICES: [&str; 8] = [
    "checkout", "cart", "payments", "catalog", "search", "auth", "shipping", "email",
];

/// One attributes document of an HTTP service's request log; about 3% lack
/// `url.path`.
fn attributes(rng: &mut Rng) -> String {
    let path = if rng.below(100) < 3 {
        String::new()
    } else {
        format!(
            r#""url.path":"/api/v1/{}/{}","#,
            ["items", "orders", "users", "carts"][rng.below(4) as usize],
            rng.below(200)
        )
    };
    let mut doc = format!(
        r#"{{"http.request.method":"{}",{path}"http.response.status_code":{},"duration_ms":{},"client.address":"10.0.{}.{}","server.address":"api.example.com","user_agent.original":"{}","trace.sampled":{}"#,
        METHODS[rng.below(4) as usize],
        STATUSES[rng.below(6) as usize],
        rng.below(5000),
        rng.below(256),
        rng.below(256),
        AGENTS[rng.below(3) as usize],
        rng.below(2) == 0,
    );
    if rng.below(10) < 3 {
        doc.push_str(r#","error.type":"timeout""#);
    }
    doc.push('}');
    doc
}

/// The resource attributes of the service that logged a row, and that service:
/// one of 8 services, 50 pods each, on 20 nodes.
fn resource_attributes(rng: &mut Rng) -> (String, &'static str) {
    let service = SERVICES[rng.below(8) as usize];
    let attributes = format!(
        r#"{{"service.name":"{service}","service.version":"1.4.{}","k8s.namespace.name":"prod","k8s.pod.name":"{service}-7d9f8c6b5-{:04x}","k8s.node.name":"node-{}","host.arch":"amd64","telemetry.sdk.language":"go"}}"#,
        rng.below(3),
        rng.below(50) * 977,
        rng.below(20),
    );
    (attributes, service)
}

/// A log record's severity: INFO 80%, WARN 12%, ERROR 6%, DEBUG 2%.
fn severity(rng: &mut Rng) -> &'static str {
    match rng.below(100) {
        0..80 => "INFO",
        80..92 => "WARN",
        92..98 => "ERROR",
        _ => "DEBUG",
    }
}

fn table_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("severity_text", DataType::Utf8, true),
        Field::new("service_name", DataType::Utf8, true),
        Field::new("attributes", DataType::Utf8, true),
        Field::new("resource_attributes", DataType::Utf8, true),
    ]))
}

fn logs_batch(rng: &mut Rng, start: i64, rows: usize) -> RecordBatch {
    let severities: Vec<&str> = (0..rows).map(|_| severity(rng)).collect();
    let docs: Vec<String> = (0..rows).map(|_| attributes(rng)).collect();
    let (resources, services): (Vec<String>, Vec<&str>) =
        (0..rows).map(|_| resource_attributes(rng)).unzip();
    // NULL in 2% of rows, chosen by id so the other columns' rows stay as they were.
    let services: StringArray = services
        .into_iter()
        .zip(start..)
        .map(|(service, id)| (id % 50 != 7).then_some(service))
        .collect();
    RecordBatch::try_new(
        table_schema(),
        vec![
            Arc::new(arrow::array::Int64Array::from_iter_values(
                start..start + rows as i64,
            )),
            Arc::new(StringArray::from(severities)),
            Arc::new(services),
            Arc::new(StringArray::from(docs)),
            Arc::new(StringArray::from(resources)),
        ],
    )
    .expect("batch")
}

async fn create_table(
    dir: &Path,
    name: &str,
    vortex_config: VortexConfig,
) -> Arc<CayenneTableProvider> {
    let data_path = dir.join("data");
    tokio::fs::create_dir_all(&data_path)
        .await
        .expect("data dir");
    let catalog = Arc::new(
        CayenneCatalog::new(format!(
            "sqlite://{}",
            dir.join("catalog.db").to_string_lossy()
        ))
        .expect("catalog"),
    );
    catalog.init().await.expect("catalog init");
    Arc::new(
        CayenneTableProvider::create_table(
            catalog as Arc<dyn MetadataCatalog>,
            CreateTableOptions {
                table_name: name.to_string(),
                schema: table_schema(),
                primary_key: vec![],
                on_conflict: None,
                base_path: data_path.to_string_lossy().to_string(),
                partition_column: None,
                vortex_config,
            },
            shared_runtime_env(),
        )
        .await
        .expect("create table"),
    )
}

/// The runtime the tables are created with and the query session runs in, as
/// `spiced` shares one between Cayenne and its queries, so the caches a query
/// fills (Vortex footers among them) are the table's.
fn shared_runtime_env() -> Arc<datafusion::execution::runtime_env::RuntimeEnv> {
    static RUNTIME_ENV: std::sync::LazyLock<Arc<datafusion::execution::runtime_env::RuntimeEnv>> =
        std::sync::LazyLock::new(|| {
            Arc::new(datafusion::execution::runtime_env::RuntimeEnv::default())
        });
    Arc::clone(&RUNTIME_ENV)
}

async fn append(table: &Arc<CayenneTableProvider>, batches: Vec<RecordBatch>) {
    write(table, batches, InsertOp::Append).await;
}

async fn write(table: &Arc<CayenneTableProvider>, batches: Vec<RecordBatch>, op: InsertOp) {
    let ctx = SessionContext::new();
    let input = MemorySourceConfig::try_new_exec(&[batches], table_schema(), None).expect("exec");
    let insert = table
        .insert_into(&ctx.state(), input, op)
        .await
        .expect("insert plan");
    datafusion::physical_plan::collect(insert, ctx.task_ctx())
        .await
        .expect("insert");
}

/// Turns taken in a ring of processes over FIFOs: each sample waits for a byte
/// on this process's FIFO and writes one to the next process's when done.
struct Turns {
    turn_in: Option<File>,
    turn_out: Option<File>,
    /// Whether this process takes the first turn without waiting for one.
    first: bool,
}

impl Turns {
    fn from_env() -> Self {
        // Read and write, so no open waits for another process.
        let open = |var: &str| {
            std::env::var(var).ok().map(|path| {
                std::fs::OpenOptions::new()
                    .read(true)
                    .write(true)
                    .open(path)
                    .expect("open a turn FIFO")
            })
        };
        Self {
            turn_in: open("JSON_KEY_TURN_IN"),
            turn_out: open("JSON_KEY_TURN_OUT"),
            first: std::env::var("JSON_KEY_TURN_FIRST").is_ok_and(|v| v == "1"),
        }
    }

    /// Waits until every process of the ring is ready to measure: each writes
    /// `<label>.ready` in `JSON_KEY_READY_DIR` and waits for
    /// `JSON_KEY_PROCESSES` of them, so no process measures while another still
    /// writes its table.
    fn start() {
        let (Ok(dir), Ok(processes)) = (
            std::env::var("JSON_KEY_READY_DIR"),
            std::env::var("JSON_KEY_PROCESSES"),
        ) else {
            return;
        };
        let processes: usize = processes.parse().expect("a process count");
        std::fs::write(Path::new(&dir).join(format!("{}.ready", label())), b"")
            .expect("mark ready");
        loop {
            let ready = std::fs::read_dir(&dir)
                .expect("list the ready files")
                .flatten()
                .filter(|entry| entry.file_name().to_string_lossy().ends_with(".ready"))
                .count();
            if ready >= processes {
                return;
            }
            std::thread::sleep(Duration::from_millis(50));
        }
    }

    fn wait(&mut self) {
        if self.first {
            self.first = false;
            return;
        }
        if let Some(turn_in) = &mut self.turn_in {
            let mut byte = [0_u8; 1];
            turn_in.read_exact(&mut byte).expect("wait for the turn");
        }
    }

    fn pass(&mut self) {
        if let Some(turn_out) = &mut self.turn_out {
            turn_out.write_all(&[1]).expect("pass the turn");
            turn_out.flush().expect("pass the turn");
        }
    }
}

fn percentile(sorted: &[Duration], percent: f64) -> Duration {
    let rank = ((sorted.len() as f64) * percent / 100.0).ceil() as usize;
    sorted[rank.clamp(1, sorted.len()) - 1]
}

fn report(label: &str, what: &str, samples: &mut [Duration]) {
    samples.sort_unstable();
    // Milliseconds at every size, so a phase of a second or more is reported to
    // the same 0.01 ms as a shorter one.
    let ms = |duration: Duration| format!("{:.2}ms", duration.as_secs_f64() * 1000.0);
    println!(
        "  {label} {what:<34} P99 {:>10} P99.9 {:>10} max {:>10} min {:>10} ({} samples)",
        ms(percentile(samples, 99.0)),
        ms(percentile(samples, 99.9)),
        ms(samples[samples.len() - 1]),
        ms(samples[0]),
        samples.len()
    );
}

fn env_usize(name: &str, default: usize) -> usize {
    std::env::var(name)
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(default)
}

fn label() -> String {
    std::env::var("JSON_KEY_LABEL").unwrap_or_else(|_| "this build".to_string())
}

/// The load averages, as `uptime` reports them.
fn load_average() -> String {
    std::process::Command::new("uptime")
        .output()
        .map(|out| String::from_utf8_lossy(&out.stdout).trim().to_string())
        .unwrap_or_default()
}

/// The process's CPU time so far, user and system, every thread.
fn process_cpu() -> Duration {
    let mut usage = std::mem::MaybeUninit::<libc::rusage>::zeroed();
    // SAFETY: `usage` is a valid rusage for the call to fill.
    let rc = unsafe { libc::getrusage(libc::RUSAGE_SELF, usage.as_mut_ptr()) };
    assert_eq!(rc, 0, "getrusage");
    // SAFETY: getrusage filled it.
    let usage = unsafe { usage.assume_init() };
    let time = |t: libc::timeval| Duration::new(t.tv_sec as u64, (t.tv_usec as u32) * 1000);
    time(usage.ru_utime) + time(usage.ru_stime)
}

/// The bytes each column of the Vortex files under `dir` takes, summed over the
/// files: every segment under a struct field's layout counts for that field.
fn column_bytes(dir: &Path) -> std::collections::BTreeMap<String, u64> {
    use vortex::VortexSessionDefault;
    use vortex::file::OpenOptionsSessionExt;
    use vortex::layout::{LayoutChildType, LayoutRef};

    fn walk(
        layout: &LayoutRef,
        field: Option<&str>,
        segments: &[vortex::file::SegmentSpec],
        bytes: &mut std::collections::BTreeMap<String, u64>,
    ) {
        let own: u64 = layout
            .segment_ids()
            .iter()
            .map(|id| u64::from(segments[**id as usize].length))
            .sum();
        *bytes
            .entry(field.unwrap_or("(file)").to_string())
            .or_default() += own;
        for slot in 0..layout.nslots() {
            let Ok(Some(child)) = layout.slot(slot) else {
                continue;
            };
            match (field, layout.slot_type(slot)) {
                (None, Some(LayoutChildType::Field(name))) => {
                    walk(&child, Some(name.as_ref()), segments, bytes);
                }
                _ => walk(&child, field, segments, bytes),
            }
        }
    }

    let mut bytes = std::collections::BTreeMap::new();
    let mut pending = vec![dir.to_path_buf()];
    while let Some(dir) = pending.pop() {
        for entry in std::fs::read_dir(&dir).expect("list").flatten() {
            let path = entry.path();
            if path.is_dir() {
                pending.push(path);
            } else if path
                .extension()
                .is_some_and(|extension| extension == "vortex")
            {
                let session =
                    cayenne_bloom_filter::with_filters(vortex_session::VortexSession::default());
                let file = session
                    .open_options()
                    .open_buffer(vortex::buffer::ByteBuffer::from(
                        std::fs::read(&path).expect("read"),
                    ))
                    .expect("open");
                let footer = file.footer();
                walk(footer.layout(), None, footer.segment_map(), &mut bytes);
            }
        }
    }
    bytes
}

/// Prints the bytes of the table's columns under `dir`: each table column, and
/// the stored key and answer columns in sum and the largest of them.
fn report_column_bytes(label: &str, dir: &Path) {
    let bytes = column_bytes(dir);
    let total: u64 = bytes.values().sum();
    let mut stored: Vec<(&String, &u64)> = bytes
        .iter()
        .filter(|(name, _)| name.starts_with("__cayenne_json_key:"))
        .collect();
    stored.sort_by(|a, b| b.1.cmp(a.1));
    // An answer column's third segment is its function, a key column's a length.
    let is_answer = |name: &str| {
        name.split(':')
            .nth(2)
            .is_some_and(|part| part.starts_with("json_"))
    };
    let answers: u64 = stored
        .iter()
        .filter(|(name, _)| is_answer(name))
        .map(|(_, b)| **b)
        .sum();
    let texts: u64 = stored
        .iter()
        .filter(|(name, _)| !is_answer(name))
        .map(|(_, b)| **b)
        .sum();
    println!(
        "{label}: column bytes: total {total}, key text columns {texts}, answer columns {answers}"
    );
    for (name, b) in bytes
        .iter()
        .filter(|(name, _)| !name.starts_with("__cayenne_json_key:"))
    {
        println!("{label}:   {name}: {b}");
    }
    for (name, b) in stored.iter().take(40) {
        println!("{label}:   {name}: {b}");
    }
}

/// Every `.vortex` file under `dir`.
fn vortex_files_under(dir: &Path) -> Vec<std::path::PathBuf> {
    let mut files = Vec::new();
    let mut pending = vec![dir.to_path_buf()];
    while let Some(dir) = pending.pop() {
        for entry in std::fs::read_dir(&dir).expect("list").flatten() {
            let path = entry.path();
            if path.is_dir() {
                pending.push(path);
            } else if path
                .extension()
                .is_some_and(|extension| extension == "vortex")
            {
                files.push(path);
            }
        }
    }
    files
}

/// The current files of `table`, found by name among the `.vortex` files under
/// `dir`, its directory: how a listing spells a file's path depends on where the
/// table keeps its data, which differs between builds, but a file's name is
/// unique.
async fn current_files(table: &Arc<CayenneTableProvider>, dir: &Path) -> Vec<std::path::PathBuf> {
    let names: std::collections::BTreeSet<String> = table
        .list_snapshot_files_with_sizes(&table.current_snapshot_id())
        .await
        .expect("files")
        .into_iter()
        .filter_map(|(path, _)| path.rsplit('/').next().map(str::to_string))
        .collect();
    vortex_files_under(dir)
        .into_iter()
        .filter(|path| {
            path.file_name()
                .is_some_and(|name| names.contains(name.to_string_lossy().as_ref()))
        })
        .collect()
}

/// `line` of an encoding tree without its array lengths (`len=8192`), which
/// differ from chunk to chunk where a column's blocks are split.
fn without_lengths(line: &str) -> String {
    match line.find(", len=") {
        Some(at) => {
            let rest = &line[at + ", len=".len()..];
            let end = rest
                .find(|c: char| !c.is_ascii_digit())
                .unwrap_or(rest.len());
            format!("{}{}", &line[..at], &rest[end..])
        }
        None => line.to_string(),
    }
}

/// Per column of the Vortex `files`, each distinct encoding tree (of encodings
/// only) their chunks have, with how many chunks have it.
async fn column_encodings(
    files: &[std::path::PathBuf],
) -> std::collections::BTreeMap<String, std::collections::BTreeMap<String, usize>> {
    use futures::StreamExt;
    use vortex::VortexSessionDefault;
    use vortex::file::OpenOptionsSessionExt;

    let mut encodings: std::collections::BTreeMap<
        String,
        std::collections::BTreeMap<String, usize>,
    > = std::collections::BTreeMap::new();
    for path in files {
        // A report, never a reason to stop the run: the other builds of a ring
        // would wait for this one's turn forever.
        let bytes = match tokio::fs::read(path).await {
            Ok(bytes) => bytes,
            Err(error) => {
                println!("encodings: skipped {}: {error}", path.display());
                continue;
            }
        };
        let session = cayenne_bloom_filter::with_filters(vortex_session::VortexSession::default());
        let file = session
            .open_options()
            .open_buffer(vortex::buffer::ByteBuffer::from(bytes))
            .expect("open");
        let names: Vec<String> = file
            .dtype()
            .as_struct_fields()
            .names()
            .iter()
            .map(ToString::to_string)
            .collect();
        let stream = file
            .scan()
            .expect("scan")
            .into_array_stream()
            .expect("stream");
        futures::pin_mut!(stream);
        while let Some(chunk) = stream.next().await {
            for (name, array) in chunk.expect("chunk").named_children() {
                if names.contains(&name) {
                    let tree = array
                        .display_tree_encodings_only()
                        .to_string()
                        .lines()
                        .map(|line| without_lengths(line.trim()))
                        .collect::<Vec<_>>()
                        .join(" / ");
                    *encodings.entry(name).or_default().entry(tree).or_default() += 1;
                }
            }
        }
    }
    encodings
}

/// Prints the encoding trees of the columns of the Vortex `files`: every table
/// column, and the stored key and answer columns, each kind of stored column
/// once per distinct tree with how many columns' chunks have it.
async fn report_column_encodings(label: &str, what: &str, files: &[std::path::PathBuf]) {
    let encodings = column_encodings(files).await;
    let mut stored: std::collections::BTreeMap<(bool, String), usize> =
        std::collections::BTreeMap::new();
    for (column, trees) in &encodings {
        if column.starts_with("__cayenne_json_key:") {
            let answer = column
                .split(':')
                .nth(2)
                .is_some_and(|part| part.starts_with("json_"));
            for (tree, chunks) in trees {
                *stored.entry((answer, tree.clone())).or_default() += chunks;
            }
        } else {
            for (tree, chunks) in trees {
                println!("{label}: {what} encodings: {column}: {chunks} chunks: {tree}");
            }
        }
    }
    for ((answer, tree), chunks) in stored {
        println!(
            "{label}: {what} encodings: {} columns: {chunks} chunks: {tree}",
            if answer { "answer" } else { "key text" }
        );
    }
}

/// The logs queries: name, the SQL timed, and SQL whose rows both builds must
/// return identically (the timed SQL itself where its answer is exact). The
/// last reads no JSON column.
const QUERIES: [(&str, &str, &str); 7] = [
    (
        "status by path",
        "SELECT json_get_str(attributes, 'url.path') AS path, \
         json_get_int(attributes, 'http.response.status_code') AS status, count(*) AS c \
         FROM t GROUP BY 1, 2",
        "SELECT json_get_str(attributes, 'url.path') AS path, \
         json_get_int(attributes, 'http.response.status_code') AS status, count(*) AS c \
         FROM t GROUP BY 1, 2",
    ),
    (
        "logs per pod",
        "SELECT json_get_str(resource_attributes, 'k8s.pod.name') AS pod, count(*) AS c \
         FROM t GROUP BY 1",
        "SELECT json_get_str(resource_attributes, 'k8s.pod.name') AS pod, count(*) AS c \
         FROM t GROUP BY 1",
    ),
    (
        "p99 duration",
        "SELECT approx_percentile_cont(0.99) WITHIN GROUP \
         (ORDER BY json_get_int(attributes, 'duration_ms')) AS p99 FROM t",
        "SELECT count(d), sum(d), min(d), max(d) FROM \
         (SELECT json_get_int(attributes, 'duration_ms') AS d FROM t)",
    ),
    (
        // Per group, the percentile's accumulator takes each batch's rows of
        // the group as a slice.
        "p99 duration by service",
        "SELECT json_get_str(resource_attributes, 'service.name') AS service, \
         approx_percentile_cont(0.99) WITHIN GROUP \
         (ORDER BY json_get_int(attributes, 'duration_ms')) AS p99 \
         FROM t GROUP BY 1 ORDER BY p99 DESC",
        "SELECT service, count(d), sum(d), min(d), max(d) FROM \
         (SELECT json_get_str(resource_attributes, 'service.name') AS service, \
         json_get_int(attributes, 'duration_ms') AS d FROM t) GROUP BY 1",
    ),
    (
        "errors",
        "SELECT count(*) AS c FROM t WHERE severity_text = 'ERROR'",
        "SELECT count(*) AS c FROM t WHERE severity_text = 'ERROR'",
    ),
    (
        "top services",
        "SELECT service_name, count(*) AS c FROM t GROUP BY 1",
        "SELECT service_name, count(*) AS c FROM t GROUP BY 1",
    ),
    (
        "p99 duration by service name",
        "SELECT service_name, approx_percentile_cont(0.99) WITHIN GROUP \
         (ORDER BY json_get_int(attributes, 'duration_ms')) AS p99 \
         FROM t GROUP BY 1 ORDER BY p99 DESC",
        "SELECT service_name, count(d), sum(d), min(d), max(d) FROM \
         (SELECT service_name, json_get_int(attributes, 'duration_ms') AS d FROM t) \
         GROUP BY 1",
    ),
];

/// The types each aggregate of `plan` groups on, outermost first.
fn aggregate_group_types(
    plan: &Arc<dyn datafusion::physical_plan::ExecutionPlan>,
) -> Vec<Vec<DataType>> {
    let mut found = Vec::new();
    let mut pending = vec![Arc::clone(plan)];
    while let Some(node) = pending.pop() {
        if let Some(aggregate) =
            node.downcast_ref::<datafusion::physical_plan::aggregates::AggregateExec>()
        {
            let input = aggregate.input_schema();
            found.push(
                aggregate
                    .group_expr()
                    .expr()
                    .iter()
                    .map(|(expr, _)| expr.data_type(&input).expect("group key type"))
                    .collect(),
            );
        }
        pending.extend(node.children().into_iter().cloned());
    }
    found
}

fn session() -> SessionContext {
    let mut state = SessionStateBuilder::new()
        .with_config(SessionConfig::new())
        .with_runtime_env(shared_runtime_env())
        .with_default_features()
        .with_optimizer_rule(Arc::new(CayenneJsonKeyRewrite::new()))
        .build();
    datafusion_functions_json::register_all(&mut state).expect("json functions");
    SessionContext::new_with_state(state)
}

async fn sorted_rows(ctx: &SessionContext, sql: &str) -> Vec<String> {
    let batches = ctx
        .sql(sql)
        .await
        .expect("plan")
        .collect()
        .await
        .expect("run");
    let mut rows = Vec::new();
    for batch in &batches {
        for row in 0..batch.num_rows() {
            rows.push(
                batch
                    .columns()
                    .iter()
                    .map(|column| array_value_to_string(column, row).expect("render"))
                    .collect::<Vec<_>>()
                    .join("|"),
            );
        }
    }
    rows.sort_unstable();
    rows
}

async fn queries(turns: &mut Turns) {
    let rows = env_usize("JSON_KEY_ROWS", 4 << 20);
    let samples = env_usize("JSON_KEY_SAMPLES", 10_000);
    let label = label();
    let dir = tempfile::tempdir().expect("temp dir");
    // No compaction, so both builds' tables hold one file per append: a
    // compaction's choice depends on the files' bytes, which answer columns add
    // to, and would give the two builds different layouts.
    let table = create_table(
        dir.path(),
        "logs",
        VortexConfig {
            inline_max_rows: 0,
            inline_max_bytes: 0,
            inline_max_buffer_bytes: 0,
            compaction_trigger_files: 1 << 20,
            compaction_background_interval_ms: 3_600_000,
            ..VortexConfig::default()
        },
    )
    .await;
    // One write of every row, so the files are what the writer cuts them into,
    // the same for both builds: an append, encoded as a delta is, or with
    // `JSON_KEY_LOAD=overwrite` an overwrite, encoded as a compaction's output.
    let op = match std::env::var("JSON_KEY_LOAD").as_deref() {
        Ok("overwrite") => InsertOp::Overwrite,
        _ => InsertOp::Append,
    };
    println!("{label}: loads the table with {op:?}");
    let mut rng = Rng(20_261_128);
    let started = Instant::now();
    let mut batches = Vec::new();
    let mut generated = 0;
    while generated < rows {
        let chunk = (rows - generated).min(1 << 16);
        batches.push(logs_batch(&mut rng, generated as i64, chunk));
        generated += chunk;
    }
    write(&table, batches, op).await;
    table
        .drain_in_flight_maintenance()
        .await
        .expect("drain maintenance");
    let files = table
        .list_snapshot_files_with_sizes(&table.current_snapshot_id())
        .await
        .expect("files");
    println!(
        "{label}: wrote {rows} rows in {:?}: {} files, {} bytes",
        started.elapsed(),
        files.len(),
        files.iter().map(|(_, size)| *size).sum::<u64>()
    );
    report_column_bytes(&label, dir.path());
    report_column_encodings(&label, "loaded", &vortex_files_under(dir.path())).await;

    let ctx = session();
    ctx.register_table("t", Arc::clone(&table) as Arc<dyn TableProvider>)
        .expect("register");
    for (name, timed, compared) in QUERIES {
        let physical = ctx
            .sql(timed)
            .await
            .expect("plan")
            .create_physical_plan()
            .await
            .expect("physical plan");
        let rendered = displayable(physical.as_ref()).indent(true).to_string();
        // An answer column's name spells its function and the answers' version.
        let answer_columns =
            rendered.contains("json_get_str.v") || rendered.contains("json_get_int.v");
        for line in rendered
            .lines()
            .filter(|line| line.contains("DataSourceExec") || line.contains("ProjectionExec"))
        {
            let shown = line
                .find("projection=")
                .map_or(line.trim(), |at| &line[at..]);
            println!(
                "{label}: {name}: {}",
                shown.chars().take(900).collect::<String>()
            );
        }
        let texts_before = table.json_key_stored_reads();
        let rows = sorted_rows(&ctx, compared).await;
        let texts_read = table.json_key_stored_reads() - texts_before;
        let mut hasher = std::collections::hash_map::DefaultHasher::new();
        rows.hash(&mut hasher);
        println!(
            "{label}: {name}: {} rows, hash {:016x}, answer columns in the plan: {answer_columns}, stored key texts read: {texts_read}",
            rows.len(),
            hasher.finish()
        );
        black_box(sorted_rows(&ctx, timed).await);
        // Planned again now the query has run: a scan view and the files' footers
        // decide whether a stored string answer comes back as a dictionary.
        let physical = ctx
            .sql(timed)
            .await
            .expect("plan")
            .create_physical_plan()
            .await
            .expect("physical plan");
        let groups = aggregate_group_types(&physical);
        let dictionary = groups
            .iter()
            .flatten()
            .any(|data_type| matches!(data_type, DataType::Dictionary(..)));
        println!(
            "{label}: {name}: aggregates group on {groups:?}, grouped on a dictionary: {dictionary}"
        );
    }

    let mut times: Vec<Vec<Duration>> = QUERIES
        .iter()
        .map(|_| Vec::with_capacity(samples))
        .collect();
    let mut cpu: Vec<Vec<Duration>> = QUERIES
        .iter()
        .map(|_| Vec::with_capacity(samples))
        .collect();
    println!("{label}: load before: {}", load_average());
    Turns::start();
    // `JSON_KEY_ONLY` keeps the queries whose names start with it.
    let only = std::env::var("JSON_KEY_ONLY").unwrap_or_default();
    for _ in 0..samples {
        for (query, (name, timed, _)) in QUERIES.iter().enumerate() {
            if !name.starts_with(only.as_str()) {
                continue;
            }
            turns.wait();
            // Only this process runs while it holds the turn, so its CPU time over
            // the query is the query's: planning, the scan's decoding, and the
            // operators above it, on every thread.
            let (started_cpu, started) = (process_cpu(), Instant::now());
            let batches = ctx
                .sql(timed)
                .await
                .expect("plan")
                .collect()
                .await
                .expect("run");
            times[query].push(started.elapsed());
            cpu[query].push(process_cpu().saturating_sub(started_cpu));
            turns.pass();
            black_box(batches);
        }
    }
    println!("{label}: load after: {}", load_average());
    for ((name, _, _), (times, cpu)) in QUERIES.iter().zip(times.iter_mut().zip(&mut cpu)) {
        if times.is_empty() {
            continue;
        }
        report(&label, &format!("{name} wall"), times);
        report(&label, &format!("{name} process CPU"), cpu);
    }
}

async fn writes(turns: &mut Turns) {
    const FLUSH_ROWS: usize = 32_768;
    // Each append is one 8,192-row batch, which an append into a table that
    // holds rows publishes as one segment, so one file: segments are capped at
    // the target file size (8 MiB below) and one batch of this schema fills
    // one. The compaction trigger then fires on the last append's publish and
    // the pass merges exactly the appended files. A larger append publishes in
    // several segments, so the trigger can fire mid-append and the pass carry
    // the append's later files uncompacted.
    const APPEND_ROWS: usize = 8_192;
    const APPENDS: usize = 8;
    const FLUSHES_PER_TABLE: usize = 100;
    let samples = env_usize("JSON_KEY_SAMPLES", 1_000);
    let phases = std::env::var("JSON_KEY_WRITES").unwrap_or_default();
    let flush_samples = if phases == "compactions" { 0 } else { samples };
    let compact_samples = if phases == "flushes" { 0 } else { samples };
    let label = label();
    let root = tempfile::tempdir().expect("temp dir");
    let mut rng = Rng(20_261_130);
    let mut next_id = 0_i64;
    let mut batch = |rows: usize| {
        let batch = logs_batch(&mut rng, next_id, rows);
        next_id += rows as i64;
        batch
    };
    println!("{label}: load before: {}", load_average());
    Turns::start();

    let (mut flush_wall, mut flush_cpu, mut flush_bytes) = (Vec::new(), Vec::new(), 0_u64);
    let mut table: Option<Arc<CayenneTableProvider>> = None;
    // A sample's whole turn holds its unmeasured work too, so no process's
    // appends or file listings run beside another's measured flush.
    for sample in 0..flush_samples {
        turns.wait();
        if sample % FLUSHES_PER_TABLE == 0 {
            let dir = root.path().join(format!("flush-{sample}"));
            if let Some(previous) = table.take() {
                previous
                    .drain_in_flight_maintenance()
                    .await
                    .expect("drain maintenance");
                drop(previous);
                let _ = tokio::fs::remove_dir_all(
                    root.path()
                        .join(format!("flush-{}", sample - FLUSHES_PER_TABLE)),
                )
                .await;
            }
            table = Some(
                create_table(
                    &dir,
                    "flush",
                    VortexConfig {
                        inline_max_rows: 1 << 20,
                        inline_max_bytes: 1 << 30,
                        inline_max_buffer_bytes: 1 << 30,
                        inline_flush_max_rows: i64::MAX,
                        inline_flush_max_segments: i64::MAX,
                        inline_flush_max_bytes: i64::MAX,
                        compaction_trigger_files: 1 << 20,
                        compaction_background_interval_ms: 3_600_000,
                        ..VortexConfig::default()
                    },
                )
                .await,
            );
        }
        let table = table.as_ref().expect("a table");
        for _ in 0..FLUSH_ROWS / 8192 {
            append(table, vec![batch(8192)]).await;
        }
        let before = table
            .list_snapshot_files_with_sizes(&table.current_snapshot_id())
            .await
            .expect("files")
            .iter()
            .map(|(_, size)| *size)
            .sum::<u64>();
        let (cpu, started) = (process_cpu(), Instant::now());
        let flushed = table
            .checkpoint_inlined_data()
            .await
            .expect("flush the inline rows");
        flush_wall.push(started.elapsed());
        flush_cpu.push(process_cpu().saturating_sub(cpu));
        assert_eq!(
            flushed, FLUSH_ROWS as u64,
            "the flush wrote every inline row"
        );
        let after = table
            .list_snapshot_files_with_sizes(&table.current_snapshot_id())
            .await
            .expect("files")
            .iter()
            .map(|(_, size)| *size)
            .sum::<u64>();
        flush_bytes += after - before;
        if sample == 0 {
            // A new table's first flush: its files are the flush's.
            let dir = root.path().join("flush-0");
            report_column_encodings(&label, "inline flush", &current_files(table, &dir).await)
                .await;
        }
        turns.pass();
    }
    drop(table);

    let (mut compact_wall, mut compact_cpu, mut compacted_bytes, mut compacted_files) =
        (Vec::new(), Vec::new(), 0_u64, 0_usize);
    for sample in 0..compact_samples {
        turns.wait();
        let dir = root.path().join(format!("compact-{sample}"));
        let table = create_table(
            &dir,
            "compact",
            VortexConfig {
                inline_max_rows: 0,
                inline_max_bytes: 0,
                inline_max_buffer_bytes: 0,
                compaction_trigger_files: APPENDS,
                // Small enough that the appended files fill a tier, so their
                // compaction runs.
                target_vortex_file_size_mb: 8,
                compaction_background_interval_ms: 3_600_000,
                ..VortexConfig::default()
            },
        )
        .await;
        let batches: Vec<RecordBatch> = (0..APPENDS).map(|_| batch(APPEND_ROWS)).collect();
        trace_clear();
        trace_note(&format!("sample {sample} start"));
        let (cpu, started) = (process_cpu(), Instant::now());
        for (index, batch) in batches.into_iter().enumerate() {
            append(&table, vec![batch]).await;
            trace_note(&format!("append {index} returned"));
        }
        table
            .drain_in_flight_maintenance()
            .await
            .expect("drain maintenance");
        trace_note("drain returned");
        compact_wall.push(started.elapsed());
        compact_cpu.push(process_cpu().saturating_sub(cpu));
        let files = table
            .list_snapshot_files_with_sizes(&table.current_snapshot_id())
            .await
            .expect("files");
        if files.len() >= APPENDS {
            trace_note(&format!("files after drain: {files:?}"));
            trace_dump(&format!("{label}-{}-{sample}.log", std::process::id()));
        }
        assert!(
            files.len() < APPENDS,
            "the appended files were not compacted: {files:?}"
        );
        compacted_files += files.len();
        compacted_bytes += files.iter().map(|(_, size)| *size).sum::<u64>();
        if sample == 0 {
            report_column_encodings(&label, "compacted", &current_files(&table, &dir).await).await;
        }
        drop(table);
        let _ = tokio::fs::remove_dir_all(&dir).await;
        turns.pass();
    }
    println!("{label}: load after: {}", load_average());
    if flush_samples > 0 {
        report(&label, "inline flush wall", &mut flush_wall);
        report(&label, "inline flush process CPU", &mut flush_cpu);
        println!(
            "  {label} inline flush files: {} bytes per {FLUSH_ROWS} rows",
            flush_bytes / flush_samples as u64
        );
    }
    if compact_samples > 0 {
        report(
            &label,
            &format!("{APPENDS} appends + compaction wall"),
            &mut compact_wall,
        );
        report(
            &label,
            &format!("{APPENDS} appends + compaction process CPU"),
            &mut compact_cpu,
        );
        println!(
            "  {label} compacted files: {} bytes per {} rows, {:.2} files",
            compacted_bytes / compact_samples as u64,
            APPENDS * APPEND_ROWS,
            compacted_files as f64 / compact_samples as f64
        );
    }
}

/// Cayenne's log lines for the current compaction sample, captured when
/// `JSON_KEY_TRACE` names a directory: cleared at each sample's start and
/// written to that directory only when the sample fails its check.
static TRACE: std::sync::OnceLock<Arc<std::sync::Mutex<Vec<u8>>>> = std::sync::OnceLock::new();

struct TraceWriter(Arc<std::sync::Mutex<Vec<u8>>>);

impl Write for TraceWriter {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0
            .lock()
            .expect("trace buffer")
            .extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

fn install_trace_capture() {
    if std::env::var_os("JSON_KEY_TRACE").is_none() {
        return;
    }
    let buffer = Arc::clone(TRACE.get_or_init(Default::default));
    let filter = tracing_subscriber::EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("cayenne=debug"));
    tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_ansi(false)
        .with_thread_names(true)
        .with_writer(move || TraceWriter(Arc::clone(&buffer)))
        .init();
}

fn trace_note(note: &str) {
    if let Some(buffer) = TRACE.get() {
        let line = format!("{:?} BENCH {note}\n", std::time::SystemTime::now());
        buffer
            .lock()
            .expect("trace buffer")
            .extend_from_slice(line.as_bytes());
    }
}

fn trace_clear() {
    if let Some(buffer) = TRACE.get() {
        buffer.lock().expect("trace buffer").clear();
    }
}

fn trace_dump(name: &str) {
    if let (Some(buffer), Some(dir)) = (TRACE.get(), std::env::var_os("JSON_KEY_TRACE")) {
        let path = Path::new(&dir).join(name);
        std::fs::write(&path, &*buffer.lock().expect("trace buffer")).expect("write the trace");
        eprintln!("trace written to {}", path.display());
    }
}

fn main() {
    install_trace_capture();
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .expect("runtime");
    let mut turns = Turns::from_env();
    runtime.block_on(async {
        match std::env::var("JSON_KEY_BENCH").as_deref() {
            Ok("writes") => writes(&mut turns).await,
            _ => queries(&mut turns).await,
        }
    });
}
