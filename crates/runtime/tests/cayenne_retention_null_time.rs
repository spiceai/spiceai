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

//! A Cayenne acceleration with only `retention_period` set keeps the source rows whose
//! `time_column` is NULL.
//!
//! `retention_period` stands in for `refresh_data_window`, so the load filter used to be
//! `time_column > now() - retention_period`, which is NULL (not true) for a NULL
//! `time_column` and dropped the row at load, while the runtime's own retention warning
//! (and the documentation) say such rows are kept. The load window must be
//! `time_column > now() - retention_period OR time_column IS NULL`, whatever the engine
//! mode, refresh mode, and `retention_check_enabled` setting.
//!
//! One row expires shortly after the load. Cayenne hides expired rows at scan time, so a
//! row vanishing from queries proves nothing about deletion; the test instead waits
//! (bounded) for the retention worker's own `[retention] Evicted N records for <dataset>`
//! line with N >= 1, so the NULL-row check after it runs against a retention task that
//! demonstrably deleted a row. Datasets without a retention check must log no such line.

#![cfg(not(windows))]
#![recursion_limit = "256"]
#![expect(clippy::expect_used)]

// Accelerator engines self-register through a linkme slice; the linker drops an unreferenced
// slice static, so a binary exercising Cayenne must name the crate itself.
use accelerator_cayenne as _;

use std::{
    collections::HashMap,
    fmt::Write as _,
    path::Path,
    sync::{Arc, LazyLock, Mutex},
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use app::AppBuilder;
use arrow::array::{Array, Int64Array, UInt64Array};
use arrow::record_batch::RecordBatch;
use futures::StreamExt;
use runtime::Runtime;
use spicepod::{
    acceleration::{Acceleration, Mode, RefreshMode},
    component::dataset::Dataset,
    param::Params,
};
use tracing_subscriber::fmt::MakeWriter;

/// Rows whose `ts` is inside the 10 minute retention window.
const LIVE_ROWS: usize = 6;
/// Rows whose `ts` is older than the retention window.
const EXPIRED_ROWS: usize = 4;
/// Rows whose `ts` is NULL.
const NULL_ROWS: usize = 2;
/// The `id` of the one row that is inside the retention window at load and leaves it
/// [`EXPIRES_AFTER`] after the fixture is written, after which scans must hide it.
const EXPIRING_ID: usize = LIVE_ROWS + EXPIRED_ROWS + NULL_ROWS + 1;
/// How long after the fixture is written the [`EXPIRING_ID`] row leaves the window.
const EXPIRES_AFTER: Duration = Duration::from_secs(60);
/// How long to wait for a retention pass once the expiring row has left the window.
const RETENTION_DEADLINE: Duration = Duration::from_mins(2);

fn format_ts(epoch_seconds: u64) -> String {
    chrono::DateTime::from_timestamp(i64::try_from(epoch_seconds).expect("fits"), 0)
        .expect("valid timestamp")
        .format("%Y-%m-%dT%H:%M:%S")
        .to_string()
}

/// Everything logged by any thread of this test binary; retention runs on worker threads,
/// so a thread-local subscriber would miss its lines.
static LOGS: LazyLock<Arc<Mutex<Vec<u8>>>> = LazyLock::new(|| {
    let logs = Arc::new(Mutex::new(Vec::new()));
    let subscriber = tracing_subscriber::fmt()
        .with_ansi(false)
        .with_writer(CapturedLogs(Arc::clone(&logs)))
        .finish();
    tracing::subscriber::set_global_default(subscriber)
        .expect("the log capture must be the only global subscriber");
    logs
});

#[derive(Clone)]
struct CapturedLogs(Arc<Mutex<Vec<u8>>>);

impl std::io::Write for CapturedLogs {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0
            .lock()
            .expect("log buffer lock")
            .extend_from_slice(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl<'a> MakeWriter<'a> for CapturedLogs {
    type Writer = Self;

    fn make_writer(&'a self) -> Self::Writer {
        self.clone()
    }
}

/// The `[retention] Evicted N records for <dataset>` lines logged so far, one per completed
/// retention delete pass over `dataset`, as their `N`s.
fn retention_passes(dataset: &str) -> Vec<u64> {
    let logs = String::from_utf8_lossy(&LOGS.lock().expect("log buffer lock")).into_owned();
    let suffix = format!(" records for {dataset}");
    logs.lines()
        .filter_map(|line| {
            let (_, rest) = line.split_once("[retention] Evicted ")?;
            let count = rest.strip_suffix(&suffix)?;
            count.parse::<u64>().ok()
        })
        .collect()
}

/// A CSV with [`LIVE_ROWS`] live rows, [`EXPIRED_ROWS`] expired rows, [`NULL_ROWS`]
/// rows with an empty (NULL) `ts`, and the [`EXPIRING_ID`] row.
fn write_source(path: &Path) {
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("after the epoch")
        .as_secs();
    let mut csv = String::from("id,ts\n");
    let mut id = 0;
    for i in 0..LIVE_ROWS {
        id += 1;
        writeln!(csv, "{id},{}", format_ts(now - 60 - 30 * i as u64)).expect("write");
    }
    for i in 0..EXPIRED_ROWS {
        id += 1;
        writeln!(csv, "{id},{}", format_ts(now - 1800 - 60 * i as u64)).expect("write");
    }
    for _ in 0..NULL_ROWS {
        id += 1;
        writeln!(csv, "{id},").expect("write");
    }
    // Inside the 10 minute window for EXPIRES_AFTER, then expired.
    writeln!(
        csv,
        "{EXPIRING_ID},{}",
        format_ts(now - 600 + EXPIRES_AFTER.as_secs())
    )
    .expect("write");
    std::fs::write(path, csv).expect("the fixture CSV must be written");
}

struct Case {
    name: &'static str,
    mode: Mode,
    refresh_mode: RefreshMode,
    retention_check_enabled: bool,
}

const CASES: [Case; 4] = [
    Case {
        name: "null_ts_file_append_nocheck",
        mode: Mode::File,
        refresh_mode: RefreshMode::Append,
        retention_check_enabled: false,
    },
    Case {
        name: "null_ts_file_append_check",
        mode: Mode::File,
        refresh_mode: RefreshMode::Append,
        retention_check_enabled: true,
    },
    Case {
        name: "null_ts_memory_append_check",
        mode: Mode::Memory,
        refresh_mode: RefreshMode::Append,
        retention_check_enabled: true,
    },
    Case {
        name: "null_ts_file_full_nocheck",
        mode: Mode::File,
        refresh_mode: RefreshMode::Full,
        retention_check_enabled: false,
    },
];

fn dataset(case: &Case, source: &Path, dir: &Path) -> Dataset {
    let mut ds = Dataset::new(format!("file://{}", source.display()), case.name);
    ds.time_column = Some("ts".to_string());
    let params = if case.mode == Mode::File {
        let data = dir.join(case.name).join("data");
        let meta = dir.join(case.name).join("metadata");
        std::fs::create_dir_all(&data).expect("data dir");
        std::fs::create_dir_all(&meta).expect("metadata dir");
        Some(Params::from_string_map(HashMap::from([
            (
                "cayenne_file_path".to_string(),
                data.to_string_lossy().to_string(),
            ),
            (
                "cayenne_metadata_dir".to_string(),
                meta.to_string_lossy().to_string(),
            ),
        ])))
    } else {
        None
    };
    ds.acceleration = Some(Acceleration {
        enabled: true,
        engine: Some("cayenne".to_string()),
        mode: case.mode.clone(),
        refresh_mode: Some(case.refresh_mode.clone()),
        retention_period: Some("10m".to_string()),
        retention_check_enabled: case.retention_check_enabled,
        retention_check_interval: case.retention_check_enabled.then(|| "1s".to_string()),
        params,
        ..Acceleration::default()
    });
    ds
}

async fn scalar(rt: &Arc<Runtime>, sql: &str) -> i64 {
    let mut result = rt
        .datafusion()
        .query_builder(sql)
        .build()
        .run()
        .await
        .expect("query must run");
    let mut batches: Vec<RecordBatch> = Vec::new();
    while let Some(batch) = result.data.next().await {
        batches.push(batch.expect("batch"));
    }
    let column = batches.first().expect("a batch").column(0);
    if let Some(v) = column.as_any().downcast_ref::<Int64Array>() {
        v.value(0)
    } else {
        i64::try_from(
            column
                .as_any()
                .downcast_ref::<UInt64Array>()
                .expect("integer scalar")
                .value(0),
        )
        .expect("fits")
    }
}

/// `(count, null_rows, expired_rows_visible)` of `table`.
async fn observe(rt: &Arc<Runtime>, table: &str) -> (i64, i64, i64) {
    (
        scalar(rt, &format!("SELECT COUNT(*) FROM {table}")).await,
        scalar(
            rt,
            &format!("SELECT COUNT(*) FROM {table} WHERE ts IS NULL"),
        )
        .await,
        scalar(
            rt,
            &format!("SELECT COUNT(*) FROM {table} WHERE ts < now() - interval '10 minutes'"),
        )
        .await,
    )
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn retention_period_keeps_null_time_rows_at_load_and_after_retention_runs() {
    LazyLock::force(&LOGS);
    let dir = tempfile::tempdir().expect("temp dir");
    let source = dir.path().join("source.csv");
    write_source(&source);
    let written = std::time::Instant::now();

    runtime::dataconnector::register_all().await;
    runtime::catalogconnector::register_all().await;

    let mut builder = AppBuilder::new("cayenne_retention_null_time");
    for case in &CASES {
        builder = builder.with_dataset(dataset(case, &source, dir.path()));
    }
    let rt = Arc::new(Runtime::builder().with_app(builder.build()).build().await);

    tokio::time::timeout(Duration::from_mins(2), Arc::clone(&rt).load_components())
        .await
        .expect("components must load");
    for _ in 0..600 {
        if rt.status().is_ready() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(rt.status().is_ready(), "the runtime must become ready");

    let live = i64::try_from(LIVE_ROWS).expect("fits");
    let nulls = i64::try_from(NULL_ROWS).expect("fits");
    let mut failures = Vec::new();

    // Right after the load, every case holds the live rows, the NULL rows and the
    // not-yet-expired row.
    assert!(
        written.elapsed() + Duration::from_secs(5) < EXPIRES_AFTER,
        "the load took {:?}, too close to the expiring row leaving the window",
        written.elapsed()
    );
    for case in &CASES {
        let observed = observe(&rt, case.name).await;
        eprintln!("after load: {}: {observed:?}", case.name);
        if observed != (live + nulls + 1, nulls, 0) {
            failures.push(format!(
                "after load: {}: (count, nulls, expired_visible) = {observed:?}, expected ({}, {nulls}, 0)",
                case.name,
                live + nulls + 1
            ));
        }
    }

    // Wait until the expiring row has left the window, then (bounded) until the retention
    // worker of every case with a retention check completes a delete pass after that. File
    // mode deletes whole files only when every row in them is past the cutoff, and the
    // expiring row shares its file with live and NULL rows, so a pass need not delete it;
    // what it must do is keep the NULL rows, while scans hide the expired row.
    tokio::time::sleep(EXPIRES_AFTER.saturating_sub(written.elapsed())).await;
    let deadline = std::time::Instant::now() + RETENTION_DEADLINE;
    for case in CASES.iter().filter(|case| case.retention_check_enabled) {
        let before = retention_passes(case.name).len();
        while retention_passes(case.name).len() <= before && std::time::Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
        let passes = retention_passes(case.name);
        let observed = observe(&rt, case.name).await;
        eprintln!(
            "after a retention pass: {}: evicted per pass = {passes:?} {observed:?}",
            case.name
        );
        if passes.len() <= before {
            failures.push(format!(
                "{}: the retention worker completed no delete pass within {RETENTION_DEADLINE:?} \
                 of the expiring row leaving the window",
                case.name
            ));
        }
        if observed != (live + nulls, nulls, 0) {
            failures.push(format!(
                "after a retention pass: {}: (count, nulls, expired_visible) = {observed:?}, \
                 expected ({}, {nulls}, 0)",
                case.name,
                live + nulls
            ));
        }
    }
    // Without a retention check no retention worker runs: it logs no pass at all (not even
    // one that evicted 0 rows), and the NULL rows stay.
    for case in CASES.iter().filter(|case| !case.retention_check_enabled) {
        let passes = retention_passes(case.name);
        let (_, null_rows, _) = observe(&rt, case.name).await;
        if !passes.is_empty() || null_rows != nulls {
            failures.push(format!(
                "without a retention check: {}: retention passes = {passes:?}, nulls = {null_rows}, \
                 expected no pass and {nulls}",
                case.name
            ));
        }
    }
    assert!(
        failures.is_empty(),
        "NULL time_column rows must be kept by retention_period: {failures:#?}"
    );
}
