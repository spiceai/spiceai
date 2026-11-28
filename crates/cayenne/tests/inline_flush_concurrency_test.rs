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

//! What appends and scans can do while an inline flush encodes its data file.
//!
//! A table that holds its small writes inline in the metastore flushes them to
//! a Vortex file once the corpus is over its caps. The tests hold a flush in
//! the step that encodes that file (`hold_inline_flush_encode`) and drive
//! appends and scans against it, then check every row against the rows the
//! test wrote: each acknowledged row is read exactly once, before the flush
//! publishes, after it, and after the table is reopened.

use crate::common;

use arrow::array::{Array, Int64Array, StringArray};
use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use arrow::record_batch::RecordBatch;
use cayenne::metadata::{CreateTableOptions, VortexConfig};
use cayenne::{CayenneTableProvider, MetadataCatalog};
use datafusion::prelude::SessionContext;
use std::sync::Arc;
use std::time::Duration;

type TestResult = Result<(), Box<dyn std::error::Error>>;

/// Rows per append: under `inline_max_rows`, so every append lands inline.
const ROWS_PER_APPEND: i64 = 1_000;
/// The corpus size that makes a flush due: the third append crosses it.
const FLUSH_MAX_ROWS: i64 = 2_500;
/// How long a step that must not wait for the held flush gets before the test
/// calls it blocked. Generous: an unblocked append takes milliseconds.
const UNBLOCKED_WITHIN: Duration = Duration::from_secs(5);
/// How long the test waits for the background flush to reach a step.
const FLUSH_STEP_WITHIN: Duration = Duration::from_secs(30);

fn logs_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("body", DataType::Utf8, false),
    ]))
}

fn logs_batch(schema: &SchemaRef, ids: std::ops::Range<i64>) -> RecordBatch {
    let bodies: Vec<String> = ids.clone().map(|id| format!("log line {id}")).collect();
    RecordBatch::try_new(
        Arc::clone(schema),
        vec![
            Arc::new(Int64Array::from_iter_values(ids)),
            Arc::new(StringArray::from(bodies)),
        ],
    )
    .expect("logs batch")
}

/// Inline caps that admit every append and make a flush due on the third.
fn inline_config() -> VortexConfig {
    VortexConfig {
        inline_max_rows: usize::try_from(ROWS_PER_APPEND).expect("rows") * 2,
        inline_max_bytes: 16 * 1024 * 1024,
        inline_max_buffer_bytes: 16 * 1024 * 1024,
        inline_flush_max_rows: FLUSH_MAX_ROWS,
        inline_flush_max_segments: 1_000_000,
        // Far above what the tests write, and a small multiple of
        // `inline_max_bytes`: the pressure check's fast path skips the catalog
        // read while the cached row count is below their ratio.
        inline_flush_max_bytes: 64 * 1024 * 1024,
        ..VortexConfig::default()
    }
}

async fn create_logs_table(
    fixture: &common::TestFixture,
    name: &str,
    runtime_env: Arc<datafusion::execution::runtime_env::RuntimeEnv>,
) -> Result<CayenneTableProvider, Box<dyn std::error::Error>> {
    fixture
        .data_store
        .create(
            Arc::clone(&fixture.catalog) as Arc<dyn MetadataCatalog>,
            runtime_env,
            CreateTableOptions {
                table_name: name.to_string(),
                schema: logs_schema(),
                primary_key: vec![],
                on_conflict: None,
                base_path: fixture.data_store.base_path(name),
                partition_column: None,
                vortex_config: inline_config(),
            },
        )
        .await
}

/// Every `(id, body)` the table returns, sorted by `id`. Ids are unique in
/// what the tests write, so a row read twice shows as a repeated id and a lost
/// row as a missing one.
async fn scan_rows(table: Arc<CayenneTableProvider>) -> Result<Vec<(i64, String)>, String> {
    let ctx = SessionContext::new();
    ctx.register_table("logs", table)
        .map_err(|e| e.to_string())?;
    let batches = ctx
        .sql("SELECT id, body FROM logs ORDER BY id")
        .await
        .map_err(|e| e.to_string())?
        .collect()
        .await
        .map_err(|e| e.to_string())?;
    let mut rows = Vec::new();
    for batch in batches {
        let ids = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .ok_or("id column")?;
        let bodies = batch
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .ok_or("body column")?;
        for row in 0..batch.num_rows() {
            rows.push((ids.value(row), bodies.value(row).to_string()));
        }
    }
    Ok(rows)
}

fn expected_rows(ids: std::ops::Range<i64>) -> Vec<(i64, String)> {
    ids.map(|id| (id, format!("log line {id}"))).collect()
}

/// Poll the inline corpus until it holds exactly `rows` rows.
async fn wait_for_inline_rows(
    fixture: &common::TestFixture,
    table_id: &str,
    rows: i64,
) -> Result<(), Box<dyn std::error::Error>> {
    let started = std::time::Instant::now();
    loop {
        let count = fixture.catalog.get_inlined_data_count(table_id).await?;
        if count == rows {
            return Ok(());
        }
        if started.elapsed() >= FLUSH_STEP_WITHIN {
            return Err(format!(
                "the inline corpus held {count} rows after {FLUSH_STEP_WITHIN:?}; expected {rows}"
            )
            .into());
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

#[test]
fn append_and_scan_proceed_while_an_inline_flush_encodes_sqlite() -> Result<(), String> {
    common::run_with_backend_blocking(
        common::BackendType::Sqlite,
        append_and_scan_proceed_while_an_inline_flush_encodes,
    )
}

#[test]
fn append_and_scan_proceed_while_an_inline_flush_encodes_object_native() -> Result<(), String> {
    common::run_with_backend_blocking(
        common::BackendType::ObjectNative,
        append_and_scan_proceed_while_an_inline_flush_encodes,
    )
}

/// An append issued while the background inline flush encodes completes
/// without waiting for that encode, and a scan issued then reads every row
/// once. The rows the append added after the flush captured its input survive
/// the flush, and every row is read once after it publishes and after reopen.
async fn append_and_scan_proceed_while_an_inline_flush_encodes(
    fixture: common::TestFixture,
) -> TestResult {
    let schema = logs_schema();
    let runtime_env = SessionContext::new().runtime_env();
    let name = "flush_encode_unblocked";
    let table = Arc::new(create_logs_table(&fixture, name, Arc::clone(&runtime_env)).await?);
    let table_id = table.table_id().to_string();

    let mut hold = table.hold_inline_flush_encode().await;
    for append in 0..3 {
        let start = append * ROWS_PER_APPEND;
        common::insert_batch(&table, logs_batch(&schema, start..start + ROWS_PER_APPEND)).await?;
    }
    tokio::time::timeout(FLUSH_STEP_WITHIN, hold.wait_until_encoding())
        .await
        .map_err(|_| "the inline flush never reached its encode step")??;

    // The flush is now held in its encode with the first 3 000 rows as input.
    // Both steps run, then both are judged, so one run reports each.
    let started = std::time::Instant::now();
    let appended = tokio::time::timeout(
        UNBLOCKED_WITHIN,
        common::insert_batch(&table, logs_batch(&schema, 3_000..4_000)),
    )
    .await;
    let append_wait = started.elapsed();
    let started = std::time::Instant::now();
    let scanned = tokio::time::timeout(UNBLOCKED_WITHIN, scan_rows(Arc::clone(&table))).await;
    let scan_wait = started.elapsed();
    println!(
        "while the flush was held encoding: append took {append_wait:?}, scan took {scan_wait:?}"
    );
    let blocked: Vec<String> = [
        appended
            .is_err()
            .then(|| format!("an append had not completed after {append_wait:?}")),
        scanned
            .is_err()
            .then(|| format!("a scan had not returned after {scan_wait:?}")),
    ]
    .into_iter()
    .flatten()
    .collect();
    assert!(
        blocked.is_empty(),
        "waited for the inline flush's encode while it was held: {}",
        blocked.join("; ")
    );
    assert_eq!(appended.map_err(|_| "append timed out")??, 1_000);
    assert_eq!(
        scanned.map_err(|_| "scan timed out")??,
        expected_rows(0..4_000),
        "a scan during the flush's encode must read every acknowledged row once"
    );

    drop(hold);
    // The flush publishes its file and removes the three entries it captured;
    // the entry the append added during the encode stays inline.
    wait_for_inline_rows(&fixture, &table_id, ROWS_PER_APPEND).await?;
    assert_eq!(
        scan_rows(Arc::clone(&table)).await?,
        expected_rows(0..4_000),
        "after the flush publishes, every acknowledged row is read once"
    );

    table.drain_in_flight_maintenance().await?;
    drop(table);
    let reopened = Arc::new(
        fixture
            .data_store
            .open(
                Arc::clone(&fixture.catalog) as Arc<dyn MetadataCatalog>,
                runtime_env,
                name,
            )
            .await?,
    );
    assert_eq!(
        scan_rows(reopened).await?,
        expected_rows(0..4_000),
        "after reopen, every acknowledged row is read once"
    );
    Ok(())
}
