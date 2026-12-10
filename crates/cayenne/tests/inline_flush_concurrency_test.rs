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

#[test]
fn appends_and_a_flush_keep_the_inline_cache_without_refills_sqlite() -> Result<(), String> {
    common::run_with_backend_blocking(
        common::BackendType::Sqlite,
        appends_and_a_flush_keep_the_inline_cache_without_refills,
    )
}

#[test]
fn appends_and_a_flush_keep_the_inline_cache_without_refills_object_native() -> Result<(), String> {
    common::run_with_backend_blocking(
        common::BackendType::ObjectNative,
        appends_and_a_flush_keep_the_inline_cache_without_refills,
    )
}

/// Once a scan has filled the inline cache of a table without a primary key,
/// the table's own appends and a flush keep it current: each append's entry
/// is added at its publish, and the flush's publish drops the entries it
/// wrote to its file. The scans after every step read each acknowledged row
/// once without refilling the cache from the metastore, and the rows read
/// after reopen, from the metastore alone, are the same.
async fn appends_and_a_flush_keep_the_inline_cache_without_refills(
    fixture: common::TestFixture,
) -> TestResult {
    let schema = logs_schema();
    let runtime_env = SessionContext::new().runtime_env();
    let name = "inline_cache_own_appends";
    let table = Arc::new(create_logs_table(&fixture, name, Arc::clone(&runtime_env)).await?);
    let table_id = table.table_id().to_string();
    let mut hold = table.hold_inline_flush_encode().await;

    common::insert_batch(&table, logs_batch(&schema, 0..1_000)).await?;
    assert_eq!(
        scan_rows(Arc::clone(&table)).await?,
        expected_rows(0..1_000),
        "the first scan reads the first append's rows"
    );
    let filled = table.inline_cache_refills();
    assert!(
        filled >= 1,
        "precondition: the first scan fills the inline cache from the metastore"
    );

    // Each step, the rows the scan after it must read, and the refills since
    // the first scan's fill once it has.
    let mut refills = Vec::new();
    common::insert_batch(&table, logs_batch(&schema, 1_000..2_000)).await?;
    assert_eq!(
        scan_rows(Arc::clone(&table)).await?,
        expected_rows(0..2_000)
    );
    refills.push(("second append", table.inline_cache_refills() - filled));

    // The third append makes a flush due; it holds in its encode with the
    // three entries as its input.
    common::insert_batch(&table, logs_batch(&schema, 2_000..3_000)).await?;
    assert_eq!(
        scan_rows(Arc::clone(&table)).await?,
        expected_rows(0..3_000)
    );
    refills.push(("third append", table.inline_cache_refills() - filled));
    tokio::time::timeout(FLUSH_STEP_WITHIN, hold.wait_until_encoding())
        .await
        .map_err(|_| "the inline flush never reached its encode step")??;

    common::insert_batch(&table, logs_batch(&schema, 3_000..4_000)).await?;
    assert_eq!(
        scan_rows(Arc::clone(&table)).await?,
        expected_rows(0..4_000)
    );
    refills.push((
        "an append during the flush's encode",
        table.inline_cache_refills() - filled,
    ));

    // The flush publishes its file and removes the three entries it captured;
    // the fourth append's entry stays inline.
    drop(hold);
    wait_for_inline_rows(&fixture, &table_id, ROWS_PER_APPEND).await?;
    assert_eq!(
        scan_rows(Arc::clone(&table)).await?,
        expected_rows(0..4_000),
        "after the flush publishes, every acknowledged row is read once"
    );
    refills.push(("the flush's publish", table.inline_cache_refills() - filled));

    common::insert_batch(&table, logs_batch(&schema, 4_000..5_000)).await?;
    assert_eq!(
        scan_rows(Arc::clone(&table)).await?,
        expected_rows(0..5_000)
    );
    refills.push((
        "an append after the flush",
        table.inline_cache_refills() - filled,
    ));

    assert_eq!(
        refills,
        vec![
            ("second append", 0),
            ("third append", 0),
            ("an append during the flush's encode", 0),
            ("the flush's publish", 0),
            ("an append after the flush", 0),
        ],
        "refills of the inline cache from the metastore after its first fill, by the step \
         whose scan needed them"
    );

    table.drain_in_flight_maintenance().await?;
    drop(table);
    let reopened = reopen_logs_table(&fixture, name, runtime_env).await?;
    assert_eq!(
        scan_rows(reopened).await?,
        expected_rows(0..5_000),
        "after reopen, which reads the inline corpus from the metastore, every acknowledged row \
         is read once"
    );
    Ok(())
}

#[test]
fn back_to_back_appends_keep_the_inline_cache_current_sqlite() -> Result<(), String> {
    common::run_with_backend_blocking(
        common::BackendType::Sqlite,
        back_to_back_appends_keep_the_inline_cache_current,
    )
}

#[test]
fn back_to_back_appends_keep_the_inline_cache_current_object_native() -> Result<(), String> {
    common::run_with_backend_blocking(
        common::BackendType::ObjectNative,
        back_to_back_appends_keep_the_inline_cache_current,
    )
}

/// A table's own appends keep its inline cache current when they run back to
/// back, as an ingest stream's do: each append adds its entry to the cache at
/// its publish, so the next append finds the cache current and adds its own.
/// Once a scan has filled the cache, many appends with nothing between them
/// leave it holding every acknowledged row, and the scan after them reads each
/// row once without refilling the cache from the metastore.
async fn back_to_back_appends_keep_the_inline_cache_current(
    fixture: common::TestFixture,
) -> TestResult {
    const APPENDS: i64 = 40;
    let schema = logs_schema();
    let name = "inline_cache_back_to_back";
    let table = Arc::new(
        fixture
            .data_store
            .create(
                Arc::clone(&fixture.catalog) as Arc<dyn MetadataCatalog>,
                SessionContext::new().runtime_env(),
                CreateTableOptions {
                    table_name: name.to_string(),
                    schema: logs_schema(),
                    primary_key: vec![],
                    on_conflict: None,
                    base_path: fixture.data_store.base_path(name),
                    partition_column: None,
                    // No flush: every append's entry stays inline.
                    vortex_config: VortexConfig {
                        inline_flush_max_rows: 1_000_000_000,
                        ..inline_config()
                    },
                },
            )
            .await?,
    );

    common::insert_batch(&table, logs_batch(&schema, 0..ROWS_PER_APPEND)).await?;
    assert_eq!(
        scan_rows(Arc::clone(&table)).await?,
        expected_rows(0..ROWS_PER_APPEND),
        "the first scan reads the first append's rows"
    );
    let filled = table.inline_cache_refills();
    assert!(
        filled >= 1,
        "precondition: the first scan fills the inline cache from the metastore"
    );

    for append in 1..=APPENDS {
        let first = append * ROWS_PER_APPEND;
        common::insert_batch(&table, logs_batch(&schema, first..first + ROWS_PER_APPEND)).await?;
    }
    let total = (APPENDS + 1) * ROWS_PER_APPEND;
    assert_eq!(
        scan_rows(Arc::clone(&table)).await?,
        expected_rows(0..total),
        "the scan after the appends reads every acknowledged row once"
    );
    assert_eq!(
        table.inline_cache_refills() - filled,
        0,
        "{APPENDS} back-to-back appends left the inline cache behind, so the scan after them \
         refilled it from the metastore"
    );
    Ok(())
}

/// `SplitMix64`: a seeded generator, so a failing interleaving reruns exactly.
struct SplitMix(u64);

impl SplitMix {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    fn below(&mut self, bound: u64) -> u64 {
        self.next() % bound
    }
}

async fn reopen_logs_table(
    fixture: &common::TestFixture,
    name: &str,
    runtime_env: Arc<datafusion::execution::runtime_env::RuntimeEnv>,
) -> Result<Arc<CayenneTableProvider>, Box<dyn std::error::Error>> {
    Ok(Arc::new(
        fixture
            .data_store
            .open(
                Arc::clone(&fixture.catalog) as Arc<dyn MetadataCatalog>,
                runtime_env,
                name,
            )
            .await?,
    ))
}

async fn delete_rows(table: Arc<CayenneTableProvider>, predicate: &str) -> Result<u64, String> {
    let ctx = SessionContext::new();
    ctx.register_table("logs", table)
        .map_err(|e| e.to_string())?;
    let batches = ctx
        .sql(&format!("DELETE FROM logs WHERE {predicate}"))
        .await
        .map_err(|e| e.to_string())?
        .collect()
        .await
        .map_err(|e| e.to_string())?;
    let batch = batches.first().ok_or("a delete returns its count")?;
    Ok(batch
        .column(0)
        .as_any()
        .downcast_ref::<arrow::array::UInt64Array>()
        .ok_or("the delete count is UInt64")?
        .value(0))
}

#[test]
fn a_flush_whose_input_a_delete_rewrote_restarts_sqlite() -> Result<(), String> {
    common::run_with_backend_blocking(
        common::BackendType::Sqlite,
        a_flush_whose_input_a_delete_rewrote_restarts,
    )
}

#[test]
fn a_flush_whose_input_a_delete_rewrote_restarts_object_native() -> Result<(), String> {
    common::run_with_backend_blocking(
        common::BackendType::ObjectNative,
        a_flush_whose_input_a_delete_rewrote_restarts,
    )
}

/// A delete that rewrites inline entries the held flush already read: had the
/// flush published, its file would bring the deleted rows back. It discards
/// its file instead and flushes again, so the deleted rows stay deleted and
/// every other row is read once.
async fn a_flush_whose_input_a_delete_rewrote_restarts(fixture: common::TestFixture) -> TestResult {
    let schema = logs_schema();
    let runtime_env = SessionContext::new().runtime_env();
    let name = "flush_input_rewritten";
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

    // The delete rewrites the first captured entry and removes half of the
    // second; the append adds an entry the flush did not capture.
    let deleted = tokio::time::timeout(
        UNBLOCKED_WITHIN,
        delete_rows(Arc::clone(&table), "id < 1500"),
    )
    .await
    .map_err(|_| "a delete waited for the inline flush's encode")??;
    assert_eq!(deleted, 1_500);
    tokio::time::timeout(
        UNBLOCKED_WITHIN,
        common::insert_batch(&table, logs_batch(&schema, 3_000..4_000)),
    )
    .await
    .map_err(|_| "an append waited for the inline flush's encode")??;
    assert_eq!(
        scan_rows(Arc::clone(&table)).await?,
        expected_rows(1_500..4_000)
    );
    assert_eq!(table.inline_flush_restarts(), 0, "precondition");

    drop(hold);
    table.drain_in_flight_maintenance().await?;
    assert_eq!(
        table.inline_flush_restarts(),
        1,
        "the flush must discard the file it encoded from the rewritten entries and flush again"
    );
    // The flush that ran again under the write lock read the whole corpus.
    wait_for_inline_rows(&fixture, &table_id, 0).await?;
    assert_eq!(
        scan_rows(Arc::clone(&table)).await?,
        expected_rows(1_500..4_000),
        "deleted rows stay deleted and every other row is read once"
    );
    drop(table);
    let reopened = reopen_logs_table(&fixture, name, runtime_env).await?;
    assert_eq!(scan_rows(reopened).await?, expected_rows(1_500..4_000));
    Ok(())
}

#[test]
fn a_restart_at_each_flush_step_reads_every_row_once_sqlite() -> Result<(), String> {
    common::run_with_backend_blocking(
        common::BackendType::Sqlite,
        a_restart_at_each_flush_step_reads_every_row_once,
    )
}

#[test]
fn a_restart_at_each_flush_step_reads_every_row_once_object_native() -> Result<(), String> {
    common::run_with_backend_blocking(
        common::BackendType::ObjectNative,
        a_restart_at_each_flush_step_reads_every_row_once,
    )
}

/// The process stops while a flush is at each of its steps, and a new instance
/// opens the table: every acknowledged row is read exactly once. Before its
/// commit the flush's file is discarded and the rows are still inline; after
/// it, the file is the table's and the rows are no longer inline.
async fn a_restart_at_each_flush_step_reads_every_row_once(
    fixture: common::TestFixture,
) -> TestResult {
    use cayenne::provider::InlineFlushStep;

    let schema = logs_schema();
    for (step, inline_after_restart) in [
        (InlineFlushStep::Encode, 4_000),
        (InlineFlushStep::Commit, 3_000),
        (InlineFlushStep::Publish, 0),
    ] {
        let runtime_env = SessionContext::new().runtime_env();
        let name = format!("flush_restart_at_{step:?}").to_lowercase();
        let table = Arc::new(create_logs_table(&fixture, &name, Arc::clone(&runtime_env)).await?);
        let table_id = table.table_id().to_string();

        let mut hold = table.hold_inline_flush_at(step).await;
        for append in 0..3 {
            let start = append * ROWS_PER_APPEND;
            common::insert_batch(&table, logs_batch(&schema, start..start + ROWS_PER_APPEND))
                .await?;
        }
        tokio::time::timeout(FLUSH_STEP_WITHIN, hold.wait_until_reached())
            .await
            .map_err(|_| format!("the inline flush never reached {step:?}"))??;
        let mut acknowledged = 3_000;
        if step == InlineFlushStep::Encode {
            // The encode holds no lock, so an append lands meanwhile.
            common::insert_batch(&table, logs_batch(&schema, 3_000..4_000)).await?;
            acknowledged = 4_000;
        }

        // The process stops here: this instance never takes another step.
        let _ = tokio::time::timeout(Duration::from_millis(50), table.quiesce()).await;
        std::mem::forget(hold);

        let reopened = reopen_logs_table(&fixture, &name, Arc::clone(&runtime_env)).await?;
        assert_eq!(
            scan_rows(Arc::clone(&reopened)).await?,
            expected_rows(0..acknowledged),
            "after a restart at {step:?}, every acknowledged row is read once"
        );
        assert_eq!(
            fixture.catalog.get_inlined_data_count(&table_id).await?,
            inline_after_restart,
            "after a restart at {step:?}"
        );
        // The table takes writes and flushes again afterwards. The append makes
        // a background flush due; a direct flush runs only once it is done.
        common::insert_batch(&reopened, logs_batch(&schema, 10_000..11_000)).await?;
        reopened.drain_in_flight_maintenance().await?;
        reopened.checkpoint_inlined_data().await?;
        wait_for_inline_rows(&fixture, &table_id, 0).await?;
        let mut expected = expected_rows(0..acknowledged);
        expected.extend(expected_rows(10_000..11_000));
        assert_eq!(
            scan_rows(Arc::clone(&reopened)).await?,
            expected,
            "after a restart at {step:?} and another flush"
        );
        reopened.drain_in_flight_maintenance().await?;
        drop(reopened);
        let again = reopen_logs_table(&fixture, &name, runtime_env).await?;
        assert_eq!(
            scan_rows(again).await?,
            expected,
            "after a second restart following one at {step:?}"
        );
    }
    Ok(())
}

/// A table with a primary key that upserts: its flush still holds `write_lock`
/// across the encode, but no longer the listing fence.
async fn create_upsert_table(
    fixture: &common::TestFixture,
    name: &str,
    runtime_env: Arc<datafusion::execution::runtime_env::RuntimeEnv>,
) -> Result<CayenneTableProvider, Box<dyn std::error::Error>> {
    use datafusion_table_providers::util::{
        column_reference::ColumnReference, on_conflict::OnConflict,
    };
    fixture
        .data_store
        .create(
            Arc::clone(&fixture.catalog) as Arc<dyn MetadataCatalog>,
            runtime_env,
            CreateTableOptions {
                table_name: name.to_string(),
                schema: logs_schema(),
                primary_key: vec!["id".to_string()],
                on_conflict: Some(OnConflict::Upsert(ColumnReference::new(vec![
                    "id".to_string(),
                ]))),
                base_path: fixture.data_store.base_path(name),
                partition_column: None,
                vortex_config: inline_config(),
            },
        )
        .await
}

async fn reopen_upsert_table(
    fixture: &common::TestFixture,
    name: &str,
    runtime_env: Arc<datafusion::execution::runtime_env::RuntimeEnv>,
) -> Result<Arc<CayenneTableProvider>, Box<dyn std::error::Error>> {
    reopen_logs_table(fixture, name, runtime_env).await
}

fn versioned_batch(schema: &SchemaRef, ids: &[i64], version: u64) -> RecordBatch {
    let bodies: Vec<String> = ids.iter().map(|id| format!("v{version} {id}")).collect();
    RecordBatch::try_new(
        Arc::clone(schema),
        vec![
            Arc::new(Int64Array::from(ids.to_vec())),
            Arc::new(StringArray::from(bodies)),
        ],
    )
    .expect("versioned batch")
}

#[test]
fn a_scan_proceeds_while_a_primary_key_flush_encodes_sqlite() -> Result<(), String> {
    common::run_with_backend_blocking(
        common::BackendType::Sqlite,
        a_scan_proceeds_while_a_primary_key_flush_encodes,
    )
}

#[test]
fn a_scan_proceeds_while_a_primary_key_flush_encodes_object_native() -> Result<(), String> {
    common::run_with_backend_blocking(
        common::BackendType::ObjectNative,
        a_scan_proceeds_while_a_primary_key_flush_encodes,
    )
}

/// A primary-key table's flush encodes its new protected snapshot off the
/// listing fence, so a scan reads every live row once while it encodes, and a
/// restart at its commit or publish step reads every row once too.
async fn a_scan_proceeds_while_a_primary_key_flush_encodes(
    fixture: common::TestFixture,
) -> TestResult {
    use cayenne::provider::InlineFlushStep;

    let schema = logs_schema();
    let runtime_env = SessionContext::new().runtime_env();
    let name = "pk_flush_encode";
    let table = Arc::new(create_upsert_table(&fixture, name, Arc::clone(&runtime_env)).await?);
    let table_id = table.table_id().to_string();

    // 0..2000 at v1, then 1000..3000 at v2: the second append upserts half of
    // the first and crosses the flush threshold.
    let mut hold = table.hold_inline_flush_encode().await;
    common::insert_batch(
        &table,
        versioned_batch(&schema, &(0..1_000).collect::<Vec<_>>(), 1),
    )
    .await?;
    common::insert_batch(
        &table,
        versioned_batch(&schema, &(1_000..2_000).collect::<Vec<_>>(), 1),
    )
    .await?;
    common::insert_batch(
        &table,
        versioned_batch(&schema, &(1_000..3_000).collect::<Vec<_>>(), 2),
    )
    .await?;
    let expected: Vec<(i64, String)> = (0..3_000)
        .map(|id| (id, format!("v{} {id}", if id < 1_000 { 1 } else { 2 })))
        .collect();
    tokio::time::timeout(FLUSH_STEP_WITHIN, hold.wait_until_encoding())
        .await
        .map_err(|_| "the inline flush never reached its encode step")??;
    let during = tokio::time::timeout(UNBLOCKED_WITHIN, scan_rows(Arc::clone(&table)))
        .await
        .map_err(|_| "a scan waited for a primary-key flush's encode")??;
    assert_eq!(
        during, expected,
        "a scan during the encode reads each live row once"
    );
    drop(hold);
    table.drain_in_flight_maintenance().await?;
    wait_for_inline_rows(&fixture, &table_id, 0).await?;
    assert_eq!(scan_rows(Arc::clone(&table)).await?, expected);

    // Upserts after the flush supersede the flushed rows exactly once.
    common::insert_batch(&table, versioned_batch(&schema, &[0, 2_999], 3)).await?;
    let mut expected = expected;
    expected[0].1 = "v3 0".to_string();
    expected[2_999].1 = "v3 2999".to_string();
    assert_eq!(scan_rows(Arc::clone(&table)).await?, expected);

    // A restart at the commit step leaves the rows inline (the two upserted
    // above and the three appends below); at the publish step the snapshot
    // holds them.
    let mut table = table;
    for (round, (step, inline_after_restart)) in [
        (InlineFlushStep::Commit, 3_002),
        (InlineFlushStep::Publish, 0),
    ]
    .into_iter()
    .enumerate()
    {
        let base = 5_000 + i64::try_from(round)? * 10_000;
        let ids: Vec<i64> = (base..base + 3_000).collect();
        let mut hold = table.hold_inline_flush_at(step).await;
        for chunk in ids.chunks(1_000) {
            common::insert_batch(&table, versioned_batch(&schema, chunk, 4)).await?;
        }
        expected.extend(ids.iter().map(|id| (*id, format!("v4 {id}"))));
        tokio::time::timeout(FLUSH_STEP_WITHIN, hold.wait_until_reached())
            .await
            .map_err(|_| format!("the primary-key flush never reached {step:?}"))??;

        // The process stops here: this instance never takes another step.
        let _ = tokio::time::timeout(Duration::from_millis(50), table.quiesce()).await;
        std::mem::forget(hold);
        let reopened = reopen_upsert_table(&fixture, name, Arc::clone(&runtime_env)).await?;
        assert_eq!(
            scan_rows(Arc::clone(&reopened)).await?,
            expected,
            "after a restart at {step:?}, every live row is read once"
        );
        assert_eq!(
            fixture.catalog.get_inlined_data_count(&table_id).await?,
            inline_after_restart,
            "after a restart at {step:?}"
        );
        reopened.drain_in_flight_maintenance().await?;
        reopened.checkpoint_inlined_data().await?;
        assert_eq!(scan_rows(Arc::clone(&reopened)).await?, expected);
        // Upserting keys flushed before the restart supersedes them once.
        let first = ids[0];
        let last = ids[ids.len() - 1];
        common::insert_batch(&reopened, versioned_batch(&schema, &[first, last], 5)).await?;
        for (id, body) in &mut expected {
            if *id == first || *id == last {
                *body = format!("v5 {id}");
            }
        }
        assert_eq!(scan_rows(Arc::clone(&reopened)).await?, expected);
        reopened.drain_in_flight_maintenance().await?;
        table = reopened;
    }
    drop(table);
    let again = reopen_upsert_table(&fixture, name, runtime_env).await?;
    assert_eq!(scan_rows(again).await?, expected, "after a final restart");
    Ok(())
}

/// The rows a model of the operation history holds: ids, each with the body
/// the tests write for it.
fn model_rows(ids: &std::collections::BTreeSet<i64>) -> Vec<(i64, String)> {
    ids.iter()
        .map(|id| (*id, format!("log line {id}")))
        .collect()
}

/// Seeds the randomized histories run with: `INLINE_FLUSH_HISTORY_SEED`
/// reruns one, otherwise a fixed set.
fn history_seeds() -> Vec<u64> {
    match std::env::var("INLINE_FLUSH_HISTORY_SEED") {
        Ok(seed) => vec![seed.parse().expect("INLINE_FLUSH_HISTORY_SEED is a u64")],
        Err(_) => vec![0x5EED_0001, 0x5EED_0002, 0x5EED_0003, 0x5EED_0004],
    }
}

#[test]
fn randomized_histories_match_a_row_model_sqlite() -> Result<(), String> {
    common::run_with_backend_blocking(
        common::BackendType::Sqlite,
        randomized_histories_match_a_row_model,
    )
}

#[test]
fn randomized_histories_match_a_row_model_object_native() -> Result<(), String> {
    common::run_with_backend_blocking(
        common::BackendType::ObjectNative,
        randomized_histories_match_a_row_model,
    )
}

/// Seeded histories of appends, deletes, scans, flushes (background ones, some
/// held in their encode while appends, deletes and scans run, and explicit
/// ones) and reopens, checked against an in-memory model of the rows after
/// every scan: the exact row multiset, never only a count.
async fn randomized_histories_match_a_row_model(fixture: common::TestFixture) -> TestResult {
    for seed in history_seeds() {
        if let Err(error) = randomized_history(&fixture, seed).await {
            return Err(format!(
                "seed {seed:#x} (rerun with INLINE_FLUSH_HISTORY_SEED={seed}): {error}"
            )
            .into());
        }
    }
    Ok(())
}

async fn randomized_history(fixture: &common::TestFixture, seed: u64) -> TestResult {
    const STEPS: usize = 60;
    let schema = logs_schema();
    let runtime_env = SessionContext::new().runtime_env();
    let name = format!("flush_history_{seed:x}");
    let mut table = Arc::new(create_logs_table(fixture, &name, Arc::clone(&runtime_env)).await?);
    let mut rng = SplitMix(seed);
    let mut model = std::collections::BTreeSet::new();
    let mut next_id = 0_i64;
    let mut history: Vec<String> = Vec::new();
    let mut held_reached = 0_usize;

    macro_rules! check {
        ($what:expr) => {{
            let got = scan_rows(Arc::clone(&table)).await?;
            if got != model_rows(&model) {
                return Err(format!(
                    "{}: scanned {} rows, the model holds {}; history: {history:?}",
                    $what,
                    got.len(),
                    model.len()
                )
                .into());
            }
        }};
    }

    for _ in 0..STEPS {
        match rng.below(100) {
            0..=44 => {
                // Mostly inline appends; some exceed `inline_max_rows` and take
                // the staged-file path instead.
                let rows = 1 + i64::try_from(rng.below(2_400))?;
                common::insert_batch(&table, logs_batch(&schema, next_id..next_id + rows)).await?;
                model.extend(next_id..next_id + rows);
                history.push(format!("append ids {next_id}..{}", next_id + rows));
                next_id += rows;
            }
            45..=54 => {
                let modulus = 2 + i64::try_from(rng.below(6))?;
                let remainder = i64::try_from(rng.below(u64::try_from(modulus)?))?;
                history.push(format!("delete where id % {modulus} = {remainder}"));
                let deleted =
                    delete_rows(Arc::clone(&table), &format!("id % {modulus} = {remainder}"))
                        .await?;
                let before = model.len();
                model.retain(|id| id % modulus != remainder);
                if usize::try_from(deleted)? != before - model.len() {
                    return Err(format!(
                        "a delete reported {deleted} rows, the model removed {}; history: {history:?}",
                        before - model.len()
                    )
                    .into());
                }
            }
            55..=69 => {
                history.push("scan".to_string());
                check!("scan");
            }
            70..=84 => {
                // Appends until a background flush is due, held in its encode
                // while more appends, a delete and a scan run.
                table.drain_in_flight_maintenance().await?;
                let mut hold = table.hold_inline_flush_encode().await;
                let mut reached = false;
                for _ in 0..6 {
                    let rows = 500 + i64::try_from(rng.below(1_000))?;
                    common::insert_batch(&table, logs_batch(&schema, next_id..next_id + rows))
                        .await?;
                    model.extend(next_id..next_id + rows);
                    history.push(format!("append ids {next_id}..{}", next_id + rows));
                    next_id += rows;
                    if tokio::time::timeout(Duration::from_millis(200), hold.wait_until_encoding())
                        .await
                        .is_ok()
                    {
                        reached = true;
                        break;
                    }
                }
                history.push(format!("held flush, reached its encode: {reached}"));
                if reached {
                    held_reached += 1;
                    let rows = 1 + i64::try_from(rng.below(1_500))?;
                    tokio::time::timeout(
                        UNBLOCKED_WITHIN,
                        common::insert_batch(&table, logs_batch(&schema, next_id..next_id + rows)),
                    )
                    .await
                    .map_err(|_| "an append waited for a held flush's encode")??;
                    model.extend(next_id..next_id + rows);
                    history.push(format!("append ids {next_id}..{}", next_id + rows));
                    next_id += rows;
                    if rng.below(2) == 0 {
                        let modulus = 2 + i64::try_from(rng.below(6))?;
                        let remainder = i64::try_from(rng.below(u64::try_from(modulus)?))?;
                        history.push(format!("delete where id % {modulus} = {remainder}"));
                        tokio::time::timeout(
                            UNBLOCKED_WITHIN,
                            delete_rows(
                                Arc::clone(&table),
                                &format!("id % {modulus} = {remainder}"),
                            ),
                        )
                        .await
                        .map_err(|_| "a delete waited for a held flush's encode")??;
                        model.retain(|id| id % modulus != remainder);
                    }
                    check!("scan during a held flush's encode");
                }
                drop(hold);
                table.drain_in_flight_maintenance().await?;
                check!("scan after a held flush");
            }
            85..=94 => {
                history.push("flush".to_string());
                table.drain_in_flight_maintenance().await?;
                table.checkpoint_inlined_data().await?;
                check!("scan after a flush");
            }
            _ => {
                history.push("reopen".to_string());
                table.drain_in_flight_maintenance().await?;
                drop(table);
                table = reopen_logs_table(fixture, &name, Arc::clone(&runtime_env)).await?;
                check!("scan after a reopen");
            }
        }
    }
    table.drain_in_flight_maintenance().await?;
    check!("final scan");
    drop(table);
    table = reopen_logs_table(fixture, &name, runtime_env).await?;
    check!("final scan after a reopen");
    println!(
        "seed {seed:#x}: {} rows live, {held_reached} held flushes reached their encode, {} restarted",
        model.len(),
        table.inline_flush_restarts(),
    );
    Ok(())
}

/// Run `test_fn` on a multi-threaded runtime, so a background flush, appends
/// and scans run in parallel rather than interleaving at await points.
fn run_multi_thread<F, Fut>(backend: common::BackendType, test_fn: F) -> Result<(), String>
where
    F: FnOnce(common::TestFixture) -> Fut + Send + 'static,
    Fut: std::future::Future<Output = TestResult> + 'static,
{
    let outcome = std::thread::Builder::new()
        .stack_size(common::TEST_STACK_SIZE)
        .spawn(move || {
            tokio::runtime::Builder::new_multi_thread()
                .worker_threads(4)
                .thread_stack_size(common::TEST_STACK_SIZE)
                .enable_all()
                .build()
                .map_err(|e| format!("failed to build tokio runtime: {e}"))?
                .block_on(async move {
                    common::run_with_backend(backend, test_fn)
                        .await
                        .map_err(|e| e.to_string())
                })
        })
        .map_err(|e| format!("failed to spawn test thread: {e}"))?
        .join();
    match outcome {
        Ok(result) => result,
        Err(payload) => std::panic::resume_unwind(payload),
    }
}

#[test]
fn parallel_scans_read_each_row_once_while_flushes_publish_sqlite() -> Result<(), String> {
    run_multi_thread(
        common::BackendType::Sqlite,
        parallel_scans_read_each_row_once_while_flushes_publish,
    )
}

#[test]
fn parallel_scans_read_each_row_once_while_flushes_publish_object_native() -> Result<(), String> {
    run_multi_thread(
        common::BackendType::ObjectNative,
        parallel_scans_read_each_row_once_while_flushes_publish,
    )
}

/// Appends flow while background flushes encode and publish, and scans run in
/// parallel the whole time. Each scan must read rows `0..n` exactly once for
/// some `n` between the rows acknowledged before it started and after it
/// returned: a row read twice (from the corpus and the file) or not at all
/// (from neither) fails it.
async fn parallel_scans_read_each_row_once_while_flushes_publish(
    fixture: common::TestFixture,
) -> TestResult {
    use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
    const APPENDS: i64 = 40;

    let schema = logs_schema();
    let runtime_env = SessionContext::new().runtime_env();
    let name = "flush_parallel_scans";
    let table = Arc::new(create_logs_table(&fixture, name, Arc::clone(&runtime_env)).await?);
    let table_id = table.table_id().to_string();
    let acknowledged = Arc::new(AtomicI64::new(0));
    let done = Arc::new(AtomicBool::new(false));

    let mut scanners = Vec::new();
    for _ in 0..3 {
        let table = Arc::clone(&table);
        let acknowledged = Arc::clone(&acknowledged);
        let done = Arc::clone(&done);
        scanners.push(tokio::spawn(async move {
            let mut scans = 0_u64;
            while !done.load(Ordering::Acquire) {
                let before = acknowledged.load(Ordering::Acquire);
                let rows = scan_rows(Arc::clone(&table)).await?;
                let after = acknowledged.load(Ordering::Acquire);
                let n = i64::try_from(rows.len()).map_err(|e| e.to_string())?;
                if n < before || n > after || rows != expected_rows(0..n) {
                    return Err(format!(
                        "a scan read {} rows while {before}..={after} were acknowledged, or not \
                         rows 0..{n} each once",
                        rows.len()
                    ));
                }
                scans += 1;
            }
            Ok::<u64, String>(scans)
        }));
    }
    for append in 0..APPENDS {
        let start = append * ROWS_PER_APPEND;
        common::insert_batch(&table, logs_batch(&schema, start..start + ROWS_PER_APPEND)).await?;
        acknowledged.store(start + ROWS_PER_APPEND, Ordering::Release);
    }
    table.drain_in_flight_maintenance().await?;
    done.store(true, Ordering::Release);
    let mut scans = 0;
    for scanner in scanners {
        scans += scanner.await??;
    }
    let total = APPENDS * ROWS_PER_APPEND;
    let inline_rows = fixture.catalog.get_inlined_data_count(&table_id).await?;
    println!("{scans} parallel scans checked; {inline_rows} of {total} rows still inline");
    assert!(
        inline_rows < total - FLUSH_MAX_ROWS,
        "the background flushes must have run for the scans to check anything"
    );
    assert!(scans > 0, "the scans must have run");
    assert_eq!(
        scan_rows(Arc::clone(&table)).await?,
        expected_rows(0..total)
    );
    drop(table);
    let reopened = reopen_logs_table(&fixture, name, runtime_env).await?;
    assert_eq!(scan_rows(reopened).await?, expected_rows(0..total));
    Ok(())
}

/// A flush whose future is dropped after it staged its file and before its
/// metastore commit leaves its entries inline, and the next flush writes their
/// rows again. The first flush's staged file must never be published beside
/// the second's: every row is read once, and again after a reopen recovers
/// whatever the first flush left. For a table without a primary key.
async fn a_flush_cancelled_before_its_commit_leaves_no_second_copy_of_a_later_flush(
    fixture: common::TestFixture,
) -> TestResult {
    use cayenne::provider::InlineFlushStep;

    let schema = logs_schema();
    let runtime_env = SessionContext::new().runtime_env();
    let name = "flush_cancelled_before_commit".to_string();
    let table = Arc::new(
        fixture
            .data_store
            .create(
                Arc::clone(&fixture.catalog) as Arc<dyn MetadataCatalog>,
                Arc::clone(&runtime_env),
                CreateTableOptions {
                    table_name: name.clone(),
                    schema: logs_schema(),
                    primary_key: vec![],
                    on_conflict: None,
                    base_path: fixture.data_store.base_path(&name),
                    partition_column: None,
                    vortex_config: no_background_flush_config(),
                },
            )
            .await?,
    );
    let table_id = table.table_id().to_string();
    for append in 0..3 {
        let start = append * ROWS_PER_APPEND;
        common::insert_batch(&table, logs_batch(&schema, start..start + ROWS_PER_APPEND)).await?;
    }
    let entries = fixture.catalog.get_inlined_data_count(&table_id).await?;

    let mut hold = table.hold_inline_flush_at(InlineFlushStep::Commit).await;
    let flush = tokio::spawn({
        let table = Arc::clone(&table);
        async move { table.checkpoint_inlined_data().await.map(|_| ()) }
    });
    tokio::time::timeout(FLUSH_STEP_WITHIN, hold.wait_until_reached())
        .await
        .map_err(|_| "the flush never reached its commit step")??;
    flush.abort();
    assert!(
        flush.await.is_err_and(|error| error.is_cancelled()),
        "the flush is cancelled at its commit step"
    );
    drop(hold);
    assert_eq!(
        fixture.catalog.get_inlined_data_count(&table_id).await?,
        entries,
        "precondition: the cancelled flush committed nothing"
    );

    table.checkpoint_inlined_data().await?;
    assert_eq!(
        fixture.catalog.get_inlined_data_count(&table_id).await?,
        0,
        "precondition: the second flush committed"
    );
    assert_eq!(
        scan_rows(Arc::clone(&table)).await?,
        expected_rows(0..3_000),
        "every row is read once after the second flush"
    );

    drop(table);
    let reopened = reopen_logs_table(&fixture, &name, runtime_env).await?;
    assert_eq!(
        scan_rows(Arc::clone(&reopened)).await?,
        expected_rows(0..3_000),
        "after a reopen every row is read once"
    );
    common::insert_batch(&reopened, logs_batch(&schema, 5_000..5_010)).await?;
    let mut expected = expected_rows(0..3_000);
    expected.extend(expected_rows(5_000..5_010));
    assert_eq!(scan_rows(reopened).await?, expected, "and it takes writes");
    Ok(())
}

#[test]
fn a_flush_cancelled_before_its_commit_leaves_no_second_copy_of_a_later_flush_sqlite()
-> Result<(), String> {
    common::run_with_backend_blocking(
        common::BackendType::Sqlite,
        a_flush_cancelled_before_its_commit_leaves_no_second_copy_of_a_later_flush,
    )
}

#[test]
fn a_flush_cancelled_before_its_commit_leaves_no_second_copy_of_a_later_flush_object_native()
-> Result<(), String> {
    common::run_with_backend_blocking(
        common::BackendType::ObjectNative,
        a_flush_cancelled_before_its_commit_leaves_no_second_copy_of_a_later_flush,
    )
}

/// Inline caps that admit every append and never make a background flush due,
/// so a test drives every flush itself.
fn no_background_flush_config() -> VortexConfig {
    VortexConfig {
        inline_flush_max_rows: 1_000_000_000,
        ..inline_config()
    }
}

#[test]
fn a_flush_cancelled_after_its_commit_refuses_writes_until_reopened_sqlite() -> Result<(), String> {
    common::run_with_backend_blocking(
        common::BackendType::Sqlite,
        a_flush_cancelled_after_its_commit_refuses_writes_until_reopened,
    )
}

#[test]
fn a_flush_cancelled_after_its_commit_refuses_writes_until_reopened_object_native()
-> Result<(), String> {
    common::run_with_backend_blocking(
        common::BackendType::ObjectNative,
        a_flush_cancelled_after_its_commit_refuses_writes_until_reopened,
    )
}

/// A flush whose future is dropped between its metastore commit and the
/// in-memory publish that follows it — a cancelled caller — leaves the
/// in-memory view out of step with the catalog. The table must then refuse
/// writes, since a later flush would write the removed entries' rows again from
/// the stale view, and a reopen must read every row exactly once. For a table
/// without a primary key and one with.
async fn a_flush_cancelled_after_its_commit_refuses_writes_until_reopened(
    fixture: common::TestFixture,
) -> TestResult {
    use cayenne::provider::InlineFlushStep;
    use datafusion_table_providers::util::{
        column_reference::ColumnReference, on_conflict::OnConflict,
    };

    let schema = logs_schema();
    for keyed in [false, true] {
        let runtime_env = SessionContext::new().runtime_env();
        let name = format!("flush_cancelled_after_commit_{keyed}");
        let table = Arc::new(
            fixture
                .data_store
                .create(
                    Arc::clone(&fixture.catalog) as Arc<dyn MetadataCatalog>,
                    Arc::clone(&runtime_env),
                    CreateTableOptions {
                        table_name: name.clone(),
                        schema: logs_schema(),
                        primary_key: if keyed {
                            vec!["id".to_string()]
                        } else {
                            vec![]
                        },
                        on_conflict: keyed.then(|| {
                            OnConflict::Upsert(ColumnReference::new(vec!["id".to_string()]))
                        }),
                        base_path: fixture.data_store.base_path(&name),
                        partition_column: None,
                        vortex_config: no_background_flush_config(),
                    },
                )
                .await?,
        );
        let table_id = table.table_id().to_string();
        for append in 0..3 {
            let start = append * ROWS_PER_APPEND;
            common::insert_batch(&table, logs_batch(&schema, start..start + ROWS_PER_APPEND))
                .await?;
        }

        let mut hold = table.hold_inline_flush_at(InlineFlushStep::Publish).await;
        let flush = tokio::spawn({
            let table = Arc::clone(&table);
            async move { table.checkpoint_inlined_data().await.map(|_| ()) }
        });
        tokio::time::timeout(FLUSH_STEP_WITHIN, hold.wait_until_reached())
            .await
            .map_err(|_| "the flush never reached its publish step")??;
        flush.abort();
        assert!(
            flush.await.is_err_and(|error| error.is_cancelled()),
            "the flush is cancelled at its publish step"
        );
        drop(hold);
        assert_eq!(
            fixture.catalog.get_inlined_data_count(&table_id).await?,
            0,
            "precondition: the flush's commit landed before it was cancelled"
        );

        // A table that reads its committed state from the object-native
        // location refuses queries too, and reloads on its own; another keeps
        // serving the view it had and waits for a restart.
        let object_native = matches!(fixture.backend_type, common::BackendType::ObjectNative);
        let refusal = if object_native {
            "an earlier write could not confirm whether it committed, so writes and queries are refused until the dataset reloads from its state location, which Spice does on its own once the location answers"
        } else {
            "an earlier write could not confirm whether it committed, so writes are refused until the table is reloaded from its catalog. Restart Spice to reload it"
        };
        let refused = common::insert_batch(&table, logs_batch(&schema, 5_000..5_010)).await;
        assert!(
            refused
                .as_ref()
                .is_err_and(|error| error.to_string().contains(refusal)),
            "a write after the cancelled publication must be refused until a reload: {refused:?}"
        );
        let read = scan_rows(Arc::clone(&table)).await;
        if object_native {
            assert!(
                read.as_ref().is_err_and(|error| error.contains(refusal)),
                "a query must be refused until a reload: {read:?}"
            );
        } else {
            assert_eq!(
                read?,
                expected_rows(0..3_000),
                "readers keep reading every row once from the view they had"
            );
        }

        drop(table);
        let reopened = reopen_logs_table(&fixture, &name, runtime_env).await?;
        assert_eq!(
            scan_rows(Arc::clone(&reopened)).await?,
            expected_rows(0..3_000),
            "after a reopen every row is read once (keyed: {keyed})"
        );
        common::insert_batch(&reopened, logs_batch(&schema, 5_000..5_010)).await?;
        let mut expected = expected_rows(0..3_000);
        expected.extend(expected_rows(5_000..5_010));
        assert_eq!(
            scan_rows(reopened).await?,
            expected,
            "and it takes writes again"
        );
    }
    Ok(())
}
