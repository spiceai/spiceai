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

/// `logs_schema` with a nullable column, so a statistics record has null
/// counts to keep.
fn nullable_logs_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("body", DataType::Utf8, false),
        Field::new("trace", DataType::Int64, true),
    ]))
}

/// Rows of [`nullable_logs_schema`]: every fourth `trace` is null.
fn nullable_logs_batch(schema: &SchemaRef, ids: std::ops::Range<i64>) -> RecordBatch {
    let bodies: Vec<String> = ids.clone().map(|id| format!("log line {id}")).collect();
    let trace: Int64Array = ids.clone().map(|id| (id % 4 != 0).then_some(id)).collect();
    RecordBatch::try_new(
        Arc::clone(schema),
        vec![
            Arc::new(Int64Array::from_iter_values(ids)),
            Arc::new(StringArray::from(bodies)),
            Arc::new(trace),
        ],
    )
    .expect("nullable logs batch")
}

async fn create_nullable_logs_table(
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
                schema: nullable_logs_schema(),
                primary_key: vec![],
                on_conflict: None,
                base_path: fixture.data_store.base_path(name),
                partition_column: None,
                vortex_config: inline_config(),
            },
        )
        .await
}

/// What the table's statistics record states: its row count, whether that
/// count is exact, the bounds of `id`, the null count of `trace`, and the
/// distinct values its sketches estimate for `id` and `trace` (`None` without
/// a sketch).
#[derive(Debug, PartialEq, Eq)]
struct RecordedStatistics {
    rows: i64,
    rows_exact: bool,
    id_bounds: Option<(i64, i64)>,
    trace_nulls: Option<usize>,
    distinct_ids: Option<u64>,
    distinct_traces: Option<u64>,
}

async fn recorded_statistics(
    fixture: &common::TestFixture,
    table_id: &str,
) -> Result<RecordedStatistics, Box<dyn std::error::Error>> {
    let record = fixture
        .catalog
        .get_table_statistics(table_id)
        .await?
        .ok_or("the table has a statistics record")?;
    let schema = nullable_logs_schema();
    let columns = cayenne::stats::deserialize_file_statistics(&record.statistics_blob, &schema)?;
    let sketches = record
        .ndv_sketches
        .as_deref()
        .map(cayenne::hll::NdvSketches::deserialize)
        .transpose()?;
    let columns =
        cayenne::stats::file_statistics_to_df(&columns, &schema, record.num_rows).column_statistics;
    let id_bound = |bound: &datafusion::common::stats::Precision<
        datafusion::scalar::ScalarValue,
    >| match bound.get_value() {
        Some(datafusion::scalar::ScalarValue::Int64(Some(id))) => Some(*id),
        _ => None,
    };
    Ok(RecordedStatistics {
        rows: record.num_rows,
        rows_exact: record.num_rows_exact,
        id_bounds: id_bound(&columns[0].min_value).zip(id_bound(&columns[0].max_value)),
        trace_nulls: columns[2].null_count.get_value().copied(),
        distinct_ids: sketches.as_ref().and_then(|s| s.estimate(0)),
        distinct_traces: sketches.as_ref().and_then(|s| s.estimate(2)),
    })
}

#[test]
fn a_flush_leaves_its_statistics_to_the_maintenance_pass_sqlite() -> Result<(), String> {
    common::run_with_backend_blocking(
        common::BackendType::Sqlite,
        a_flush_leaves_its_statistics_to_the_maintenance_pass,
    )
}

#[test]
fn a_flush_leaves_its_statistics_to_the_maintenance_pass_object_native() -> Result<(), String> {
    common::run_with_backend_blocking(
        common::BackendType::ObjectNative,
        a_flush_leaves_its_statistics_to_the_maintenance_pass,
    )
}

/// A flush writes no statistics itself: it commits its file and the removal
/// of the entries whose rows the file holds, one record in an object-native
/// log, and queues the rows' statistics for the table's maintenance pass. A
/// statistics write of its own would be one more durable write made under the
/// table's write lock, which every append waits for.
///
/// The pass then adds, for the flushed rows, only what the writes that
/// buffered them left out: the rows' distinct-value sketches. Those writes
/// already counted the rows and their nulls, and counting the nulls again
/// would state twice as many as the column holds.
async fn a_flush_leaves_its_statistics_to_the_maintenance_pass(
    fixture: common::TestFixture,
) -> TestResult {
    let schema = nullable_logs_schema();
    let runtime_env = SessionContext::new().runtime_env();
    let name = "flush_statistics";
    let table = Arc::new(create_nullable_logs_table(&fixture, name, runtime_env).await?);
    let table_id = table.table_id().to_string();
    // Two appends stay under the corpus size that makes a flush due, so the
    // only flushes are the ones below.
    common::insert_batch(&table, nullable_logs_batch(&schema, 0..1_000)).await?;
    common::insert_batch(&table, nullable_logs_batch(&schema, 1_000..2_000)).await?;
    table.drain_in_flight_maintenance().await?;
    assert_eq!(
        fixture.catalog.get_inlined_data_count(&table_id).await?,
        2_000,
        "both appends are buffered"
    );
    assert_eq!(
        recorded_statistics(&fixture, &table_id).await?,
        RecordedStatistics {
            rows: 2_000,
            rows_exact: true,
            id_bounds: Some((0, 1_999)),
            // Every fourth of 2,000 rows.
            trace_nulls: Some(500),
            distinct_ids: None,
            distinct_traces: None,
        },
        "the buffered appends record their rows, and leave the sketches to the flush"
    );
    assert!(!table.statistics_queued(), "no statistics wait for a pass");
    let commits_before = fixture.object_native_head_commit(name).await?;

    assert_eq!(table.checkpoint_inlined_data().await?, 2_000);

    assert!(
        table.statistics_queued(),
        "the flush queued its rows' statistics for the maintenance pass"
    );
    let commits_after = fixture.object_native_head_commit(name).await?;
    // Counted while the statistics still wait: the pass, which runs after a
    // delay, has then committed nothing of its own.
    if let Some((before, after)) = commits_before
        .zip(commits_after)
        .filter(|_| table.statistics_queued())
    {
        assert_eq!(
            after - before,
            1,
            "the flush's file and the removal of its entries are one record, and it commits no other"
        );
    }
    assert_eq!(
        fixture.catalog.get_inlined_data_count(&table_id).await?,
        0,
        "the flush removed the entries it wrote to its file"
    );

    table.drain_in_flight_maintenance().await?;
    let flushed = recorded_statistics(&fixture, &table_id).await?;
    eprintln!(
        "FLUSH_STATISTICS backend={} after the flush and the pass: {flushed:?}",
        fixture.backend_type.name()
    );
    assert_eq!(
        (
            flushed.rows,
            flushed.rows_exact,
            flushed.id_bounds,
            flushed.trace_nulls
        ),
        (2_000, true, Some((0, 1_999)), Some(500)),
        "the row count, the bounds and the null count stay as the appends recorded them"
    );
    // 2,000 ids and 1,500 traces, each distinct, within the sketch's error
    // (under 2% at this size).
    assert!(
        flushed
            .distinct_ids
            .is_some_and(|ids| (1_900..=2_100).contains(&ids)),
        "the pass recorded the 2,000 distinct ids: {:?}",
        flushed.distinct_ids
    );
    assert!(
        flushed
            .distinct_traces
            .is_some_and(|traces| (1_425..=1_575).contains(&traces)),
        "the pass recorded the 1,500 distinct traces: {:?}",
        flushed.distinct_traces
    );

    // A third append whose own statistics still wait for the pass when its
    // rows are flushed: one pass records both, and counts the rows once.
    common::insert_batch(&table, nullable_logs_batch(&schema, 2_000..3_000)).await?;
    assert_eq!(table.checkpoint_inlined_data().await?, 1_000);
    table.drain_in_flight_maintenance().await?;
    let settled = recorded_statistics(&fixture, &table_id).await?;
    assert_eq!(
        (
            settled.rows,
            settled.rows_exact,
            settled.id_bounds,
            settled.trace_nulls
        ),
        (3_000, true, Some((0, 2_999)), Some(750)),
        "the third append's rows and nulls are counted once"
    );
    assert!(
        settled
            .distinct_ids
            .is_some_and(|ids| (2_850..=3_150).contains(&ids)),
        "both flushes' sketches cover the 3,000 distinct ids: {:?}",
        settled.distinct_ids
    );
    assert_eq!(
        scan_rows_len(Arc::clone(&table)).await?,
        3_000,
        "every row is read once"
    );
    Ok(())
}

/// How many rows the table returns.
async fn scan_rows_len(table: Arc<CayenneTableProvider>) -> Result<usize, String> {
    let ctx = SessionContext::new();
    ctx.register_table("logs", table)
        .map_err(|e| e.to_string())?;
    let batches = ctx
        .sql("SELECT id FROM logs")
        .await
        .map_err(|e| e.to_string())?
        .collect()
        .await
        .map_err(|e| e.to_string())?;
    Ok(batches.iter().map(RecordBatch::num_rows).sum())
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
/// some `n` between the rows acknowledged before it started and the rows sent
/// when it returned: a row read twice (from the corpus and the file) or not at all
/// (from neither) fails it. So does part of an append, or fewer rows than the
/// same loop read before.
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
    let sent = Arc::new(AtomicI64::new(0));
    let acknowledged = Arc::new(AtomicI64::new(0));
    let done = Arc::new(AtomicBool::new(false));

    let mut scanners = Vec::new();
    for _ in 0..3 {
        let table = Arc::clone(&table);
        let sent = Arc::clone(&sent);
        let acknowledged = Arc::clone(&acknowledged);
        let done = Arc::clone(&done);
        scanners.push(tokio::spawn(async move {
            let mut scans = 0_u64;
            let mut seen = 0;
            while !done.load(Ordering::Acquire) {
                let before = acknowledged.load(Ordering::Acquire).max(seen);
                let rows = scan_rows(Arc::clone(&table)).await?;
                let after = sent.load(Ordering::Acquire);
                let n = i64::try_from(rows.len()).map_err(|e| e.to_string())?;
                if n < before
                    || n > after
                    || n % ROWS_PER_APPEND != 0
                    || rows != expected_rows(0..n)
                {
                    return Err(format!(
                        "a scan read {} rows after {before} were acknowledged or read and {after} \
                         sent, or not whole appends, or not rows 0..{n} each once",
                        rows.len()
                    ));
                }
                scans += 1;
                seen = n;
                // A scan of an empty table can finish without yielding. A task it woke then
                // stays in this worker's LIFO slot, where no other worker can take it.
                tokio::task::yield_now().await;
            }
            Ok::<u64, String>(scans)
        }));
    }
    let appends = async {
        for append in 0..APPENDS {
            let start = append * ROWS_PER_APPEND;
            sent.store(start + ROWS_PER_APPEND, Ordering::Release);
            let batch = logs_batch(&schema, start..start + ROWS_PER_APPEND);
            tokio::time::timeout(FLUSH_STEP_WITHIN, common::insert_batch(&table, batch))
                .await
                .map_err(|_| format!("append {append} did not finish"))??;
            acknowledged.store(start + ROWS_PER_APPEND, Ordering::Release);
        }
        tokio::time::timeout(FLUSH_STEP_WITHIN, table.drain_in_flight_maintenance())
            .await
            .map_err(|_| "the maintenance did not finish")??;
        TestResult::Ok(())
    }
    .await;
    // Before any error returns: a scan loop must not outlive the test's directory.
    done.store(true, Ordering::Release);
    let scanned =
        tokio::time::timeout(FLUSH_STEP_WITHIN, futures::future::join_all(scanners)).await;
    appends?;
    let mut scans = 0;
    for scanner in scanned.map_err(|_| "a scan did not finish")? {
        scans += scanner??;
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

        // A table in the object-native location runs no such rebuild, and its
        // stored files are not checked against a directory.
        if !object_native {
            // The maintenance pass that follows a write rebuilds the current
            // snapshot's manifest from a listing of its directory, and a process
            // that keeps serving until its restart runs it. A table that stages
            // its flush's file has that file's manifest row as the only proof the
            // flush committed, and the listing does not hold the file: the rebuild
            // must leave the row. The keyed table stages no file: its flush wrote
            // into a snapshot of its own, and its rows are left as any are. The
            // rebuild is run here itself, since the pass the appends queued may
            // already have run; the drain then ends this instance's maintenance
            // before another opens the table.
            let named_by_the_commit = manifest_file_names(&fixture, &table_id).await?;
            assert!(
                !named_by_the_commit.is_empty(),
                "precondition: the flush's commit named its file in a manifest (keyed: {keyed})"
            );
            table.rebuild_manifests_as_after_a_write().await;
            assert_eq!(
                manifest_file_names(&fixture, &table_id).await?,
                named_by_the_commit,
                "a manifest rebuild after the cancelled publication leaves every row the flush committed (keyed: {keyed})"
            );
            table.drain_in_flight_maintenance().await?;
            assert_eq!(
                manifest_file_names(&fixture, &table_id).await?,
                named_by_the_commit,
                "and so does the rest of the table's maintenance (keyed: {keyed})"
            );
        }

        drop(table);
        if !object_native {
            // A dataset is loaded through the path that checks the stored files
            // against the manifest before the table opens, here under the rule of
            // a dataset that is dropped and reloaded from its source on any file
            // the manifest records and the check does not find. A table that
            // stages its flush's file, the one without a primary key, has that
            // file recorded and not yet in its snapshot: the check finds it
            // staged, and recovery moves it in. The keyed table's flush wrote its
            // file into a snapshot of its own, where the check finds it.
            let loaded = Arc::new(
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
                            vortex_config: VortexConfig {
                                settings_change: cayenne::metadata::SettingsChangeAction::Rebuild,
                                ..no_background_flush_config()
                            },
                        },
                    )
                    .await?,
            );
            assert_eq!(
                scan_rows(Arc::clone(&loaded)).await?,
                expected_rows(0..3_000),
                "a dataset load reads every row once (keyed: {keyed})"
            );
            loaded.drain_in_flight_maintenance().await?;
            drop(loaded);
        }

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

#[test]
fn a_dataset_load_finishes_a_cancelled_flush_whose_snapshot_directory_is_gone_sqlite()
-> Result<(), String> {
    common::run_with_backend_blocking(
        common::BackendType::Sqlite,
        a_dataset_load_finishes_a_cancelled_flush_whose_snapshot_directory_is_gone,
    )
}

/// A table's first flush, cancelled between its commit and its move, leaves
/// its file staged and the snapshot's directory empty. With that directory
/// removed, as by a copy that keeps no empty directory, every recorded file is
/// still one recovery moves in, into a directory it creates again. A dataset
/// load under the rule that drops a table whose recorded files are missing
/// keeps the table and reads every row once.
async fn a_dataset_load_finishes_a_cancelled_flush_whose_snapshot_directory_is_gone(
    fixture: common::TestFixture,
) -> TestResult {
    use cayenne::provider::InlineFlushStep;

    let runtime_env = SessionContext::new().runtime_env();
    let name = "load_without_snapshot_directory";
    let table =
        table_with_three_inline_appends(&fixture, name, false, Arc::clone(&runtime_env)).await?;
    let table_id = table.table_id().to_string();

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
    let recorded = manifest_file_names(&fixture, &table_id).await?;
    assert_eq!(
        recorded.len(),
        1,
        "precondition: the flush's commit recorded its staged file"
    );
    table.drain_in_flight_maintenance().await?;
    drop(table);

    // The current snapshot's directory holds nothing, the flush's file being
    // staged: `remove_dir` removes an empty directory only.
    let current_snapshot = fixture.catalog.get_table(name).await?.current_snapshot_id;
    let mut snapshot_directory = None;
    let mut directories = vec![std::path::PathBuf::from(fixture.data_store.base_path(name))];
    while let Some(directory) = directories.pop() {
        for entry in std::fs::read_dir(&directory)?.flatten() {
            let path = entry.path();
            if !path.is_dir() {
                continue;
            }
            if path.file_name().and_then(std::ffi::OsStr::to_str) == Some(current_snapshot.as_str())
            {
                snapshot_directory = Some(path);
            } else {
                directories.push(path);
            }
        }
    }
    let snapshot_directory =
        snapshot_directory.ok_or("precondition: the current snapshot has a directory")?;
    std::fs::remove_dir(&snapshot_directory)?;

    let loaded = Arc::new(
        fixture
            .data_store
            .create(
                Arc::clone(&fixture.catalog) as Arc<dyn MetadataCatalog>,
                Arc::clone(&runtime_env),
                CreateTableOptions {
                    table_name: name.to_string(),
                    schema: logs_schema(),
                    primary_key: vec![],
                    on_conflict: None,
                    base_path: fixture.data_store.base_path(name),
                    partition_column: None,
                    vortex_config: VortexConfig {
                        settings_change: cayenne::metadata::SettingsChangeAction::Rebuild,
                        ..no_background_flush_config()
                    },
                },
            )
            .await?,
    );
    assert_eq!(
        scan_rows(Arc::clone(&loaded)).await?,
        expected_rows(0..3_000),
        "a dataset load reads every row once"
    );
    assert_eq!(
        manifest_file_names(&fixture, &table_id).await?,
        recorded,
        "the table was kept, with the file the flush committed"
    );
    assert!(
        snapshot_directory.join(&recorded[0]).is_file(),
        "recovery created the directory again and moved the file in"
    );
    loaded.drain_in_flight_maintenance().await?;
    Ok(())
}

/// The names of the files the manifests of every snapshot of `table_id`
/// record, sorted.
async fn manifest_file_names(
    fixture: &common::TestFixture,
    table_id: &str,
) -> Result<Vec<String>, Box<dyn std::error::Error>> {
    let mut names: Vec<String> = fixture
        .catalog
        .get_all_snapshot_files(table_id)
        .await?
        .into_iter()
        .map(|file| file.file_path)
        .collect();
    names.sort_unstable();
    Ok(names)
}

/// A table of the logs schema, keyed on `id` when `keyed`, that takes every
/// append inline and flushes only when a test asks, with three appends of
/// 1,000 rows in its write buffer and no maintenance left to run.
async fn table_with_three_inline_appends(
    fixture: &common::TestFixture,
    name: &str,
    keyed: bool,
    runtime_env: Arc<datafusion::execution::runtime_env::RuntimeEnv>,
) -> Result<Arc<CayenneTableProvider>, Box<dyn std::error::Error>> {
    use datafusion_table_providers::util::{
        column_reference::ColumnReference, on_conflict::OnConflict,
    };

    let schema = logs_schema();
    let table = Arc::new(
        fixture
            .data_store
            .create(
                Arc::clone(&fixture.catalog) as Arc<dyn MetadataCatalog>,
                runtime_env,
                CreateTableOptions {
                    table_name: name.to_string(),
                    schema: logs_schema(),
                    primary_key: if keyed {
                        vec!["id".to_string()]
                    } else {
                        vec![]
                    },
                    on_conflict: keyed
                        .then(|| OnConflict::Upsert(ColumnReference::new(vec!["id".to_string()]))),
                    base_path: fixture.data_store.base_path(name),
                    partition_column: None,
                    vortex_config: no_background_flush_config(),
                },
            )
            .await?,
    );
    for append in 0..3 {
        let start = append * ROWS_PER_APPEND;
        common::insert_batch(&table, logs_batch(&schema, start..start + ROWS_PER_APPEND)).await?;
    }
    // The maintenance the appends queued runs now, so that the only manifest
    // rebuild beside the flush is the one the test runs.
    table.drain_in_flight_maintenance().await?;
    Ok(table)
}

#[test]
fn a_manifest_rebuild_during_a_flush_keeps_the_rows_its_commit_wrote_sqlite() -> Result<(), String>
{
    common::run_with_backend_blocking(
        common::BackendType::Sqlite,
        a_manifest_rebuild_during_a_flush_keeps_the_rows_its_commit_wrote,
    )
}

/// The rebuild of the current snapshot's manifest from a listing of its
/// directory, which the maintenance pass after a write runs, started while a
/// flush is between its metastore commit and the move of its file, leaves
/// every manifest row that commit wrote. A table that stages the flush's file
/// has the file's manifest row as the only proof the flush committed, and the
/// directory does not hold the file until the move: a manifest rebuilt as that
/// listing would drop the row, and a flush interrupted before its move would
/// lose its rows on reload. A rebuild after the move names the same files.
/// On the SQLite metastore: a table in the object-native location runs no
/// such rebuild. The table without a primary key is the one that stages its
/// flush's file. The keyed one writes its flush into a snapshot of its own,
/// and is here to show the rebuild leaves that snapshot's rows too.
async fn a_manifest_rebuild_during_a_flush_keeps_the_rows_its_commit_wrote(
    fixture: common::TestFixture,
) -> TestResult {
    use cayenne::provider::InlineFlushStep;

    for keyed in [false, true] {
        let runtime_env = SessionContext::new().runtime_env();
        let name = format!("rebuild_during_flush_{keyed}");
        let table =
            table_with_three_inline_appends(&fixture, &name, keyed, Arc::clone(&runtime_env))
                .await?;
        let table_id = table.table_id().to_string();

        let mut hold = table.hold_inline_flush_at(InlineFlushStep::Publish).await;
        let flush = tokio::spawn({
            let table = Arc::clone(&table);
            async move { table.checkpoint_inlined_data().await.map(|_| ()) }
        });
        tokio::time::timeout(FLUSH_STEP_WITHIN, hold.wait_until_reached())
            .await
            .map_err(|_| "the flush never reached its publish step")??;
        assert_eq!(
            fixture.catalog.get_inlined_data_count(&table_id).await?,
            0,
            "precondition: the flush's commit has landed"
        );
        let named_by_the_commit = manifest_file_names(&fixture, &table_id).await?;
        assert!(
            !named_by_the_commit.is_empty(),
            "precondition: the flush's commit named its file in a manifest (keyed: {keyed})"
        );

        // The rebuild, run while the flush is between its commit and its move.
        // It does not wait for the flush.
        tokio::time::timeout(
            FLUSH_STEP_WITHIN,
            table.rebuild_manifests_as_after_a_write(),
        )
        .await
        .map_err(|_| "the rebuild never finished beside the held flush")?;
        assert_eq!(
            manifest_file_names(&fixture, &table_id).await?,
            named_by_the_commit,
            "a rebuild left every row the flush's commit wrote while the flush had not moved its file (keyed: {keyed})"
        );

        // The flush moves its file and publishes it.
        drop(hold);
        tokio::time::timeout(FLUSH_STEP_WITHIN, flush)
            .await
            .map_err(|_| "the flush never finished")?
            .map_err(|error| format!("the flush task: {error}"))??;
        table.rebuild_manifests_as_after_a_write().await;
        assert_eq!(
            manifest_file_names(&fixture, &table_id).await?,
            named_by_the_commit,
            "a rebuild after the flush moved its file names the same files (keyed: {keyed})"
        );
        assert_eq!(
            scan_rows(Arc::clone(&table)).await?,
            expected_rows(0..3_000),
            "every row is read once after the flush (keyed: {keyed})"
        );

        table.drain_in_flight_maintenance().await?;
        drop(table);
        let reopened = reopen_logs_table(&fixture, &name, runtime_env).await?;
        assert_eq!(
            scan_rows(reopened).await?,
            expected_rows(0..3_000),
            "after a reopen every row is read once (keyed: {keyed})"
        );
    }
    Ok(())
}

#[test]
fn a_manifest_rebuild_keeps_the_row_of_a_file_moved_in_after_its_listing_sqlite()
-> Result<(), String> {
    common::run_with_backend_blocking(
        common::BackendType::Sqlite,
        a_manifest_rebuild_keeps_the_row_of_a_file_moved_in_after_its_listing,
    )
}

/// A manifest rebuild whose listing of the current snapshot's directory came
/// before a flush moved its file there, and which looks for the file's staging
/// WAL only after the flush has removed it, keeps the file's manifest row: it
/// finds the file in the directory. For a table that stages its flush's file,
/// one without a primary key on the SQLite metastore.
async fn a_manifest_rebuild_keeps_the_row_of_a_file_moved_in_after_its_listing(
    fixture: common::TestFixture,
) -> TestResult {
    use cayenne::provider::InlineFlushStep;

    let runtime_env = SessionContext::new().runtime_env();
    let name = "rebuild_overtaken_by_flush";
    let table =
        table_with_three_inline_appends(&fixture, name, false, Arc::clone(&runtime_env)).await?;
    let table_id = table.table_id().to_string();

    let mut publish = table.hold_inline_flush_at(InlineFlushStep::Publish).await;
    let flush = tokio::spawn({
        let table = Arc::clone(&table);
        async move { table.checkpoint_inlined_data().await.map(|_| ()) }
    });
    tokio::time::timeout(FLUSH_STEP_WITHIN, publish.wait_until_reached())
        .await
        .map_err(|_| "the flush never reached its publish step")??;
    let named_by_the_commit = manifest_file_names(&fixture, &table_id).await?;
    assert_eq!(
        named_by_the_commit.len(),
        1,
        "precondition: the flush's commit named its staged file"
    );

    // The rebuild lists the directory, without the file, and is held once it
    // has found the row its listing did not hold.
    let mut unlisted = table
        .hold_inline_flush_at(InlineFlushStep::RebuildUnlisted)
        .await;
    let rebuild = tokio::spawn({
        let table = Arc::clone(&table);
        async move { table.rebuild_manifests_as_after_a_write().await }
    });
    tokio::time::timeout(FLUSH_STEP_WITHIN, unlisted.wait_until_reached())
        .await
        .map_err(|_| "the rebuild never found the row its listing did not hold")??;

    // The flush moves its file in and removes its staging WAL; the rebuild
    // then finds no WAL that names the file.
    drop(publish);
    tokio::time::timeout(FLUSH_STEP_WITHIN, flush)
        .await
        .map_err(|_| "the flush never finished")?
        .map_err(|error| format!("the flush task: {error}"))??;
    drop(unlisted);
    tokio::time::timeout(FLUSH_STEP_WITHIN, rebuild)
        .await
        .map_err(|_| "the rebuild never finished")?
        .map_err(|error| format!("the rebuild task: {error}"))?;

    assert_eq!(
        manifest_file_names(&fixture, &table_id).await?,
        named_by_the_commit,
        "the rebuild kept the row of the file the flush moved in after its listing"
    );
    assert_eq!(
        scan_rows(Arc::clone(&table)).await?,
        expected_rows(0..3_000),
        "every row is read once"
    );
    table.drain_in_flight_maintenance().await?;
    drop(table);
    let reopened = reopen_logs_table(&fixture, name, runtime_env).await?;
    assert_eq!(
        scan_rows(reopened).await?,
        expected_rows(0..3_000),
        "after a reopen every row is read once"
    );
    Ok(())
}

#[test]
fn a_manifest_rebuild_removes_the_row_of_a_file_that_is_gone_and_keeps_a_staged_one_sqlite()
-> Result<(), String> {
    common::run_with_backend_blocking(
        common::BackendType::Sqlite,
        a_manifest_rebuild_removes_the_row_of_a_file_that_is_gone_and_keeps_a_staged_one,
    )
}

/// One rebuild of the current snapshot's manifest removes the row of a data
/// file that is no longer in the snapshot's directory, and keeps the row of a
/// file a flush has staged and committed and not yet moved there. For a table
/// that stages its flush's file, one without a primary key on the SQLite
/// metastore.
async fn a_manifest_rebuild_removes_the_row_of_a_file_that_is_gone_and_keeps_a_staged_one(
    fixture: common::TestFixture,
) -> TestResult {
    use cayenne::provider::InlineFlushStep;

    let schema = logs_schema();
    let runtime_env = SessionContext::new().runtime_env();
    let name = "rebuild_removes_gone_keeps_staged";
    let table =
        table_with_three_inline_appends(&fixture, name, false, Arc::clone(&runtime_env)).await?;
    let table_id = table.table_id().to_string();

    // A first flush, whole: its file is in the snapshot and in the manifest.
    table.checkpoint_inlined_data().await?;
    table.rebuild_manifests_as_after_a_write().await;
    let first = manifest_file_names(&fixture, &table_id).await?;
    assert_eq!(
        first.len(),
        1,
        "precondition: the first flush's file is recorded"
    );

    // A second flush, held between its commit and its move.
    for append in 3..6 {
        let start = append * ROWS_PER_APPEND;
        common::insert_batch(&table, logs_batch(&schema, start..start + ROWS_PER_APPEND)).await?;
    }
    table.drain_in_flight_maintenance().await?;
    let mut hold = table.hold_inline_flush_at(InlineFlushStep::Publish).await;
    let flush = tokio::spawn({
        let table = Arc::clone(&table);
        async move { table.checkpoint_inlined_data().await.map(|_| ()) }
    });
    tokio::time::timeout(FLUSH_STEP_WITHIN, hold.wait_until_reached())
        .await
        .map_err(|_| "the second flush never reached its publish step")??;
    let staged: Vec<String> = manifest_file_names(&fixture, &table_id)
        .await?
        .into_iter()
        .filter(|file| !first.contains(file))
        .collect();
    assert_eq!(
        staged.len(),
        1,
        "precondition: the second flush's commit recorded its staged file"
    );

    // The first flush's file leaves the snapshot's directory, as a file
    // removed without its manifest row.
    let mut removed = 0;
    let mut directories = vec![std::path::PathBuf::from(fixture.data_store.base_path(name))];
    while let Some(directory) = directories.pop() {
        for entry in std::fs::read_dir(&directory)?.flatten() {
            let path = entry.path();
            if path.is_dir() {
                directories.push(path);
            } else if path.file_name().and_then(std::ffi::OsStr::to_str) == Some(first[0].as_str())
            {
                std::fs::remove_file(&path)?;
                removed += 1;
            }
        }
    }
    assert_eq!(
        removed, 1,
        "precondition: the first flush's file was on disk, once"
    );

    tokio::time::timeout(
        FLUSH_STEP_WITHIN,
        table.rebuild_manifests_as_after_a_write(),
    )
    .await
    .map_err(|_| "the rebuild never finished beside the held flush")?;
    assert_eq!(
        manifest_file_names(&fixture, &table_id).await?,
        staged,
        "the rebuild removed the row of the file that is gone and kept the staged file's"
    );

    drop(hold);
    tokio::time::timeout(FLUSH_STEP_WITHIN, flush)
        .await
        .map_err(|_| "the second flush never finished")?
        .map_err(|error| format!("the flush task: {error}"))??;
    table.rebuild_manifests_as_after_a_write().await;
    assert_eq!(
        manifest_file_names(&fixture, &table_id).await?,
        staged,
        "a rebuild after the second flush moved its file names that file alone"
    );
    assert_eq!(
        scan_rows(Arc::clone(&table)).await?,
        expected_rows(3_000..6_000),
        "the second flush's rows are read once; the removed file's are gone"
    );
    table.drain_in_flight_maintenance().await?;
    Ok(())
}
