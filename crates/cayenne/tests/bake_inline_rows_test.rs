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

//! A seq-prefix bake on a table that also holds a small write inline in its
//! metastore: the bake prunes the deletes it applied, and no row a key delete
//! hid in the inline entries comes back.

#![allow(clippy::expect_used)]

use crate::common;

use arrow::array::{Int64Array, RecordBatch};
use arrow::datatypes::{DataType, Field, Schema};
use cayenne::metadata::{CreateTableOptions, DeletionMode, VortexConfig};
use cayenne::{CayenneTableProvider, MetadataCatalog};
use common::{BackendType, TestFixture};
use datafusion::prelude::*;
use datafusion_table_providers::util::{
    column_reference::ColumnReference, on_conflict::OnConflict,
};
use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

const TABLE: &str = "bake_inline_rows";
/// A trigger no test reaches, so only the test's own bake runs.
const NO_AUTOMATIC_COMPACTION: usize = 1_000_000;
/// Rows per write that is too large to be inline.
const LARGE: i64 = 300;
/// Large writes after the small one, each its own protected snapshot.
const LARGE_WRITES: i64 = 8;
/// The default key index, which holds every key of a test.
const EXACT_KEY_INDEX: Option<usize> = None;
/// A key index too small for a test's keys, so it does not know which rows are
/// inline and each upsert writes an inline tombstone.
const BLOOM_KEY_INDEX: Option<usize> = Some(0);
/// The newest protected snapshots a bake leaves alone.
const KEPT_RECENT: i64 = 3;

fn schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("value", DataType::Int64, false),
    ]))
}

fn batch(rows: &[(i64, i64)]) -> TestResult<RecordBatch> {
    let (ids, values): (Vec<i64>, Vec<i64>) = rows.iter().copied().unzip();
    Ok(RecordBatch::try_new(
        schema(),
        vec![
            Arc::new(Int64Array::from(ids)),
            Arc::new(Int64Array::from(values)),
        ],
    )?)
}

struct Table {
    fixture: TestFixture,
    provider: Arc<CayenneTableProvider>,
    /// The rows a source that took the same writes holds.
    model: BTreeMap<i64, i64>,
}

impl Table {
    async fn create(fixture: TestFixture, key_index_max_mb: Option<usize>) -> TestResult<Self> {
        let options = CreateTableOptions {
            table_name: TABLE.to_string(),
            schema: schema(),
            primary_key: vec!["id".to_string()],
            on_conflict: Some(OnConflict::Upsert(ColumnReference::new(vec![
                "id".to_string(),
            ]))),
            base_path: fixture.data_store.base_path(TABLE),
            partition_column: None,
            vortex_config: VortexConfig {
                deletion_mode: DeletionMode::Key,
                inline_max_rows: 100,
                inline_max_bytes: 1 << 20,
                compaction_trigger_files: NO_AUTOMATIC_COMPACTION,
                compaction_trigger_protected_snapshots: NO_AUTOMATIC_COMPACTION,
                compaction_trigger_snapshot_age_ms: 0,
                compaction_background_interval_ms: 0,
                pk_keyset_cache_mb: key_index_max_mb,
                ..VortexConfig::default()
            },
        };
        let provider = fixture
            .data_store
            .create_with(
                Arc::clone(&fixture.catalog) as Arc<dyn MetadataCatalog>,
                SessionContext::new().runtime_env(),
                options,
                |builder| builder,
            )
            .await?;
        Ok(Self {
            fixture,
            provider: Arc::new(provider),
            model: BTreeMap::new(),
        })
    }

    async fn upsert(&mut self, rows: impl Iterator<Item = (i64, i64)>) -> TestResult {
        let rows: Vec<(i64, i64)> = rows.collect();
        self.model.extend(rows.iter().copied());
        self.provider
            .write_cdc_append_stream(
                common::single_batch_stream(batch(&rows)?),
                &SessionContext::new().task_ctx(),
            )
            .await?
            .finish()
            .await?;
        Ok(())
    }

    async fn delete(&mut self, ids: &[i64]) -> TestResult {
        let filter = col("id").in_list(ids.iter().map(|id| lit(*id)).collect(), false);
        let deleted = self
            .provider
            .delete_from_cdc_fast(std::slice::from_ref(&filter))
            .await?;
        assert!(deleted.is_some(), "a keyed table takes the key delete");
        self.model.retain(|id, _| !ids.contains(id));
        Ok(())
    }

    async fn inline_rows(&self) -> TestResult<i64> {
        Ok(self
            .fixture
            .catalog
            .get_inlined_data_stats(&self.provider.metadata().table_id)
            .await?
            .record_count)
    }

    async fn protected_snapshots(&self) -> TestResult<i64> {
        let snapshots = self
            .fixture
            .catalog
            .get_all_snapshot_sequences(&self.provider.metadata().table_id)
            .await?;
        Ok(i64::try_from(snapshots.len())?)
    }

    async fn assert_rows(&self, when: &str) -> TestResult {
        let ctx = SessionContext::new();
        ctx.register_table(TABLE, Arc::clone(&self.provider) as _)?;
        let batches = ctx
            .sql(&format!("SELECT id, value FROM {TABLE} ORDER BY id, value"))
            .await?
            .collect()
            .await?;
        let mut rows = Vec::new();
        for batch in &batches {
            let column = |index: usize| {
                batch
                    .column(index)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .expect("an Int64 column")
                    .values()
                    .to_vec()
            };
            rows.extend(column(0).into_iter().zip(column(1)));
        }
        let expected: Vec<(i64, i64)> = self.model.iter().map(|(k, v)| (*k, *v)).collect();
        assert_eq!(rows, expected, "rows {when}");
        Ok(())
    }

    async fn settle(&self) -> TestResult {
        self.provider.flush_pending_maintenance().await?;
        self.provider.drain_in_flight_maintenance().await?;
        Ok(())
    }

    async fn reopen(self) -> TestResult<Self> {
        let Self {
            fixture,
            provider,
            model,
        } = self;
        provider.quiesce().await;
        drop(provider);
        let provider = fixture
            .data_store
            .open_with(
                Arc::clone(&fixture.catalog) as Arc<dyn MetadataCatalog>,
                SessionContext::new().runtime_env(),
                TABLE,
                |builder| builder,
            )
            .await?;
        Ok(Self {
            fixture,
            provider: Arc::new(provider),
            model,
        })
    }
}

fn large_write(write: i64) -> impl Iterator<Item = (i64, i64)> {
    (0..LARGE).map(move |i| (write * LARGE + i, write + 1))
}

/// A load, then (`small_write`) one small upsert that stays inline and a delete
/// of some of its keys, then large upserts that each replace loaded rows.
async fn load_then_churn(fixture: TestFixture, small_write: bool) -> TestResult<Table> {
    churned(Table::create(fixture, EXACT_KEY_INDEX).await?, small_write).await
}

async fn churned(mut table: Table, small_write: bool) -> TestResult<Table> {
    table
        .upsert((0..LARGE * LARGE_WRITES).map(|id| (id, 0)))
        .await?;
    if small_write {
        // A loaded key the first large write replaces, and three new ones.
        table
            .upsert(
                [0, DELETED[0], DELETED[1], INLINE_KEY]
                    .map(|id| (id, -1))
                    .into_iter(),
            )
            .await?;
        assert_eq!(table.inline_rows().await?, 4, "the small write is inline");
        table.delete(&DELETED).await?;
        assert_eq!(
            table.inline_rows().await?,
            4,
            "the key delete leaves the inline entry as it was"
        );
    }
    for write in 0..LARGE_WRITES {
        table.upsert(large_write(write)).await?;
    }
    table.settle().await?;
    Ok(table)
}

/// The keys the churn's key delete hides in the inline entry.
const DELETED: [i64; 2] = [1_000_000, 1_000_001];
/// The inline entry's live key, which no large write replaces.
const INLINE_KEY: i64 = 1_000_002;
/// The inline rows a bake leaves of the small write's four: the live one, and
/// the one an inline tombstone hides.
const SETTLED_INLINE_ROWS: i64 = 2;

fn on_both_metastores<F, Fut>(test: F) -> Result<(), String>
where
    F: Fn(TestFixture) -> Fut + Copy + Send + 'static,
    Fut: std::future::Future<Output = TestResult> + 'static,
{
    for backend in [BackendType::Sqlite, BackendType::ObjectNative] {
        common::run_with_backend_blocking(backend, test)
            .map_err(|error| format!("{}: {error}", backend.name()))?;
    }
    Ok(())
}

/// Every delete is in a snapshot the bake folds, but those of the newest writes.
async fn a_bake_prunes(fixture: TestFixture, small_write: bool) -> TestResult {
    let table = load_then_churn(fixture, small_write).await?;
    assert!(
        table.provider.bake_seq_prefix_protected_snapshots().await?,
        "the bake commits"
    );
    assert_eq!(
        i64::try_from(table.provider.deletion_index_len())?,
        KEPT_RECENT * LARGE,
        "only the deletes of the snapshots the bake leaves alone stay in memory"
    );
    assert_eq!(
        table.inline_rows().await?,
        if small_write { SETTLED_INLINE_ROWS } else { 0 },
        "only the rows of the key delete leave the inline entry"
    );
    table.assert_rows("after the bake").await?;

    table.provider.drain_orphan_dv_sweep(0).await;
    table.assert_rows("after the sweep").await?;
    let table = table.reopen().await?;
    table.assert_rows("after a reopen").await?;
    assert_eq!(
        i64::try_from(table.provider.deletion_index_len())?,
        // The oldest kept snapshot holds no row its own delete hides, so the sweep
        // removes that delete too.
        (KEPT_RECENT - 1) * LARGE,
        "the sweep removed the vectors of the pruned deletes"
    );
    Ok(())
}

#[test]
fn a_bake_prunes_its_deletes_with_a_small_write_inline() -> Result<(), String> {
    on_both_metastores(|fixture| a_bake_prunes(fixture, true))
}

/// What the test above holds the inline case to.
#[test]
fn a_bake_prunes_its_deletes_with_no_row_inline() -> Result<(), String> {
    on_both_metastores(|fixture| a_bake_prunes(fixture, false))
}

impl Table {
    /// Stages an update of the inline row in a write too large to be inline.
    /// Returns the rows it writes and its publish; dropping that leaves the
    /// write unpublished.
    async fn stage_update(
        &self,
    ) -> TestResult<(
        impl std::future::Future<Output = TestResult> + use<>,
        Vec<(i64, i64)>,
    )> {
        let rows = (0..LARGE).map(|i| (2_000_000 + i, 7));
        self.stage(rows.chain([(INLINE_KEY, 7)]).collect()).await
    }

    async fn stage(
        &self,
        rows: Vec<(i64, i64)>,
    ) -> TestResult<(
        impl std::future::Future<Output = TestResult> + use<>,
        Vec<(i64, i64)>,
    )> {
        let write = self
            .provider
            .write_cdc_append_stream(
                common::single_batch_stream(batch(&rows)?),
                &SessionContext::new().task_ctx(),
            )
            .await?;
        let publish = async move {
            write.finish().await?;
            Ok(())
        };
        Ok((publish, rows))
    }
}

/// After one bake settled the inline rows, the next one judges the changes since:
/// a delete of a row it left inline, and a deleted key written inline again.
async fn a_second_bake_settles_later_deletes(fixture: TestFixture) -> TestResult {
    let mut table = load_then_churn(fixture, true).await?;
    assert!(
        table.provider.bake_seq_prefix_protected_snapshots().await?,
        "the first bake commits"
    );
    table.delete(&[INLINE_KEY]).await?;
    table.upsert([(DELETED[0], -2)].into_iter()).await?;
    assert_eq!(
        table.inline_rows().await?,
        SETTLED_INLINE_ROWS + 1,
        "the key written again is inline beside the deleted row"
    );
    for write in 0..LARGE_WRITES {
        table.upsert(large_write(write)).await?;
    }
    table.settle().await?;
    assert!(
        table.provider.bake_seq_prefix_protected_snapshots().await?,
        "the second bake commits"
    );
    assert_eq!(
        i64::try_from(table.provider.deletion_index_len())?,
        KEPT_RECENT * LARGE,
        "only the deletes of the snapshots the bake leaves alone stay in memory"
    );
    assert_eq!(
        table.inline_rows().await?,
        // The large writes replaced key 0 in a file, so a key tombstone hides its
        // inline row now too.
        1,
        "only the key written again stays inline"
    );
    table.assert_rows("after the second bake").await?;
    table.provider.drain_orphan_dv_sweep(0).await;
    let mut table = table.reopen().await?;
    table.assert_rows("after a reopen").await?;
    table.delete(&[DELETED[0]]).await?;
    table.assert_rows("after the key is deleted again").await?;
    let table = table.reopen().await?;
    table.assert_rows("after a second reopen").await
}

#[test]
fn a_second_bake_settles_the_deletes_since_the_first() -> Result<(), String> {
    on_both_metastores(a_second_bake_settles_later_deletes)
}

/// An update of the inline row that is staged when the bake starts publishes
/// before the bake rewrites the inline entries, so the row is not read twice.
/// The bake keeps no other write out while it waits.
async fn a_bake_waits_for_a_staged_update(fixture: TestFixture) -> TestResult {
    let mut table = load_then_churn(fixture, true).await?;
    let (update, rows) = table.stage_update().await?;
    let before = table.protected_snapshots().await?;
    let provider = Arc::clone(&table.provider);
    let bake = tokio::spawn(async move { provider.bake_seq_prefix_protected_snapshots().await });
    tokio::time::sleep(std::time::Duration::from_millis(500)).await;
    assert!(!bake.is_finished(), "the bake waits for the staged update");
    assert_eq!(
        table.protected_snapshots().await?,
        before,
        "the bake waits before it merges, so it holds up no other merge"
    );
    let other: Vec<(i64, i64)> = (0..LARGE).map(|i| (3_000_000 + i, 8)).collect();
    let other_write = tokio::time::timeout(
        std::time::Duration::from_secs(2),
        table.provider.write_cdc_append_stream(
            common::single_batch_stream(batch(&other)?),
            &SessionContext::new().task_ctx(),
        ),
    )
    .await
    .map_err(|_| "the waiting bake kept another write out")??;
    assert!(!bake.is_finished(), "the bake waits for the staged update");
    update.await?;
    other_write.finish().await?;
    table.model.extend(rows);
    table.model.extend(other);
    assert!(bake.await??, "the bake commits");
    assert_eq!(
        table.inline_rows().await?,
        SETTLED_INLINE_ROWS,
        "only the rows of the key delete leave the inline entry"
    );
    table.assert_rows("after the bake").await?;
    let table = table.reopen().await?;
    table.assert_rows("after a reopen").await
}

#[test]
fn a_bake_waits_for_a_staged_update_of_an_inline_row() -> Result<(), String> {
    on_both_metastores(a_bake_waits_for_a_staged_update)
}

/// An update staged while a bake waits to settle the inline rows, and overtaken by a
/// later write, still replaces its rows in the bake's output (#18647).
async fn a_bake_waits_beside_an_overtaken_update(fixture: TestFixture) -> TestResult {
    let mut table = load_then_churn(fixture, true).await?;
    let (awaited, awaited_rows) = table.stage_update().await?;
    let provider = Arc::clone(&table.provider);
    let bake = tokio::spawn(async move { provider.bake_seq_prefix_protected_snapshots().await });
    tokio::time::sleep(std::time::Duration::from_millis(500)).await;
    let overtaken = (LARGE..2 * LARGE).map(|id| (id, 20)).collect();
    let (overtaken, overtaken_rows) = table.stage(overtaken).await?;
    table.model.extend(awaited_rows);
    table.model.extend(overtaken_rows);
    table.upsert([(2 * LARGE, 21)].into_iter()).await?;
    assert!(!bake.is_finished(), "the bake waits for the staged update");
    awaited.await?;
    assert!(bake.await??, "the bake commits");
    overtaken.await?;
    table.assert_rows("after the bake").await?;
    let table = table.reopen().await?;
    table.assert_rows("after a reopen").await
}

#[test]
fn a_bake_that_waited_applies_the_deletes_of_an_overtaken_update() -> Result<(), String> {
    on_both_metastores(a_bake_waits_beside_an_overtaken_update)
}

/// On the SQLite metastore an update dropped before it publishes leaves its
/// tombstone of the inline row pending until a reopen, so the entries cannot be rewritten.
/// The bake neither waits for it nor prunes a delete that hides an inline row.
async fn a_bake_keeps_the_deletes_of_rows_it_cannot_settle(fixture: TestFixture) -> TestResult {
    let mut table = load_then_churn(fixture, true).await?;
    let (update, rows) = table.stage_update().await?;
    drop(update);
    // Shorter than the bake's wait for an update that may still publish.
    let baked = tokio::time::timeout(
        std::time::Duration::from_secs(4),
        table.provider.bake_seq_prefix_protected_snapshots(),
    )
    .await
    .map_err(|_| "the bake waited for an update that never publishes")??;
    assert!(baked, "the bake commits");
    assert_eq!(table.inline_rows().await?, 4, "the rows stay inline");
    table.assert_rows("after the bake").await?;
    table.provider.drain_orphan_dv_sweep(0).await;
    table.assert_rows("after the sweep").await?;

    // The reopen publishes the update, whose files had committed.
    table.model.extend(rows);
    let table = table.reopen().await?;
    table.assert_rows("after a reopen").await
}

#[test]
fn a_bake_keeps_the_deletes_of_inline_rows_it_cannot_settle() -> Result<(), String> {
    common::run_with_backend_blocking(
        BackendType::Sqlite,
        a_bake_keeps_the_deletes_of_rows_it_cannot_settle,
    )
}

/// Updates of the inline row that overlap, so that one is always staged: the bake
/// still settles the inline rows and prunes.
async fn a_bake_prunes_under_overlapping_updates(fixture: TestFixture) -> TestResult {
    let mut table = churned(Table::create(fixture, BLOOM_KEY_INDEX).await?, true).await?;
    let deletes_before = table.provider.deletion_index_len();
    let (mut update, rows) = table.stage_update().await?;
    table.model.extend(rows);
    let provider = Arc::clone(&table.provider);
    let bake = tokio::spawn(async move { provider.bake_seq_prefix_protected_snapshots().await });
    let mut overlaps = 0;
    let mut kept_out = false;
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(60);
    while !bake.is_finished() {
        assert!(std::time::Instant::now() < deadline, "the bake never ends");
        let staged = AtomicBool::new(false);
        let stage_next = async {
            let next = table.stage_update().await;
            staged.store(true, Ordering::Release);
            next
        };
        // Publishes once the next update is staged, or the bake keeps it out.
        let publish = async {
            while !staged.load(Ordering::Acquire) {
                if table.provider.append_admission_held_exclusively() {
                    kept_out = true;
                    break;
                }
                tokio::time::sleep(std::time::Duration::from_millis(1)).await;
            }
            update.await
        };
        let (next, published) = tokio::time::timeout(std::time::Duration::from_secs(30), async {
            tokio::join!(stage_next, publish)
        })
        .await
        .map_err(|_| "overlapping updates block each other")?;
        published?;
        update = next?.0;
        overlaps += 1;
    }
    update.await?;
    assert!(
        kept_out,
        "with an update always staged, the bake keeps new ones out"
    );
    assert!(bake.await??, "the bake commits");
    assert!(overlaps > 1, "updates overlapped while the bake ran");
    assert!(
        table.inline_rows().await? <= SETTLED_INLINE_ROWS,
        "the rows of the key delete leave the inline entry"
    );
    let deletes_after = table.provider.deletion_index_len();
    assert!(
        deletes_after < deletes_before,
        "the bake prunes: {deletes_after} deletes in memory, {deletes_before} before it"
    );
    table.assert_rows("after the bake").await?;
    let table = table.reopen().await?;
    table.assert_rows("after a reopen").await
}

#[test]
fn a_bake_prunes_while_updates_of_an_inline_row_overlap() -> Result<(), String> {
    on_both_metastores(a_bake_prunes_under_overlapping_updates)
}
