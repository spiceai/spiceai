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

//! A seq-prefix bake leaves the newest protected snapshots of a table that takes
//! writes alone, and takes them all once no snapshot has been written for
//! `compaction_trigger_snapshot_age_ms`. These tests run compaction triggers on a
//! table nothing writes to any more: its deleted and updated rows are merged away,
//! and the merge is not repeated.

use super::*;
use datafusion_expr::{col, lit};

/// Rows of the first write.
const ROWS: i64 = 1_000;

/// Keys each update writes again.
const UPDATED: i64 = 200;

/// The deletion index size from which a trigger bakes.
const TRIGGER: usize = 100;

/// Compaction triggers run after the one that bakes, to see whether it is
/// repeated.
const LATER_TRIGGERS: usize = 5;

/// Every snapshot of a table with this trigger age is settled a millisecond after
/// it is written.
fn settled_at_once() -> VortexConfig {
    VortexConfig {
        inline_max_rows: 0,
        deletion_mode: crate::metadata::DeletionMode::Key,
        compaction_background_interval_ms: 0,
        bake_deletion_index_trigger: TRIGGER,
        compaction_trigger_snapshot_age_ms: 1,
        ..VortexConfig::default()
    }
}

struct Table {
    provider: CayenneTableProvider,
    catalog: Arc<dyn MetadataCatalog>,
    name: &'static str,
    ctx: SessionContext,
    _tmp: TempDir,
}

/// A table of [`ROWS`] rows, then what `writes` does to it, with no compaction pass
/// run or queued by any of them.
async fn table<W>(name: &'static str, config: VortexConfig, writes: W) -> Table
where
    W: AsyncFnOnce(&CayenneTableProvider),
{
    let ctx = SessionContext::new();
    let (provider, catalog, tmp) =
        create_cdc_upsert_table_with_vortex_config(name, ctx.runtime_env(), config).await;
    // A bake slot of the table's own: a trigger skips its bake while a test beside
    // this one in the process holds the shared slot.
    *provider.compaction_lock.bake_slot_override.lock() =
        Some(Arc::new(tokio::sync::Semaphore::new(1)));
    let guard = provider.compaction_lock.write().await;
    write(&provider, 0..ROWS, 0).await;
    writes(&provider).await;
    release_compaction_quiet(&provider, guard).await;
    // Past the one-millisecond age, on a clock of whole milliseconds.
    tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    Table {
        provider,
        catalog,
        name,
        ctx,
        _tmp: tmp,
    }
}

async fn write(provider: &CayenneTableProvider, ids: std::ops::Range<i64>, value: i64) {
    let ids: Vec<i64> = ids.collect();
    let values = vec![value; ids.len()];
    insert_batch(
        provider,
        id_value_batch(provider.table_schema(), &ids, &values),
    )
    .await;
}

/// `DELETE … WHERE id IN (ids)`.
async fn delete(provider: &CayenneTableProvider, ids: std::ops::Range<i64>) {
    let ctx = SessionContext::new();
    let plan = provider
        .delete_from(
            &ctx.state(),
            vec![col("id").in_list(ids.map(lit).collect(), false)],
        )
        .await
        .expect("delete plan");
    collect(plan, ctx.task_ctx()).await.expect("delete");
}

/// Three updates of [`UPDATED`] rows each, the last writes the table takes.
async fn three_updates(provider: &CayenneTableProvider) {
    for update in 0..3 {
        write(
            provider,
            update * UPDATED..(update + 1) * UPDATED,
            update + 1,
        )
        .await;
    }
}

fn updated_rows() -> Vec<(i64, i64)> {
    (0..ROWS)
        .map(|id| {
            (
                id,
                if id < 3 * UPDATED {
                    id / UPDATED + 1
                } else {
                    0
                },
            )
        })
        .collect()
}

impl Table {
    async fn trigger(&self) {
        self.provider
            .run_compaction_trigger()
            .await
            .expect("compaction trigger");
        self.provider
            .drain_in_flight_maintenance()
            .await
            .expect("drain in-flight maintenance");
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    }

    fn snapshots(&self) -> Vec<String> {
        let mut ids: Vec<String> = self
            .provider
            .protected_snapshots
            .load()
            .keys()
            .cloned()
            .collect();
        ids.sort();
        ids
    }

    fn tombstones(&self) -> usize {
        self.provider.pk_deletion_snapshot().delete_len()
    }

    async fn rows(&self) -> Vec<(i64, i64)> {
        collect_id_value_pairs(&self.ctx, &self.provider, self.name).await
    }

    /// Later triggers write nothing: the table keeps the snapshots it has.
    async fn assert_later_triggers_write_nothing(&self) {
        let baked = self.snapshots();
        for later in 0..LATER_TRIGGERS {
            self.trigger().await;
            assert_eq!(
                self.snapshots(),
                baked,
                "trigger {later} after the bake wrote the rows of an idle table again"
            );
        }
    }

    /// The rows a restart finds.
    async fn rows_after_reopen(self) -> Vec<(i64, i64)> {
        let Self {
            provider,
            catalog,
            name,
            ctx,
            _tmp,
        } = self;
        drop(provider);
        let reopened = CayenneTableProviderBuilder::new(catalog, ctx.runtime_env())
            .open(name)
            .await
            .expect("reopen");
        collect_id_value_pairs(&ctx, &reopened, name).await
    }
}

/// A few large updates, then nothing: too few snapshots for a bake that leaves the
/// newest ones alone, and no write follows to add more. A trigger merges them once
/// they have settled, and only once.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_last_updates_of_an_idle_table_are_merged_once() {
    let table = table("settled_updates", settled_at_once(), three_updates).await;
    assert_eq!(
        (table.snapshots().len(), table.tombstones()),
        (4, usize::try_from(3 * UPDATED).expect("small")),
        "precondition: one snapshot a write, one tombstone an updated row"
    );

    table.trigger().await;
    assert_eq!(
        (table.snapshots().len(), table.tombstones()),
        (1, 0),
        "a trigger on the settled table merges its snapshots and prunes the tombstones"
    );
    assert_eq!(table.rows().await, updated_rows());

    table.assert_later_triggers_write_nothing().await;
    assert_eq!(table.rows_after_reopen().await, updated_rows());
}

/// A large delete that no write follows: its tombstones are newer than every file,
/// and the table has one snapshot. A trigger applies them, prunes them, and does
/// not write the table again.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_last_delete_of_an_idle_table_is_applied_once() {
    let table = table(
        "settled_delete",
        settled_at_once(),
        async |provider: &CayenneTableProvider| delete(provider, 0..UPDATED).await,
    )
    .await;
    let left: Vec<(i64, i64)> = (UPDATED..ROWS).map(|id| (id, 0)).collect();
    let before = table.snapshots();
    assert_eq!(
        (before.len(), table.tombstones()),
        (1, usize::try_from(UPDATED).expect("small")),
        "precondition: the delete left one tombstone a row and wrote no snapshot"
    );

    table.trigger().await;
    assert_ne!(table.snapshots(), before, "a trigger applies the delete");
    assert_eq!((table.snapshots().len(), table.tombstones()), (1, 0));
    assert_eq!(table.rows().await, left);

    table.assert_later_triggers_write_nothing().await;
    assert_eq!(table.rows_after_reopen().await, left);
}

/// The newest snapshots of a table that still takes writes stay as they are, and so
/// do those of a table whose age trigger is off.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_newest_snapshots_of_an_active_table_are_left_alone() {
    for (name, compaction_trigger_snapshot_age_ms) in
        [("settled_active", 300_000), ("settled_age_off", 0)]
    {
        let table = table(
            name,
            VortexConfig {
                compaction_trigger_snapshot_age_ms,
                ..settled_at_once()
            },
            three_updates,
        )
        .await;
        let before = table.snapshots();
        assert_eq!(before.len(), 4, "precondition: one snapshot a write");
        table.trigger().await;
        assert_eq!(
            table.snapshots(),
            before,
            "an age trigger of {compaction_trigger_snapshot_age_ms} ms leaves the newest \
             snapshots of the table alone"
        );
        assert_eq!(table.rows().await, updated_rows());
    }
}

/// A tombstone that hides an inline row outlives the bake of a settled table, which
/// prunes the older ones. The index then stays above the trigger with nothing left
/// for a bake to apply, and the table is not written again.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_settled_bake_keeps_the_tombstones_of_inline_rows_and_is_not_repeated() {
    const INLINE: std::ops::Range<i64> = ROWS..ROWS + 10;
    let table = table(
        "settled_inline",
        VortexConfig {
            inline_max_rows: 64,
            ..settled_at_once()
        },
        async |provider: &CayenneTableProvider| {
            three_updates(provider).await;
            write(provider, INLINE, 0).await;
            // A change stream's key-list delete leaves the inline rows stored and
            // hides them by its tombstones alone.
            let keys = (ROWS - UPDATED..INLINE.end).map(lit).collect();
            provider
                .delete_from_cdc_fast(&[col("id").in_list(keys, false)])
                .await
                .expect("key-list delete")
                .expect("a keyed table takes the key-list path");
        },
    )
    .await;
    let mut left = updated_rows();
    left.truncate(usize::try_from(ROWS - UPDATED).expect("small"));
    let before = table.tombstones();
    assert!(
        table
            .catalog
            .get_inlined_data_stats(&table.provider.table_metadata.table_id)
            .await
            .expect("inline stats")
            .min_sequence
            .is_some(),
        "precondition: the deleted inline rows are still stored inline"
    );

    table.trigger().await;
    let kept = table.tombstones();
    assert_eq!(table.snapshots().len(), 1, "a trigger merges the snapshots");
    assert!(
        kept >= TRIGGER && kept < before,
        "the bake prunes the updates' tombstones and keeps the delete's: {before} before, \
         {kept} after"
    );
    assert_eq!(table.rows().await, left, "no deleted inline row is back");

    table.assert_later_triggers_write_nothing().await;
    assert_eq!(table.rows_after_reopen().await, left);
}
