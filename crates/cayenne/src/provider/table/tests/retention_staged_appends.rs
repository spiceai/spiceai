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

//! A retention pass on a table with a primary key hides whole keys, and an
//! append that staged a newer version of a key took its sequences before the
//! pass. A pass that ran in between would hide the newer version with the
//! expired one. These tests end a staged append once a pass waits for it, or
//! publish one while a pass ends, and check what the pass deleted and the rows
//! left, before and after a reopen.

use super::*;
use crate::metadata::{CdcDurability, DeletionMode, ObjectStoreConfig};

/// How long a test waits for its pass to begin waiting, and for it to end.
const PASS_TIMEOUT: Duration = Duration::from_secs(10);

/// Rows of one row go to the inline tier, larger writes to files.
fn config() -> VortexConfig {
    VortexConfig {
        deletion_mode: DeletionMode::Key,
        cdc_durability: CdcDurability::File,
        inline_max_rows: 1,
        compaction_background_interval_ms: 3_600_000,
        ..VortexConfig::default()
    }
}

struct Table {
    name: &'static str,
    ctx: SessionContext,
    provider: Arc<CayenneTableProvider>,
    catalog: Arc<dyn MetadataCatalog>,
    object_store: Option<ObjectStoreConfig>,
    _dir: Option<TempDir>,
}

impl Table {
    /// A table in the default location, or in the object-native one, with keys
    /// 1 and 3 expired and key 2 kept. With `inline_rows`, keys 4 and 5 are
    /// expired rows in the inline tier.
    async fn seeded(name: &'static str, object_native: bool, inline_rows: bool) -> Self {
        let ctx = SessionContext::new();
        let (provider, catalog, object_store, dir) = if object_native {
            let (provider, catalog, store) =
                create_object_native_upsert_table(name, &ctx, config()).await;
            (provider, catalog, Some(store), None)
        } else {
            let (provider, catalog, dir) =
                create_cdc_upsert_table_with_vortex_config(name, ctx.runtime_env(), config()).await;
            (provider, catalog, None, Some(dir))
        };
        let schema = provider.table_schema();
        insert_batch(
            &provider,
            id_value_batch(Arc::clone(&schema), &[1, 2, 3], &[10, 60, 20]),
        )
        .await;
        if inline_rows {
            for (id, value) in [(4, 30), (5, 40)] {
                let row = id_value_batch(Arc::clone(&schema), &[id], &[value]);
                insert_batch(&provider, row).await;
            }
        }
        provider
            .drain_in_flight_maintenance()
            .await
            .expect("finish the seed writes' maintenance");
        let mut table = Self {
            name,
            ctx,
            provider: Arc::new(provider),
            catalog,
            object_store,
            _dir: dir,
        };
        table.reopen().await;
        assert_eq!(
            table.provider.cached_inlined_row_count() > 0,
            inline_rows,
            "premise: whether the pass finds inline rows"
        );
        table
    }

    /// Opens the table again with its retention filter.
    async fn reopen(&mut self) {
        let mut builder =
            CayenneTableProviderBuilder::new(Arc::clone(&self.catalog), self.ctx.runtime_env())
                .with_retention_filters(vec![retention_predicate()]);
        if let Some(store) = &self.object_store {
            builder = builder.with_object_store(store.clone());
        }
        self.provider = Arc::new(builder.open(self.name).await.expect("open the table"));
    }

    /// Stages a new version of each of `ids`, `id + 60` and so not expired, and
    /// returns them unpublished.
    async fn stage_update(&self, ids: &[i64]) -> CayenneCdcWrite {
        let values: Vec<i64> = ids.iter().map(|id| id + 60).collect();
        let batch = id_value_batch(self.provider.table_schema(), ids, &values);
        let staged = self
            .provider
            .write_cdc_append_stream(single_batch_stream(batch), &self.ctx.task_ctx())
            .await
            .expect("stage the update");
        assert!(
            self.provider.has_inflight_staging_appends(),
            "premise: the update is staged and not published"
        );
        staged
    }

    /// Keeps the table's own maintenance, which runs retention after a write,
    /// from running beside the pass a test starts.
    fn hold_maintenance(&self) -> impl Drop + use<> {
        self.provider
            .hold_post_write_maintenance()
            .expect("no maintenance is scheduled")
    }

    /// Runs a retention pass, and `end_append` once the pass waits or has ended.
    async fn retention_pass_during(&self, end_append: impl Future<Output = ()>) -> RetentionPass {
        let provider = Arc::clone(&self.provider);
        let pass = tokio::spawn(async move { provider.apply_retention_filters().await });
        let deadline = Instant::now() + PASS_TIMEOUT;
        while !(pass.is_finished() || self.provider.append_admission_held_exclusively()) {
            assert!(Instant::now() < deadline, "the pass neither waits nor ends");
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        end_append.await;
        tokio::time::timeout(PASS_TIMEOUT, pass)
            .await
            .expect("the pass ends once the append has ended")
            .expect("the pass runs")
            .expect("the pass succeeds")
    }

    async fn rows(&self) -> Vec<(i64, i64)> {
        collect_id_value_pairs(&self.ctx, &self.provider, self.name).await
    }
}

/// What the partition coordinator does, under `write_lock`, once a commit that
/// reported an error turns out to have committed.
async fn recover(provider: &CayenneTableProvider) {
    let recovered = async {
        provider.ensure_no_incomplete_write().await?;
        provider.publish_recovered_protected_snapshots().await
    };
    recovered.await.expect("recover the committed update");
}

/// The rows [`Table::stage_update`] writes for `ids`.
fn updated(ids: &[i64]) -> Vec<(i64, i64)> {
    ids.iter().map(|id| (*id, id + 60)).collect()
}

/// An update of `ids` publishes once the pass waits: only the `expired` keys
/// whose newest version is expired go.
async fn the_updated_rows_stay(mut table: Table, ids: &[i64], expired: u64) {
    let held = table.hold_maintenance();
    let staged = table.stage_update(ids).await;
    let pass = table
        .retention_pass_during(async {
            staged.finish().await.expect("the update publishes");
        })
        .await;
    assert_eq!(table.rows().await, updated(ids));
    assert_eq!(pass, RetentionPass::Deleted(expired));
    drop(held);
    table.reopen().await;
    assert_eq!(table.rows().await, updated(ids), "after a reopen");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_retention_pass_keeps_rows_a_staged_update_renews() {
    let table = Table::seeded("retention_staged_update", false, false).await;
    the_updated_rows_stay(table, &[1, 2], 1).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_retention_pass_over_inline_rows_waits_for_a_staged_update() {
    let table = Table::seeded("retention_staged_update_inline", false, true).await;
    the_updated_rows_stay(table, &[1, 2, 4], 2).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_object_native_retention_pass_keeps_rows_a_staged_update_renews() {
    let table = Table::seeded("retention_staged_update_object_native", true, false).await;
    the_updated_rows_stay(table, &[1, 2], 1).await;
}

/// An update that ends unpublished leaves the committed versions, which the
/// waiting pass then judges, and later writes go on. In the object-native
/// location, where an unpublished write leaves nothing for a reopen to replay.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_dropped_update_releases_the_retention_pass_that_waits_for_it() {
    let mut table = Table::seeded("retention_dropped_update", true, false).await;
    let held = table.hold_maintenance();
    let staged = table.stage_update(&[1, 2]).await;
    let provider = Arc::clone(&table.provider);
    let pass = table
        .retention_pass_during(async move {
            assert!(
                provider.append_admission_held_exclusively(),
                "the pass waits for the update"
            );
            drop(staged);
        })
        .await;
    assert_eq!(pass, RetentionPass::Deleted(2));
    assert_eq!(table.rows().await, [(2, 60)]);
    let later = table.stage_update(&[1, 2]).await;
    later.finish().await.expect("a later update publishes");
    assert_eq!(table.rows().await, updated(&[1, 2]));
    drop(held);
    table.reopen().await;
    assert_eq!(table.rows().await, updated(&[1, 2]), "after a reopen");
}

/// An update of an inline row that ends unpublished in the default location has
/// committed its tombstone, which stays pending until the table is opened again.
/// A pass does not wait for it, so the change stream goes on.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_retention_pass_does_not_wait_for_an_update_that_ended_unpublished() {
    let mut table = Table::seeded("retention_abandoned_update", false, true).await;
    let held = table.hold_maintenance();
    drop(table.stage_update(&[1, 4]).await);
    let pass = tokio::time::timeout(
        Duration::from_secs(10),
        table.provider.apply_retention_filters(),
    )
    .await
    .expect("the pass does not wait")
    .expect("the pass defers");
    assert_eq!(pass, RetentionPass::DeferredTransient);
    let later = table.stage_update(&[2, 3]).await;
    later.finish().await.expect("a later update publishes");
    drop(held);
    table.reopen().await;
    table
        .provider
        .apply_retention_filters()
        .await
        .expect("the pass runs again after a reopen");
    assert_eq!(table.rows().await, updated(&[1, 2, 3, 4]));
}

/// The same update ends unpublished once the pass already waits for it: the pass
/// ends, also while another writer keeps the write lock, and the change stream
/// goes on.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_retention_pass_stops_waiting_for_an_update_that_ends_unpublished() {
    let mut table = Table::seeded("retention_update_ends_in_wait", false, true).await;
    let held = table.hold_maintenance();
    let staged = table.stage_update(&[1, 4]).await;
    let writing = Arc::clone(&table.provider.write_lock).lock_owned().await;
    let provider = Arc::clone(&table.provider);
    let pass = table
        .retention_pass_during(async move {
            assert!(
                provider.append_admission_held_exclusively(),
                "the pass waits for the update"
            );
            drop(staged);
        })
        .await;
    assert_eq!(pass, RetentionPass::DeferredTransient);
    drop(writing);
    let later = table.stage_update(&[2, 3]).await;
    later.finish().await.expect("a later update publishes");
    drop(held);
    table.reopen().await;
    table
        .provider
        .apply_retention_filters()
        .await
        .expect("the pass runs again after a reopen");
    assert_eq!(table.rows().await, updated(&[1, 2, 3, 4]));
}

/// An update of an inline row that is rolled back leaves no tombstone pending, so
/// the pass runs. In the object-native location, where an update commits only as
/// it publishes.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_retention_pass_runs_after_an_update_of_an_inline_row_is_rolled_back() {
    let mut table = Table::seeded("retention_rolled_back_update", true, true).await;
    let held = table.hold_maintenance();
    let staged = table.stage_update(&[1, 4]).await;
    assert!(
        table.provider.inline_changes_unpublished(),
        "premise: the update staged a tombstone of the inline row"
    );
    drop(staged);
    let pass = table.provider.apply_retention_filters().await;
    assert_eq!(pass.expect("the pass runs"), RetentionPass::Deleted(4));
    drop(held);
    table.reopen().await;
    assert_eq!(table.rows().await, [(2, 60)]);
}

/// A recovery in this process publishes the tombstone of an update, so a pass
/// runs after it: whether the update ends unpublished before the recovery or after
/// it, or publishes after it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_retention_pass_runs_after_a_recovery_publishes_the_tombstone() {
    for (ends_first, publishes) in [(true, false), (false, false), (false, true)] {
        let case = format!("ends first: {ends_first}, publishes: {publishes}");
        let mut table = Table::seeded("retention_recovered_tombstone", false, true).await;
        let held = table.hold_maintenance();
        let mut staged = Some(table.stage_update(&[1, 4]).await);
        assert!(
            table.provider.inline_changes_unpublished(),
            "premise: the update staged a tombstone of the inline row"
        );
        if ends_first {
            staged = None;
        }
        let writer = table.provider.write_lock().lock().await;
        recover(&table.provider).await;
        drop(writer);
        match staged {
            Some(staged) if publishes => {
                staged.finish().await.expect("the update publishes");
            }
            unpublished => drop(unpublished),
        }
        assert!(!table.provider.inline_changes_unpublished(), "{case}");
        let pass = tokio::time::timeout(PASS_TIMEOUT, table.provider.apply_retention_filters())
            .await
            .expect("the pass has nothing to wait for")
            .expect("the pass runs");
        assert_eq!(pass, RetentionPass::Deleted(2), "{case}");
        drop(held);
        table.reopen().await;
        assert_eq!(table.rows().await, [(1, 61), (2, 60), (4, 64)], "{case}");
    }
}

/// A recovery replaces the counts while a pass waits for the update in them. The
/// update then ends unpublished, which the new counts do not hold, so the pass
/// runs.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_retention_pass_goes_on_after_a_recovery_during_its_wait() {
    let mut table = Table::seeded("retention_recovery_in_wait", false, true).await;
    let held = table.hold_maintenance();
    let staged = table.stage_update(&[1, 4]).await;
    let provider = Arc::clone(&table.provider);
    let pass = table
        .retention_pass_during(async move {
            let _writer = provider.write_lock().lock().await;
            assert!(
                provider.append_admission_held_exclusively(),
                "the pass waits for the update"
            );
            recover(&provider).await;
            drop(staged);
            // The pass looks at the counts every 10 ms, and needs the write lock
            // to run.
            tokio::time::sleep(Duration::from_millis(100)).await;
        })
        .await;
    assert_eq!(pass, RetentionPass::Deleted(2));
    drop(held);
    table.reopen().await;
    assert_eq!(table.rows().await, [(1, 61), (2, 60), (4, 64)]);
}

/// An update that publishes after the pass has deleted its rows, and before the
/// pass ends, still hides the versions it replaces.
async fn an_update_during_the_end_of_a_pass_replaces_its_rows(mut table: Table) {
    let held = table.hold_maintenance();
    // A pass that reads the table's deletes back from the catalog parks here.
    let (hook, mut entered, release) = parking_hook();
    TEST_POST_DELETION_ROWS_READ_HOOKS
        .lock()
        .insert(table.provider.table_metadata.table_id.clone(), hook);
    let provider = Arc::clone(&table.provider);
    let mut pass = tokio::spawn(async move { provider.apply_retention_filters().await });
    let ended = tokio::select! {
        ended = &mut pass => Some(ended),
        _ = &mut entered => None,
    };
    let update = table.stage_update(&[1, 2]).await;
    update.finish().await.expect("the update publishes");
    release.send(()).expect("release the hook");
    let ended = match ended {
        Some(ended) => ended,
        None => pass.await,
    };
    assert_eq!(
        ended.expect("the pass runs").expect("the pass succeeds"),
        RetentionPass::Deleted(2)
    );
    assert_eq!(table.rows().await, updated(&[1, 2]));
    drop(held);
    table.reopen().await;
    assert_eq!(table.rows().await, updated(&[1, 2]), "after a reopen");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_update_during_the_end_of_a_retention_pass_replaces_its_rows() {
    let table = Table::seeded("retention_update_at_end", false, false).await;
    an_update_during_the_end_of_a_pass_replaces_its_rows(table).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_update_during_the_end_of_an_object_native_retention_pass_replaces_its_rows() {
    let table = Table::seeded("retention_update_at_end_object_native", true, false).await;
    an_update_during_the_end_of_a_pass_replaces_its_rows(table).await;
}
