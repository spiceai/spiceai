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
//! expired one. Each test stages an append, starts a pass, ends the append once
//! the pass waits for it, and checks what the pass deleted and the rows left,
//! before and after a reopen.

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
    /// 1 and 3 expired and key 2 kept. With `inline_row`, key 4 is an expired
    /// row in the inline tier.
    async fn seeded(name: &'static str, object_native: bool, inline_row: bool) -> Self {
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
        if inline_row {
            insert_batch(&provider, id_value_batch(schema, &[4], &[30])).await;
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
            inline_row,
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

    /// Stages new versions of keys 1 and 2, neither expired, and returns them
    /// unpublished.
    async fn stage_update(&self) -> CayenneCdcWrite {
        let batch = id_value_batch(self.provider.table_schema(), &[1, 2], &[61, 62]);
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

/// The update publishes: only the keys whose newest version is expired go.
async fn the_updated_rows_stay(mut table: Table, expired: u64) {
    let staged = table.stage_update().await;
    let pass = table
        .retention_pass_during(async {
            staged.finish().await.expect("the update publishes");
        })
        .await;
    assert_eq!(table.rows().await, [(1, 61), (2, 62)]);
    assert_eq!(pass, RetentionPass::Deleted(expired));
    table.reopen().await;
    assert_eq!(table.rows().await, [(1, 61), (2, 62)], "after a reopen");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_retention_pass_keeps_rows_a_staged_update_renews() {
    let table = Table::seeded("retention_staged_update", false, false).await;
    the_updated_rows_stay(table, 1).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_retention_pass_over_inline_rows_waits_for_a_staged_update() {
    let table = Table::seeded("retention_staged_update_inline", false, true).await;
    the_updated_rows_stay(table, 2).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_object_native_retention_pass_keeps_rows_a_staged_update_renews() {
    let table = Table::seeded("retention_staged_update_object_native", true, false).await;
    the_updated_rows_stay(table, 1).await;
}

/// An update that ends unpublished leaves the committed versions, which the
/// waiting pass then judges, and later writes go on. In the object-native
/// location, where an unpublished write leaves nothing for a reopen to replay.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_dropped_update_releases_the_retention_pass_that_waits_for_it() {
    let mut table = Table::seeded("retention_dropped_update", true, false).await;
    let staged = table.stage_update().await;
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
    table
        .stage_update()
        .await
        .finish()
        .await
        .expect("a later update publishes");
    assert_eq!(table.rows().await, [(1, 61), (2, 62)]);
    table.reopen().await;
    assert_eq!(table.rows().await, [(1, 61), (2, 62)], "after a reopen");
}
