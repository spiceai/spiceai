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

//! A whole-table rewrite while the table has datalake files. It covers the
//! current snapshot's own rows, and keeps the datalake files, the protected
//! snapshots and every tombstone that may hide a datalake row.

use super::*;
use crate::metadata::PkConflictDetection;
use arrow::array::AsArray;
use datafusion::prelude::{col, lit};

/// A table of `(id, value)` rows with a datalake.
struct DatalakeTable {
    name: &'static str,
    ctx: SessionContext,
    catalog: Arc<dyn MetadataCatalog>,
    provider: Arc<CayenneTableProvider>,
    _root: tempfile::TempDir,
}

impl DatalakeTable {
    async fn create(name: &'static str, inline_max_rows: usize) -> Self {
        let ctx = SessionContext::new();
        let root = tempfile::tempdir().expect("temp dir created");
        let metadata_dir = root.path().join("metadata");
        let cold_dir = root.path().join("cold");
        std::fs::create_dir_all(&metadata_dir).expect("metadata dir created");
        std::fs::create_dir_all(&cold_dir).expect("cold dir created");
        let catalog = Arc::new(
            CayenneCatalog::new(format!("sqlite://{}/cayenne.db", metadata_dir.display()))
                .expect("catalog created"),
        ) as Arc<dyn MetadataCatalog>;
        catalog.init().await.expect("catalog initialized");
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("value", DataType::Int64, false),
        ]));
        let provider = Arc::new(
            CayenneTableProviderBuilder::new(Arc::clone(&catalog), ctx.runtime_env())
                .create(CreateTableOptions {
                    table_name: name.to_string(),
                    schema,
                    primary_key: vec!["id".to_string()],
                    on_conflict: None,
                    base_path: root.path().join("data").to_string_lossy().into_owned(),
                    partition_column: None,
                    vortex_config: VortexConfig {
                        inline_max_rows,
                        pk_conflict_detection: PkConflictDetection::None,
                        cold_tier_location: Some(format!("file://{}", cold_dir.display())),
                        cold_tier_warm_max_files: 1,
                        cold_tier_gc_interval_ms: 300_000,
                        cold_tier_background_interval_ms: 3_600_000,
                        deletion_mode: crate::metadata::DeletionMode::Key,
                        ..VortexConfig::default()
                    },
                })
                .await
                .expect("table created"),
        );
        Self {
            name,
            ctx,
            catalog,
            provider,
            _root: root,
        }
    }

    /// Write `ids` with the values [`Self::rows`] expects, into data files.
    async fn insert(&self, ids: std::ops::Range<i64>) {
        let rows = ids.end - ids.start;
        insert_batch(
            &self.provider,
            id_value_batch_for_range(self.provider.table_schema(), ids.start, rows),
        )
        .await;
        self.provider
            .checkpoint_inlined_data()
            .await
            .expect("inline rows flushed");
    }

    async fn delete(&self, id: i64) {
        let plan = self
            .provider
            .delete_from(&self.ctx.state(), vec![col("id").eq(lit(id))])
            .await
            .expect("delete planned");
        datafusion::physical_plan::collect(plan, self.ctx.task_ctx())
            .await
            .expect("delete runs");
    }

    async fn move_to_datalake(&self) {
        assert!(
            self.provider
                .promote_warm_to_cold()
                .await
                .expect("the move runs"),
            "the move commits"
        );
    }

    async fn ids(&self) -> Vec<i64> {
        ids_of(&self.ctx, &self.provider, self.name).await
    }

    /// The files the catalog records for each protected snapshot.
    async fn recorded_protected_files(&self) -> Vec<(String, Vec<String>)> {
        let mut snapshots: Vec<String> =
            self.provider.protected_snapshot_ids().into_iter().collect();
        snapshots.sort_unstable();
        let mut recorded = Vec::new();
        for snapshot in snapshots {
            let mut files: Vec<String> = self
                .catalog
                .get_snapshot_files(&self.provider.table_metadata.table_id, &snapshot)
                .await
                .expect("list snapshot files")
                .into_iter()
                .map(|file| file.file_path)
                .collect();
            files.sort_unstable();
            recorded.push((snapshot, files));
        }
        recorded
    }

    /// The ids in the current snapshot's files, deleted or not.
    async fn ids_in_current_snapshot(&self) -> Vec<i64> {
        let plan = self
            .provider
            .create_snapshot_scan_plan(
                &self.ctx.state(),
                &self.provider.get_current_snapshot_id(),
                None,
                &[],
                None,
            )
            .await
            .expect("snapshot planned");
        let batches = datafusion_physical_plan::collect(plan, self.ctx.task_ctx())
            .await
            .expect("snapshot read");
        let mut ids: Vec<i64> = batches
            .iter()
            .flat_map(|batch| {
                batch
                    .column(0)
                    .as_primitive::<arrow::datatypes::Int64Type>()
                    .values()
                    .to_vec()
            })
            .collect();
        ids.sort_unstable();
        ids
    }
}

/// The ids `provider` returns, each with the value [`DatalakeTable::insert`] wrote.
async fn ids_of(ctx: &SessionContext, provider: &CayenneTableProvider, name: &str) -> Vec<i64> {
    collect_id_value_pairs(ctx, provider, name)
        .await
        .into_iter()
        .map(|(id, value)| {
            assert_eq!(value, id * 10, "the value of id {id}");
            id
        })
        .collect()
}

const DELETES: usize = DELETION_VECTOR_RECLAIM_TRIGGER + 6;

/// Deletes [`DELETES`] ids, one vector each, from a table of ids 0..300 whose ids
/// 0..200 are in the datalake or not, and runs the maintenance trigger three times.
/// Returns the whole-table rewrites it committed and the vectors left.
async fn rewrites_brought_on_by_deletes(name: &'static str, in_datalake: bool) -> (usize, usize) {
    let table = DatalakeTable::create(name, 0).await;
    table.insert(0..200).await;
    if in_datalake {
        table.move_to_datalake().await;
    }
    table.insert(200..300).await;
    let deletes = i64::try_from(DELETES).expect("small");
    for id in 0..deletes {
        table.delete(id).await;
    }

    for _ in 0..3 {
        table
            .provider
            .run_compaction_trigger()
            .await
            .expect("maintenance runs");
    }
    assert_eq!(
        table.ids().await,
        (deletes..300).collect::<Vec<_>>(),
        "every row that was not deleted, once"
    );
    let rewrites = crate::provider::maintenance_metrics::recorded_compactions::take(name)
        .into_iter()
        .filter(|recorded| *recorded == (CompactionKind::Full, CompactionOutcome::Committed))
        .count();
    let vectors = table
        .catalog
        .get_table_delete_files(&table.provider.table_metadata.table_id)
        .await
        .expect("list delete files")
        .len();
    (rewrites, vectors)
}

/// Key deletion vectors bring on a rewrite that applies and clears them. One that
/// may hide a datalake row outlives the rewrite, so it must not bring one on: the
/// rewrite would stay due however often it ran.
#[tokio::test]
async fn deletion_vectors_a_rewrite_must_keep_do_not_bring_one_on() {
    assert_eq!(
        (
            rewrites_brought_on_by_deletes("reclaim_local", false).await,
            rewrites_brought_on_by_deletes("reclaim_beside_datalake", true).await,
        ),
        ((1, 0), (0, DELETES)),
        "(rewrites, vectors left): one rewrite clears the vectors of a local table, and \
         none runs for vectors that hide datalake rows"
    );
}

/// A key deleted and inserted again has its live row in a protected snapshot,
/// which the rewrite leaves out, and the key's tombstone records the insert. The
/// current snapshot's row of that key is the deleted one, so the rewrite drops it.
#[tokio::test]
async fn a_rewrite_drops_the_deleted_row_of_a_key_that_came_back() {
    // The writes of 20 rows go into data files, the one of 5 through the inline tier.
    let table = DatalakeTable::create("came_back", 10).await;
    table.insert(0..20).await;
    table.move_to_datalake().await;
    table.insert(20..40).await;
    assert_eq!(
        table.ids_in_current_snapshot().await,
        (20..40).collect::<Vec<_>>(),
        "precondition: the new rows are in the current snapshot"
    );
    for id in 25..30 {
        table.delete(id).await;
    }
    table.insert(25..30).await;
    assert_eq!(table.ids().await, (0..40).collect::<Vec<_>>(), "before");
    table
        .provider
        .flush_pending_maintenance()
        .await
        .expect("maintenance runs");
    let recorded = table.recorded_protected_files().await;
    assert!(
        !recorded.is_empty() && recorded.iter().all(|(_, files)| !files.is_empty()),
        "precondition: the protected snapshot's files are recorded, got {recorded:?}"
    );

    assert!(
        table
            .provider
            .force_full_compaction()
            .await
            .expect("the rewrite runs"),
        "the rewrite commits"
    );
    assert_eq!(table.ids().await, (0..40).collect::<Vec<_>>(), "after");
    assert_eq!(
        table.ids_in_current_snapshot().await,
        (20..25).chain(30..40).collect::<Vec<_>>(),
        "the current snapshot holds no deleted row"
    );
    assert_eq!(
        table.recorded_protected_files().await,
        recorded,
        "the protected snapshot the rewrite left keeps its file records"
    );
}

/// Another provider of the table, whose compaction lock is its own, can merge the
/// datalake while a rewrite runs, and a merge of files whose rows are all deleted
/// leaves none. The rewrite left the protected snapshots as they are because the
/// table had datalake files when it began, so it must also keep the tombstones
/// that hide rows in them.
#[tokio::test]
async fn a_datalake_emptied_during_a_rewrite_brings_no_deleted_row_back() {
    let table = DatalakeTable::create("emptied", 0).await;
    table.insert(0..2).await;
    table.move_to_datalake().await;
    table.insert(10..20).await;
    table.delete(0).await;
    table.delete(1).await;
    table.insert(20..22).await;
    table.delete(20).await;
    let expected: Vec<i64> = (10..20).chain(21..22).collect();
    assert_eq!(table.ids().await, expected, "before");

    let table_id = table.provider.table_metadata.table_id.clone();
    {
        let catalog = Arc::clone(&table.catalog);
        let table_id = table_id.clone();
        *table.provider.test_rewrite_post_capture_hook.lock() = Some(Box::new(move || {
            Box::pin(async move {
                let files: Vec<String> = catalog
                    .list_cold_tier_files(&table_id)
                    .await
                    .expect("list datalake files")
                    .into_iter()
                    .map(|file| file.file_url)
                    .collect();
                assert!(
                    catalog
                        .swap_cold_tier_files(&table_id, &files, &[])
                        .await
                        .expect("the merge commits"),
                    "the merge replaces every datalake file"
                );
            })
        }));
    }
    assert!(
        table
            .provider
            .force_full_compaction()
            .await
            .expect("the rewrite runs"),
        "the rewrite commits"
    );
    assert_eq!(table.ids().await, expected, "after");

    let ctx = SessionContext::new();
    let reopened = CayenneTableProviderBuilder::new(Arc::clone(&table.catalog), ctx.runtime_env())
        .open(table.name)
        .await
        .expect("table reopened");
    assert_eq!(
        ids_of(&ctx, &reopened, table.name).await,
        expected,
        "from a provider opened after it"
    );
}
