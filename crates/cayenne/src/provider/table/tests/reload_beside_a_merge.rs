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

//! A write can commit its deletes and fail before it publishes them. A reload from the
//! catalog then loads them, and lets merges pass them. A merge that reads the deletes
//! before the reload and what holds it back after would mark rows as clean of a delete
//! it never applied.

use super::*;
use crate::metadata::DeletionMode;
use arrow::array::Int64Array;
use datafusion_table_providers::util::column_reference::ColumnReference;

fn upsert(ids: std::ops::Range<i64>, v: i64) -> SendableRecordBatchStream {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("value", DataType::Int64, false),
    ]));
    let rows = ids.end - ids.start;
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int64Array::from_iter_values(ids)),
            Arc::new(Int64Array::from_iter_values((0..rows).map(|_| v))),
        ],
    )
    .expect("a batch");
    Box::pin(RecordBatchStreamAdapter::new(
        schema,
        futures::stream::iter([Ok(batch)]),
    ))
}

/// Appends as a partition's coordinator does. Without `publishes`, it stops with an
/// error once the catalog transaction committed.
async fn append(
    catalog: &CayenneCatalog,
    table: &CayenneTableProvider,
    ids: std::ops::Range<i64>,
    v: i64,
    publishes: bool,
) {
    let mut prepared = table
        .begin_deferred_snapshot_append(upsert(ids, v), 1)
        .await
        .expect("stage the append");
    let fence = prepared.lock_listing_fence_write_owned().await;
    prepared
        .apply_under_held_barrier()
        .await
        .expect("move the staged files");
    drop(fence);
    prepared
        .prepare_deferred_manifest()
        .await
        .expect("the manifest");
    let mut on_conflict = prepared.take_prepared_on_conflict().expect("the deletes");
    let fence = prepared.lock_listing_fence_write_owned().await;
    let mut txn = catalog.begin_transaction().await.expect("begin");
    catalog
        .apply_prepared_on_conflict_in_txn(&mut *txn, &mut on_conflict)
        .await
        .expect("the deletes' record");
    txn.commit().await.expect("commit");
    on_conflict.mark_catalog_committed();
    if !publishes {
        drop(on_conflict);
        drop(fence);
        drop(prepared);
        return;
    }
    let sequence = on_conflict.snapshot_sequence();
    prepared.publish_on_conflict_under_held_fence(on_conflict);
    prepared.publish_validated_file_keys(Some(sequence));
    drop(fence);
    prepared
        .remove_committed_staging_wal()
        .await
        .expect("remove the staging WAL");
    prepared.finish_deferred_snapshot_maintenance();
    prepared.finish().await.expect("finish");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_reload_between_a_merges_reads_brings_no_replaced_row_back() {
    for bake in [true, false] {
        let name = if bake {
            "reload_beside_a_bake"
        } else {
            "reload_beside_a_merge"
        };
        let dir = tempfile::tempdir().expect("a directory");
        let catalog = Arc::new(
            CayenneCatalog::new(format!("sqlite://{}", dir.path().join("c.db").display()))
                .expect("a catalog"),
        );
        catalog.init().await.expect("init the catalog");
        let table = CayenneTableProviderBuilder::new(
            Arc::clone(&catalog) as Arc<dyn MetadataCatalog>,
            SessionContext::new().runtime_env(),
        )
        .create(CreateTableOptions {
            table_name: name.to_string(),
            schema: upsert(0..1, 0).schema(),
            primary_key: vec!["id".to_string()],
            on_conflict: Some(OnConflict::Upsert(ColumnReference::new(vec![
                "id".to_string(),
            ]))),
            base_path: dir.path().join("data").to_string_lossy().into_owned(),
            partition_column: None,
            vortex_config: VortexConfig {
                deletion_mode: DeletionMode::Key,
                compaction_background_interval_ms: 0,
                ..VortexConfig::default()
            },
        })
        .await
        .expect("create the table");
        let table = Arc::new(table);
        append(&catalog, &table, 0..100, 0, true).await;
        append(&catalog, &table, 0..10, 1, false).await;
        assert!(table.staged_key_deletes.oldest().is_some(), "still held");
        for v in 2..8 {
            append(&catalog, &table, 50..100, v, true).await;
        }

        let reload: Arc<ParkingMutex<Option<tokio::task::JoinHandle<Result<()>>>>> = Arc::default();
        *table.test_merge_deletes_read_hook.lock() = Some(Box::new({
            let (table, reload) = (Arc::clone(&table), Arc::clone(&reload));
            move || {
                Box::pin(async move {
                    let task = tokio::spawn({
                        let table = Arc::clone(&table);
                        async move { table.refresh(&table).await }
                    });
                    // Ends sooner if the reload does not wait for the merge's reads.
                    let _ = tokio::time::timeout(Duration::from_secs(1), async {
                        while !task.is_finished() {
                            tokio::time::sleep(Duration::from_millis(5)).await;
                        }
                    })
                    .await;
                    *reload.lock() = Some(task);
                })
            }
        }));
        let merge = async || {
            if bake {
                table.bake_seq_prefix_protected_snapshots().await
            } else {
                table.compact_protected_snapshots_subset(usize::MAX).await
            }
        };
        merge().await.expect("a merge beside the reload");
        let reload = reload
            .lock()
            .take()
            .expect("premise: the reload ran beside it");
        reload.await.expect("join").expect("reload");
        let expected: Vec<(i64, i64)> = (0..100)
            .map(|id| {
                (
                    id,
                    if id < 10 {
                        1
                    } else if id < 50 {
                        0
                    } else {
                        7
                    },
                )
            })
            .collect();
        let ctx = SessionContext::new();
        assert_eq!(collect_id_value_pairs(&ctx, &table, name).await, expected);
        assert!(table.staged_key_deletes.oldest().is_none(), "let go");
        // A pass the table schedules itself can be the one that runs.
        tokio::time::timeout(Duration::from_secs(20), async {
            while table.protected_snapshots.load().len() > 4 {
                merge().await.expect("a merge");
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("a merge passes the loaded delete");
        let ctx = SessionContext::new();
        assert_eq!(collect_id_value_pairs(&ctx, &table, name).await, expected);
    }
}
