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

//! A datalake promotion rewrites the key tombstones it keeps into new deletion
//! vectors and removes the files of the ones they replace. A deletion-vector
//! load that read the delete-file rows before that commit and reads their files
//! after the removal, as the retention pass's refresh can, must read the
//! rewritten vectors rather than report the replaced files as lost.

use super::*;
use datafusion::prelude::{col, lit};
use std::sync::atomic::{AtomicBool, Ordering};

/// How long the test waits for the promotion's background removal of the
/// replaced deletion-vector files.
const REMOVAL_TIMEOUT: Duration = Duration::from_secs(30);

#[tokio::test]
async fn deletion_vector_load_across_a_tombstone_rewriting_promotion_reads_the_rewritten_vectors() {
    let ctx = SessionContext::new();
    let temp_dir = tempfile::tempdir().expect("temp dir created");
    let metadata_dir = temp_dir.path().join("metadata");
    let data_dir = temp_dir.path().join("data");
    let cold_dir = temp_dir.path().join("cold");
    std::fs::create_dir_all(&metadata_dir).expect("metadata dir created");
    std::fs::create_dir_all(&cold_dir).expect("cold dir created");
    let catalog = Arc::new(
        CayenneCatalog::new(format!(
            "sqlite://{}/cayenne.db",
            metadata_dir
                .to_str()
                .expect("metadata path should be UTF-8")
        ))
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
                table_name: "tombstone_rewrite_load".to_string(),
                schema: Arc::clone(&schema),
                primary_key: vec!["id".to_string()],
                on_conflict: None,
                base_path: data_dir.to_string_lossy().into_owned(),
                partition_column: None,
                vortex_config: VortexConfig {
                    inline_max_rows: 0,
                    cold_tier_location: Some(format!("file://{}", cold_dir.to_string_lossy())),
                    cold_tier_warm_max_files: 1,
                    cold_tier_gc_interval_ms: 300_000,
                    cold_tier_background_interval_ms: 3_600_000,
                    deletion_mode: crate::metadata::DeletionMode::Key,
                    ..VortexConfig::default()
                },
            })
            .await
            .expect("datalake table created"),
    );
    ctx.register_table(
        "tombstone_rewrite_load",
        Arc::clone(&provider) as Arc<dyn TableProvider>,
    )
    .expect("table registered");
    let table_id = provider.table_metadata.table_id.clone();
    let delete = async |id: i64| {
        let plan = provider
            .delete_from(&ctx.state(), vec![col("id").eq(lit(id))])
            .await
            .expect("delete planned");
        datafusion::physical_plan::collect(plan, ctx.task_ctx())
            .await
            .expect("delete runs");
    };

    // Datalake generation 1 holds ids 0..10, and the delete of id 5 hides its
    // row there. Ids 10..20 stay warm, and the delete of id 15 hides only a
    // warm row, which the next promotion applies.
    let ids: Vec<i64> = (0..10).collect();
    let values: Vec<i64> = ids.iter().map(|id| id * 2).collect();
    insert_batch(
        &provider,
        id_value_batch(Arc::clone(&schema), &ids, &values),
    )
    .await;
    assert!(
        provider
            .promote_warm_to_cold()
            .await
            .expect("promotion 1 runs"),
        "promotion 1 fires"
    );
    delete(5).await;
    let ids: Vec<i64> = (10..20).collect();
    let values: Vec<i64> = ids.iter().map(|id| id * 2).collect();
    insert_batch(
        &provider,
        id_value_batch(Arc::clone(&schema), &ids, &values),
    )
    .await;
    delete(15).await;

    let replaced: Vec<String> = catalog
        .get_table_delete_files(&table_id)
        .await
        .expect("list delete files")
        .into_iter()
        .filter(|file| file.source_data_file_path.is_none())
        .map(|file| file.path)
        .collect();
    assert_eq!(
        replaced.len(),
        2,
        "precondition: one key deletion vector per delete, got {replaced:?}"
    );

    // Promote between the load's read of the delete-file rows and its read of
    // their files, and let the promotion's removal of the files it replaced
    // finish before the load reads them.
    let promoted = Arc::new(AtomicBool::new(false));
    {
        let promoting = Arc::clone(&provider);
        let promoted = Arc::clone(&promoted);
        let replaced = replaced.clone();
        TEST_POST_DELETION_ROWS_READ_HOOKS.lock().insert(
            table_id.clone(),
            Box::new(move || {
                Box::pin(async move {
                    let did_promote = promoting
                        .promote_warm_to_cold()
                        .await
                        .expect("promotion 2 runs");
                    promoted.store(did_promote, Ordering::SeqCst);
                    let deadline = tokio::time::Instant::now() + REMOVAL_TIMEOUT;
                    loop {
                        let remaining: Vec<&String> = replaced
                            .iter()
                            .filter(|path| std::path::Path::new(path.as_str()).exists())
                            .collect();
                        if remaining.is_empty() {
                            break;
                        }
                        assert!(
                            tokio::time::Instant::now() < deadline,
                            "the promotion did not remove the replaced deletion vectors \
                             within {REMOVAL_TIMEOUT:?}: {remaining:?} remain"
                        );
                        tokio::time::sleep(Duration::from_millis(10)).await;
                    }
                })
            }),
        );
    }

    provider
        .refresh_deletion_cache()
        .await
        .expect("the load reads the vectors the promotion committed");
    assert!(
        promoted.load(Ordering::SeqCst),
        "precondition: promotion 2 ran inside the load"
    );
    let rewritten: Vec<(String, i64)> = catalog
        .get_table_delete_files(&table_id)
        .await
        .expect("list delete files")
        .into_iter()
        .map(|file| (file.path, file.delete_count))
        .collect();
    assert!(
        rewritten.len() == 1 && rewritten[0].1 == 1 && !replaced.contains(&rewritten[0].0),
        "precondition: the promotion rewrote the one tombstone it keeps (id 5) into a new \
         vector, got {rewritten:?}"
    );
    assert_eq!(
        provider.deletion_index_len(),
        1,
        "the load holds exactly the rewritten tombstone of id 5"
    );

    let batches = ctx
        .sql("SELECT id FROM tombstone_rewrite_load ORDER BY id")
        .await
        .expect("query planned")
        .collect()
        .await
        .expect("query runs");
    let ids: Vec<i64> = batches
        .iter()
        .flat_map(|batch| {
            batch
                .column(0)
                .as_any()
                .downcast_ref::<arrow::array::Int64Array>()
                .expect("id is Int64")
                .values()
                .to_vec()
        })
        .collect();
    let expected: Vec<i64> = (0..20).filter(|id| *id != 5 && *id != 15).collect();
    assert_eq!(
        ids, expected,
        "every live row and neither deleted one is visible"
    );
}
