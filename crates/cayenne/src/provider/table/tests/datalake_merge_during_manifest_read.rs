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

//! The first query of a table reads the datalake manifest from the metastore
//! outside the listing fence. A datalake merge that commits during that read
//! changes neither the snapshot id nor the schema, so neither tells the query
//! that what it read is out of date.

use super::*;

const GC_INTERVAL_MS: u64 = 100;

#[tokio::test]
async fn a_merge_during_the_first_manifest_read_keeps_its_manifest() {
    let ctx = SessionContext::new();
    let temp_dir = tempfile::tempdir().expect("temp dir created");
    let metadata_dir = temp_dir.path().join("metadata");
    let cold_dir = temp_dir.path().join("cold");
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
                table_name: "manifest_read_merge".to_string(),
                schema: Arc::clone(&schema),
                primary_key: vec!["id".to_string()],
                on_conflict: None,
                base_path: temp_dir.path().join("data").to_string_lossy().into_owned(),
                partition_column: None,
                vortex_config: VortexConfig {
                    inline_max_rows: 0,
                    cold_tier_location: Some(format!("file://{}", cold_dir.display())),
                    cold_tier_warm_max_files: 1,
                    cold_tier_gc_interval_ms: GC_INTERVAL_MS,
                    cold_tier_background_interval_ms: 3_600_000,
                    deletion_mode: crate::metadata::DeletionMode::Key,
                    ..VortexConfig::default()
                },
            })
            .await
            .expect("datalake table created"),
    );
    for id in 0..4_i64 {
        insert_batch(&provider, id_value_batch(Arc::clone(&schema), &[id], &[id])).await;
        assert!(
            provider
                .promote_warm_to_cold()
                .await
                .expect("promotion runs"),
            "promotion {id} fires"
        );
    }

    // As after an open: no manifest is cached yet.
    provider.test_clear_cold_manifest_cache();
    let merged = Arc::new(AtomicBool::new(false));
    {
        let merging = Arc::clone(&provider);
        let merged = Arc::clone(&merged);
        *provider.test_cold_manifest_fetch_hook.lock() = Some(Box::new(move || {
            Box::pin(async move {
                let did_merge = merging.compact_cold_tier().await.expect("merge runs");
                merged.store(did_merge, Ordering::SeqCst);
            })
        }));
    }
    let expected: Vec<(i64, i64)> = (0..4).map(|id| (id, id)).collect();
    let rows = collect_id_value_pairs(&ctx, &provider, "manifest_read_merge").await;
    assert_eq!(rows, expected, "the query the merge ran in");
    assert!(
        merged.load(Ordering::SeqCst),
        "precondition: the merge ran during the manifest read"
    );

    provider.run_cold_tier_gc_tick().await;
    tokio::time::sleep(Duration::from_millis(GC_INTERVAL_MS * 2)).await;
    provider.run_cold_tier_gc_tick().await;
    let rows = collect_id_value_pairs(&ctx, &provider, "manifest_read_merge").await;
    assert_eq!(rows, expected, "after the merged files are deleted");
}
