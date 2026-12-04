/*
Copyright 2026 The Spice.ai OSS Authors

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

//! A table a Cayenne catalog reloads goes through the same open-time check of its
//! data files as an accelerated dataset: a data file whose bytes changed but whose
//! size did not is damage, so the table is not served with silently wrong rows.

#![allow(clippy::expect_used)]

use std::sync::Arc;

use arrow::array::{Int64Array, RecordBatch, StringArray};
use arrow::datatypes::{DataType, Field, Schema};
use cayenne::metadata::{CreateTableOptions, VortexConfig};
use cayenne::{CayenneCatalogProvider, CayenneCatalogProviderConfig, CayenneTableProvider};
use data_components::RefreshableCatalogProvider;
use data_components::catalog_filter::TableSelector;
use datafusion::catalog::CatalogProvider;
use datafusion::execution::runtime_env::RuntimeEnv;
use tempfile::TempDir;

use crate::common;

type TestResult<T> = Result<T, Box<dyn std::error::Error + Send + Sync>>;

fn config_in(temp_dir: &TempDir) -> CayenneCatalogProviderConfig {
    let base = temp_dir.path().to_string_lossy().to_string();
    CayenneCatalogProviderConfig {
        data_dir: Some(format!("{base}/data")),
        metadata_dir: Some(format!("{base}/metadata")),
        spice_data_base_path: base,
        catalog_name: None,
        footer_cache_mb: None,
        segment_cache_mb: None,
        target_file_size_mb: None,
        compression_strategy: None,
        upload_concurrency: None,
        write_concurrency: None,
        inline_max_rows: Some(0),
        inline_max_bytes: None,
        inline_max_buffer_bytes: None,
        inline_flush_max_rows: None,
        inline_flush_max_segments: None,
        inline_flush_max_bytes: None,
        pk_conflict_detection: None,
        dynamic_tuning: false,
        target_replication_lag_secs: None,
        target_freshness_secs: None,
        target_query_latency_ms: None,
        target_convergence_window_secs: None,
        target_qph: None,
        compaction_background_interval_ms: None,
        compaction_trigger_files: None,
        bake_deletion_index_trigger: None,
    }
}

async fn open_catalog(temp_dir: &TempDir) -> TestResult<CayenneCatalogProvider> {
    let provider = CayenneCatalogProvider::try_new(
        config_in(temp_dir),
        Arc::new(RuntimeEnv::default()),
        TableSelector::select_all(),
    )
    .await?;
    provider.refresh().await?;
    Ok(provider)
}

#[tokio::test]
async fn a_catalog_table_with_a_same_size_damaged_data_file_is_not_loaded() -> TestResult<()> {
    let temp_dir = TempDir::new()?;
    let provider = open_catalog(&temp_dir).await?;
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("value", DataType::Utf8, true),
    ]));
    provider
        .metadata_catalog()
        .create_table(CreateTableOptions {
            table_name: "public/orders".to_string(),
            schema: Arc::clone(&schema),
            primary_key: vec![],
            on_conflict: None,
            base_path: provider.data_base_path().to_string(),
            partition_column: None,
            vortex_config: VortexConfig {
                inline_max_rows: 0,
                compaction_background_interval_ms: 0,
                ..VortexConfig::default()
            },
        })
        .await?;
    provider.refresh().await?;

    let table = provider
        .schema("public")
        .expect("the namespace")
        .table("orders")
        .await?
        .expect("the table loads before any damage");
    let table = table
        .downcast_ref::<CayenneTableProvider>()
        .expect("a Cayenne table");
    let ids: Vec<i64> = (0..20_000).collect();
    let values: Vec<String> = ids.iter().map(|id| format!("value-{id:012}")).collect();
    let batch = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from(ids)),
            Arc::new(StringArray::from(values)),
        ],
    )?;
    common::insert_batch(table, batch).await?;

    let metadata = provider
        .metadata_catalog()
        .get_table("public/orders")
        .await?;
    // The post-write maintenance records the files in the manifest.
    table.flush_pending_maintenance().await?;
    let files = provider
        .metadata_catalog()
        .get_snapshot_files(&metadata.table_id, &metadata.current_snapshot_id)
        .await?;
    assert!(!files.is_empty(), "the insert records its data files");
    assert!(
        files.iter().all(|file| file.digest.is_some()),
        "every recorded file has a digest: {files:?}"
    );
    let file = &files[0];
    let path = std::path::PathBuf::from(&metadata.path)
        .join(&metadata.table_id)
        .join(&metadata.current_snapshot_id)
        .join(&file.file_path);
    drop(provider);

    // A restart with the files intact loads the table.
    let provider = open_catalog(&temp_dir).await?;
    assert!(
        provider
            .schema("public")
            .expect("the namespace")
            .table_exist("orders"),
        "an undamaged table is loaded"
    );
    drop(provider);

    // Flip 4 KiB in the middle of the file, keeping its size.
    let mut bytes = std::fs::read(&path)?;
    let size = bytes.len();
    let start = size / 3;
    for byte in &mut bytes[start..(start + 4096).min(size)] {
        *byte ^= 0xFF;
    }
    std::fs::write(&path, &bytes)?;
    assert_eq!(std::fs::metadata(&path)?.len(), u64::try_from(size)?);

    // The restart finds the damage and does not serve the table.
    let provider = open_catalog(&temp_dir).await?;
    assert!(
        !provider
            .schema("public")
            .expect("the namespace")
            .table_exist("orders"),
        "a table with a same-size damaged data file is not loaded"
    );

    // `CREATE TABLE IF NOT EXISTS` re-registers an existing table it finds
    // missing from the schema; it refuses the damaged one too.
    #[cfg(feature = "partition-table-provider")]
    {
        use cayenne::ddl::operations::{CreateTableParams, create_table};
        let error = create_table(
            CreateTableParams {
                table_name: "orders".to_string(),
                schema_name: "public".to_string(),
                catalog_name: "cayenne".to_string(),
                arrow_schema: Arc::new(Schema::new(vec![
                    Field::new("id", DataType::Int64, false),
                    Field::new("value", DataType::Utf8, true),
                ])),
                primary_key: vec![],
                partition_expr_sql: None,
                cluster_by: vec![],
                if_not_exists: true,
                like_source_table: None,
                ctx: None,
            },
            &provider,
            Arc::new(RuntimeEnv::default()),
        )
        .await
        .expect_err("re-registering a damaged table is refused");
        assert!(error.to_string().contains("is not loaded"), "{error}");
        let schema = provider.schema("public").expect("the namespace");
        assert!(!schema.table_exist("orders"));
        assert!(
            schema.table("orders").await?.is_none(),
            "a query naming the table does not load it either"
        );
    }
    Ok(())
}
