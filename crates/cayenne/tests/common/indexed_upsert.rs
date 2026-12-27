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

//! Shared object-native fixture for the indexed-upsert tests and benchmark.

use arrow::array::{Array, Int64Array, RecordBatch};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use cayenne::metadata::{CreateTableOptions, DeletionMode, ObjectStoreConfig, VortexConfig};
use cayenne::metastore::object_native::{ObjectNativeCatalog, new_dataset_folder};
use cayenne::provider::CayenneContext;
use cayenne::{CayenneTableProvider, CayenneTransaction, MetadataCatalog};
use datafusion::datasource::TableProvider;
use datafusion::datasource::memory::MemorySourceConfig;
use datafusion::execution::memory_pool::{GreedyMemoryPool, TrackConsumersPool};
use datafusion::execution::runtime_env::{RuntimeEnv, RuntimeEnvBuilder};
use datafusion::prelude::{SessionConfig, SessionContext};
use datafusion_expr::dml::InsertOp;
use datafusion_physical_plan::{collect, stream::RecordBatchStreamAdapter};
use datafusion_table_providers::util::{
    column_reference::ColumnReference, on_conflict::OnConflict,
};
use object_store::{ObjectStore, memory::InMemory, path::Path};
use std::sync::Arc;

pub type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

pub struct Fixture {
    pub store: Arc<dyn ObjectStore>,
    pub catalog: Arc<ObjectNativeCatalog>,
    pub runtime: Arc<RuntimeEnv>,
    pub key_budget_mb: Option<usize>,
    pub deletion_mode: DeletionMode,
    /// Keep small writes inline, under the default inline limits.
    pub inline: bool,
}

pub fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("OrderId", DataType::Int64, false),
        Field::new("Payload", DataType::Int64, false),
    ]))
}

pub fn rows(values: &[(i64, i64)]) -> RecordBatch {
    RecordBatch::try_new(
        schema(),
        vec![
            Arc::new(Int64Array::from_iter_values(values.iter().map(|v| v.0))),
            Arc::new(Int64Array::from_iter_values(values.iter().map(|v| v.1))),
        ],
    )
    .expect("fixture rows")
}

impl Fixture {
    pub async fn new() -> TestResult<Self> {
        Self::on_store(Arc::new(InMemory::new())).await
    }

    pub async fn on_store(store: Arc<dyn ObjectStore>) -> TestResult<Self> {
        let catalog = Arc::new(
            ObjectNativeCatalog::open_or_create_at(
                Arc::clone(&store),
                Path::from("state/cayenne/v1/catalog"),
                "s3://indexed-upsert/state/cayenne/v1",
            )
            .await?,
        );
        let runtime = RuntimeEnvBuilder::new()
            .with_memory_pool(Arc::new(GreedyMemoryPool::new(512 * 1024 * 1024)))
            .build_arc()?;
        Ok(Self {
            store,
            catalog,
            runtime,
            key_budget_mb: None,
            deletion_mode: DeletionMode::Auto,
            inline: false,
        })
    }

    /// Replaces the query memory pool with one of `bytes`, an eighth of which
    /// one indexed validation may take. A refusal names the largest consumers.
    pub fn limit_memory(&mut self, bytes: usize) -> TestResult {
        self.runtime = RuntimeEnvBuilder::new()
            .with_memory_pool(Arc::new(TrackConsumersPool::new(
                GreedyMemoryPool::new(bytes),
                std::num::NonZeroUsize::new(8).ok_or("no consumers to report")?,
            )))
            .build_arc()?;
        Ok(())
    }

    pub async fn open(
        &self,
        name: &str,
        indexed: bool,
        indexed_validation: bool,
        word_bits: Option<u32>,
    ) -> TestResult<Arc<CayenneTableProvider>> {
        self.open_typed(
            name,
            schema(),
            indexed,
            indexed_validation,
            word_bits,
            false,
        )
        .await
    }

    pub async fn open_typed(
        &self,
        name: &str,
        schema: SchemaRef,
        indexed: bool,
        indexed_validation: bool,
        word_bits: Option<u32>,
        automatic: bool,
    ) -> TestResult<Arc<CayenneTableProvider>> {
        let mut config = VortexConfig {
            deletion_mode: self.deletion_mode,
            pk_keyset_cache_mb: self.key_budget_mb,
            cdc_mem_tier_max_bytes: 0,
            compaction_background_interval_ms: 0,
            ..Default::default()
        };
        if !self.inline {
            config.inline_max_rows = 0;
            config.inline_max_bytes = 0;
            config.inline_max_buffer_bytes = 0;
        }
        let context = CayenneContext::new(&config, Arc::clone(&self.runtime), name);
        let mut builder = super::table_builder_on_store(
            Arc::clone(&self.catalog) as Arc<dyn MetadataCatalog>,
            Arc::clone(&self.runtime),
            ObjectStoreConfig {
                url: url::Url::parse(&format!(
                    "s3://indexed-upsert/{}",
                    self.catalog.datasets_prefix()
                ))?,
                store: Arc::clone(&self.store),
            },
        )
        .with_context(context)
        .with_secondary_indexes(if indexed {
            vec![vec!["OrderId".to_string()]]
        } else {
            vec![]
        });
        if automatic {
            builder = builder.with_automatic_primary_key_index();
        }
        if let Some(bits) = word_bits {
            builder = builder.with_index_word_bits(bits);
        }
        let table = builder
            .create(CreateTableOptions {
                table_name: name.to_string(),
                schema,
                primary_key: vec!["OrderId".to_string()],
                on_conflict: Some(OnConflict::Upsert(ColumnReference::new(vec![
                    "OrderId".to_string(),
                ]))),
                base_path: format!(
                    "s3://indexed-upsert/{}/{}/data",
                    self.catalog.datasets_prefix(),
                    new_dataset_folder(name)
                ),
                partition_column: None,
                vortex_config: config,
            })
            .await?;
        Ok(Arc::new(if indexed_validation {
            table
        } else {
            table.without_indexed_upsert_validation()
        }))
    }
}

pub async fn seed(table: &Arc<CayenneTableProvider>, batch: RecordBatch) -> TestResult {
    let ctx = SessionContext::new_with_config(SessionConfig::new().with_target_partitions(1));
    let input = MemorySourceConfig::try_new_exec(&[vec![batch.clone()]], batch.schema(), None)?;
    let plan = table
        .insert_into(&ctx.state(), input, InsertOp::Append)
        .await?;
    collect(plan, ctx.task_ctx()).await?;
    Ok(())
}

pub fn stream(batch: RecordBatch) -> datafusion::execution::SendableRecordBatchStream {
    Box::pin(RecordBatchStreamAdapter::new(
        batch.schema(),
        futures::stream::iter([Ok(batch)]),
    ))
}

pub async fn commit(table: &Arc<CayenneTableProvider>, batch: RecordBatch) -> TestResult {
    let txn = CayenneTransaction::new();
    let token = table.transaction_write_token().await;
    txn.register(
        table.table_id().to_string(),
        token.clone(),
        table.clone_for_write_operations(),
    );
    let staged = table
        .begin_staged_upsert_occ(token, stream(batch), 1)
        .await?;
    txn.set_staged(table.table_id(), staged);
    txn.commit().await?;
    Ok(())
}

pub fn context(table: &Arc<CayenneTableProvider>) -> TestResult<SessionContext> {
    let ctx = SessionContext::new_with_config(SessionConfig::new().with_target_partitions(1));
    ctx.register_table("t", Arc::clone(table) as Arc<dyn TableProvider>)?;
    Ok(ctx)
}

pub async fn read(ctx: &SessionContext, sql: &str) -> TestResult<Vec<Vec<i64>>> {
    let batches = ctx.sql(sql).await?.collect().await?;
    let mut output = Vec::new();
    for batch in batches {
        for row in 0..batch.num_rows() {
            output.push(
                batch
                    .columns()
                    .iter()
                    .map(|column| {
                        let column = column
                            .as_any()
                            .downcast_ref::<Int64Array>()
                            .expect("integer answer");
                        assert!(!column.is_null(row));
                        column.value(row)
                    })
                    .collect(),
            );
        }
    }
    Ok(output)
}
