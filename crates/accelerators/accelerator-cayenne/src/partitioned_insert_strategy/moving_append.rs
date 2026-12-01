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

use std::collections::HashMap;
use std::sync::Arc;

use arrow::array::RecordBatch;
use arrow_schema::SchemaRef;
use async_trait::async_trait;
use cayenne::CayenneTransaction;
use datafusion::common::Result;
use datafusion::execution::memory_pool::MemoryConsumer;
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_plan::metrics::MetricsSet;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{DisplayAs, DisplayFormatType};
use datafusion_datasource::sink::DataSink;
use futures::TryStreamExt;
use runtime_table_partition::Partition;
use runtime_table_partition::insert::partition_batch_composite;

use super::{CompositePartitionKey, downcast_to_cayenne, get_or_create_partition_provider};

/// Coordinates writes whose primary key does not determine their partition.
/// Every existing partition participates in the same catalog transaction, even
/// when it receives only a deletion. The common partition-key-in-PK path does
/// not use this sink.
pub(super) struct MovingPartitionAppendSink {
    publication_fence: Arc<tokio::sync::RwLock<()>>,
    coordinator_lock: Arc<tokio::sync::Mutex<()>>,
    creator: Arc<dyn runtime_table_partition::creator::PartitionCreator>,
    partitions: Arc<tokio::sync::RwLock<HashMap<CompositePartitionKey, Partition>>>,
    schema: SchemaRef,
    physical_exprs: Vec<Arc<dyn PhysicalExpr>>,
}

impl std::fmt::Debug for MovingPartitionAppendSink {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MovingPartitionAppendSink")
            .finish_non_exhaustive()
    }
}

impl DisplayAs for MovingPartitionAppendSink {
    fn fmt_as(&self, _: DisplayFormatType, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "MovingPartitionAppendSink")
    }
}

impl MovingPartitionAppendSink {
    pub(super) fn new(
        publication_fence: Arc<tokio::sync::RwLock<()>>,
        coordinator_lock: Arc<tokio::sync::Mutex<()>>,
        creator: Arc<dyn runtime_table_partition::creator::PartitionCreator>,
        partitions: Arc<tokio::sync::RwLock<HashMap<CompositePartitionKey, Partition>>>,
        schema: SchemaRef,
        physical_exprs: Vec<Arc<dyn PhysicalExpr>>,
    ) -> Self {
        Self {
            publication_fence,
            coordinator_lock,
            creator,
            partitions,
            schema,
            physical_exprs,
        }
    }

    fn stream(&self, batches: Vec<RecordBatch>) -> SendableRecordBatchStream {
        Box::pin(RecordBatchStreamAdapter::new(
            Arc::clone(&self.schema),
            futures::stream::iter(batches.into_iter().map(Ok)),
        ))
    }

    async fn write(
        &self,
        mut data: SendableRecordBatchStream,
        context: &Arc<TaskContext>,
    ) -> Result<u64> {
        // Resolve the whole statement before routing: a repeated key can have a
        // different destination in each batch. Charge the buffered Arrow data
        // to the query pool, so a large statement fails within its memory limit.
        self.creator.validate_mutation(&[], &[]).await?;
        let reservation =
            MemoryConsumer::new("Cayenne partition moves").register(context.memory_pool());
        let mut batches = Vec::new();
        while let Some(batch) = data.try_next().await? {
            reservation.try_grow(batch.get_array_memory_size())?;
            if batch.num_rows() > 0 {
                batches.push(batch);
            }
        }
        if batches.is_empty() {
            return Ok(0);
        }

        // Ensure the destination partitions exist before capturing tokens for
        // the complete participant set.
        for batch in &batches {
            for (_, (values, _)) in partition_batch_composite(batch, &self.physical_exprs)? {
                get_or_create_partition_provider(&self.creator, &self.partitions, values).await?;
            }
        }
        let mut providers = Vec::new();
        for (key, partition) in self.partitions.read().await.iter() {
            let Some(provider) = downcast_to_cayenne(&partition.table_provider) else {
                return Err(datafusion::error::DataFusionError::Execution(
                    "CayennePartitionedInsertStrategy expects every partition's table provider to be a CayenneTableProvider".to_string(),
                ));
            };
            providers.push((key.clone(), provider.clone_for_write_operations()));
        }
        providers.sort_by(|a, b| a.0.cmp(&b.0));
        let transaction = CayenneTransaction::new();
        let mut tokens = Vec::with_capacity(providers.len());
        for (_, provider) in &providers {
            let token = provider.transaction_write_token().await;
            transaction.register(
                provider.table_id().to_string(),
                token,
                provider.clone_for_write_operations(),
            );
            // Foreign-key probes are reads of each partition. Use the existing
            // conservative table-level OCC check rather than claiming a complete
            // per-key read footprint for those probes.
            transaction.mark_footprint_incomplete(provider.table_id());
            tokens.push(token);
        }
        let Some((_, first)) = providers.first() else {
            return Ok(0);
        };
        let upsert = first.metadata().on_conflict.is_some();
        // Filtering and key resolution can allocate another copy of the input.
        // Retain both reservations through publication.
        let input_bytes = reservation.size();
        reservation.try_grow(input_bytes)?;
        batches = first.resolve_partitioned_keys(batches)?;
        if !upsert {
            // A plain keyed INSERT drops existing keys, as the non-partitioned
            // provider does. Probe every partition before routing its survivors.
            for (_, provider) in &providers {
                batches = provider
                    .filter_partitioned_insert(self.stream(batches))
                    .await?;
            }
        }
        reservation.try_grow(input_bytes)?;
        let mut routed: HashMap<String, Vec<RecordBatch>> = HashMap::new();
        for batch in &batches {
            for (key, (_, batch)) in partition_batch_composite(batch, &self.physical_exprs)? {
                routed.entry(key).or_default().push(batch);
            }
        }
        for ((key, provider), token) in providers.into_iter().zip(tokens) {
            let foreign = if upsert {
                routed
                    .iter()
                    .filter(|(destination, _)| **destination != key)
                    .flat_map(|(_, batches)| batches.iter().cloned())
                    .collect()
            } else {
                Vec::new()
            };
            let target = routed.get(&key).cloned().unwrap_or_default();
            let staged = match provider
                .begin_staged_partition_upsert_occ(
                    token,
                    self.stream(target),
                    self.stream(foreign),
                    context.session_config().target_partitions(),
                )
                .await
            {
                Ok(staged) => staged,
                Err(error) => {
                    transaction.abort().await;
                    return Err(error.into());
                }
            };
            transaction.set_staged(provider.table_id(), staged);
        }
        transaction
            .commit_with_partition_fence(Arc::clone(&self.publication_fence))
            .await
            .map(|committed| committed.row_count)
            .map_err(Into::into)
    }
}

#[async_trait]
impl DataSink for MovingPartitionAppendSink {
    fn metrics(&self) -> Option<MetricsSet> {
        None
    }
    fn schema(&self) -> &SchemaRef {
        &self.schema
    }

    async fn write_all(
        &self,
        data: SendableRecordBatchStream,
        context: &Arc<TaskContext>,
    ) -> Result<u64> {
        let guard = Arc::clone(&self.coordinator_lock).lock_owned().await;
        let sink = Self::new(
            Arc::clone(&self.publication_fence),
            Arc::clone(&self.coordinator_lock),
            Arc::clone(&self.creator),
            Arc::clone(&self.partitions),
            Arc::clone(&self.schema),
            self.physical_exprs.clone(),
        );
        let context = Arc::clone(context);
        // Preserve the caller's CDC same-record scope, and finish or discard
        // the complete transaction even if the caller drops its future.
        tokio::spawn(cayenne::catalog::in_current_commit_scope(async move {
            let _guard = guard;
            sink.write(data, &context).await
        }))
        .await
        .map_err(|error| datafusion::error::DataFusionError::External(Box::new(error)))?
    }
}
