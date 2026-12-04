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

//! Appends and upserts across a partitioned table's partitions in the
//! object-native metastore.

use std::collections::HashMap;
use std::sync::Arc;

use arrow::array::RecordBatch;
use arrow_schema::SchemaRef;
use async_trait::async_trait;
use cayenne::{CayenneStagedUpsert, CayenneTableProvider, CayenneTransaction};
use datafusion::error::DataFusionError;
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_plan::metrics::MetricsSet;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{DisplayAs, DisplayFormatType};
use datafusion::scalar::ScalarValue;
use datafusion_datasource::sink::DataSink;
use futures::StreamExt;
use runtime_table_partition::Partition;
use runtime_table_partition::insert::partition_batch_composite;
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use tokio_stream::wrappers::ReceiverStream;

use super::{
    CompositePartitionKey, PARTITION_WRITER_CHANNEL_DEPTH, WriteFanoutFailure, downcast_to_cayenne,
    get_or_create_partition_provider, join_writer_handles, poison_open_writer_channels,
    resolve_write_error,
};

/// One partition's staged write, with what its commit checks.
struct StagedPartition {
    provider: CayenneTableProvider,
    token: cayenne::TransactionWriteToken,
    staged: CayenneStagedUpsert,
}

/// `DataSink` that fans an append (or upsert) out by partition key, stages each
/// partition's rows unpublished, and commits every partition at once.
///
/// Every partition's child table is on the dataset's object-native log, so the
/// commit is one record of that log, as a write to several tables in one
/// transaction is ([`CayenneTransaction`]): the staged files are written at their
/// final keys, the record names them, and each partition's rows become visible
/// only once that record has committed. A write that fails before the record
/// commits leaves no partition changed.
pub(super) struct ObjectNativePartitionedAppendSink {
    /// See [`super::CayennePartitionedInsertStrategy::coordinator_lock`].
    coordinator_lock: Arc<tokio::sync::Mutex<()>>,
    /// The table's scan fence: held for write while a commit publishes more
    /// than one partition, so a scan captures every partition before it or
    /// every partition after it.
    publication_fence: Arc<tokio::sync::RwLock<()>>,
    creator: Arc<dyn runtime_table_partition::creator::PartitionCreator>,
    partitions: Arc<tokio::sync::RwLock<HashMap<CompositePartitionKey, Partition>>>,
    schema: SchemaRef,
    physical_exprs: Vec<Arc<dyn PhysicalExpr>>,
}

impl std::fmt::Debug for ObjectNativePartitionedAppendSink {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ObjectNativePartitionedAppendSink")
            .field("partition_exprs", &self.physical_exprs.len())
            .finish_non_exhaustive()
    }
}

impl DisplayAs for ObjectNativePartitionedAppendSink {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "ObjectNativePartitionedAppendSink")
    }
}

impl ObjectNativePartitionedAppendSink {
    pub(super) fn new(
        coordinator_lock: Arc<tokio::sync::Mutex<()>>,
        publication_fence: Arc<tokio::sync::RwLock<()>>,
        creator: Arc<dyn runtime_table_partition::creator::PartitionCreator>,
        partitions: Arc<tokio::sync::RwLock<HashMap<CompositePartitionKey, Partition>>>,
        schema: SchemaRef,
        physical_exprs: Vec<Arc<dyn PhysicalExpr>>,
    ) -> Self {
        Self {
            coordinator_lock,
            publication_fence,
            creator,
            partitions,
            schema,
            physical_exprs,
        }
    }

    /// Resolve the partition's [`CayenneTableProvider`] and spawn the task that
    /// stages its rows.
    async fn stage_partition(
        &self,
        partition_values: Vec<ScalarValue>,
        target_partitions: usize,
        superseded: Option<Arc<util::session_state::SupersededRows>>,
    ) -> Result<
        (
            JoinHandle<cayenne::provider::Result<StagedPartition>>,
            mpsc::Sender<datafusion::common::Result<RecordBatch>>,
        ),
        DataFusionError,
    > {
        let provider =
            get_or_create_partition_provider(&self.creator, &self.partitions, partition_values)
                .await?;
        let cayenne = downcast_to_cayenne(&provider).ok_or_else(|| {
            DataFusionError::Execution(
                "CayennePartitionedInsertStrategy expects every partition's table \
                 provider to be a CayenneTableProvider"
                    .to_string(),
            )
        })?;
        let provider = cayenne
            .clone_for_write_operations()
            .with_superseded_rows(superseded);
        let (tx, rx) = mpsc::channel::<datafusion::common::Result<RecordBatch>>(
            PARTITION_WRITER_CHANNEL_DEPTH,
        );
        let schema = Arc::clone(&self.schema);
        let handle = tokio::spawn(async move {
            let stream: SendableRecordBatchStream = Box::pin(RecordBatchStreamAdapter::new(
                schema,
                ReceiverStream::new(rx),
            ));
            // Taken before the rows are staged: the commit refuses the write if
            // another one changed the keys it writes since.
            let token = provider.transaction_write_token().await;
            let staged = provider
                .begin_staged_upsert_occ(token, stream, target_partitions)
                .await?;
            Ok(StagedPartition {
                provider,
                token,
                staged,
            })
        });
        Ok((handle, tx))
    }
}

#[async_trait]
impl DataSink for ObjectNativePartitionedAppendSink {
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
    ) -> datafusion::common::Result<u64> {
        // One coordinator at a time on this table, as for the other
        // cross-partition writes; within it, every partition stages in parallel.
        let coordinator_guard = Arc::clone(&self.coordinator_lock).lock_owned().await;
        self.write_holding(coordinator_guard, data, context).await
    }
}

impl ObjectNativePartitionedAppendSink {
    /// [`DataSink::write_all`] for a caller that already holds the table's
    /// coordinator lock, which the write keeps until it has committed.
    pub(super) async fn write_holding(
        &self,
        coordinator_guard: tokio::sync::OwnedMutexGuard<()>,
        mut data: SendableRecordBatchStream,
        context: &Arc<TaskContext>,
    ) -> datafusion::common::Result<u64> {
        let target_partitions = context.session_config().target_partitions();
        let superseded = util::session_state::superseded_rows(context.session_config());

        let mut senders: HashMap<String, mpsc::Sender<datafusion::common::Result<RecordBatch>>> =
            HashMap::new();
        let mut handles: Vec<JoinHandle<cayenne::provider::Result<StagedPartition>>> = Vec::new();
        let mut fanout_failure: Option<WriteFanoutFailure> = None;

        'outer: while let Some(batch_result) = data.next().await {
            let batch = match batch_result {
                Ok(batch) if batch.num_rows() == 0 => continue,
                Ok(batch) => batch,
                Err(e) => {
                    fanout_failure = Some(WriteFanoutFailure::Upstream(e));
                    break 'outer;
                }
            };
            for (partition_key, (partition_values, partition_rb)) in
                partition_batch_composite(&batch, &self.physical_exprs)?
            {
                let sender = if let Some(sender) = senders.get(&partition_key) {
                    sender.clone()
                } else {
                    let (handle, tx) = match self
                        .stage_partition(partition_values, target_partitions, superseded.clone())
                        .await
                    {
                        Ok(staging) => staging,
                        Err(error) => {
                            fanout_failure = Some(WriteFanoutFailure::Upstream(error));
                            break 'outer;
                        }
                    };
                    senders.insert(partition_key.clone(), tx.clone());
                    handles.push(handle);
                    tx
                };
                if sender.send(Ok(partition_rb)).await.is_err() {
                    fanout_failure = Some(WriteFanoutFailure::WriterChannelClosed);
                    break 'outer;
                }
            }
        }

        if let Some(ref failure) = fanout_failure {
            poison_open_writer_channels(&senders, failure).await;
        }
        drop(senders);

        let (staged, genuine_task_err, poisoned_task_err) = join_writer_handles(handles).await;
        if let Some(error) =
            resolve_write_error(fanout_failure, genuine_task_err, poisoned_task_err)
        {
            for partition in staged {
                if let Err(rollback_error) = partition.staged.rollback().await {
                    tracing::warn!(
                        table_id = partition.provider.table_id(),
                        %rollback_error,
                        "Failed to roll back a partition's write after a write error elsewhere in the batch"
                    );
                }
            }
            return Err(error);
        }
        if staged.is_empty() {
            return Ok(0);
        }

        // The commit runs on a task that owns the staged writes and the
        // coordinator lock, so a caller dropped while it is in flight leaves it to
        // finish: it publishes every partition once their record commits, or
        // discards every staged write if it does not. It stays in the caller's
        // commit scope: inside a CDC batch's same-record scope its record also
        // takes the batch's source position, and the partitions' rows become
        // visible when the batch's owner commits that record.
        let publication_fence = (staged.len() > 1).then(|| Arc::clone(&self.publication_fence));
        let completion = tokio::spawn(cayenne::catalog::in_current_commit_scope(async move {
            let _coordinator_guard = coordinator_guard;
            let transaction = CayenneTransaction::new();
            for partition in staged {
                let table_id = partition.provider.table_id().to_string();
                transaction.register(table_id.clone(), partition.token, partition.provider);
                transaction.set_staged(&table_id, partition.staged);
            }
            match publication_fence {
                Some(fence) => transaction.commit_with_partition_fence(fence).await,
                None => transaction.commit().await,
            }
            .map(|committed| committed.row_count)
            .map_err(DataFusionError::from)
        }));
        completion
            .await
            .map_err(|error| DataFusionError::External(Box::new(error)))?
    }
}
