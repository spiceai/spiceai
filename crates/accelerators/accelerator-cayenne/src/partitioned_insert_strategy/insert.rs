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
use cayenne::{CayenneCatalog, MetadataCatalog, PreparedOverwrite};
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
    CompositePartitionKey, PARTITION_WRITER_CHANNEL_DEPTH, PartitionCommits, WriteFanoutFailure,
    downcast_to_cayenne, get_or_create_partition_provider, join_writer_handles,
    poison_open_writer_channels, resolve_write_error,
};

/// `DataSink` that fans the input stream out by partition key, stages every
/// partition's overwrite, and commits all of them in one shared
/// `MetastoreTransaction`.
///
/// Streams batches to per-partition writer tasks via `mpsc` channels so
/// steady-state memory is bounded by channel capacity × partition count,
/// not by total input size.
///
/// ## Coordination flow
///
/// 1. **Stage** (parallel-safe per partition): partition the input stream by
///    partition key. For each unique key seen, spawn a writer task that
///    streams batches into `CayenneTableProvider::begin_overwrite`, which
///    writes data into a fresh `<table_id>/<new_snapshot>/` directory and
///    returns a [`PreparedOverwrite`] receipt. Every existing partition the
///    input never reached — all of them, for an empty input — gets an empty
///    overwrite, because an overwrite replaces the whole table.
/// 2. **Apply** (one commit): on SQLite, open one transaction on the
///    shared [`CayenneCatalog`]. For every receipt, call
///    `PreparedOverwrite::apply_in_txn` inside that transaction. Commit
///    once. Retries on transient `SQLITE_BUSY` / `SQLITE_LOCKED`
///    conflicts with bounded backoff. In the object-native metastore, every
///    receipt's change is buffered on the dataset's log, which holds every
///    partition's child table, and the log commits them as one record.
/// 3. **Finish** (parallel-safe per partition): for every receipt, run
///    `PreparedOverwrite::finish` to publish the new snapshot in-memory and
///    trigger old-snapshot GC.
///
/// Failure at step 2 rolls back every prepared receipt (best-effort cleanup
/// of the staged snapshot directories). Failure at step 3 is logged but does
/// not roll back — the catalog has already committed, so readers see the new
/// state via the next scan.
pub(super) struct CayennePartitionedOverwriteSink {
    commits: PartitionCommits,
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

impl std::fmt::Debug for CayennePartitionedOverwriteSink {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CayennePartitionedOverwriteSink")
            .field("partition_exprs", &self.physical_exprs.len())
            .finish_non_exhaustive()
    }
}

impl DisplayAs for CayennePartitionedOverwriteSink {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "CayennePartitionedOverwriteSink")
    }
}

#[async_trait]
impl DataSink for CayennePartitionedOverwriteSink {
    fn metrics(&self) -> Option<MetricsSet> {
        None
    }

    fn schema(&self) -> &SchemaRef {
        &self.schema
    }

    async fn write_all(
        &self,
        mut data: SendableRecordBatchStream,
        context: &Arc<TaskContext>,
    ) -> datafusion::common::Result<u64> {
        // Serialize cross-partition coordinators on this table so concurrent
        // coordinators on overlapping partition sets can't deadlock on
        // per-partition lock-acquisition order. Within this coordinator,
        // per-partition writer tasks run in parallel.
        let coordinator_guard = Arc::clone(&self.coordinator_lock).lock_owned().await;

        // Each per-partition writer fan-outs across `target_partitions` Vortex
        // file writers; the session config drives that count to match the
        // rest of the query (see PR #10822).
        let target_partitions = context.session_config().target_partitions();
        let superseded = util::session_state::superseded_rows(context.session_config());

        // Step 1: route each input batch to its partition's writer task.
        // On first-seen partition, spawn a `tokio::task` that calls
        // `begin_overwrite` on a `RecordBatchStreamAdapter` around an
        // mpsc::Receiver. Subsequent batches for that partition are pushed
        // through the sender, providing natural backpressure (capacity
        // PARTITION_WRITER_CHANNEL_DEPTH). Steady-state memory is
        // O(channel_depth × partition_count), not O(input_size).
        let mut senders: HashMap<String, mpsc::Sender<datafusion::common::Result<RecordBatch>>> =
            HashMap::new();
        let mut handles: Vec<JoinHandle<cayenne::provider::Result<PreparedOverwrite>>> = Vec::new();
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
                let sender = if let Some(s) = senders.get(&partition_key) {
                    s.clone()
                } else {
                    let (handle, tx) = self
                        .prepare_new_provider_for_partition(
                            partition_values,
                            target_partitions,
                            superseded.clone(),
                        )
                        .await?;
                    senders.insert(partition_key.clone(), tx.clone());
                    handles.push(handle);
                    tx
                };

                if sender.send(Ok(partition_rb)).await.is_err() {
                    // This partition's writer task already returned before
                    // the coordinator finished feeding it — its own
                    // `Err`/panic (surfaced when we join below) is the real
                    // cause, not a placeholder.
                    fanout_failure = Some(WriteFanoutFailure::WriterChannelClosed);
                    break 'outer;
                }
            }
        }

        // An overwrite replaces the WHOLE table, so a partition the new data
        // never reached must be emptied too — otherwise its previous rows stay
        // visible after the refresh. That includes every partition when the
        // input is empty. Stage an empty overwrite for each one, committed in the
        // same transaction as the partitions that received rows.
        if fanout_failure.is_none() {
            let unreached: Vec<Vec<ScalarValue>> = {
                let partitions = self.partitions.read().await;
                partitions
                    .iter()
                    .filter(|(key, _)| !senders.contains_key(key.as_str()))
                    .map(|(_, partition)| partition.partition_values.clone())
                    .collect()
            };
            for partition_values in unreached {
                match self
                    .prepare_new_provider_for_partition(
                        partition_values,
                        target_partitions,
                        superseded.clone(),
                    )
                    .await
                {
                    Ok((handle, sender)) => {
                        // No rows: closing the channel ends the writer's input,
                        // so it stages an empty snapshot for the partition.
                        drop(sender);
                        handles.push(handle);
                    }
                    Err(err) => {
                        fanout_failure = Some(WriteFanoutFailure::Upstream(err));
                        break;
                    }
                }
            }
        }

        // If the fan-out stopped early, propagate a poison pill down every
        // still-open channel so each writer task observes the failure and
        // returns Err (rather than committing a truncated overwrite).
        if let Some(ref failure) = fanout_failure {
            poison_open_writer_channels(&senders, failure).await;
        }

        // Close all senders so writer streams terminate naturally.
        drop(senders);

        // Step 2: join every writer task, collecting prepared overwrites and
        // any task-side errors. We always await every task even if one fails,
        // so that no writer task leaks past `write_all`'s return.
        let (prepared, genuine_task_err, poisoned_task_err) = join_writer_handles(handles).await;

        if let Some(err) = resolve_write_error(fanout_failure, genuine_task_err, poisoned_task_err)
        {
            for prep in prepared {
                let table_id = prep.table_id().to_string();
                if let Err(rollback_err) = prep.rollback().await {
                    tracing::warn!(
                        table_id,
                        %rollback_err,
                        "Failed to roll back a partition's write after a write error elsewhere in the batch"
                    );
                }
            }
            return Err(err);
        }

        if prepared.is_empty() {
            return Ok(0);
        }

        // Steps 3 and 4 run on one task that owns the prepared overwrites and the
        // coordinator lock. A caller dropped while `COMMIT` is in flight drops only
        // this handle: the metastore may still commit, and the task still
        // publishes every partition the catalog then points at, or rolls them all
        // back if the commit failed.
        let commits = self.commits.clone();
        let publication_fence = (prepared.len() > 1).then(|| Arc::clone(&self.publication_fence));
        let completion = tokio::spawn(async move {
            let _coordinator_guard = coordinator_guard;
            #[cfg(test)]
            if let PartitionCommits::ObjectNative { table_id, .. } = &commits {
                before_partition_overwrite_fence_hook(table_id).await;
            }
            // Held through the catalog commit and every partition's in-memory
            // publish below.
            let _publication = match publication_fence {
                Some(fence) => Some(fence.write_owned().await),
                None => None,
            };

            // Step 3: catalog transaction. Open once, apply every partition's
            // mutation, commit once. If any apply fails, roll back the prepared
            // overwrites (cleanup of the staged snapshot directories) and return
            // the error; the txn is auto-rolled-back when its handle drops.
            let committed = match &commits {
                PartitionCommits::Sqlite(catalog) => {
                    Self::commit_in_one_txn(catalog, &prepared).await
                }
                PartitionCommits::ObjectNative { catalog, table_id } => {
                    match Self::commit_in_one_record(catalog, table_id, &prepared).await {
                        Ok(()) => Ok(()),
                        Err(OneRecordFailure::NotRecorded(error)) => Err(error),
                        // The record may have committed and name the new files,
                        // so they are kept: the orphan sweep reclaims them if it
                        // did not. The log reads back what committed before it
                        // accepts another change.
                        Err(OneRecordFailure::OutcomeUnknown(error)) => {
                            drop(prepared);
                            return Err(error);
                        }
                    }
                }
            };
            if let Err(err) = committed {
                for prep in prepared {
                    let table_id = prep.table_id().to_string();
                    if let Err(rollback_err) = prep.rollback().await {
                        tracing::warn!(
                            table_id,
                            %rollback_err,
                            "Failed to roll back a partition's write after the multi-partition commit failed"
                        );
                    }
                }
                return Err(err);
            }

            // Step 4: per-partition in-memory finish (snapshot id, listing
            // table, deletion caches, GC trigger). Every partition's publish
            // starts at once, so one that waits holds back no other. Failures
            // here are logged but do not roll back — the catalog has already
            // committed, so readers see the new state via the next scan.
            let mut total_rows: u64 = 0;
            for (table_id, finished) in PreparedOverwrite::finish_all(prepared).await {
                match finished {
                    Ok(rows) => total_rows = total_rows.saturating_add(rows),
                    Err(error) => {
                        tracing::warn!(
                            table_id,
                            %error,
                            "Failed to update a partition's in-memory state after its write was \
                             committed; it will catch up automatically the next time this table is queried"
                        );
                    }
                }
            }
            Ok(total_rows)
        });
        completion
            .await
            .map_err(|error| DataFusionError::External(Box::new(error)))?
    }
}

impl CayennePartitionedOverwriteSink {
    pub(super) fn new(
        commits: PartitionCommits,
        coordinator_lock: Arc<tokio::sync::Mutex<()>>,
        publication_fence: Arc<tokio::sync::RwLock<()>>,
        creator: Arc<dyn runtime_table_partition::creator::PartitionCreator>,
        partitions: Arc<tokio::sync::RwLock<HashMap<CompositePartitionKey, Partition>>>,
        schema: SchemaRef,
        physical_exprs: Vec<Arc<dyn PhysicalExpr>>,
    ) -> Self {
        Self {
            commits,
            coordinator_lock,
            publication_fence,
            creator,
            partitions,
            schema,
            physical_exprs,
        }
    }

    /// Open one transaction, apply every partition's `commit_compaction_in_txn`,
    /// commit. Mirrors the retry-on-conflict shape of
    /// [`cayenne::MetadataCatalog::commit_compaction`] but for the batched
    /// cross-partition case.
    ///
    /// Retries on `SQLITE_BUSY` / `SQLITE_LOCKED`, which a partition's statement
    /// can raise as well as the commit. Each retry opens a
    /// fresh transaction and re-runs every `PreparedOverwrite::apply_in_txn`
    /// — the prepared receipts are immutable (data already on disk in their
    /// new snapshot directories), so re-applying their catalog mutations is
    /// safe and idempotent.
    async fn commit_in_one_txn(
        catalog: &CayenneCatalog,
        prepared: &[PreparedOverwrite],
    ) -> datafusion::common::Result<()> {
        let max_attempts = write_retry::DEFAULT_CONCURRENT_WRITE_MAX_ATTEMPTS;
        for attempt in 1..=max_attempts {
            let mut txn = catalog
                .begin_transaction()
                .await
                .map_err(|e| DataFusionError::External(Box::new(e)))?;

            let mut apply_err: Option<cayenne::CatalogError> = None;
            for prep in prepared {
                if let Err(e) = prep.apply_in_txn(catalog, &mut *txn).await {
                    apply_err = Some(e);
                    break;
                }
            }
            if let Some(e) = apply_err {
                // Roll back explicitly (not via the transaction's best-effort,
                // possibly-detached Drop) so the metastore connection is released
                // before this attempt backs off and retries. Retry if the failure
                // looks transient.
                if let Err(rollback_error) = txn.rollback().await {
                    tracing::debug!(
                        attempt,
                        max_attempts,
                        %rollback_error,
                        "Rolling back the multi-partition commit before retrying reported an error"
                    );
                }
                if attempt < max_attempts && cayenne::is_retryable_write_conflict(&e) {
                    let delay = write_retry::retry_backoff_delay(attempt);
                    tracing::debug!(
                        attempt,
                        max_attempts,
                        ?delay,
                        "Retrying the multi-partition commit after a conflicting write"
                    );
                    tokio::time::sleep(delay).await;
                    continue;
                }
                return Err(DataFusionError::External(Box::new(e)));
            }

            match txn.commit().await {
                Ok(()) => return Ok(()),
                Err(e) if attempt < max_attempts && cayenne::is_retryable_write_conflict(&e) => {
                    let delay = write_retry::retry_backoff_delay(attempt);
                    tracing::debug!(
                        attempt,
                        max_attempts,
                        ?delay,
                        "Retrying the multi-partition commit after a conflicting commit"
                    );
                    tokio::time::sleep(delay).await;
                }
                Err(e) => return Err(DataFusionError::External(Box::new(e))),
            }
        }

        Err(DataFusionError::Execution(format!(
            "Failed to commit this write across all its partitions after {max_attempts} attempts \
             due to repeated conflicting writes; retry the write"
        )))
    }

    /// Commit the partition overwrites through the object-native catalog: one
    /// deferred record for a shared log, or an intent across partition logs.
    async fn commit_in_one_record(
        catalog: &Arc<dyn MetadataCatalog>,
        table_id: &str,
        prepared: &[PreparedOverwrite],
    ) -> Result<(), OneRecordFailure> {
        let Some(native) = catalog
            .as_any()
            .downcast_ref::<cayenne::metastore::object_native::ObjectNativeCatalog>()
        else {
            return Err(OneRecordFailure::NotRecorded(DataFusionError::Internal(
                "a partitioned table's object-native write was given another metastore".to_string(),
            )));
        };
        #[cfg(test)]
        during_partition_overwrite_commit_hook(table_id).await;
        let shared_log = native.tables_share_log(prepared.iter().map(PreparedOverwrite::table_id));
        let buffered = cayenne::catalog::with_deferred_commits(PreparedOverwrite::apply_together(
            prepared, native,
        ))
        .await;
        if let Err(error) = buffered {
            if !shared_log {
                // Cross-log apply may have published a durable decision before
                // returning an error. Keep its prepared files; recovery or the
                // orphan sweep determines which files remain live.
                return Err(OneRecordFailure::OutcomeUnknown(DataFusionError::External(
                    Box::new(error),
                )));
            }
            native.abandon_pending(table_id).await;
            return Err(OneRecordFailure::NotRecorded(DataFusionError::External(
                Box::new(error),
            )));
        }
        if !shared_log {
            // The intent protocol already committed each participant. A parent
            // flush would also publish buffers on partitions outside this write.
            return Ok(());
        }
        let Some(written) = prepared.first() else {
            return Ok(());
        };
        catalog
            .commit_pending_for(written.table_id())
            .await
            .map_err(|error| {
                OneRecordFailure::OutcomeUnknown(DataFusionError::External(Box::new(error)))
            })
    }

    /// Resolve the per-partition [`cayenne::CayenneTableProvider`] and spawn
    /// its writer task.
    async fn prepare_new_provider_for_partition(
        &self,
        partition_values: Vec<ScalarValue>,
        target_partitions: usize,
        superseded: Option<Arc<util::session_state::SupersededRows>>,
    ) -> Result<
        (
            JoinHandle<cayenne::provider::Result<PreparedOverwrite>>,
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

        let cayenne_owned = cayenne
            .clone_for_write_operations()
            .with_superseded_rows(superseded);
        let (tx, rx) = mpsc::channel::<datafusion::common::Result<RecordBatch>>(
            PARTITION_WRITER_CHANNEL_DEPTH,
        );
        let schema_clone = Arc::clone(&self.schema);
        let handle = tokio::spawn(async move {
            let stream: SendableRecordBatchStream = Box::pin(RecordBatchStreamAdapter::new(
                schema_clone,
                ReceiverStream::new(rx),
            ));
            cayenne_owned
                .begin_overwrite(stream, target_partitions)
                .await
        });
        Ok((handle, tx))
    }
}

/// Work a test runs while an object-native write across partitions records its
/// partitions' overwrites, by the partitioned table's id: what another task
/// does on the dataset's log meanwhile.
#[cfg(test)]
pub(crate) static DURING_PARTITION_OVERWRITE_COMMIT: parking_lot::Mutex<
    Vec<(String, futures::future::BoxFuture<'static, ()>)>,
> = parking_lot::Mutex::new(Vec::new());

/// Runs, for tests, once a write across partitions of the table whose id it
/// is registered under has staged every partition, before it takes the
/// table's publication fence.
#[cfg(test)]
pub(crate) static BEFORE_PARTITION_OVERWRITE_FENCE: parking_lot::Mutex<
    Vec<(String, futures::future::BoxFuture<'static, ()>)>,
> = parking_lot::Mutex::new(Vec::new());

#[cfg(test)]
async fn before_partition_overwrite_fence_hook(table_id: &str) {
    let hook = {
        let mut hooks = BEFORE_PARTITION_OVERWRITE_FENCE.lock();
        hooks
            .iter()
            .position(|(id, _)| id == table_id)
            .map(|index| hooks.swap_remove(index).1)
    };
    if let Some(hook) = hook {
        hook.await;
    }
}

#[cfg(test)]
async fn during_partition_overwrite_commit_hook(table_id: &str) {
    let hook = {
        let mut hooks = DURING_PARTITION_OVERWRITE_COMMIT.lock();
        hooks
            .iter()
            .position(|(id, _)| id == table_id)
            .map(|index| hooks.swap_remove(index).1)
    };
    if let Some(hook) = hook {
        hook.await;
    }
}

/// Why a write across partitions did not commit in the object-native metastore.
enum OneRecordFailure {
    /// Nothing was recorded: the staged files may go.
    NotRecorded(DataFusionError),
    /// The record was sent and its outcome is unknown: the staged files stay.
    OutcomeUnknown(DataFusionError),
}
