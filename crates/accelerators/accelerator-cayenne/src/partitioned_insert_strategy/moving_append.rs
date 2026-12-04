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
use cayenne::{CayenneTableProvider, CayenneTransaction, HeldKeyProbe};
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

use super::append::CayennePartitionedAppendSink;
use super::native_append::ObjectNativePartitionedAppendSink;
use super::{CompositePartitionKey, downcast_to_cayenne, get_or_create_partition_provider};

/// The per-partition sink a statement whose keys stay in their partitions
/// writes through, as a table whose primary key contains its partition columns
/// does.
pub(super) enum UnmovedAppend {
    /// The SQLite metastore's sink.
    Sqlite(CayennePartitionedAppendSink),
    /// The object-native metastore's sink.
    ObjectNative(ObjectNativePartitionedAppendSink),
}

impl UnmovedAppend {
    async fn write_holding(
        &self,
        coordinator_guard: tokio::sync::OwnedMutexGuard<()>,
        data: SendableRecordBatchStream,
        context: &Arc<TaskContext>,
    ) -> Result<u64> {
        match self {
            Self::Sqlite(sink) => sink.write_holding(coordinator_guard, data, context).await,
            Self::ObjectNative(sink) => sink.write_holding(coordinator_guard, data, context).await,
        }
    }
}

/// One partition of the table, with what probing it for the statement's keys
/// found.
struct Participant {
    key: CompositePartitionKey,
    provider: CayenneTableProvider,
    /// `None` for a partition that was not probed: the only partition the
    /// statement writes to.
    probe: Option<HeldKeyProbe>,
}

impl Participant {
    fn may_hold_keys(&self) -> bool {
        self.probe.is_some_and(|probe| probe.may_hold_keys)
    }
}

/// Coordinates writes whose primary key does not determine their partition.
///
/// Every other partition is probed for the keys a statement routes elsewhere,
/// in its shared key index under its write lock, before anything is staged:
///
/// - A statement that writes one partition, and whose keys no other partition
///   holds, keeps every other partition's write lock until it has committed
///   through the per-partition sink, so no write can publish one of its keys to
///   another partition in between.
/// - Any other statement commits in one [`CayenneTransaction`]. It stages the
///   partitions it writes to and those that hold one of its keys, which it
///   deletes there. Every other partition is a participant that stages nothing
///   but holds its probe's token, so the transaction refuses to commit if one of
///   them changed after its probe. A commit that publishes more than one
///   partition, deleting a key in another partition or writing rows to
///   several, takes the table's publication fence.
pub(super) struct MovingPartitionAppendSink {
    publication_fence: Arc<tokio::sync::RwLock<()>>,
    coordinator_lock: Arc<tokio::sync::Mutex<()>>,
    creator: Arc<dyn runtime_table_partition::creator::PartitionCreator>,
    partitions: Arc<tokio::sync::RwLock<HashMap<CompositePartitionKey, Partition>>>,
    schema: SchemaRef,
    physical_exprs: Vec<Arc<dyn PhysicalExpr>>,
    unmoved: Arc<UnmovedAppend>,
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

/// Runs, for tests, after a statement has probed the other partitions and
/// before it writes, keyed by the table id of a partition of the table: what
/// another writer does to that partition meanwhile.
#[cfg(test)]
pub(crate) static AFTER_PARTITION_KEY_PROBE: parking_lot::Mutex<
    Vec<(String, futures::future::BoxFuture<'static, ()>)>,
> = parking_lot::Mutex::new(Vec::new());

/// Runs, for tests, when a statement that moves no key has committed through
/// the per-partition sink and before it releases the partitions it probed,
/// keyed by the table id of a partition of the table.
#[cfg(test)]
pub(crate) static AT_UNMOVED_COMMIT: parking_lot::Mutex<
    Vec<(String, futures::future::BoxFuture<'static, ()>)>,
> = parking_lot::Mutex::new(Vec::new());

#[cfg(test)]
async fn after_partition_key_probe_hook(participants: &[Participant]) {
    run_partition_hook(&AFTER_PARTITION_KEY_PROBE, participants).await;
}

#[cfg(test)]
async fn run_partition_hook(
    hooks: &parking_lot::Mutex<Vec<(String, futures::future::BoxFuture<'static, ()>)>>,
    participants: &[Participant],
) {
    let hook = {
        let mut hooks = hooks.lock();
        hooks
            .iter()
            .position(|(id, _)| {
                participants
                    .iter()
                    .any(|participant| participant.provider.table_id() == id)
            })
            .map(|index| hooks.swap_remove(index).1)
    };
    if let Some(hook) = hook {
        hook.await;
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
        unmoved: Arc<UnmovedAppend>,
    ) -> Self {
        Self {
            publication_fence,
            coordinator_lock,
            creator,
            partitions,
            schema,
            physical_exprs,
            unmoved,
        }
    }

    fn stream(&self, batches: Vec<RecordBatch>) -> SendableRecordBatchStream {
        Box::pin(RecordBatchStreamAdapter::new(
            Arc::clone(&self.schema),
            futures::stream::iter(batches.into_iter().map(Ok)),
        ))
    }

    fn route(&self, batches: &[RecordBatch]) -> Result<HashMap<String, Vec<RecordBatch>>> {
        let mut routed: HashMap<String, Vec<RecordBatch>> = HashMap::new();
        for batch in batches {
            for (key, (_, batch)) in partition_batch_composite(batch, &self.physical_exprs)? {
                routed.entry(key).or_default().push(batch);
            }
        }
        Ok(routed)
    }

    /// The rows `routed` sends to partitions other than `key`.
    fn routed_elsewhere(routed: &HashMap<String, Vec<RecordBatch>>, key: &str) -> Vec<RecordBatch> {
        routed
            .iter()
            .filter(|(destination, _)| destination.as_str() != key)
            .flat_map(|(_, batches)| batches.iter().cloned())
            .collect()
    }

    async fn write(
        &self,
        coordinator_guard: tokio::sync::OwnedMutexGuard<()>,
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

        // Ensure the destination partitions exist before probing the complete
        // partition set.
        for batch in &batches {
            for (_, (values, _)) in partition_batch_composite(batch, &self.physical_exprs)? {
                get_or_create_partition_provider(&self.creator, &self.partitions, values).await?;
            }
        }
        let mut participants = Vec::new();
        for (key, partition) in self.partitions.read().await.iter() {
            let Some(provider) = downcast_to_cayenne(&partition.table_provider) else {
                return Err(datafusion::error::DataFusionError::Execution(
                    "CayennePartitionedInsertStrategy expects every partition's table provider to be a CayenneTableProvider".to_string(),
                ));
            };
            participants.push(Participant {
                key: key.clone(),
                provider: provider.clone_for_write_operations(),
                probe: None,
            });
        }
        // Write locks are taken in table-id order, as a transaction commit
        // takes them.
        participants.sort_by(|a, b| a.provider.table_id().cmp(b.provider.table_id()));
        let Some(first) = participants.first() else {
            return Ok(0);
        };
        let upsert = first.provider.metadata().on_conflict.is_some();
        // Filtering and key resolution can allocate another copy of the input.
        // Retain both reservations through publication.
        let input_bytes = reservation.size();
        reservation.try_grow(input_bytes)?;
        batches = first.provider.resolve_partitioned_keys(batches)?;
        let mut routed = self.route(&batches)?;

        let single_destination = if routed.len() == 1 {
            routed.keys().next().cloned()
        } else {
            None
        };
        if let Some(destination) = single_destination {
            // Every other partition is probed for every key, and stays locked
            // until the write commits, or until it is known to move a key.
            let mut held = Vec::with_capacity(participants.len());
            for participant in &mut participants {
                if participant.key == destination {
                    continue;
                }
                let lock = participant.provider.hold_write_lock().await;
                participant.probe = Some(
                    participant
                        .provider
                        .probe_held_keys(&lock, batches.clone())
                        .await?,
                );
                held.push(lock);
            }
            #[cfg(test)]
            after_partition_key_probe_hook(&participants).await;
            if !participants.iter().any(Participant::may_hold_keys) {
                let written = self
                    .unmoved
                    .write_holding(coordinator_guard, self.stream(batches), context)
                    .await;
                #[cfg(test)]
                run_partition_hook(&AT_UNMOVED_COMMIT, &participants).await;
                drop(held);
                return written;
            }
        } else {
            // Each partition is probed for the keys routed to the others. A
            // transaction validates its probe's token when it commits.
            for participant in &mut participants {
                let foreign = Self::routed_elsewhere(&routed, &participant.key);
                let lock = participant.provider.hold_write_lock().await;
                participant.probe =
                    Some(participant.provider.probe_held_keys(&lock, foreign).await?);
            }
            #[cfg(test)]
            after_partition_key_probe_hook(&participants).await;
        }

        let transaction = CayenneTransaction::new();
        for participant in &participants {
            // A partition the statement did not probe is the one it writes to:
            // its token is taken before its rows are validated.
            let token = match participant.probe {
                Some(probe) => probe.token,
                None => participant.provider.transaction_write_token().await,
            };
            transaction.register(
                participant.provider.table_id().to_string(),
                token,
                participant.provider.clone_for_write_operations(),
            );
            // A probe reads a partition's whole key index, not a bounded set of
            // keys: any commit to it since the probe is a conflict.
            transaction.mark_footprint_incomplete(participant.provider.table_id());
        }
        if !upsert {
            // A plain keyed INSERT drops a key another partition already holds,
            // as the non-partitioned provider does.
            for participant in participants.iter().filter(|p| p.may_hold_keys()) {
                batches = participant
                    .provider
                    .filter_partitioned_insert(self.stream(batches))
                    .await?;
            }
            routed = self.route(&batches)?;
        }
        reservation.try_grow(input_bytes)?;
        let moves = upsert && participants.iter().any(Participant::may_hold_keys);
        let mut staged_partitions = 0usize;
        for participant in &participants {
            let target = routed.get(&participant.key).cloned().unwrap_or_default();
            let foreign = if upsert && participant.may_hold_keys() {
                Self::routed_elsewhere(&routed, &participant.key)
            } else {
                Vec::new()
            };
            if target.is_empty() && foreign.is_empty() {
                // Probed, holding none of the keys: validated, not staged.
                continue;
            }
            let Some(token) = transaction.take_token(participant.provider.table_id()) else {
                transaction.abort().await;
                return Err(datafusion::error::DataFusionError::Internal(format!(
                    "partition {} of a write across partitions has no transaction token",
                    participant.provider.table_id()
                )));
            };
            let target_partitions = context.session_config().target_partitions();
            let staged = if foreign.is_empty() {
                participant
                    .provider
                    .begin_staged_upsert_occ(token, self.stream(target), target_partitions)
                    .await
            } else {
                participant
                    .provider
                    .begin_staged_partition_upsert_occ(
                        token,
                        self.stream(target),
                        self.stream(foreign),
                        target_partitions,
                    )
                    .await
            };
            match staged {
                Ok(staged) => {
                    staged_partitions += 1;
                    transaction.set_staged(participant.provider.table_id(), staged);
                }
                Err(error) => {
                    transaction.abort().await;
                    return Err(error.into());
                }
            }
        }
        // A key moved out of a partition, or rows written to more than one:
        // the commit publishes several partitions, which a scan must see
        // together.
        let committed = if moves || staged_partitions > 1 {
            transaction
                .commit_with_partition_fence(Arc::clone(&self.publication_fence))
                .await
        } else {
            transaction.commit().await
        };
        drop(coordinator_guard);
        committed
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
            Arc::clone(&self.unmoved),
        );
        let context = Arc::clone(context);
        // Preserve the caller's CDC same-record scope, and finish or discard
        // the complete transaction even if the caller drops its future.
        tokio::spawn(cayenne::catalog::in_current_commit_scope(async move {
            sink.write(guard, data, &context).await
        }))
        .await
        .map_err(|error| datafusion::error::DataFusionError::External(Box::new(error)))?
    }
}
