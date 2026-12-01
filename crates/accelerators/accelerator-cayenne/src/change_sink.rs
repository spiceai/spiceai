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

//! Native CDC execution and storage durability fences for the table owner.

#[cfg(test)]
mod crash_tests;
#[cfg(test)]
mod tests;

use std::sync::Arc;
use std::time::Instant;

use arrow::array::RecordBatch;
use arrow::datatypes::SchemaRef;
use arrow_tools::record_batch::try_cast_to;
use arrow_tools::schema_evolution::WideningPlan;
use async_trait::async_trait;
use cayenne::{CayenneTableProvider, SlotAdvancer};
use data_accelerator_api::upsert_dedup::UpsertDedupTableProvider;
use data_components::cdc::ChangeBatch as CdcBatch;
use data_components::poly::PolyTableProvider;
use datafusion::datasource::TableProvider;
use datafusion::error::{DataFusionError, Result};
use datafusion::execution::context::SessionContext;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use futures::{future::BoxFuture, stream};
use parking_lot::RwLock;
use runtime_acceleration::change_sink::provider::{
    PrimaryKeyDelete, ProviderChangeSinkBackend,
    cdc::{CdcMetrics, ChangeOperationType, group_into_sub_batches, select_rows},
    delete_accelerator_index_keys, delete_index_keys, delete_matching_rows_from_arrow_provider,
    deletion::{
        build_batch_delete_expr_from_change_batch, build_primary_key_delete_expr,
        missing_primary_keys,
    },
    perform_change_write_maintenance,
    refusal::before_mutation,
    reject_unknown_operations,
};
use runtime_acceleration::change_sink::{
    BackendWrite, ChangeCapabilities, ChangeSinkBackend, ChangeSinkContext, ChangeWrite,
    DurabilityObserver, PositionWrite, Recovery, ReplacementSupport, SchemaEvolutionSupport,
    StorageDurability, WriteOptions, replaced_scope_filters,
};
use runtime_table_partition::provider::PartitionTableProvider;
use spice_table::{LayerWalk, find_concrete};

/// Classify the fallback's schema recovery without unwrapping its execution
/// target. Only known dedup wrappers are inspected beyond the write walk.
#[must_use]
pub fn provider_schema_evolution(table: &Arc<dyn TableProvider>) -> SchemaEvolutionSupport {
    if let Some(partitioned) =
        find_concrete::<PartitionTableProvider>(table.as_ref(), LayerWalk::Write)
        && partitioned.creator().accepts_direct_partition_writes()
    {
        return SchemaEvolutionSupport::Recreate;
    }
    if let Some(dedup) = find_concrete::<UpsertDedupTableProvider>(table.as_ref(), LayerWalk::Write)
    {
        return provider_schema_evolution(dedup.inner());
    }
    SchemaEvolutionSupport::Restart
}

/// Stop the background maintenance of every Cayenne instance `table` serves
/// from — the provider itself, each partition of a partitioned table, and the
/// table a poly or upsert-dedup wrapper writes to — and wait for maintenance
/// they already started. See `CayenneTableProvider::quiesce`. The same walk as
/// the runtime's generation drain (`quiesce_cayenne_maintenance`).
pub async fn quiesce_table_maintenance(table: &Arc<dyn TableProvider>) {
    let mut instances = Vec::new();
    let mut pending = vec![Arc::clone(table)];
    while let Some(provider) = pending.pop() {
        if let Some(cayenne) =
            find_concrete::<CayenneTableProvider>(provider.as_ref(), LayerWalk::Write)
        {
            instances.push(cayenne.clone_for_write_operations());
        } else if let Some(partitioned) =
            find_concrete::<PartitionTableProvider>(provider.as_ref(), LayerWalk::Write)
        {
            pending.extend(partitioned.partition_table_providers().await);
        } else if let Some(poly) =
            spice_table::find_layer::<PolyTableProvider>(provider.as_ref(), LayerWalk::Write)
        {
            pending.push(poly.writer());
        } else if let Some(dedup) =
            find_concrete::<UpsertDedupTableProvider>(provider.as_ref(), LayerWalk::Write)
        {
            pending.push(Arc::clone(dedup.inner()));
        }
    }
    futures::future::join_all(instances.iter().map(CayenneTableProvider::quiesce)).await;
}

struct StorageFenceObserver {
    observer: Arc<dyn DurabilityObserver>,
}

#[async_trait]
impl SlotAdvancer for StorageFenceObserver {
    async fn on_checkpoint_durable(&self, durable_epoch: u64) {
        self.observer.on_durable(durable_epoch).await;
    }

    async fn record_position(&self, durable_epoch: u64) -> std::result::Result<(), String> {
        self.observer
            .record_position(durable_epoch)
            .await
            .map_err(|error| error.to_string())
    }
}

/// Bound only through write-transparent layers. Source acknowledgement is owned
/// by the source adapter, not by the storage fence callback.
pub struct CayenneChangeSinkBackend {
    context: ChangeSinkContext,
    table: CayenneTableProvider,
    provider: ProviderChangeSinkBackend,
    observer: RwLock<Option<Arc<dyn SlotAdvancer>>>,
    metrics: CdcMetrics,
}

impl CayenneChangeSinkBackend {
    #[must_use]
    pub fn try_new(context: ChangeSinkContext) -> Option<Arc<dyn ChangeSinkBackend>> {
        let table =
            find_concrete::<CayenneTableProvider>(context.table.as_ref(), LayerWalk::Write)?
                .clone_for_write_operations();
        let provider = ProviderChangeSinkBackend::new(context.clone());
        Some(Arc::new(Self {
            metrics: CdcMetrics::new(&context.dataset_name),
            context,
            table,
            provider,
            observer: RwLock::new(None),
        }))
    }

    /// Only an installed source callback lets CDC writes buffer in the RAM tier,
    /// so a checkpoint must cover that work, and finish its acknowledgements,
    /// before a durable write supersedes it and the callback is removed. Without
    /// a callback the tier is empty: checkpointing there would put the
    /// checkpoint's maintenance, such as a maintained-aggregate rebuild, on every
    /// durable write.
    async fn select_recovery_path(&self, recovery: Recovery) -> Result<()> {
        let observer = if recovery == Recovery::Replayable && self.buffers_cdc_in_memory() {
            self.observer.read().clone()
        } else {
            None
        };
        if let Some(observer) = observer {
            self.table.install_slot_advancer(observer);
        } else if self.table.has_slot_advancer() {
            self.table
                .checkpoint_mem_tier()
                .await
                .map_err(DataFusionError::from)?;
            self.table.clear_slot_advancer();
        }
        Ok(())
    }

    /// Whether this table keeps replayable CDC rows in its in-memory tier
    /// (`cdc_durability: memory`), behind a source callback that a checkpoint
    /// of the tier acknowledges.
    fn buffers_cdc_in_memory(&self) -> bool {
        self.table.is_cdc_memory_mode()
            && !self.table.is_memory_resident_mode()
            && self.observer.read().is_some()
    }

    /// Whether the source can replay every change of `batch`, so its rows may
    /// wait in the in-memory tier: upserts, and deletes the tier can hold.
    fn is_replayable(
        &self,
        batch: &CdcBatch,
        groups: &[(ChangeOperationType, Vec<usize>)],
        options: WriteOptions,
    ) -> bool {
        options.recovery == Recovery::Replayable
            && groups.iter().all(|(op, rows)| match op {
                ChangeOperationType::Upsert => true,
                ChangeOperationType::Delete => {
                    self.table.supports_in_memory_cdc_deletes()
                        && rows.iter().all(|&row| batch.has_primary_keys(row))
                }
                ChangeOperationType::Truncate | ChangeOperationType::Unknown => false,
            })
    }

    /// Apply a CDC batch. With the object-native metastore, an upsert or delete
    /// batch's metastore changes and its inputs' source positions commit as one
    /// record, once the write is durable and before the source is acknowledged.
    /// A truncate replaces files, so its batch keeps one commit per change, and
    /// the committers save positions afterwards, as with every other metastore.
    ///
    /// So does a batch whose rows may wait in the in-memory tier. A checkpoint
    /// of the tier, not the batch, makes those rows durable and records the
    /// newest position it covers, and the tier's budget can send any group of
    /// the batch down the durable path, after a checkpoint that may run between
    /// two of its groups. Each such group commits before it becomes visible,
    /// so a checkpoint never runs inside the batch while an earlier group's
    /// change waits for the batch's record.
    async fn apply_cdc(
        &self,
        batch: CdcBatch,
        options: WriteOptions,
        ctx: &SessionContext,
        positions: Vec<PositionWrite>,
    ) -> Result<BackendWrite> {
        let groups = group_into_sub_batches(&batch);
        let same_record = !positions.is_empty()
            && self.table.catalog().commits_source_positions()
            && !groups
                .iter()
                .any(|(op, _)| matches!(op, ChangeOperationType::Truncate))
            && (!self.buffers_cdc_in_memory() || !self.is_replayable(&batch, &groups, options));
        if !same_record {
            return self.apply_cdc_groups(batch, groups, options, ctx).await;
        }
        let (write, after_commit) = cayenne::catalog::with_same_record_commits(
            self.apply_cdc_groups(batch, groups, options, ctx),
        )
        .await;
        let mut write = write?;
        let catalog = Arc::clone(self.table.catalog());
        let table_id = self.table.table_id().to_string();
        // A write kept in the in-memory tier is not durable yet; its checkpoint
        // records the position instead.
        let durable = write.durability == StorageDurability::Durable;
        let finalizer = write.finalizer.take();
        write.finalizer = Some(Box::pin(async move {
            // The write's data goes into the record first, then the positions,
            // so a position never commits without the rows it covers.
            // Part of the burst's scope, so the finalizer's write reads the
            // burst's earlier, unpublished groups as its own.
            let (finished, finalize_after_commit) = after_commit
                .continue_scope(async move {
                    if let Some(finalizer) = finalizer {
                        finalizer.await?;
                    }
                    if durable {
                        for position in positions {
                            position.await.map_err(DataFusionError::External)?;
                        }
                    }
                    Ok::<(), DataFusionError>(())
                })
                .await;
            finished?;
            after_commit.extend(finalize_after_commit);
            catalog
                .commit_pending_for(&table_id)
                .await
                .map_err(|error| DataFusionError::External(Box::new(error)))?;
            // Only now that the record has committed do the rows become visible,
            // and do the staging objects the write no longer needs go. The
            // source is acknowledged after this returns.
            after_commit.run().await;
            Ok(())
        }));
        Ok(write)
    }

    /// The caller groups the batch once, encoding every row's primary key,
    /// and passes the result in.
    async fn apply_cdc_groups(
        &self,
        batch: CdcBatch,
        groups: Vec<(ChangeOperationType, Vec<usize>)>,
        options: WriteOptions,
        ctx: &SessionContext,
    ) -> Result<BackendWrite> {
        reject_unknown_operations(&groups)?;
        let replayable = self.is_replayable(&batch, &groups, options);
        self.select_recovery_path(if replayable {
            Recovery::Replayable
        } else {
            Recovery::Durable
        })
        .await?;

        let changed = !groups.is_empty();
        let mut finalizer: Option<BoxFuture<'static, Result<()>>> = None;
        let mut max_epoch: Option<u64> = None;
        for (op, rows) in groups {
            // A later group can conflict with the previous append, so that
            // append is finished first. Inside the batch's same-record scope its
            // changes are only buffered and its publish waits for the batch's
            // one record: the later group reads them from the table's writer
            // view, and no reader sees them before that record commits.
            if let Some(pending) = finalizer.take() {
                pending.await?;
            }
            let epoch = match op {
                ChangeOperationType::Upsert => {
                    let selected = try_cast_to(
                        select_rows(&batch.data_batch(), &rows)?,
                        self.context.table.schema(),
                    )?;
                    let input = Box::pin(RecordBatchStreamAdapter::new(
                        selected.schema(),
                        stream::once(async move { Ok(selected) }),
                    ));
                    let write = self
                        .table
                        .write_cdc_append_stream_with_source_commit_ts(
                            input,
                            batch.source_commit_ts_ms(),
                            &ctx.task_ctx(),
                        )
                        .await
                        .map_err(DataFusionError::from)?;
                    let epoch = write.in_memory_epoch();
                    if write.has_pending_finalize() {
                        self.metrics.path("durable_append");
                        // The driver owns and polls this future even if the
                        // producer drops its receipt. No task is spawned here.
                        // Dropping an unpublished staged write retains its WAL;
                        // it is recovery-required, not rolled back. One written
                        // at final keys leaves only orphans. A failed
                        // predecessor must fence this owner before dropping it.
                        finalizer = Some(Box::pin(async move {
                            write
                                .finish()
                                .await
                                .map(|_| ())
                                .map_err(DataFusionError::from)
                        }));
                    } else {
                        self.metrics.path("inmem_append");
                        write.finish().await.map_err(DataFusionError::from)?;
                    }
                    epoch
                }
                ChangeOperationType::Delete => self.delete_cdc(&batch, &rows, options, ctx).await?,
                ChangeOperationType::Truncate => {
                    self.provider.truncate(ctx).await?;
                    None
                }
                ChangeOperationType::Unknown => unreachable!("validated before mutation"),
            };
            if let Some(epoch) = epoch {
                max_epoch = Some(max_epoch.map_or(epoch, |current| current.max(epoch)));
            }
        }
        Ok(BackendWrite {
            changed,
            durability: self.storage_durability(max_epoch),
            finalizer,
        })
    }

    fn storage_durability(&self, epoch: Option<u64>) -> StorageDurability {
        if self.table.is_memory_resident_mode() {
            StorageDurability::NotPromised
        } else {
            epoch.map_or(StorageDurability::Durable, StorageDurability::Deferred)
        }
    }

    async fn delete_cdc(
        &self,
        batch: &CdcBatch,
        rows: &[usize],
        options: WriteOptions,
        ctx: &SessionContext,
    ) -> Result<Option<u64>> {
        let cap = options.delete_batch_size.max(1);
        self.metrics.delete_keys(batch, rows);
        let fallthrough = 'absorb: {
            if !self.table.supports_in_memory_cdc_deletes() {
                break 'absorb "no_capability";
            }
            if !self.table.has_slot_advancer() {
                break 'absorb "no_advancer";
            }
            if !rows.iter().all(|&row| batch.has_primary_keys(row)) {
                break 'absorb "inextractable_keys";
            }
            let selected = select_rows(&batch.data_batch(), rows)?;
            if let Some(epoch) = self
                .table
                .write_cdc_delete_keys_in_memory(&selected)
                .await
                .map_err(DataFusionError::from)?
            {
                for chunk in rows.chunks(cap) {
                    delete_index_keys(&self.context, batch, chunk).await?;
                }
                self.metrics.path("inmem_delete");
                return Ok(Some(epoch));
            }
            "budget"
        };
        self.metrics.delete_fallthrough(fallthrough);
        self.metrics.path("durable_delete");
        let lock_start = Instant::now();
        let _guard = self.context.write_lock.lock().await;
        self.metrics
            .fixed_cost("durable_delete_lock_wait", lock_start);
        let apply_start = Instant::now();
        let (keyless, keyed): (Vec<_>, Vec<_>) = rows
            .iter()
            .copied()
            .partition(|row| !batch.has_primary_keys(*row));
        if !keyless.is_empty() {
            let selected = select_rows(&batch.data_batch(), &keyless)?;
            if delete_matching_rows_from_arrow_provider(&self.context.table, &selected)
                .await?
                .is_none()
            {
                return Err(missing_primary_keys(&self.context.dataset_name.to_string()));
            }
        }
        for chunk in keyed.chunks(cap) {
            if let Some(filter) = build_batch_delete_expr_from_change_batch(
                batch,
                chunk,
                &self.context.dataset_name.to_string(),
            )? {
                let native = self
                    .table
                    .delete_from_cdc_fast(std::slice::from_ref(&filter))
                    .await?
                    .is_some();
                if native {
                    delete_index_keys(&self.context, batch, chunk).await?;
                } else {
                    self.provider.delete_filter(filter, ctx).await?;
                }
            }
        }
        self.metrics.fixed_cost("durable_delete_apply", apply_start);
        let maintenance_start = Instant::now();
        perform_change_write_maintenance(&self.context.table).await?;
        self.metrics
            .fixed_cost("durable_delete_maintenance", maintenance_start);
        Ok(None)
    }
}

/// Most keys one key delete carries: well inside the filter size Cayenne reads
/// keys from without scanning the table.
const PRIMARY_KEY_DELETE_CHUNK: usize = 4_096;

/// Replaced cache scopes delete through the CDC key path. A provider `DELETE`
/// must count the rows it removes, so Cayenne answers it by scanning every
/// stored row; the key path writes key tombstones without reading the table.
#[async_trait]
impl PrimaryKeyDelete for CayenneChangeSinkBackend {
    async fn delete_primary_keys(&self, keys: &RecordBatch) -> Result<bool> {
        let mut offset = 0;
        while offset < keys.num_rows() {
            let chunk = keys.slice(
                offset,
                PRIMARY_KEY_DELETE_CHUNK.min(keys.num_rows() - offset),
            );
            let Some(filter) = build_primary_key_delete_expr(&chunk)? else {
                break;
            };
            if self
                .table
                .delete_from_cdc_fast(std::slice::from_ref(&filter))
                .await?
                .is_none()
            {
                // The table's deletion strategy decides this, so the first chunk does.
                if offset == 0 {
                    return Ok(false);
                }
                return Err(DataFusionError::Internal(format!(
                    "Cayenne declined a primary-key delete for dataset '{}' after deleting earlier keys of the same write",
                    self.context.dataset_name
                )));
            }
            offset += chunk.num_rows();
        }
        delete_accelerator_index_keys(&self.context, keys).await;
        Ok(true)
    }
}

#[async_trait]
impl ChangeSinkBackend for CayenneChangeSinkBackend {
    fn schema(&self) -> SchemaRef {
        self.context.table.schema()
    }

    fn capabilities(&self) -> ChangeCapabilities {
        ChangeCapabilities {
            replacement: ReplacementSupport::Ordered,
            deferred_durability: self.table.is_cdc_memory_mode()
                && !self.table.is_memory_resident_mode(),
            deferred_deletes: self.table.supports_in_memory_cdc_deletes()
                && !self.table.is_memory_resident_mode(),
            schema_evolution: SchemaEvolutionSupport::Live,
        }
    }

    async fn apply(
        &self,
        write: ChangeWrite,
        options: WriteOptions,
        ctx: &SessionContext,
        positions: Vec<PositionWrite>,
    ) -> Result<BackendWrite> {
        let replacement_filters = replaced_scope_filters(write.replaced_scopes());
        match write {
            ChangeWrite::Cdc(rows) => {
                let batch = rows.into_built().map_err(before_mutation)?;
                self.apply_cdc(batch, options, ctx, positions).await
            }
            ChangeWrite::Rows(write) => {
                let write = if self.table.is_memory_resident_mode() && write.num_rows() > 0 {
                    let write = write
                        .cast_to(&self.context.table.schema())
                        .map_err(before_mutation)?;
                    let incoming_bytes = write
                        .rows()
                        .batches()
                        .iter()
                        .map(|batch| {
                            u64::try_from(batch.get_array_memory_size()).unwrap_or(u64::MAX)
                        })
                        .fold(0_u64, u64::saturating_add);
                    self.table
                        .preflight_memory_append(incoming_bytes, replacement_filters.as_deref())
                        .await
                        .map_err(|error| before_mutation(error.into()))?;
                    write
                } else {
                    write
                };
                let rebuildable = options.recovery == Recovery::Rebuildable;
                self.select_recovery_path(if rebuildable {
                    Recovery::Rebuildable
                } else {
                    Recovery::Durable
                })
                .await?;
                // Rows take the normal append path, not the RAM tier. Most coalesced
                // cache bursts replace some scope, and a delete checkpoints the RAM
                // tier first, so buffering them there writes a small file on nearly
                // every burst, which every point lookup then has to read.
                let changed = self
                    .provider
                    .apply_rows(write, options, ctx, Some(self))
                    .await?;
                Ok(BackendWrite::complete(
                    changed,
                    if rebuildable {
                        StorageDurability::NotPromised
                    } else {
                        self.storage_durability(None)
                    },
                ))
            }
        }
    }

    fn set_durability_observer(&self, observer: Arc<dyn DurabilityObserver>) {
        *self.observer.write() = Some(Arc::new(StorageFenceObserver { observer }));
    }

    async fn flush(&self) -> Result<()> {
        if self.table.is_cdc_memory_mode() && !self.table.is_memory_resident_mode() {
            self.table
                .checkpoint_mem_tier()
                .await
                .map_err(DataFusionError::from)?;
        }
        Ok(())
    }

    async fn evolve_schema(&self, plan: &WideningPlan) -> Result<()> {
        let _guard = self.context.write_lock.lock().await;
        self.table
            .evolve_schema_live(plan)
            .await
            .map_err(DataFusionError::from)
    }
}

/// CDC into a partitioned Cayenne table whose metastore commits source
/// positions (the object-native metastore). Every partition's child table is on
/// the dataset's log. A batch's groups apply in order through the partitioned
/// table's own write paths, each committed before the next, and the batch's
/// last group commits in one record with the source positions of the batch's
/// inputs: no record holds a position before the rows it covers, and a position
/// is never saved without them. A batch with a truncate commits each change on
/// its own, and the committers save the positions afterwards.
pub struct CayennePartitionedChangeSinkBackend {
    provider: ProviderChangeSinkBackend,
    catalog: Arc<dyn cayenne::MetadataCatalog>,
    /// The partitioned (parent) table's id: a commit for it takes every child
    /// table's buffered changes with it.
    table_id: String,
}

impl CayennePartitionedChangeSinkBackend {
    /// The backend for `context`'s table when it is a partitioned Cayenne table
    /// whose metastore commits source positions; `None` otherwise.
    #[must_use]
    pub fn try_new(context: &ChangeSinkContext) -> Option<Arc<dyn ChangeSinkBackend>> {
        let partitioned =
            find_concrete::<PartitionTableProvider>(context.table.as_ref(), LayerWalk::Write)?;
        let creator = partitioned
            .creator()
            .as_any()
            .downcast_ref::<cayenne::CayennePartitionCreator>()?;
        if !creator.catalog().commits_source_positions() {
            return None;
        }
        let provider = ProviderChangeSinkBackend::new(context.clone())
            .with_ordered_replacement()
            .with_schema_evolution(provider_schema_evolution(&context.table));
        Some(Arc::new(Self {
            provider,
            catalog: Arc::clone(creator.catalog()),
            table_id: creator.table_id().to_string(),
        }))
    }

    async fn apply_group(
        &self,
        batch: &CdcBatch,
        op: ChangeOperationType,
        rows: &[usize],
        options: WriteOptions,
        ctx: &SessionContext,
    ) -> Result<()> {
        match op {
            ChangeOperationType::Upsert => self.provider.append_cdc(batch, rows, ctx).await,
            ChangeOperationType::Delete => {
                self.provider.delete_cdc(batch, rows, options, ctx).await
            }
            ChangeOperationType::Truncate => self.provider.truncate(ctx).await,
            ChangeOperationType::Unknown => Err(DataFusionError::Internal(
                "a change of an unknown kind reached the partitioned CDC apply".to_string(),
            )),
        }
    }

    /// Apply the batch's last group and record `positions` in the same record of
    /// the dataset's log. Nothing the group changes becomes visible before that
    /// record commits.
    async fn apply_with_positions(
        &self,
        batch: &CdcBatch,
        (op, rows): (ChangeOperationType, Vec<usize>),
        options: WriteOptions,
        ctx: &SessionContext,
        positions: Vec<PositionWrite>,
    ) -> Result<()> {
        let (applied, after_commit) = cayenne::catalog::with_same_record_commits(
            self.apply_group(batch, op, &rows, options, ctx),
        )
        .await;
        let recorded = match applied {
            Ok(()) => {
                // The data goes into the record first, then the positions.
                let (recorded, positions_after_commit) = after_commit
                    .continue_scope(async move {
                        for position in positions {
                            position.await.map_err(DataFusionError::External)?;
                        }
                        Ok::<(), DataFusionError>(())
                    })
                    .await;
                after_commit.extend(positions_after_commit);
                recorded
            }
            Err(error) => Err(error),
        };
        if let Err(error) = recorded {
            // Whatever the group buffered must not commit without the rest.
            self.abandon_pending().await;
            return Err(error);
        }
        self.catalog
            .commit_pending_for(&self.table_id)
            .await
            .map_err(|error| DataFusionError::External(Box::new(error)))?;
        // Only now that the record has committed do the rows become visible. The
        // source is acknowledged after this returns.
        after_commit.run().await;
        Ok(())
    }

    async fn abandon_pending(&self) {
        if let Some(native) =
            self.catalog
                .as_any()
                .downcast_ref::<cayenne::metastore::object_native::ObjectNativeCatalog>()
        {
            native.abandon_pending(&self.table_id).await;
        }
    }
}

#[async_trait]
impl ChangeSinkBackend for CayennePartitionedChangeSinkBackend {
    fn schema(&self) -> SchemaRef {
        self.provider.schema()
    }

    fn capabilities(&self) -> ChangeCapabilities {
        self.provider.capabilities()
    }

    async fn apply(
        &self,
        write: ChangeWrite,
        options: WriteOptions,
        ctx: &SessionContext,
        positions: Vec<PositionWrite>,
    ) -> Result<BackendWrite> {
        let ChangeWrite::Cdc(rows) = write else {
            return self.provider.apply(write, options, ctx, positions).await;
        };
        let batch = rows.into_built().map_err(before_mutation)?;
        let mut groups = group_into_sub_batches(&batch);
        reject_unknown_operations(&groups)?;
        let changed = !groups.is_empty();
        let same_record = !positions.is_empty()
            && !groups
                .iter()
                .any(|(op, _)| matches!(op, ChangeOperationType::Truncate));
        let last = if same_record { groups.pop() } else { None };
        for (op, rows) in groups {
            self.apply_group(&batch, op, &rows, options, ctx).await?;
        }
        if let Some(last) = last {
            self.apply_with_positions(&batch, last, options, ctx, positions)
                .await?;
        }
        Ok(BackendWrite::complete(
            changed,
            StorageDurability::NotPromised,
        ))
    }

    fn set_durability_observer(&self, observer: Arc<dyn DurabilityObserver>) {
        self.provider.set_durability_observer(observer);
    }

    async fn flush(&self) -> Result<()> {
        self.provider.flush().await
    }

    async fn evolve_schema(&self, plan: &WideningPlan) -> Result<()> {
        self.provider.evolve_schema(plan).await
    }
}
