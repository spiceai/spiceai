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

//! [`AcceleratedStore`] over a Cayenne table.

use std::any::Any;
use std::sync::Arc;

use arrow::array::{ArrayRef, RecordBatch};
use arrow_schema::SchemaRef;
use arrow_tools::batch_bytes::RetainedBatches;
use arrow_tools::schema_evolution::{EvolutionContext, SchemaEvolution, WideningPlan, classify};
use async_trait::async_trait;
use cayenne::CayenneTransaction;
use cayenne::{CayenneStagedAppend, CayenneTableProvider, transform_schema_for_vortex};
use data_accelerator_api::store::BoxError;
use data_accelerator_api::{
    AcceleratedStore, AccelerationSource, EngineTransaction, HeldRows, IngestLogHome,
    MergeCommitOutcome, MergeNeeds, MergeRoom, PublishOutcome, StageBatchAs, StagedAppend,
    StagedBatch, StagedBatchForm, StagedCheckpoint, StagedRowsBound, TransactionCommitError,
};
use datafusion::catalog::TableProvider;
use datafusion::common::Statistics;
use datafusion::error::DataFusionError;
use datafusion::execution::SendableRecordBatchStream;
use datafusion::execution::runtime_env::RuntimeEnv;

use crate::CayenneAccelerator;

#[derive(Debug)]
pub struct CayenneStore(pub Arc<CayenneTableProvider>);

impl CayenneStore {
    /// A handle on a write clone of `provider`, which is what every runtime
    /// write path has used to drive a Cayenne table.
    #[must_use]
    pub fn for_write(provider: &CayenneTableProvider) -> Arc<dyn AcceleratedStore> {
        Arc::new(Self(Arc::new(provider.clone_for_write_operations())))
    }

    #[must_use]
    pub fn provider(&self) -> &CayenneTableProvider {
        &self.0
    }
}

#[async_trait]
impl AcceleratedStore for CayenneStore {
    fn table_provider(&self) -> Arc<dyn TableProvider> {
        Arc::clone(&self.0) as Arc<dyn TableProvider>
    }

    fn clone_for_write(&self) -> Arc<dyn AcceleratedStore> {
        Self::for_write(&self.0)
    }

    async fn quiesce(&self) {
        self.0.quiesce().await;
    }

    fn refuses_work_until_reload(&self) -> bool {
        self.0.refuses_work_until_reload()
    }

    fn opened_before_takeover(&self) -> bool {
        self.0.write_gate().opened_before_takeover()
    }

    fn reload_after_failed_change(&self) -> bool {
        self.0.reload_after_failed_change()
    }

    async fn settle_before_replacement(&self) -> bool {
        self.0.settle_before_replacement().await
    }

    async fn begin_staged_append(
        &self,
        data: SendableRecordBatchStream,
        target_partitions: usize,
    ) -> datafusion::error::Result<Box<dyn StagedAppend>> {
        let staged = self
            .0
            .begin_staged_append(data, target_partitions)
            .await
            .map_err(DataFusionError::from)?;
        Ok(Box::new(CayenneStaged(staged)))
    }

    fn stages_batches(&self) -> bool {
        self.0.stages_files()
    }

    fn staged_rows_bound(&self) -> Option<StagedRowsBound> {
        self.0.staged_rows_bound().map(|bound| StagedRowsBound {
            max_rows: bound.max_rows,
            max_bytes: bound.max_bytes,
        })
    }

    async fn stage_batch(
        &self,
        data: SendableRecordBatchStream,
        slice: &str,
        number: u64,
        stage_as: StageBatchAs,
        max_rows_bytes: usize,
        checkpoint: Option<StagedCheckpoint>,
    ) -> Result<StagedBatch, BoxError> {
        let mut batch = self
            .0
            .stage_append(
                data,
                cayenne::provider::StagedBatchId {
                    slice: slice.to_string(),
                    number,
                },
                match stage_as {
                    StageBatchAs::EngineChoice => cayenne::provider::StageAs::RowsWhenSmall,
                    StageBatchAs::Rows => cayenne::provider::StageAs::Rows,
                    StageBatchAs::Files => cayenne::provider::StageAs::Files,
                },
                max_rows_bytes,
            )
            .await?;
        batch.checkpoint = checkpoint.map(|checkpoint| cayenne::provider::StagedCheckpoint {
            name: checkpoint.name,
            after: checkpoint.after,
            position: checkpoint.position,
        });
        let form = if batch.inline.is_some() {
            StagedBatchForm::Rows
        } else {
            StagedBatchForm::Files
        };
        Ok(StagedBatch {
            bytes: batch.encode(),
            form,
        })
    }

    async fn ingest_log(&self) -> Result<Option<IngestLogHome>, BoxError> {
        use cayenne::catalog::AfterSuspension;

        let Some((dir, held)) = self.0.ingest_log() else {
            return Ok(None);
        };
        // A late renewal can resume the same writer without a new table.
        // Never install a replica snapshot in place of its required replay.
        let gate = self.0.write_gate();
        let follow_after = match gate.after_suspension() {
            AfterSuspension::Resumed => None,
            AfterSuspension::Ended => Some(held.published_through()),
            AfterSuspension::Suspended => return Err(gate.refusal(self.0.table_name()).into()),
        };
        Ok(Some(IngestLogHome {
            dir,
            follow_after,
            recovery_required: self.0.ingest_log_open().await?,
            checkpoint: cayenne::provider::INGEST_LOG_CHECKPOINT.to_string(),
            held: Arc::new(Held {
                table: held,
                writes: self.0.write_gate().clone(),
                name: self.0.table_name().to_owned(),
            }),
        }))
    }

    async fn set_ingest_log_open(&self, open: bool) -> Result<(), BoxError> {
        Ok(self.0.set_ingest_log_open(open).await?)
    }

    async fn staged_checkpoints(&self) -> Result<Vec<(String, u64)>, BoxError> {
        Ok(self.0.staged_checkpoints().await?)
    }

    async fn publish_staged_batch(&self, batch: &[u8]) -> Result<PublishOutcome, BoxError> {
        let committed = match cayenne::provider::StagedBatch::decode(batch) {
            Ok(batch) => self.0.commit_staged_files(batch).await,
            Err(error) => Err(error),
        };
        // A table that handed the dataset over to its replacement refuses
        // the batch before anything changed, and for nothing about the
        // batch: sent again as it is, it commits through the replacement
        // once that is the table the dataset's batches reach. So its sender
        // is told to send it again, not to stage its rows again.
        if matches!(
            committed,
            Err(cayenne::provider::Error::WriteConflict { .. })
        ) && self.0.is_handed_over()
        {
            return Ok(PublishOutcome::NotPublisher);
        }
        staged_batch_outcome(committed)
    }

    fn merges_on_other_instances(&self) -> bool {
        self.0.merges_on_other_instances()
    }

    async fn hand_out_merge(&self, room: MergeRoom) -> Result<Option<Vec<u8>>, BoxError> {
        let merge = self
            .0
            .hand_out_merge(room.max_bytes, room.can_bake, room.current_files)
            .await?;
        Ok(merge.map(|merge| merge.to_bytes()))
    }

    fn merge_needs(&self, merge: &[u8]) -> Result<MergeNeeds, BoxError> {
        let merge = cayenne::HandedOutMerge::from_bytes(self.0.table_name(), merge)?;
        Ok(MergeNeeds {
            claimed_for: self.0.handed_out_merge_claim(merge.input_bytes()),
            bytes: merge.input_bytes(),
            bake: merge.is_bake(),
        })
    }

    fn merge_budget_bytes(&self) -> Option<u64> {
        self.0.merge_budget_bytes()
    }

    async fn run_handed_out_merge(&self, merge: &[u8]) -> Result<Option<Vec<u8>>, BoxError> {
        let merge = cayenne::HandedOutMerge::from_bytes(self.0.table_name(), merge)?;
        let merged = self.0.run_handed_out_merge(merge).await?;
        Ok(merged.map(|merged| merged.to_bytes()))
    }

    async fn commit_handed_out_merge(&self, merged: &[u8]) -> Result<MergeCommitOutcome, BoxError> {
        let merged = match cayenne::MergedSnapshot::from_bytes(self.0.table_name(), merged) {
            Ok(merged) => merged,
            Err(error) => {
                return Ok(MergeCommitOutcome::Refused {
                    reason: error.to_string(),
                });
            }
        };
        Ok(match self.0.commit_handed_out_merge(&merged).await? {
            cayenne::MergeCommitOutcome::Committed => MergeCommitOutcome::Committed,
            cayenne::MergeCommitOutcome::AlreadyCommitted => MergeCommitOutcome::AlreadyCommitted,
            cayenne::MergeCommitOutcome::Overtaken => MergeCommitOutcome::Overtaken,
            cayenne::MergeCommitOutcome::Refused { reason } => {
                MergeCommitOutcome::Refused { reason }
            }
            cayenne::MergeCommitOutcome::NotWriter => MergeCommitOutcome::NotWriter,
        })
    }

    fn is_durable_write_back(&self) -> bool {
        self.0.is_durable_write_back()
    }

    fn ensure_writes_allowed(&self) -> datafusion::error::Result<()> {
        self.0.ensure_writes_allowed()
    }

    fn refused_until_renewal(&self, error: &datafusion::error::DataFusionError) -> bool {
        self.0.refused_until_renewal(error)
    }

    async fn takes_versioned_append(&self) -> bool {
        self.0.takes_versioned_append().await
    }

    async fn prepare_scan_view_for_reads(&self) {
        self.0.prepare_scan_view_for_reads().await;
    }

    fn retire_scan_views(&self) {
        self.0.retire_scan_views();
    }

    async fn follow_committed_revision(&self) -> Result<u64, BoxError> {
        Ok(self.0.follow_committed_revision().await?)
    }

    fn snapshot_needs_in_memory_checkpoint(&self) -> bool {
        self.0.is_cdc_memory_mode() && !self.0.is_memory_resident_mode()
    }

    async fn checkpoint_in_memory_changes(&self) -> Result<(), BoxError> {
        self.0.checkpoint_mem_tier().await?;
        Ok(())
    }

    async fn hold_file_deletions(&self) -> Box<dyn Any + Send> {
        Box::new(self.0.hold_file_deletions().await)
    }

    async fn persist_lookup_index_for_snapshot(&self) -> Box<dyn Any + Send> {
        Box::new(self.0.persist_lookup_index_for_snapshot().await)
    }

    fn pk_column_names(&self) -> Vec<String> {
        self.0.pk_column_names()
    }

    fn table_schema(&self) -> SchemaRef {
        self.0.table_schema()
    }

    async fn evolve_schema(
        &self,
        plan: &WideningPlan,
        source: &dyn AccelerationSource,
    ) -> Result<(), BoxError> {
        // The table stores what the engine makes of each source type: a type it cannot
        // store is mapped, dropped or refused as the dataset says, as when the table was
        // created and as registration evolves it.
        let evolved = transform_schema_for_vortex(
            plan.evolved_schema.as_ref(),
            CayenneAccelerator::get_unsupported_type_action(source),
        )?;
        // The guard on key and partition columns is applied again by the live evolution.
        let context = EvolutionContext {
            constraint_columns: &[],
        };
        match classify(&self.0.table_schema(), &evolved, &context) {
            SchemaEvolution::Identical => Ok(()),
            SchemaEvolution::Widening(plan) => {
                self.0.evolve_schema_live(&plan).await?;
                Ok(())
            }
            SchemaEvolution::Incompatible { reason } => Err(Box::new(DataFusionError::Plan(
                format!("the stored types cannot be widened in place: {reason}"),
            ))),
        }
    }

    fn runtime_env(&self) -> Arc<RuntimeEnv> {
        self.0.runtime_env()
    }

    async fn dirty_key_count(&self) -> Result<i64, BoxError> {
        Ok(self.0.dirty_key_count().await?)
    }

    async fn list_dirty_keys(
        &self,
        limit: usize,
        after: Option<&(i64, Vec<u8>)>,
    ) -> Result<Vec<(Vec<u8>, i64)>, BoxError> {
        Ok(self.0.list_dirty_keys(limit, after).await?)
    }

    fn write_back_commit_signal(&self) -> Arc<tokio::sync::Notify> {
        self.0.write_back_commit_signal()
    }

    fn decode_pk_keys(&self, pk_bytes: &[Vec<u8>]) -> Result<Vec<ArrayRef>, BoxError> {
        Ok(self.0.decode_pk_keys(pk_bytes)?)
    }

    async fn clear_dirty_keys(&self, keys: &[(Vec<u8>, i64)]) -> Result<(), BoxError> {
        Ok(self.0.clear_dirty_keys(keys).await?)
    }

    fn optimizer_table_statistics(&self) -> Option<Statistics> {
        self.0.optimizer_table_statistics()
    }

    fn as_any(&self) -> &dyn Any {
        self
    }

    fn into_any(self: Arc<Self>) -> Arc<dyn Any + Send + Sync> {
        self
    }
}

/// A staged batch's commit as the runtime reports it: the refusals that
/// commit nothing are definite (a batch ahead of its slice's predecessors
/// commits once they have), and any other error leaves the outcome unknown
/// to the sender, which sends the batch again.
fn staged_batch_outcome(
    committed: cayenne::provider::Result<cayenne::provider::StagedCommit>,
) -> Result<PublishOutcome, BoxError> {
    use cayenne::provider::{Error, StagedCommit};
    match committed {
        Ok(StagedCommit::Committed { rows }) => Ok(PublishOutcome::Committed { rows }),
        Ok(StagedCommit::AlreadyCommitted { position }) => {
            Ok(PublishOutcome::AlreadyCommitted { position })
        }
        Err(Error::StagedBatchNotPublisher { .. }) => Ok(PublishOutcome::NotPublisher),
        Err(error @ Error::StagedBatchOutOfOrder { position, .. }) => {
            Ok(PublishOutcome::OutOfOrder {
                position,
                reason: error.to_string(),
            })
        }
        // Definite: refused before any record was sent. The files the batch
        // was staged against changed (a write conflict) or its schema no
        // longer fits, so the sender stages its rows again.
        Err(error @ (Error::StagedBatchConflict { .. } | Error::WriteConflict { .. })) => {
            Ok(PublishOutcome::Conflict {
                reason: error.to_string(),
            })
        }
        Err(
            error @ (Error::StagedAppendUnsupported { .. }
            | Error::StagedBatchRefused { .. }
            | Error::StagedBatchUndecodable { .. }),
        ) => Ok(PublishOutcome::Refused {
            reason: error.to_string(),
        }),
        Err(error) => Err(Box::new(error)),
    }
}

/// A Cayenne dataset's held rows, as a stager holds and releases them.
#[derive(Debug)]
struct Held {
    table: Arc<cayenne::provider::TableHeldRows>,
    writes: cayenne::catalog::DataWriteGate,
    name: String,
}

#[deny(clippy::missing_trait_methods)]
impl HeldRows for Held {
    fn ensure_writes_allowed(&self) -> Result<(), String> {
        if let Some(error) = self.table.read_error() {
            return Err(error);
        }
        if self.writes.allows() {
            Ok(())
        } else {
            Err(self.writes.refusal(&self.name))
        }
    }

    fn inspection_error(&self) -> Option<String> {
        self.table.inspection_error()
    }

    fn acknowledgement_permits(&self) -> Arc<tokio::sync::Semaphore> {
        self.table.rows().acknowledgement_permits()
    }

    fn hold(&self, position: u64, rows: Vec<RecordBatch>) {
        self.table.rows().hold(position, rows);
    }

    fn hold_replayed(&self, position: u64, rows: RetainedBatches) {
        self.table.rows().hold_replayed(position, rows);
    }

    fn release_through(&self, position: u64) {
        self.table.rows().release_through(position);
    }

    fn log_attached(&self) {
        self.table.rows().log_attached();
    }

    fn finish_inspection(&self, error: Option<String>) {
        self.table.finish_inspection(error);
    }

    fn finish_replay(
        &self,
        error: Option<String>,
        verified_through: u64,
        replay_slice: Option<&str>,
    ) {
        self.table
            .finish_replay(error, verified_through, replay_slice);
    }
}

pub struct CayenneStaged(pub CayenneStagedAppend);

#[async_trait]
impl StagedAppend for CayenneStaged {
    fn row_count(&self) -> u64 {
        self.0.row_count()
    }

    async fn commit(self: Box<Self>) -> datafusion::error::Result<u64> {
        self.0.commit().await.map_err(DataFusionError::from)
    }

    async fn rollback(self: Box<Self>) -> datafusion::error::Result<()> {
        self.0.rollback().await.map_err(DataFusionError::from)
    }

    fn as_any(&self) -> &dyn Any {
        self
    }
}

/// Recovers the owned Cayenne table behind a handle this engine created.
fn into_provider(store: Arc<dyn AcceleratedStore>) -> Option<CayenneTableProvider> {
    let store = store.into_any().downcast::<CayenneStore>().ok()?;
    let provider = match Arc::try_unwrap(store) {
        Ok(CayenneStore(provider)) => provider,
        Err(shared) => Arc::clone(&shared.0),
    };
    Some(Arc::try_unwrap(provider).unwrap_or_else(|shared| shared.clone_for_write_operations()))
}

fn not_a_cayenne_table() -> DataFusionError {
    DataFusionError::Internal(
        "a transaction participant is not a Cayenne table, so the transaction cannot cover it"
            .to_string(),
    )
}

pub struct CayenneEngineTransaction(pub CayenneTransaction);

#[async_trait]
impl EngineTransaction for CayenneEngineTransaction {
    async fn register(
        &self,
        store: Arc<dyn AcceleratedStore>,
    ) -> datafusion::error::Result<String> {
        let provider = into_provider(store).ok_or_else(not_a_cayenne_table)?;
        let token = provider.transaction_write_token().await;
        let table_id = provider.table_id().to_string();
        self.0.register(table_id.clone(), token, provider);
        Ok(table_id)
    }

    async fn register_read(
        &self,
        store: Arc<dyn AcceleratedStore>,
    ) -> datafusion::error::Result<()> {
        let provider = into_provider(store).ok_or_else(not_a_cayenne_table)?;
        let table_id = provider.table_id().to_string();
        if !self.0.is_participant(&table_id) {
            let token = provider.transaction_write_token().await;
            self.0.register(table_id, token, provider);
        }
        Ok(())
    }

    fn install(&self, request_context: &runtime_request_context::RequestContext) {
        request_context.insert_extension(self.0.clone());
    }

    async fn commit(&self) -> Result<(), TransactionCommitError> {
        match self.0.commit().await {
            Ok(_summary) => Ok(()),
            Err(cayenne::provider::Error::WriteConflict { table }) => {
                Err(TransactionCommitError::WriteConflict { table })
            }
            Err(e) => Err(TransactionCommitError::Publish(e.to_string())),
        }
    }

    async fn abort(&self) {
        self.0.abort().await;
    }
}

/// [`MetadataSchema`] over a Cayenne catalog schema.
pub struct CayenneMetadataSchema(pub Arc<dyn datafusion::catalog::SchemaProvider>);

impl CayenneMetadataSchema {
    fn schema(&self) -> Option<&cayenne::CayenneSchemaProvider> {
        self.0.downcast_ref::<cayenne::CayenneSchemaProvider>()
    }
}

#[async_trait]
impl data_accelerator_api::MetadataSchema for CayenneMetadataSchema {
    fn table_sync(&self, name: &str) -> Option<Arc<dyn TableProvider>> {
        self.schema()?.table_sync(name)
    }

    async fn selected_table_names(&self) -> Result<Vec<String>, BoxError> {
        let Some(schema) = self.schema() else {
            return Ok(Vec::new());
        };
        let namespace_prefix = format!("{}/", schema.namespace());
        let all_table_names = schema.metadata_catalog().list_table_names().await?;
        Ok(all_table_names
            .into_iter()
            .filter_map(|full_name| {
                let short_name = full_name.strip_prefix(&namespace_prefix)?;
                schema
                    .selects_table(short_name)
                    .then(|| short_name.to_string())
            })
            .collect())
    }

    async fn key_settings(&self, full_name: &str) -> Result<(bool, bool), BoxError> {
        let Some(schema) = self.schema() else {
            return Ok((false, false));
        };
        let metadata = schema.metadata_catalog().get_table(full_name).await?;
        Ok((
            !metadata.primary_key.is_empty(),
            metadata.on_conflict.is_some(),
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use cayenne::provider::Error;

    /// A sender stages its rows again only on a definite conflict, and sends
    /// the same batch again only when the outcome is unknown: a conflict read
    /// as unknown would resend files that may no longer be held, and an
    /// unknown outcome read as a conflict would stage rows that may have
    /// committed a second time.
    #[test]
    fn only_a_refusal_before_the_record_is_a_conflict() {
        let conflict = Error::StagedBatchConflict {
            table: "t".to_string(),
            rows: 2,
            reason: "its files' statistics are not for the dataset's current schema".to_string(),
        };
        assert!(matches!(
            staged_batch_outcome(Err(conflict)),
            Ok(PublishOutcome::Conflict { reason }) if reason.contains("current schema")
        ));
        assert!(matches!(
            staged_batch_outcome(Err(Error::WriteConflict {
                table: "t".to_string()
            })),
            Ok(PublishOutcome::Conflict { .. })
        ));
        assert!(matches!(
            staged_batch_outcome(Err(Error::StagedBatchRefused {
                table: "t".to_string(),
                rows: 2,
                reason: "its file 'a' is already part of the dataset".to_string(),
            })),
            Ok(PublishOutcome::Refused { .. })
        ));
        assert!(
            staged_batch_outcome(Err(Error::StagedCommitStopped {
                table: "t".to_string()
            }))
            .is_err(),
            "a commit that stopped mid-way leaves its outcome unknown"
        );
    }
}
