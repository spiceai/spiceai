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

use arrow::array::ArrayRef;
use arrow_schema::SchemaRef;
use arrow_tools::schema_evolution::{EvolutionContext, SchemaEvolution, WideningPlan, classify};
use async_trait::async_trait;
use cayenne::CayenneTransaction;
use cayenne::catalog::CatalogError;
use cayenne::{CayenneStagedAppend, CayenneTableProvider, transform_schema_for_vortex};
use data_accelerator_api::store::BoxError;
use data_accelerator_api::{
    AcceleratedStore, AccelerationSource, EngineTransaction, MergeCommitOutcome, PublishOutcome,
    StageBatchAs, StagedAppend, StagedBatch, StagedBatchForm, StagedRowsBound,
    TransactionCommitError,
};
use datafusion::catalog::TableProvider;
use datafusion::common::Statistics;
use datafusion::error::DataFusionError;
use datafusion::execution::SendableRecordBatchStream;
use datafusion::execution::runtime_env::RuntimeEnv;
use runtime_acceleration::{error_causes, is_transient_object_store_failure};
use vortex_datafusion::FileUploadError;

use crate::CayenneAccelerator;

/// Whether `error` stopped a write to a Cayenne table before it committed, for a cause
/// that can pass. Only the table's own storage counts: the source may read an object
/// store too, and its errors are classified where the source is read.
fn is_interrupted_write(error: &DataFusionError) -> bool {
    error_causes(error).any(|cause| match cause.downcast_ref::<CatalogError>() {
        Some(CatalogError::WriteStopped { .. }) => true,
        Some(CatalogError::NotSaved { source, .. }) => can_pass(source.as_ref()),
        Some(
            CatalogError::LocationUnreachable { source, .. } | CatalogError::ObjectStore { source },
        ) => can_pass(source),
        Some(CatalogError::InvalidOperationCausedBy { source }) => {
            source.is::<object_store::Error>() && can_pass(source.as_ref())
        }
        Some(_) => false,
        None => {
            use cayenne::provider::Error;
            cause.is::<FileUploadError>() && can_pass(cause)
                || match cause.downcast_ref::<Error>() {
                    Some(Error::IndexNotUploaded { source, .. }) => can_pass(source.as_ref()),
                    // A deletion vector's upload.
                    Some(Error::IoError { source }) => can_pass(source),
                    _ => false,
                }
        }
    })
}

/// Whether `error` is a request to a remote store that got no whole answer, or an answer
/// that sending it again can change. A local disk's failure is neither.
fn can_pass(error: &(dyn std::error::Error + 'static)) -> bool {
    use object_store::RetryError;
    use object_store::client::{HttpError, HttpErrorKind};

    if !is_transient_object_store_failure(error) {
        return false;
    }
    let answered = error_causes(error)
        .filter_map(|cause| cause.downcast_ref::<RetryError>())
        .find_map(|request| Some((request.status()?, request.body().unwrap_or_default())));
    if let Some((status, body)) = answered {
        return match status.as_u16() {
            501 => false,
            408 | 429 | 500.. => true,
            // S3 also reports a passing failure in the body of a 400 or a 200.
            _ => body
                .split_once("<Code>")
                .and_then(|(_, rest)| rest.split_once("</Code>"))
                .is_some_and(|(code, _)| {
                    matches!(
                        code.trim(),
                        "InternalError" | "SlowDown" | "ServiceUnavailable" | "RequestTimeout"
                    )
                }),
        };
    }
    error_causes(error)
        .filter_map(|cause| cause.downcast_ref::<HttpError>())
        .any(|request| {
            matches!(
                request.kind(),
                HttpErrorKind::Connect
                    | HttpErrorKind::Request
                    | HttpErrorKind::Timeout
                    | HttpErrorKind::Interrupted
            )
        })
}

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
    ) -> Result<StagedBatch, BoxError> {
        let batch = self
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

    async fn hand_out_merge(&self) -> Result<Option<Vec<u8>>, BoxError> {
        Ok(self.0.hand_out_merge().await?.map(|merge| merge.to_bytes()))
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

    fn overwrite_interrupted(&self, error: &DataFusionError) -> bool {
        self.0.may_write_again() && is_interrupted_write(error)
    }

    async fn takes_versioned_append(&self) -> bool {
        self.0.takes_versioned_append().await
    }

    async fn prepare_scan_view_for_reads(&self) {
        self.0.prepare_scan_view_for_reads().await;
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

#[cfg(test)]
mod interrupted_write_tests {
    use super::*;

    fn catalog(error: CatalogError) -> DataFusionError {
        DataFusionError::External(Box::new(error))
    }

    fn not_saved(source: object_store::Error) -> DataFusionError {
        catalog(CatalogError::NotSaved {
            message: "not saved".to_string(),
            source: Arc::new(source),
        })
    }

    fn index_not_uploaded(source: object_store::Error) -> cayenne::provider::Error {
        cayenne::provider::Error::IndexNotUploaded {
            operation: "write an index",
            table: "t".to_string(),
            source: Box::new(source),
        }
    }

    /// An S3 store that answers every request with `answer` and closes the connection.
    async fn store_answering(answer: String) -> object_store::aws::AmazonS3 {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("a free port");
        let address = listener.local_addr().expect("the listener's address");
        tokio::spawn(async move {
            while let Ok((mut stream, _)) = listener.accept().await {
                let mut request = [0; 8192];
                let _ = stream.read(&mut request).await;
                let _ = stream.write_all(answer.as_bytes()).await;
                let _ = stream.shutdown().await;
            }
        });
        object_store::aws::AmazonS3Builder::new()
            .with_bucket_name("b")
            .with_region("us-east-1")
            .with_endpoint(format!("http://{address}"))
            .with_allow_http(true)
            .with_access_key_id("k")
            .with_secret_access_key("s")
            .with_retry(object_store::RetryConfig {
                max_retries: 0,
                ..Default::default()
            })
            .build()
            .expect("a store")
    }

    /// The error of an upload that the store answers with `status` and `body`.
    async fn answered(status: &str, body: &str) -> object_store::Error {
        use object_store::ObjectStoreExt;

        store_answering(format!(
            "HTTP/1.1 {status}\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
            body.len()
        ))
        .await
        .put(&object_store::path::Path::from("p"), "x".into())
        .await
        .expect_err("the store answers with an error")
    }

    async fn unavailable() -> object_store::Error {
        answered("503 Service Unavailable", "").await
    }

    #[tokio::test]
    async fn a_request_the_store_refuses_is_not_an_interruption() {
        for (status, body, interrupted) in [
            ("503 Service Unavailable", "", true),
            ("500 Internal Server Error", "", true),
            ("429 Too Many Requests", "", true),
            (
                "400 Bad Request",
                "<Error><Code>RequestTimeout</Code></Error>",
                true,
            ),
            (
                "400 Bad Request",
                "<Error><Code>InvalidRequest</Code></Error>",
                false,
            ),
            (
                "400 Bad Request",
                "<Error><Code> RequestTimeout </Code></Error>",
                true,
            ),
            ("413 Content Too Large", "", false),
            ("501 Not Implemented", "", false),
            ("403 Forbidden", "", false),
        ] {
            let error = answered(status, body).await;
            let text = error.to_string();
            assert!(text.contains(&status[..3]), "{status}: {text}");
            assert_eq!(
                is_interrupted_write(&not_saved(error)),
                interrupted,
                "{status} {body}"
            );
        }
    }

    #[tokio::test]
    async fn a_failure_reported_with_a_200_is_judged_by_its_code() {
        use object_store::ObjectStoreExt;

        for (code, interrupted) in [("SlowDown", true), ("AccessDenied", false)] {
            let body = format!("<Error><Code>{code}</Code></Error>");
            let path = object_store::path::Path::from("p");
            let error = store_answering(format!(
                "HTTP/1.1 200 OK\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                body.len()
            ))
            .await
            .copy(&path, &path)
            .await
            .expect_err("the body is an error");
            assert!(error.to_string().contains(code), "{code}: {error}");
            assert_eq!(
                is_interrupted_write(&not_saved(error)),
                interrupted,
                "{code}"
            );
        }
    }

    #[tokio::test]
    async fn an_answer_that_is_cut_off_is_an_interruption() {
        use object_store::ObjectStoreExt;

        let error = store_answering(
            "HTTP/1.1 200 OK\r\ncontent-length: 100\r\nconnection: close\r\n\r\n<Init".to_string(),
        )
        .await
        .put_multipart(&object_store::path::Path::from("p"))
        .await
        .expect_err("the answer ends early");
        assert!(
            !error_causes(&error).any(<dyn std::error::Error>::is::<object_store::RetryError>),
            "the request itself succeeded: {error:?}"
        );
        assert!(is_interrupted_write(&not_saved(error)));
    }

    #[tokio::test]
    async fn a_request_with_no_answer_is_an_interruption() {
        use object_store::ObjectStoreExt;

        let error = store_answering(String::new())
            .await
            .put(&object_store::path::Path::from("p"), "x".into())
            .await
            .expect_err("the connection closes unanswered");
        assert!(is_interrupted_write(&not_saved(error)));
    }

    #[tokio::test]
    async fn a_redirect_to_nowhere_is_not_an_interruption() {
        let error = answered("301 Moved Permanently", "").await;
        assert!(!is_interrupted_write(&not_saved(error)));
    }

    #[tokio::test]
    async fn a_local_disk_failure_is_not_an_interruption() {
        use object_store::ObjectStoreExt;

        let dir = tempfile::tempdir().expect("a directory");
        std::fs::write(dir.path().join("file"), "x").expect("a file");
        let error = object_store::local::LocalFileSystem::new_with_prefix(dir.path())
            .expect("a store")
            .put(&object_store::path::Path::from("file/p"), "x".into())
            .await
            .expect_err("a file is not a directory");
        assert!(
            is_transient_object_store_failure(&error),
            "the store reports it as a generic error: {error:?}"
        );
        assert!(!is_interrupted_write(&not_saved(error)));
    }

    #[tokio::test]
    async fn only_a_passing_failure_of_the_tables_own_storage_is_an_interruption() {
        for (description, error, interrupted) in [
            ("commit not saved", not_saved(unavailable().await), true),
            (
                "write stopped by a late lease",
                catalog(CatalogError::WriteStopped {
                    message: "stopped".to_string(),
                }),
                true,
            ),
            (
                "statistics not uploaded",
                catalog(CatalogError::InvalidOperationCausedBy {
                    source: Box::new(unavailable().await),
                }),
                true,
            ),
            (
                "an invalid change that names a store error further down",
                catalog(CatalogError::InvalidOperationCausedBy {
                    source: Box::new(DataFusionError::ObjectStore(Box::new(unavailable().await))),
                }),
                false,
            ),
            (
                "lookup index not uploaded",
                catalog(CatalogError::InvalidOperation {
                    message: "index".to_string(),
                    source: Box::new(index_not_uploaded(unavailable().await)),
                }),
                true,
            ),
            (
                "full-text index not uploaded",
                index_not_uploaded(unavailable().await).into(),
                true,
            ),
            (
                "deletion vector not uploaded",
                cayenne::provider::Error::IoError {
                    source: std::io::Error::other(unavailable().await),
                }
                .into(),
                true,
            ),
            (
                "deletion vector not written to a full disk",
                cayenne::provider::Error::IoError {
                    source: std::io::ErrorKind::StorageFull.into(),
                }
                .into(),
                false,
            ),
            (
                "any other refused change",
                catalog(CatalogError::InvalidOperationNoSource {
                    message: "refused".to_string(),
                }),
                false,
            ),
            (
                "a store the source reads",
                DataFusionError::ObjectStore(Box::new(unavailable().await)),
                false,
            ),
        ] {
            assert_eq!(is_interrupted_write(&error), interrupted, "{description}");
        }
    }
}
