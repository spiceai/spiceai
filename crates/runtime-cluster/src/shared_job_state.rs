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

//! An object-store backed [`JobState`] implementation.
//!
//! Job execution graphs are persisted to shared object storage so that any
//! scheduler in the cluster can read a job's status and, if the owning
//! scheduler is lost, take ownership and resume driving it to completion.
//!
//! Ownership follows [`object_store_occ::lease`]: the owner is an id the
//! owning scheduler takes when it starts, so no two scheduler runs share it,
//! and `epoch` is the generation it owns the job under. Every ownership
//! transfer takes the next generation, and every save checks both the owner and
//! the generation the saver acquired the job under, so a scheduler that is
//! presumed dead but later resurfaces, or a save begun under an earlier
//! generation, is refused.
//!
//! Every write is conditional. Metadata writes are bound to the version they
//! were computed from. A graph write lands only over the graph its owner last
//! wrote or loaded; when another scheduler wrote the graph since, the write is
//! retried only while the writer still owns the job at the same epoch.

use std::collections::HashSet;
use std::sync::Arc;

use async_trait::async_trait;
use dashmap::DashMap;
use datafusion::execution::context::SessionContext;
use datafusion::prelude::SessionConfig;
use datafusion_proto::logical_plan::AsLogicalPlan;
use datafusion_proto::physical_plan::AsExecutionPlan;
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt, UpdateVersion};
use object_store_occ::{
    Attempt, Change, ConflictRetry, Expected, InsertResult, ModifyError, RetryOnConflictError,
    UpdateResult, conditional_put, retry_on_conflict,
};
use prost::Message;
use serde::{Deserialize, Serialize};
use tokio::sync::mpsc::error::TrySendError;
use uuid::Uuid;

use ballista_core::JobId;
use ballista_core::error::{BallistaError, Result};
use ballista_core::serde::BallistaCodec;
use ballista_core::serde::protobuf::{JobStatus, job_status::Status};
use ballista_core::{ConfigProducer, JobStatusSubscriber};
use ballista_scheduler::cluster::event::ClusterEventSender;
use ballista_scheduler::cluster::{JobState, JobStateEvent, JobStateEventStream};
use ballista_scheduler::scheduler_server::SessionBuilder;
use ballista_scheduler::state::execution_graph::{
    ExecutionGraphBox, execution_graph_from_bytes, execution_graph_to_bytes,
};
use ballista_scheduler::state::session_manager::create_datafusion_context;

fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX))
}

/// Persisted, shared metadata for a single job. The execution graph itself is
/// stored separately as an opaque blob; this document is the small,
/// compare-and-set governed record of status and ownership.
#[derive(Clone, Serialize, Deserialize)]
struct JobMetadata {
    job_id: String,
    job_name: String,
    session_id: String,
    owner_instance_id: Option<Uuid>,
    epoch: u64,
    queued_at: u64,
    updated_at: u64,
    /// Encoded [`JobStatus`] protobuf — the source of truth for `get_job_status`.
    status: Vec<u8>,
}

impl JobMetadata {
    fn job_status(&self) -> Result<JobStatus> {
        JobStatus::decode(self.status.as_slice()).map_err(|e| {
            BallistaError::Internal(format!("failed to decode persisted job status: {e}"))
        })
    }

    fn is_terminal(&self) -> bool {
        match self.job_status() {
            Ok(status) => matches!(
                status.status,
                Some(Status::Successful(_) | Status::Failed(_))
            ),
            // A corrupt/undecodable status must not be treated as resumable: report
            // it as terminal so schedulers refuse to take over and drive a job whose
            // recovery state we cannot trust.
            Err(e) => {
                tracing::warn!(
                    "job {} has an undecodable persisted status ({e}); treating as terminal to prevent takeover",
                    self.job_id
                );
                true
            }
        }
    }
}

#[derive(Clone)]
struct LocalJob {
    status: JobStatus,
    subscriber: Option<JobStatusSubscriber>,
    /// The generation (`epoch`) this scheduler owns the job under.
    generation: u64,
}

impl LocalJob {
    fn notify(&self, status: JobStatus) {
        if let Some(subscriber) = &self.subscriber
            && matches!(subscriber.try_send(status), Err(TrySendError::Full(_)))
        {
            tracing::error!(
                "job notification subscriber for {} is blocked; status update dropped",
                self.status.job_id
            );
        }
    }
}

type MetaStore = object_store_occ::ObjectState<JobMetadata>;

pub struct SharedJobState<T: 'static + AsLogicalPlan, U: 'static + AsExecutionPlan> {
    owner_instance_id: Uuid,
    /// Advertise address, used only as the human-readable owner in events.
    scheduler: String,
    store: Arc<dyn ObjectStore>,
    graph_prefix: String,
    meta: MetaStore,
    codec: BallistaCodec<T, U>,
    session_builder: SessionBuilder,
    config_producer: ConfigProducer,
    event_sender: ClusterEventSender<JobStateEvent>,
    /// Pre-planning jobs awaiting their execution graph. Local and transient.
    queued_jobs: DashMap<String, (String, u64)>,
    /// Locally driven jobs, retained for fast status reads and subscriber delivery.
    local_jobs: DashMap<String, LocalJob>,
    /// The version of each locally driven job's graph that this scheduler last
    /// wrote or loaded, and the generation it held the job under: the
    /// condition of its next graph write under that generation.
    graph_versions: DashMap<String, (u64, UpdateVersion)>,
}

impl<T: 'static + AsLogicalPlan, U: 'static + AsExecutionPlan> SharedJobState<T, U> {
    #[must_use]
    pub fn new(
        scheduler: impl Into<String>,
        store: Arc<dyn ObjectStore>,
        base_prefix: impl Into<String>,
        codec: BallistaCodec<T, U>,
        session_builder: SessionBuilder,
        config_producer: ConfigProducer,
    ) -> Self {
        let base = base_prefix.into();
        let base = base.trim_end_matches('/').to_string();
        let meta = object_store_occ::ObjectState::new(Arc::clone(&store))
            .with_prefix(format!("{base}/scheduler/meta/"));
        Self {
            owner_instance_id: Uuid::now_v7(),
            scheduler: scheduler.into(),
            store,
            graph_prefix: format!("{base}/scheduler/graph"),
            meta,
            codec,
            session_builder,
            config_producer,
            event_sender: ClusterEventSender::new(100),
            queued_jobs: DashMap::new(),
            local_jobs: DashMap::new(),
            graph_versions: DashMap::new(),
        }
    }

    fn graph_path(&self, job_id: &str) -> Path {
        Path::from(format!("{}/{job_id}", self.graph_prefix))
    }

    /// Writes `bytes` as the job's graph if the graph is in the `expected`
    /// state. Returns the version written, or `None` when another writer
    /// changed the graph first.
    async fn write_graph(
        &self,
        job_id: &str,
        bytes: &[u8],
        expected: &Expected,
    ) -> Result<Option<UpdateVersion>> {
        match conditional_put(
            self.store.as_ref(),
            &self.graph_path(job_id),
            bytes.to_vec().into(),
            expected,
        )
        .await
        {
            Ok(result) => Ok(Some(UpdateVersion::from(result))),
            Err(err) if err.is_conflict() => Ok(None),
            Err(e) => Err(BallistaError::Internal(format!(
                "failed to persist job graph: {e}"
            ))),
        }
    }

    /// The version of the job's graph as stored now, as a write condition.
    async fn stored_graph_version(&self, job_id: &str) -> Result<Expected> {
        match self.store.head(&self.graph_path(job_id)).await {
            Ok(meta) => Expected::at_version(UpdateVersion {
                e_tag: meta.e_tag,
                version: meta.version,
            })
            .ok_or_else(|| {
                BallistaError::Internal(format!(
                    "the object store reported no version for the graph of job {job_id}, so it cannot be written conditionally"
                ))
            }),
            Err(object_store::Error::NotFound { .. }) => Ok(Expected::Absent),
            Err(e) => Err(BallistaError::Internal(format!(
                "failed to read job graph: {e}"
            ))),
        }
    }

    /// The job's graph as stored now, as a write condition, or `None` when the
    /// job has a new owner.
    ///
    /// The graph is read before the metadata: a new owner records its claim
    /// before it saves a graph, so a graph it saved is never seen without its
    /// claim.
    async fn owned_graph_version(&self, job_id: &str, epoch: u64) -> Result<Option<Expected>> {
        let stored = self.stored_graph_version(job_id).await?;
        let owned = self
            .meta
            .get(job_id)
            .await
            .map_err(|e| BallistaError::Internal(format!("failed to read job meta: {e}")))?
            .is_some_and(|meta| {
                meta.owner_instance_id == Some(self.owner_instance_id) && meta.epoch == epoch
            });
        Ok(owned.then_some(stored))
    }

    /// Persists the graph of a job this scheduler owns at `epoch`.
    ///
    /// The write is conditional on the graph this scheduler last wrote or
    /// loaded under `epoch`. Without one, or after another writer changed the graph, it is
    /// conditional on the graph as stored now and made only while this
    /// scheduler still owns the job at `epoch`. Returns `false` when the job
    /// has a new owner, which keeps its own graph.
    async fn put_graph(&self, job_id: &str, graph: &ExecutionGraphBox, epoch: u64) -> Result<bool> {
        let bytes = execution_graph_to_bytes(graph.as_ref(), &self.codec)?;
        let written = retry_on_conflict(&ConflictRetry::default(), || async {
            let recorded = self
                .graph_versions
                .get(job_id)
                .filter(|recorded| recorded.0 == epoch)
                .map(|recorded| recorded.1.clone());
            let expected = match recorded.and_then(Expected::at_version) {
                Some(expected) => expected,
                None => match self.owned_graph_version(job_id, epoch).await? {
                    Some(expected) => expected,
                    None => return Ok(Attempt::Done(false)),
                },
            };
            if let Some(version) = self.write_graph(job_id, &bytes, &expected).await? {
                self.graph_versions
                    .insert(job_id.to_string(), (epoch, version));
                return Ok(Attempt::Done(true));
            }
            self.graph_versions
                .remove_if(job_id, |_, recorded| recorded.0 == epoch);
            Ok(Attempt::Conflict)
        })
        .await;
        match written {
            Ok(written) => Ok(written),
            Err(RetryOnConflictError::ConflictsExhausted { attempts }) => {
                Err(BallistaError::Internal(format!(
                    "failed to persist the graph of job {job_id}: another writer changed it before each of {attempts} attempts"
                )))
            }
            Err(RetryOnConflictError::Failed(e)) => Err(e),
        }
    }

    /// Reads the job's graph and the version it was stored at.
    async fn load_graph(
        &self,
        job_id: &str,
        meta: &JobMetadata,
    ) -> Result<(ExecutionGraphBox, UpdateVersion)> {
        let result = self
            .store
            .get(&self.graph_path(job_id))
            .await
            .map_err(|e| BallistaError::Internal(format!("failed to read job graph: {e}")))?;
        let version = UpdateVersion {
            e_tag: result.meta.e_tag.clone(),
            version: result.meta.version.clone(),
        };
        let bytes = result
            .bytes()
            .await
            .map_err(|e| BallistaError::Internal(format!("failed to read job graph: {e}")))?;
        let ctx = self.session_context(&meta.session_id)?;
        Ok((
            execution_graph_from_bytes(&bytes, &self.codec, ctx.as_ref())?,
            version,
        ))
    }

    /// Deletes the metadata of a submission whose graph could not be written,
    /// unless another scheduler has claimed the job since.
    async fn roll_back_submission(&self, job_id: &str) {
        match self.meta.get(job_id).await {
            Ok(Some(meta))
                if meta.owner_instance_id == Some(self.owner_instance_id) && meta.epoch == 0 =>
            {
                if let Err(cleanup) = self.meta.delete(job_id).await {
                    tracing::warn!(
                        "failed to roll back job meta for {job_id} after graph write failed: {cleanup}"
                    );
                }
            }
            Ok(_) => {}
            Err(cleanup) => {
                tracing::warn!(
                    "failed to roll back job meta for {job_id} after graph write failed: {cleanup}"
                );
            }
        }
    }

    /// Stops driving a job locally.
    fn forget_local(&self, job_id: &str) -> Option<LocalJob> {
        self.graph_versions.remove(job_id);
        self.local_jobs.remove(job_id).map(|(_, local)| local)
    }

    /// Stops driving a job locally if this scheduler still holds it under
    /// `generation`; a later generation it acquired since keeps running.
    fn forget_generation(&self, job_id: &str, generation: u64) {
        if self
            .local_jobs
            .remove_if(job_id, |_, local| local.generation == generation)
            .is_some()
        {
            self.graph_versions.remove(job_id);
        }
    }

    fn session_context(&self, session_id: &str) -> Result<Arc<SessionContext>> {
        let config = (self.config_producer)();
        let ctx = create_datafusion_context(&config, Arc::clone(&self.session_builder))?;
        self.event_sender.send(&JobStateEvent::SessionAccessed {
            session_id: session_id.to_string(),
        });
        Ok(ctx)
    }

    fn metadata(
        job_id: &str,
        status: &JobStatus,
        owner: Option<Uuid>,
        epoch: u64,
        queued_at: u64,
    ) -> JobMetadata {
        JobMetadata {
            job_id: job_id.to_string(),
            job_name: status.job_name.clone(),
            session_id: String::new(),
            owner_instance_id: owner,
            epoch,
            queued_at,
            updated_at: now_ms(),
            status: status.encode_to_vec(),
        }
    }
}

#[async_trait]
impl<T: 'static + AsLogicalPlan, U: 'static + AsExecutionPlan> JobState for SharedJobState<T, U> {
    fn accept_job(&self, job_id: &JobId, job_name: &str, queued_at: u64) -> Result<()> {
        self.queued_jobs
            .insert(job_id.to_string(), (job_name.to_string(), queued_at));
        Ok(())
    }

    fn pending_job_number(&self) -> usize {
        self.queued_jobs.len()
    }

    async fn submit_job(
        &self,
        job_id: JobId,
        graph: &ExecutionGraphBox,
        subscriber: Option<JobStatusSubscriber>,
    ) -> Result<()> {
        let Some((_, (_, queued_at))) = self.queued_jobs.remove(job_id.as_str()) else {
            return Err(BallistaError::Internal(format!(
                "failed to submit job {job_id}, not found in queued jobs"
            )));
        };

        let status = graph.status().clone();

        // Claim ownership via OCC *before* writing the graph blob. Writing the
        // graph first would overwrite an existing owner's graph for the same
        // job_id on a metadata conflict, corrupting their recovery state.
        let mut meta = Self::metadata(
            job_id.as_str(),
            &status,
            Some(self.owner_instance_id),
            0,
            queued_at,
        );
        meta.session_id = graph.session_id().to_string();
        let inserted = self
            .meta
            .insert(job_id.as_str(), &meta)
            .await
            .map_err(|e| BallistaError::Internal(format!("failed to persist job meta: {e}")))?;
        if inserted == InsertResult::AlreadyExists {
            return Err(BallistaError::Internal(format!(
                "failed to submit job {job_id}, meta already owned"
            )));
        }
        // With the claim in place, persist the graph, over any graph a removed
        // job with this id left behind. If that fails, best-effort roll back the
        // metadata so other schedulers never observe meta pointing at a missing
        // graph.
        match self.put_graph(job_id.as_str(), graph, 0).await {
            Ok(true) => {}
            Ok(false) => {
                // The metadata is the claim of the scheduler that took the job
                // over, so it stays.
                return Err(BallistaError::Internal(format!(
                    "failed to submit job {job_id}, another scheduler took it over"
                )));
            }
            Err(e) => {
                self.roll_back_submission(job_id.as_str()).await;
                return Err(e);
            }
        }

        self.local_jobs.insert(
            job_id.to_string(),
            LocalJob {
                status,
                subscriber,
                generation: 0,
            },
        );
        self.event_sender.send(&JobStateEvent::JobAcquired {
            job_id,
            owner: self.scheduler.clone(),
        });
        Ok(())
    }

    async fn get_job_status(&self, job_id: &JobId) -> Result<Option<JobStatus>> {
        if let Some((job_name, queued_at)) = self.queued_jobs.get(job_id.as_str()).as_deref() {
            return Ok(Some(JobStatus {
                job_id: job_id.to_string(),
                job_name: job_name.clone(),
                status: Some(Status::Queued(ballista_core::serde::protobuf::QueuedJob {
                    queued_at: *queued_at,
                })),
            }));
        }
        if let Some(local) = self.local_jobs.get(job_id.as_str()) {
            return Ok(Some(local.status.clone()));
        }
        match self
            .meta
            .get(job_id.as_str())
            .await
            .map_err(|e| BallistaError::Internal(format!("failed to read job meta: {e}")))?
        {
            Some(meta) => Ok(Some(meta.job_status()?)),
            None => Ok(None),
        }
    }

    async fn get_execution_graph(&self, job_id: &JobId) -> Result<Option<ExecutionGraphBox>> {
        let Some(meta) = self
            .meta
            .get(job_id.as_str())
            .await
            .map_err(|e| BallistaError::Internal(format!("failed to read job meta: {e}")))?
        else {
            return Ok(None);
        };
        Ok(Some(self.load_graph(job_id.as_str(), &meta).await?.0))
    }

    async fn save_job(&self, job_id: &JobId, graph: &ExecutionGraphBox) -> Result<()> {
        let status = graph.status().clone();
        let Some(generation) = self
            .local_jobs
            .get(job_id.as_str())
            .map(|local| local.generation)
        else {
            tracing::debug!("job {job_id} is not driven by this scheduler; not saving it");
            return Ok(());
        };

        // Compare-and-set the ownership metadata before persisting the graph. A
        // scheduler that has lost ownership, or that acquired the job again since
        // this save began, must not touch shared state under the generation it
        // no longer holds: it drops that local entry so reads fall through to
        // the current owner's status.
        let owned = self
            .meta
            .modify(
                job_id.as_str(),
                &ConflictRetry::default(),
                |current| -> Result<Change<JobMetadata, std::result::Result<u64, u64>>> {
                    let Some(current) = current else {
                        return Err(BallistaError::Internal(format!(
                            "job {job_id} metadata no longer exists; cannot persist state"
                        )));
                    };
                    if current.owner_instance_id != Some(self.owner_instance_id)
                        || current.epoch != generation
                    {
                        return Ok(Change::Keep(Err(current.epoch)));
                    }
                    let mut meta = Self::metadata(
                        job_id.as_str(),
                        &status,
                        Some(self.owner_instance_id),
                        current.epoch,
                        current.queued_at,
                    );
                    meta.session_id = current.session_id;
                    Ok(Change::Write(meta, Ok(current.epoch)))
                },
            )
            .await;
        let epoch = match owned {
            Ok(Ok(epoch)) => epoch,
            Ok(Err(owner_epoch)) => {
                tracing::warn!(
                    "job {job_id} owned by another scheduler (epoch {owner_epoch}); yielding"
                );
                self.forget_generation(job_id.as_str(), generation);
                return Ok(());
            }
            Err(ModifyError::Rejected(e)) => {
                self.forget_generation(job_id.as_str(), generation);
                return Err(e);
            }
            Err(e) => {
                return Err(BallistaError::Internal(format!(
                    "failed to persist job meta: {e}"
                )));
            }
        };
        if !self.put_graph(job_id.as_str(), graph, epoch).await? {
            tracing::warn!(
                "job {job_id} was taken over by another scheduler while its graph was being saved; yielding"
            );
            self.forget_generation(job_id.as_str(), generation);
            return Ok(());
        }

        let terminal = matches!(
            status.status,
            Some(Status::Successful(_) | Status::Failed(_))
        );
        if terminal {
            if let Some(local) = self.forget_local(job_id.as_str()) {
                local.notify(status.clone());
            }
        } else if let Some(mut local) = self.local_jobs.get_mut(job_id.as_str()) {
            local.status = status.clone();
            local.notify(status.clone());
        }

        self.event_sender.send(&JobStateEvent::JobUpdated {
            job_id: job_id.clone(),
            status,
        });
        Ok(())
    }

    async fn try_acquire_job(&self, job_id: &JobId) -> Result<Option<ExecutionGraphBox>> {
        let Some((meta, version)) = self
            .meta
            .get_with_version(job_id.as_str())
            .await
            .map_err(|e| BallistaError::Internal(format!("failed to read job meta: {e}")))?
        else {
            // Recovery has already claimed the async query. Reporting absence
            // makes that query wait for a scheduler job that was never saved.
            return Err(BallistaError::Internal(format!(
                "Failed to resume query '{id}': its scheduler stopped before the query was saved. Resubmit the query.",
                id = job_id.as_str()
            )));
        };
        if meta.is_terminal() {
            return Ok(None);
        }
        if meta.owner_instance_id == Some(self.owner_instance_id) {
            return Ok(None);
        }

        let mut claimed = meta.clone();
        claimed.owner_instance_id = Some(self.owner_instance_id);
        claimed.epoch = object_store_occ::lease::next_generation(meta.epoch);
        claimed.updated_at = now_ms();
        // The claim lands only over the metadata it was decided on. Another
        // scheduler won the claim (Conflict), or the job's metadata was removed
        // under us (NotFound) — either way we don't own it.
        if !matches!(
            self.meta
                .update_with_version(job_id.as_str(), &claimed, version)
                .await
                .map_err(|e| BallistaError::Internal(format!("failed to acquire job: {e}")))?,
            UpdateResult::Ok
        ) {
            return Ok(None);
        }

        let (graph, graph_version) = self.load_graph(job_id.as_str(), &claimed).await?;
        self.graph_versions
            .insert(job_id.to_string(), (claimed.epoch, graph_version));
        self.local_jobs.insert(
            job_id.to_string(),
            LocalJob {
                status: graph.status().clone(),
                subscriber: None,
                generation: claimed.epoch,
            },
        );
        self.event_sender.send(&JobStateEvent::JobAcquired {
            job_id: job_id.clone(),
            owner: self.scheduler.clone(),
        });
        Ok(Some(graph))
    }

    async fn job_state_events(&self) -> Result<JobStateEventStream> {
        Ok(Box::pin(self.event_sender.subscribe()))
    }

    async fn remove_job(&self, job_id: &JobId) -> Result<()> {
        self.forget_local(job_id.as_str());
        self.queued_jobs.remove(job_id.as_str());
        // Delete metadata first, and only delete the graph if that succeeds.
        // `ObjectState::delete` treats NotFound as success, so an error here is a
        // real object-store failure: keep the graph so meta still points at a
        // valid blob rather than dangling to a missing graph. (A graph-delete
        // failure afterwards is then only a storage leak, not a correctness bug.)
        if let Err(e) = self.meta.delete(job_id.as_str()).await {
            tracing::warn!("failed to delete job meta for {job_id}; keeping graph: {e}");
            return Ok(());
        }
        if let Err(e) = self.store.delete(&self.graph_path(job_id.as_str())).await
            && !matches!(e, object_store::Error::NotFound { .. })
        {
            tracing::warn!("failed to delete job graph for {job_id}: {e}");
        }
        Ok(())
    }

    async fn get_jobs(&self) -> Result<HashSet<JobId>> {
        let keys = self
            .meta
            .list_keys()
            .await
            .map_err(|e| BallistaError::Internal(format!("failed to list jobs: {e}")))?;
        Ok(keys.into_iter().map(JobId::from).collect())
    }

    async fn get_all_jobs(&self) -> Result<HashSet<JobId>> {
        let mut all_jobs: HashSet<JobId> = self
            .queued_jobs
            .iter()
            .map(|pair| JobId::from(pair.key().as_str()))
            .collect();
        all_jobs.extend(
            self.local_jobs
                .iter()
                .map(|pair| JobId::from(pair.key().as_str())),
        );
        let keys = self
            .meta
            .list_keys()
            .await
            .map_err(|e| BallistaError::Internal(format!("failed to list jobs: {e}")))?;
        all_jobs.extend(keys.into_iter().map(JobId::from));
        Ok(all_jobs)
    }

    async fn fail_unscheduled_job(&self, job_id: &JobId, reason: String) -> Result<()> {
        let Some((_, (job_name, queued_at))) = self.queued_jobs.remove(job_id.as_str()) else {
            return Err(BallistaError::Internal(format!(
                "could not fail unscheduled job {job_id}, not found in queued jobs"
            )));
        };
        let status = JobStatus {
            job_id: job_id.to_string(),
            job_name,
            status: Some(Status::Failed(ballista_core::serde::protobuf::FailedJob {
                error: reason,
                queued_at,
                started_at: 0,
                ended_at: now_ms(),
            })),
        };
        let mut meta = Self::metadata(
            job_id.as_str(),
            &status,
            Some(self.owner_instance_id),
            0,
            queued_at,
        );
        meta.session_id = String::new();
        match self.meta.insert(job_id.as_str(), &meta).await {
            Ok(InsertResult::Ok) => {}
            Ok(InsertResult::AlreadyExists) => {
                tracing::warn!(
                    "job {job_id} already has persisted state; not overwriting it with the failed status of the unscheduled job"
                );
            }
            Err(e) => {
                tracing::warn!("failed to persist failed status for unscheduled job {job_id}: {e}");
            }
        }
        Ok(())
    }

    async fn create_or_update_session(
        &self,
        session_id: &str,
        config: &SessionConfig,
    ) -> Result<Arc<SessionContext>> {
        self.event_sender.send(&JobStateEvent::SessionAccessed {
            session_id: session_id.to_string(),
        });
        Ok(create_datafusion_context(
            config,
            Arc::clone(&self.session_builder),
        )?)
    }

    async fn remove_session(&self, session_id: &str) -> Result<()> {
        self.event_sender.send(&JobStateEvent::SessionRemoved {
            session_id: session_id.to_string(),
        });
        Ok(())
    }

    fn produce_config(&self) -> SessionConfig {
        (self.config_producer)()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use ballista_core::serde::protobuf::{FailedJob, QueuedJob, RunningJob, SuccessfulJob};
    use object_store::memory::InMemory;

    type TestState = SharedJobState<
        datafusion_proto::protobuf::LogicalPlanNode,
        datafusion_proto::protobuf::PhysicalPlanNode,
    >;

    /// A `SharedJobState` backed by an in-memory object store. The codec and
    /// session/config builders are never exercised by these tests (which stay on
    /// the metadata/ownership paths and never `load_graph`), so trivial stubs are
    /// sufficient.
    fn test_state() -> TestState {
        test_state_on(Arc::new(InMemory::new()))
    }

    fn test_state_on(store: Arc<dyn ObjectStore>) -> TestState {
        let config_producer: ConfigProducer = Arc::new(SessionConfig::new);
        let session_builder: SessionBuilder = Arc::new(|_cfg| Ok(SessionContext::new().state()));
        SharedJobState::new(
            "scheduler-test",
            store,
            "",
            BallistaCodec::default(),
            session_builder,
            config_producer,
        )
    }

    fn job_status(job_id: &str, status: Status) -> JobStatus {
        JobStatus {
            job_id: job_id.to_string(),
            job_name: "test".to_string(),
            status: Some(status),
        }
    }

    fn meta_with(job_id: &str, status: Status, owner: Uuid, epoch: u64) -> JobMetadata {
        TestState::metadata(job_id, &job_status(job_id, status), Some(owner), epoch, 0)
    }

    #[test]
    fn is_terminal_classifies_status() {
        let owner = Uuid::new_v4();
        assert!(
            meta_with("j", Status::Successful(SuccessfulJob::default()), owner, 0).is_terminal()
        );
        assert!(meta_with("j", Status::Failed(FailedJob::default()), owner, 0).is_terminal());
        assert!(!meta_with("j", Status::Running(RunningJob::default()), owner, 0).is_terminal());
        assert!(!meta_with("j", Status::Queued(QueuedJob::default()), owner, 0).is_terminal());
    }

    #[test]
    fn is_terminal_treats_corrupt_status_as_terminal() {
        let mut meta = meta_with(
            "j",
            Status::Running(RunningJob::default()),
            Uuid::new_v4(),
            0,
        );
        // Not a decodable `JobStatus` protobuf.
        meta.status = vec![0xff, 0xff, 0xff, 0xff];
        assert!(meta.job_status().is_err(), "status should be undecodable");
        // An undecodable persisted status must be treated as terminal so a job with
        // corrupt metadata is never taken over and resumed.
        assert!(meta.is_terminal());
    }

    #[tokio::test]
    async fn try_acquire_refuses_unknown_self_owned_and_corrupt() {
        let state = test_state();

        // Unknown job: recovery must fail rather than report absence.
        let missing = state.try_acquire_job(&JobId::new("missing")).await;
        assert!(
            missing.is_err(),
            "a job with no saved scheduler state must fail acquisition: {missing:?}"
        );

        // A job this scheduler already owns is not re-acquired.
        let self_owned = meta_with(
            "self",
            Status::Running(RunningJob::default()),
            state.owner_instance_id,
            3,
        );
        state
            .meta
            .insert("self", &self_owned)
            .await
            .expect("persist self-owned meta");
        assert!(
            state
                .try_acquire_job(&JobId::new("self"))
                .await
                .expect("acquire")
                .is_none(),
            "a self-owned job should not be re-acquired"
        );

        // A foreign-owned job whose status is corrupt is treated as terminal, so
        // takeover is refused (rather than driving a job we can't decode).
        let mut corrupt = meta_with(
            "corrupt",
            Status::Running(RunningJob::default()),
            Uuid::new_v4(),
            1,
        );
        corrupt.status = vec![0xff, 0xff, 0xff, 0xff];
        state
            .meta
            .insert("corrupt", &corrupt)
            .await
            .expect("persist corrupt meta");
        assert!(
            state
                .try_acquire_job(&JobId::new("corrupt"))
                .await
                .expect("acquire")
                .is_none(),
            "a job with corrupt status should not be taken over"
        );
    }

    #[tokio::test]
    async fn remove_job_deletes_meta_and_graph() {
        let state = test_state();
        let meta = meta_with(
            "j1",
            Status::Running(RunningJob::default()),
            state.owner_instance_id,
            0,
        );
        state.meta.insert("j1", &meta).await.expect("persist meta");
        // The graph blob is deleted by path and never decoded, so dummy bytes are fine.
        state
            .store
            .put(&state.graph_path("j1"), b"graph-blob".to_vec().into())
            .await
            .expect("persist graph blob");

        assert!(
            state
                .get_job_status(&JobId::new("j1"))
                .await
                .expect("status")
                .is_some(),
            "job should be visible before removal"
        );

        state.remove_job(&JobId::new("j1")).await.expect("remove");

        assert!(
            state
                .get_job_status(&JobId::new("j1"))
                .await
                .expect("status")
                .is_none(),
            "metadata should be gone after removal"
        );
        assert!(
            state.store.get(&state.graph_path("j1")).await.is_err(),
            "graph blob should be gone after removal"
        );
    }

    /// The graph a scheduler persists for a job whose map stage has succeeded: one
    /// multi-partition task that covered input partitions `0`, `1` and `2` of the
    /// stage's four and consumed two vcores — deliberately not one per partition, so
    /// the decoder's fallback of one vcore per partition cannot produce it.
    fn graph_with_a_multi_partition_task(
        codec: &BallistaCodec<
            datafusion_proto::protobuf::LogicalPlanNode,
            datafusion_proto::protobuf::PhysicalPlanNode,
        >,
    ) -> Vec<u8> {
        use ballista_core::serde::protobuf::{
            ExecutionGraph, ExecutionGraphStage, ShuffleWritePartition, SuccessfulStage,
            SuccessfulTask, TaskInfo, execution_graph_stage::StageType, task_info,
        };
        use datafusion::arrow::datatypes::Schema;
        use datafusion::physical_plan::ExecutionPlan;
        use datafusion::physical_plan::empty::EmptyExec;

        let plan: Arc<dyn ExecutionPlan> = Arc::new(EmptyExec::new(Arc::new(Schema::empty())));
        let mut plan_bytes = Vec::new();
        datafusion_proto::protobuf::PhysicalPlanNode::try_from_physical_plan(
            plan,
            codec.physical_extension_codec(),
        )
        .and_then(|node| node.try_encode(&mut plan_bytes))
        .expect("encode the stage plan");

        let task = TaskInfo {
            task_id: 0,
            partition_id: 0,
            status: Some(task_info::Status::Successful(SuccessfulTask {
                executor_id: "executor-1".to_string(),
                partitions: vec![ShuffleWritePartition {
                    partition_id: 0,
                    path: "/job/1/0".to_string(),
                    num_batches: 1,
                    num_rows: 1,
                    num_bytes: 1,
                    ..Default::default()
                }],
                ..Default::default()
            })),
            global_input_partition_ids: vec![0, 1, 2],
            vcores_consumed: 2,
            ..Default::default()
        };
        ExecutionGraph {
            job_id: "j".to_string(),
            session_id: "session".to_string(),
            status: Some(job_status("j", Status::Running(RunningJob::default()))),
            stages: vec![ExecutionGraphStage {
                stage_type: Some(StageType::SuccessfulStage(SuccessfulStage {
                    stage_id: 1,
                    partitions: 4,
                    plan: plan_bytes,
                    task_infos: vec![task],
                    ..Default::default()
                })),
            }],
            ..Default::default()
        }
        .encode_to_vec()
    }

    /// The task info of stage 1's only task in an encoded graph.
    fn persisted_task(bytes: &[u8]) -> ballista_core::serde::protobuf::TaskInfo {
        use ballista_core::serde::protobuf::ExecutionGraph;
        use ballista_core::serde::protobuf::execution_graph_stage::StageType;

        let graph = ExecutionGraph::decode(bytes).expect("decode the persisted graph");
        let Some(StageType::SuccessfulStage(stage)) =
            graph.stages.into_iter().find_map(|stage| stage.stage_type)
        else {
            panic!("the persisted graph lost its successful stage");
        };
        let [task] = <[_; 1]>::try_from(stage.task_infos).unwrap_or_else(|infos: Vec<_>| {
            panic!("expected one persisted task, found {}", infos.len())
        });
        task
    }

    /// Regression test for `TaskInfo` proto fields 11 and 12 —
    /// `global_input_partition_ids` and `vcores_consumed` — which the
    /// `spiceai/datafusion-ballista` fork adds so its execution-graph serialization
    /// can persist them. Upstream's tasks cover several input partitions, but
    /// upstream persists no task info, so its proto has neither field; a merge that
    /// takes upstream's proto still builds, because the decoder falls back to
    /// `[partition_id]` and one vcore per partition.
    ///
    /// Without them a scheduler that takes over a job keeps only the first partition
    /// of each recovered multi-partition task, so after an executor loss the others
    /// are never rescheduled, and it refunds the wrong number of vcores, so the
    /// executor's budget drifts. The graph goes through the same `load_graph` and
    /// `put_graph` a takeover and a save use: decoded, the task has to cover all
    /// three partitions and two vcores, and saved again, the bytes have to carry
    /// both fields.
    #[tokio::test]
    async fn a_persisted_multi_partition_task_keeps_its_partitions_and_vcores() {
        use ballista_scheduler::state::execution_stage::ExecutionStage;

        let state = test_state();
        let meta = meta_with(
            "j",
            Status::Running(RunningJob::default()),
            state.owner_instance_id,
            0,
        );
        state
            .store
            .put(
                &state.graph_path("j"),
                graph_with_a_multi_partition_task(&state.codec).into(),
            )
            .await
            .expect("persist the graph");

        let (graph, version) = state.load_graph("j", &meta).await.expect("load the graph");
        state.graph_versions.insert("j".to_string(), (0, version));
        let Some(ExecutionStage::Successful(map_stage)) = graph.stages().get(&1) else {
            panic!("the loaded graph lost its successful stage");
        };
        let [task] = map_stage.task_infos.as_slice() else {
            panic!(
                "expected one loaded task, found {}",
                map_stage.task_infos.len()
            );
        };
        assert_eq!(
            task.global_input_partition_ids,
            vec![0, 1, 2],
            "a recovered multi-partition task has to keep every partition it covered, or \
             the ones after the first are never rescheduled after an executor loss"
        );
        assert_eq!(
            task.vcores_consumed, 2,
            "a recovered task has to keep the vcores it consumed, or the executor's budget \
             is refunded the wrong amount"
        );

        assert!(
            state
                .put_graph("j", &graph, 0)
                .await
                .expect("save the graph again"),
            "nothing else wrote the graph"
        );
        let saved = state
            .store
            .get(&state.graph_path("j"))
            .await
            .expect("read the saved graph")
            .bytes()
            .await
            .expect("read the saved graph's bytes");
        let task = persisted_task(&saved);
        assert_eq!(
            task.global_input_partition_ids,
            vec![0, 1, 2],
            "a saved graph has to carry `global_input_partition_ids`"
        );
        assert_eq!(
            task.vcores_consumed, 2,
            "a saved graph has to carry `vcores_consumed`"
        );
    }

    type Race = tokio::sync::Mutex<Option<futures::future::BoxFuture<'static, ()>>>;

    /// Runs `before_write` once, right before the next graph write reaches the
    /// store, `before_head` once, right before the next read of the graph's
    /// version, `before_meta_read` once, right before the next metadata read,
    /// and `after_meta_write` once, right after the next metadata write lands.
    struct GraphRace {
        inner: Arc<dyn ObjectStore>,
        before_write: Race,
        before_head: Race,
        before_meta_read: Race,
        after_meta_write: Race,
    }

    impl GraphRace {
        fn on(inner: &Arc<dyn ObjectStore>) -> Arc<Self> {
            Arc::new(Self {
                inner: Arc::clone(inner),
                before_write: tokio::sync::Mutex::new(None),
                before_head: tokio::sync::Mutex::new(None),
                before_meta_read: tokio::sync::Mutex::new(None),
                after_meta_write: tokio::sync::Mutex::new(None),
            })
        }

        async fn run(race: &Race, location: &Path) {
            if location.as_ref().contains("scheduler/graph/") {
                let race = race.lock().await.take();
                if let Some(race) = race {
                    race.await;
                }
            }
        }
    }

    impl std::fmt::Display for GraphRace {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "GraphRace")
        }
    }

    impl std::fmt::Debug for GraphRace {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "GraphRace")
        }
    }

    #[async_trait]
    impl ObjectStore for GraphRace {
        async fn put_opts(
            &self,
            location: &Path,
            payload: object_store::PutPayload,
            opts: object_store::PutOptions,
        ) -> object_store::Result<object_store::PutResult> {
            Self::run(&self.before_write, location).await;
            let written = self.inner.put_opts(location, payload, opts).await;
            if location.as_ref().contains("scheduler/meta/") {
                let race = self.after_meta_write.lock().await.take();
                if let Some(race) = race {
                    race.await;
                }
            }
            written
        }
        async fn put_multipart_opts(
            &self,
            location: &Path,
            opts: object_store::PutMultipartOptions,
        ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
            self.inner.put_multipart_opts(location, opts).await
        }
        async fn get_opts(
            &self,
            location: &Path,
            options: object_store::GetOptions,
        ) -> object_store::Result<object_store::GetResult> {
            if options.head {
                Self::run(&self.before_head, location).await;
            } else if location.as_ref().contains("scheduler/meta/") {
                let race = self.before_meta_read.lock().await.take();
                if let Some(race) = race {
                    race.await;
                }
            }
            self.inner.get_opts(location, options).await
        }
        fn list(
            &self,
            prefix: Option<&Path>,
        ) -> futures::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>>
        {
            self.inner.list(prefix)
        }
        fn delete_stream(
            &self,
            locations: futures::stream::BoxStream<'static, object_store::Result<Path>>,
        ) -> futures::stream::BoxStream<'static, object_store::Result<Path>> {
            self.inner.delete_stream(locations)
        }
        async fn list_with_delimiter(
            &self,
            prefix: Option<&Path>,
        ) -> object_store::Result<object_store::ListResult> {
            self.inner.list_with_delimiter(prefix).await
        }
        async fn copy_opts(
            &self,
            from: &Path,
            to: &Path,
            options: object_store::CopyOptions,
        ) -> object_store::Result<()> {
            self.inner.copy_opts(from, to, options).await
        }
    }

    /// A running job's graph, told apart from others by its session id.
    fn running_graph(state: &TestState, session_id: &str) -> ExecutionGraphBox {
        use ballista_core::serde::protobuf::ExecutionGraph;

        let mut graph =
            ExecutionGraph::decode(graph_with_a_multi_partition_task(&state.codec).as_slice())
                .expect("decode the graph");
        graph.session_id = session_id.to_string();
        let ctx = state.session_context(session_id).expect("session context");
        execution_graph_from_bytes(&graph.encode_to_vec(), &state.codec, ctx.as_ref())
            .expect("build the graph")
    }

    /// The session id of the graph stored for `job_id`.
    async fn stored_graph_session(
        store: &Arc<dyn ObjectStore>,
        state: &TestState,
        job_id: &str,
    ) -> String {
        use ballista_core::serde::protobuf::ExecutionGraph;

        let bytes = store
            .get(&state.graph_path(job_id))
            .await
            .expect("read the stored graph")
            .bytes()
            .await
            .expect("read the stored graph's bytes");
        ExecutionGraph::decode(bytes.as_ref())
            .expect("decode the stored graph")
            .session_id
    }

    /// A scheduler that loses a job while its graph write is in flight does not
    /// replace the graph the scheduler that took the job over has saved since.
    #[tokio::test]
    async fn a_superseded_owner_does_not_replace_the_new_owners_graph() {
        let inner: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let racing = GraphRace::on(&inner);
        let old_owner = test_state_on(Arc::clone(&racing) as Arc<dyn ObjectStore>);
        let new_owner = Arc::new(test_state_on(Arc::clone(&inner)));
        let job = JobId::new("j");

        old_owner.accept_job(&job, "test", 0).expect("accept");
        old_owner
            .submit_job(job.clone(), &running_graph(&old_owner, "old-first"), None)
            .await
            .expect("submit");

        *racing.before_write.lock().await = Some(take_over_and_save(&new_owner, &job));

        old_owner
            .save_job(&job, &running_graph(&old_owner, "old-second"))
            .await
            .expect("a superseded owner yields");

        assert!(
            racing.before_write.lock().await.is_none(),
            "the takeover must have run"
        );
        assert_eq!(
            stored_graph_session(&inner, &old_owner, "j").await,
            "new",
            "the new owner's graph must be kept"
        );
        assert!(
            old_owner.local_jobs.get("j").is_none(),
            "the superseded owner stops driving the job"
        );
    }

    /// A scheduler whose graph write meets a graph another writer changed, and
    /// that loses the job before it retries, does not replace the graph the new
    /// owner saved in between.
    #[tokio::test]
    async fn a_superseded_owner_does_not_retry_over_the_new_owners_graph() {
        let inner: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let racing = GraphRace::on(&inner);
        let old_owner = test_state_on(Arc::clone(&racing) as Arc<dyn ObjectStore>);
        let new_owner = Arc::new(test_state_on(Arc::clone(&inner)));
        let job = JobId::new("j");

        old_owner.accept_job(&job, "test", 0).expect("accept");
        old_owner
            .submit_job(job.clone(), &running_graph(&old_owner, "old-first"), None)
            .await
            .expect("submit");
        write_stray_graph(&inner, &old_owner, "j", "stray").await;

        *racing.before_head.lock().await = Some(take_over_and_save(&new_owner, &job));

        old_owner
            .save_job(&job, &running_graph(&old_owner, "old-second"))
            .await
            .expect("a superseded owner yields");

        assert!(
            racing.before_head.lock().await.is_none(),
            "the takeover must have run"
        );
        assert_eq!(
            stored_graph_session(&inner, &old_owner, "j").await,
            "new",
            "the new owner's graph must be kept"
        );
        assert!(
            old_owner.local_jobs.get("j").is_none(),
            "the superseded owner stops driving the job"
        );
    }

    /// `new_owner` takes `job` over and saves a graph with session id `new`.
    fn take_over_and_save(
        new_owner: &Arc<TestState>,
        job: &JobId,
    ) -> futures::future::BoxFuture<'static, ()> {
        let (new_owner, job) = (Arc::clone(new_owner), job.clone());
        Box::pin(async move {
            new_owner
                .try_acquire_job(&job)
                .await
                .expect("acquire")
                .expect("the new owner takes the job over");
            let graph = running_graph(&new_owner, "new");
            new_owner
                .save_job(&job, &graph)
                .await
                .expect("the new owner saves");
        })
    }

    /// Writes a graph for `job_id` straight to the store, outside any
    /// scheduler's bookkeeping.
    async fn write_stray_graph(
        store: &Arc<dyn ObjectStore>,
        state: &TestState,
        job_id: &str,
        session_id: &str,
    ) {
        let bytes =
            execution_graph_to_bytes(running_graph(state, session_id).as_ref(), &state.codec)
                .expect("encode");
        store
            .put(&state.graph_path(job_id), bytes.into())
            .await
            .expect("write the stray graph");
    }

    /// A removal whose graph delete failed leaves the graph behind.
    #[tokio::test]
    async fn a_submission_writes_over_a_graph_a_removed_job_left_behind() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let state = test_state_on(Arc::clone(&store));
        let job = JobId::new("j");
        write_stray_graph(&store, &state, "j", "orphan").await;

        state.accept_job(&job, "test", 0).expect("accept");
        state
            .submit_job(job.clone(), &running_graph(&state, "fresh"), None)
            .await
            .expect("submit");

        assert_eq!(stored_graph_session(&store, &state, "j").await, "fresh");
        assert!(state.local_jobs.get("j").is_some());
    }

    /// A scheduler that takes a job over before its submitter writes the graph
    /// keeps the job: the submitter neither replaces the graph nor removes the
    /// new owner's metadata.
    #[tokio::test]
    async fn a_submission_keeps_the_claim_of_a_scheduler_that_took_the_job_over() {
        let inner: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let racing = GraphRace::on(&inner);
        let submitter = test_state_on(Arc::clone(&racing) as Arc<dyn ObjectStore>);
        let new_owner = Arc::new(test_state_on(Arc::clone(&inner)));
        let job = JobId::new("j");
        write_stray_graph(&inner, &submitter, "j", "orphan").await;

        *racing.before_write.lock().await = Some(take_over_and_save(&new_owner, &job));

        submitter.accept_job(&job, "test", 0).expect("accept");
        let outcome = submitter
            .submit_job(job.clone(), &running_graph(&submitter, "submitted"), None)
            .await;

        assert!(outcome.is_err(), "the submitter does not own the job");
        let meta = new_owner
            .meta
            .get("j")
            .await
            .expect("read meta")
            .expect("the new owner's metadata must remain");
        assert_eq!(meta.owner_instance_id, Some(new_owner.owner_instance_id));
        assert_eq!(stored_graph_session(&inner, &submitter, "j").await, "new");
        assert!(submitter.local_jobs.get("j").is_none());
    }

    /// The new owner's first graph write lands even when the scheduler it took the
    /// job from wrote the graph after the takeover.
    #[tokio::test]
    async fn the_new_owner_writes_over_a_graph_the_old_owner_wrote_late() {
        let inner: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let old_owner = Arc::new(test_state_on(Arc::clone(&inner)));
        let racing = GraphRace::on(&inner);
        let new_owner = test_state_on(Arc::clone(&racing) as Arc<dyn ObjectStore>);
        let job = JobId::new("j");

        old_owner.accept_job(&job, "test", 0).expect("accept");
        old_owner
            .submit_job(job.clone(), &running_graph(&old_owner, "old-first"), None)
            .await
            .expect("submit");
        new_owner
            .try_acquire_job(&job)
            .await
            .expect("acquire")
            .expect("the new owner takes the job over");

        // The old owner's graph write lands between the takeover and the new
        // owner's first save.
        let (late, store) = (Arc::clone(&old_owner), Arc::clone(&inner));
        *racing.before_write.lock().await = Some(Box::pin(async move {
            write_stray_graph(&store, &late, "j", "old-late").await;
        }));

        new_owner
            .save_job(&job, &running_graph(&new_owner, "new"))
            .await
            .expect("the new owner saves");

        assert_eq!(stored_graph_session(&inner, &new_owner, "j").await, "new");
        assert!(
            new_owner.local_jobs.get("j").is_some(),
            "the new owner keeps driving the job"
        );
    }

    /// A save begun under one generation that reaches the metadata after
    /// another scheduler took the job over and this scheduler took it back is
    /// refused: the generation it was made under is no longer held, even
    /// though the owner is this scheduler again.
    #[tokio::test]
    async fn a_save_from_an_earlier_generation_is_refused_after_the_job_is_taken_back() {
        let inner: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let racing = GraphRace::on(&inner);
        let owner = Arc::new(test_state_on(Arc::clone(&racing) as Arc<dyn ObjectStore>));
        let other = Arc::new(test_state_on(Arc::clone(&inner)));
        let job = JobId::new("j");

        owner.accept_job(&job, "test", 0).expect("accept");
        owner
            .submit_job(job.clone(), &running_graph(&owner, "first"), None)
            .await
            .expect("submit");

        let (taker, retaker, job_id) = (Arc::clone(&other), Arc::clone(&owner), job.clone());
        *racing.before_meta_read.lock().await = Some(Box::pin(async move {
            taker
                .try_acquire_job(&job_id)
                .await
                .expect("acquire")
                .expect("another scheduler takes the job over");
            retaker
                .try_acquire_job(&job_id)
                .await
                .expect("acquire")
                .expect("the first owner takes the job back");
            retaker
                .save_job(&job_id, &running_graph(&retaker, "current"))
                .await
                .expect("the current generation saves");
        }));

        owner
            .save_job(&job, &running_graph(&owner, "stale"))
            .await
            .expect("a stale save yields");

        assert!(
            racing.before_meta_read.lock().await.is_none(),
            "the takeovers must have run"
        );
        let meta = owner
            .meta
            .get("j")
            .await
            .expect("read meta")
            .expect("the job's metadata");
        assert_eq!(meta.owner_instance_id, Some(owner.owner_instance_id));
        assert_eq!(meta.epoch, 2);
        assert_eq!(
            stored_graph_session(&inner, &owner, "j").await,
            "current",
            "the stale save must not replace the current generation's graph"
        );
        assert_eq!(
            owner.local_jobs.get("j").map(|local| local.generation),
            Some(2),
            "the current generation keeps driving the job"
        );
    }

    /// A save whose metadata write lands before another scheduler takes the
    /// job over and this scheduler takes it back does not write its graph on
    /// the version the later generation recorded.
    #[tokio::test]
    async fn a_save_paused_after_its_metadata_write_does_not_replace_a_later_generations_graph() {
        let inner: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let racing = GraphRace::on(&inner);
        let owner = Arc::new(test_state_on(Arc::clone(&racing) as Arc<dyn ObjectStore>));
        let other = Arc::new(test_state_on(Arc::clone(&inner)));
        let job = JobId::new("j");

        owner.accept_job(&job, "test", 0).expect("accept");
        owner
            .submit_job(job.clone(), &running_graph(&owner, "first"), None)
            .await
            .expect("submit");

        let (taker, retaker, job_id) = (Arc::clone(&other), Arc::clone(&owner), job.clone());
        *racing.after_meta_write.lock().await = Some(Box::pin(async move {
            taker
                .try_acquire_job(&job_id)
                .await
                .expect("acquire")
                .expect("another scheduler takes the job over");
            retaker
                .try_acquire_job(&job_id)
                .await
                .expect("acquire")
                .expect("the first owner takes the job back");
            retaker
                .save_job(&job_id, &running_graph(&retaker, "current"))
                .await
                .expect("the current generation saves");
        }));

        owner
            .save_job(&job, &running_graph(&owner, "stale"))
            .await
            .expect("a stale save yields");

        assert!(
            racing.after_meta_write.lock().await.is_none(),
            "the takeovers must have run"
        );
        assert_eq!(
            stored_graph_session(&inner, &owner, "j").await,
            "current",
            "the stale save must not replace the current generation's graph"
        );
        assert_eq!(
            owner.local_jobs.get("j").map(|local| local.generation),
            Some(2),
            "the current generation keeps driving the job"
        );
    }

    /// Guards for patches Spice carries on `spiceai/datafusion-ballista` (see
    /// `docs/dev/fork_patches.md`).
    mod ballista_fork {
        use std::path::Path;
        use std::sync::Arc;
        use std::sync::atomic::{AtomicUsize, Ordering};
        use std::task::Poll;
        use std::time::Duration;

        use arrow::array::{ArrayRef, AsArray, Int64Array, RecordBatch, StringArray};
        use arrow::datatypes::Int64Type;
        use arrow_flight::encode::FlightDataEncoderBuilder;
        use arrow_flight::flight_service_server::{FlightService, FlightServiceServer};
        use arrow_flight::{FlightData, Ticket};
        use arrow_schema::{ArrowError, DataType, Field, Schema};
        use ballista_core::error::BallistaError;
        use ballista_core::execution_plans::ShuffleReaderExec;
        use ballista_core::extension::{SessionConfigExt, SessionConfigHelperExt};
        use ballista_core::serde::BallistaCodec;
        use ballista_core::serde::protobuf::{
            ExecutorRegistration, FailedTask, FetchPartitionError, JobStatus, PollWorkParams,
            SuccessfulJob, SuccessfulTask, TaskStatus,
            failed_task::FailedReason,
            job_status::Status,
            scheduler_grpc_client::SchedulerGrpcClient,
            scheduler_grpc_server::{SchedulerGrpc, SchedulerGrpcServer},
            task_status,
        };
        use ballista_core::serde::scheduler::{
            Action, ExecutorEndpoint, ExecutorOperatingSystemSpecification, ExecutorSpecification,
            PartitionId, PartitionLocation, PartitionStats,
        };
        use ballista_core::serving::{BoxedFlightStream, ResultBackend, ServingFlightService};
        use ballista_core::utils::write_stream_to_disk;
        use ballista_executor::{
            execution_loop, executor::Executor, flight_service::BallistaFlightService,
            health::ExecutorHealth,
        };
        use ballista_scheduler::cluster::{
            BallistaCluster, JobState, memory::InMemoryClusterState,
        };
        use ballista_scheduler::config::SchedulerConfig;
        use ballista_scheduler::metrics::NoopMetricsCollector;
        use ballista_scheduler::planner::{DefaultDistributedPlanner, DistributedPlanner};
        use ballista_scheduler::scheduler_server::event::QueryStageSchedulerEvent;
        use ballista_scheduler::scheduler_server::{SchedulerServer, job_state_event};
        use ballista_scheduler::state::execution_graph::execution_graph_to_bytes;
        use ballista_scheduler::state::execution_stage::ExecutionStage;
        use datafusion::common::JoinType;
        use datafusion::datasource::MemTable;
        use datafusion::error::DataFusionError;
        use datafusion::execution::TaskContext;
        use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
        use datafusion::physical_plan::coop::CooperativeExec;
        use datafusion::physical_plan::joins::{CrossJoinExec, NestedLoopJoinExec};
        use datafusion::physical_plan::metrics::Time;
        use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
        use datafusion::physical_plan::{
            ExecutionPlan, Partitioning, SendableRecordBatchStream, common::collect, displayable,
            empty::EmptyExec, union::UnionExec,
        };
        use datafusion::prelude::{SessionConfig, SessionContext};
        use datafusion_proto::protobuf::{LogicalPlanNode, PhysicalPlanNode};
        use futures::{StreamExt, TryStreamExt, stream};
        use object_store::throttle::{ThrottleConfig, ThrottledStore};
        use object_store::{ObjectStore, memory::InMemory};
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::time::{sleep, timeout};

        use super::{JobId, running_graph, test_state_on};
        use crate::metrics_collector::tests::run_test_in_own_process;

        type Scheduler = SchedulerServer<LogicalPlanNode, PhysicalPlanNode>;

        /// A scheduler whose executors ask for their tasks, as Spice's do.
        async fn scheduler(cluster: BallistaCluster) -> Scheduler {
            let config = SchedulerConfig {
                scheduling_policy: ballista_core::config::TaskSchedulingPolicy::PullStaged,
                ..Default::default()
            };
            let mut scheduler = SchedulerServer::new(
                "localhost:50050".to_string(),
                cluster,
                BallistaCodec::default(),
                Arc::new(config),
                Arc::new(NoopMetricsCollector::default()),
            );
            scheduler.init().await.expect("the scheduler starts");
            scheduler
        }

        /// A scheduler with no jobs that keeps its state in memory.
        async fn scheduler_in_memory() -> Scheduler {
            let config = SchedulerConfig::default();
            let cluster = BallistaCluster::new_from_config(&config).await;
            scheduler(cluster.expect("cluster")).await
        }

        /// A scheduler that has taken over job `j`: its only stage has succeeded, and
        /// nothing has told the scheduler that the job is complete. From then on its
        /// job store takes `save_time` for each write.
        async fn scheduler_with_a_finished_job(save_time: Duration) -> Scheduler {
            let slow = Arc::new(ThrottledStore::new(
                InMemory::new(),
                ThrottleConfig::default(),
            ));
            let store: Arc<dyn ObjectStore> = Arc::clone(&slow) as _;
            let (submitter, job) = (test_state_on(Arc::clone(&store)), JobId::new("j"));
            submitter.accept_job(&job, "test", 0).expect("accept");
            submitter
                .submit_job(job.clone(), &running_graph(&submitter, "s"), None)
                .await
                .expect("submit");

            let cluster = Arc::new(InMemoryClusterState::default());
            let cluster = BallistaCluster::new(cluster, Arc::new(test_state_on(store)));
            let scheduler = scheduler(cluster).await;
            assert!(scheduler.recover_job(&job).await.expect("recover"));
            slow.config_mut(|config| config.wait_put_per_call = save_time);
            scheduler
        }

        /// A poll of an executor that, like Spice's, sends no operating-system details.
        fn poll() -> tonic::Request<PollWorkParams> {
            tonic::Request::new(PollWorkParams {
                metadata: Some(executor_registration()),
                num_free_vcores: 8,
                task_status: vec![],
            })
        }

        fn executor_registration() -> ExecutorRegistration {
            ExecutorRegistration {
                id: "executor-1".to_string(),
                host: Some("localhost".to_string()),
                specification: Some(ExecutorSpecification::default().with_vcores(8).into()),
                os_info: None,
                ballista_protocol_version: ballista_core::BALLISTA_PROTOCOL_VERSION,
                ..Default::default()
            }
        }

        /// Submits a job of two stages and polls for the tasks of the first. Returns the poll
        /// that reports their success.
        async fn job_with_a_first_stage_to_report(
            scheduler: &Scheduler,
        ) -> (JobId, tonic::Request<PollWorkParams>) {
            let config = SessionConfig::new_with_ballista().with_target_partitions(2);
            let ctx = SessionContext::new_with_config(config);
            let query = ctx.sql("SELECT k, count(*) FROM (VALUES (1), (2)) t(k) GROUP BY k");
            let query = query.await.expect("the query plans");
            let job = scheduler
                .submit_job("", Arc::new(ctx), query.logical_plan(), None)
                .await
                .expect("submit");
            let tasks = &scheduler.state.task_manager;
            let planned = async {
                while tasks.total_pending_tasks().await == 0 {
                    sleep(Duration::from_millis(1)).await;
                }
            };
            let planned = timeout(Duration::from_mins(1), planned).await;
            planned.expect("the job has a task");

            let bound = scheduler.poll_work(poll()).await.expect("the poll");
            let mut report = poll();
            report.get_mut().num_free_vcores = 0;
            for task in bound.into_inner().tasks {
                report.get_mut().task_status.push(TaskStatus {
                    task_id: task.task_id,
                    job_id: task.job_id,
                    stage_id: task.stage_id,
                    stage_attempt_num: task.stage_attempt_num,
                    status: Some(task_status::Status::Successful(SuccessfulTask {
                        executor_id: "executor-1".to_string(),
                        ..Default::default()
                    })),
                    ..Default::default()
                });
            }
            (job, report)
        }

        fn executor(work_dir: &Path) -> Arc<Executor> {
            Arc::new(Executor::new_basic(
                executor_registration(),
                &work_dir.to_string_lossy(),
                Arc::new(|_| Ok(Arc::default())),
                Arc::new(SessionConfig::new_with_ballista),
                1,
            ))
        }

        /// Serves shuffle files as an executor does, and returns the port.
        fn serve_shuffle_files() -> u16 {
            serve_flight(BallistaFlightService::new())
        }

        fn serve_flight(service: impl FlightService) -> u16 {
            let address = "127.0.0.1:0".parse().expect("address");
            let incoming = tonic::transport::server::TcpIncoming::bind(address).expect("bind");
            let port = incoming.local_addr().expect("local address").port();
            let service = FlightServiceServer::new(service);
            let server = tonic::transport::Server::builder().add_service(service);
            tokio::spawn(server.serve_with_incoming(incoming));
            port
        }

        /// Relays one connection to the peer on `port`. It carries `limit` bytes from the
        /// peer, or fewer if it is `silenced`, then none, and stays open. Returns its port,
        /// and what the client sends.
        async fn relay(
            port: u16,
            limit: u64,
            silenced: Arc<tokio::sync::Notify>,
        ) -> (u16, Arc<parking_lot::Mutex<Vec<u8>>>) {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await;
            let listener = listener.expect("bind");
            let relay_port = listener.local_addr().expect("local address").port();
            let sent = Arc::new(parking_lot::Mutex::new(Vec::new()));
            let log = Arc::clone(&sent);
            tokio::spawn(async move {
                let (client, _) = listener.accept().await.expect("accept");
                let peer = tokio::net::TcpStream::connect(("127.0.0.1", port)).await;
                let (from_peer, mut to_peer) = peer.expect("connect").into_split();
                let (mut from_client, mut to_client) = client.into_split();
                let requests = async {
                    let mut bytes = vec![0; 16 * 1024];
                    while let Ok(n @ 1..) = from_client.read(&mut bytes).await {
                        log.lock().extend_from_slice(&bytes[..n]);
                        to_peer.write_all(&bytes[..n]).await.expect("forward");
                    }
                };
                let answers = async {
                    let mut from_peer = from_peer.take(limit);
                    tokio::select! {
                        copied = tokio::io::copy(&mut from_peer, &mut to_client) => {
                            copied.expect("forward");
                        }
                        () = silenced.notified() => {}
                    }
                    std::future::pending::<()>().await;
                };
                tokio::select! {
                    () = requests => {}
                    () = answers => {}
                }
            });
            (relay_port, sent)
        }

        /// Serves the shuffle file it writes at `path`, and goes silent within its second
        /// batch. Returns the first one.
        async fn serve_half_a_shuffle_file(path: &Path) -> (RecordBatch, u16) {
            const MIB: usize = 1024 * 1024;
            let batch = |values: Vec<&str>| {
                let values: ArrayRef = Arc::new(StringArray::from(values));
                RecordBatch::try_from_iter([("s", values)]).expect("batch")
            };
            let first = batch(vec!["a", "b"]);
            let file = std::fs::File::create(path).expect("create");
            let mut writer =
                arrow_ipc::writer::StreamWriter::try_new(file, &first.schema()).expect("writer");
            for part in [&first, &batch(vec![&"c".repeat(9 * MIB)])] {
                writer.write(part).expect("write");
            }
            writer.finish().expect("finish");
            let limit = u64::try_from(8 * MIB + MIB / 2).expect("limit");
            let (port, _) = relay(serve_shuffle_files(), limit, Arc::default()).await;
            (first, port)
        }

        /// Reads, as a later stage does, the shuffle file at `path`, which `executor-1`
        /// wrote with `num_rows` rows and serves on `port`.
        async fn read_shuffle_file(
            path: &Path,
            num_rows: Option<u64>,
            port: u16,
            planned: DataType,
            config: SessionConfig,
        ) -> datafusion::error::Result<Vec<RecordBatch>> {
            let rows = collect(open_shuffle_file(path, num_rows, port, planned, config)?);
            timeout(Duration::from_secs(30), rows)
                .await
                .expect("the read ends")
        }

        /// Starts the read of [`read_shuffle_file`].
        fn open_shuffle_file(
            path: &Path,
            num_rows: Option<u64>,
            port: u16,
            planned: DataType,
            config: SessionConfig,
        ) -> datafusion::error::Result<SendableRecordBatchStream> {
            let location = PartitionLocation {
                map_partition_id: 0,
                partition_id: PartitionId {
                    job_id: "job".into(),
                    stage_id: 1,
                    partition_id: 0,
                },
                executor_meta: Arc::new(ExecutorEndpoint {
                    id: "executor-1".to_string(),
                    host: "127.0.0.1".to_string(),
                    port,
                }),
                partition_stats: PartitionStats::new(num_rows, None, None),
                path: path.to_string_lossy().into_owned(),
                file_id: None,
                is_sort_shuffle: false,
            };
            let schema = Schema::new(vec![Field::new("s", planned, true)]);
            let one = Partitioning::UnknownPartitioning(1);
            let reader =
                ShuffleReaderExec::try_new(1, vec![vec![location]], Arc::new(schema), one)?;
            let config = config.set_str("ballista.client.io_retry_wait_time_ms", "0");
            let context = TaskContext::default().with_session_config(config);
            reader.execute(0, Arc::new(context))
        }

        /// Writes a shuffle file of two small batches, and returns their rows as one.
        fn write_shuffle_file(path: &Path) -> RecordBatch {
            let values: ArrayRef = Arc::new(StringArray::from(vec![Some("a"), None, Some("b")]));
            let batch = RecordBatch::try_from_iter([("s", values)]).expect("batch");
            let file = std::fs::File::create(path).expect("create");
            let mut writer =
                arrow_ipc::writer::StreamWriter::try_new(file, &batch.schema()).expect("writer");
            for part in [batch.slice(0, 1), batch.slice(1, 2)] {
                writer.write(&part).expect("write");
            }
            writer.finish().expect("finish");
            batch
        }

        /// An executor cannot decode the expression of a scalar subquery that stage
        /// splitting has parted from its `ScalarSubqueryExec`, so a distributed session
        /// plans a join instead.
        #[tokio::test]
        async fn a_scalar_subquery_is_planned_as_a_join() {
            let sql = "SELECT k FROM (VALUES (1), (2)) t(k) \
                       WHERE k > (SELECT max(m) FROM (VALUES (1)) s(m))";
            for (config, subquery) in [
                (SessionConfig::new(), true),
                (SessionConfig::new_with_ballista(), false),
                (
                    SessionConfig::new().ballista_restricted_configuration(),
                    false,
                ),
            ] {
                let ctx = SessionContext::new_with_config(config);
                let query = ctx.sql(sql).await.expect("the query parses");
                let plan = query.create_physical_plan().await.expect("the query plans");
                let plan = displayable(plan.as_ref()).indent(false).to_string();
                assert_eq!(plan.contains("ScalarSubqueryExec"), subquery, "{plan}");
                assert_eq!(plan.contains("JoinExec"), !subquery, "{plan}");
            }
        }

        /// The scheduler can swap such a join's sides once its stage resolves, after
        /// which each task of the union's stage would run the whole branch.
        #[test]
        fn a_union_branch_with_a_swappable_join_gets_its_own_stage() {
            let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, true)]));
            let scan = |partitions| -> Arc<dyn ExecutionPlan> {
                Arc::new(EmptyExec::new(Arc::clone(&schema)).with_partitions(partitions))
            };
            // The joins in the union's stage, and those in other stages.
            let joins = |branch: Arc<dyn ExecutionPlan>| {
                let union = UnionExec::try_new(vec![Arc::clone(&branch), branch]).expect("union");
                let stages = DefaultDistributedPlanner::new()
                    .plan_query_stages(&"job".into(), union, SessionConfig::new().options())
                    .expect("the plan splits into stages");
                let (with_union, others): (Vec<_>, Vec<_>) = stages
                    .iter()
                    .map(|stage| displayable(stage.as_ref()).indent(false).to_string())
                    .partition(|stage| stage.contains("UnionExec"));
                [with_union, others].map(|stages| stages.concat().matches("JoinExec").count())
            };
            // The sides are swapped only when the right one has at most one partition. After
            // that, a task can skip the branch only when it can skip the left side.
            let whole: Arc<dyn ExecutionPlan> = Arc::new(CoalescePartitionsExec::new(scan(2)));
            for (left, right_partitions, expected) in [
                (&whole, 1, [0, 2]),
                (&whole, 2, [2, 0]),
                (&scan(1), 1, [2, 0]),
            ] {
                let right = scan(right_partitions);
                let nested_loop = NestedLoopJoinExec::try_new(
                    Arc::clone(left),
                    Arc::clone(&right),
                    None,
                    &JoinType::Inner,
                    None,
                );
                let cross = Arc::new(CrossJoinExec::new(Arc::clone(left), right));
                assert_eq!(joins(Arc::new(nested_loop.expect("join"))), expected);
                assert_eq!(joins(Arc::clone(&cross) as _), expected);
                assert_eq!(joins(Arc::new(CooperativeExec::new(cross))), expected);
            }
        }

        /// Up to a limit of 1,000, the stage that sorts also merges its partitions, which
        /// saves a stage and a shuffle.
        #[tokio::test]
        async fn a_small_top_k_is_merged_in_the_stage_that_sorts() {
            let ctx = SessionContext::new_with_config(SessionConfig::new_with_ballista());
            let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, true)]));
            let table = MemTable::try_new(schema, vec![vec![], vec![]]).expect("table");
            ctx.register_table("t", Arc::new(table)).expect("register");
            for (limit, expected) in [(10, 1), (1_000, 1), (1_001, 2)] {
                let sql = format!("SELECT k FROM t ORDER BY k LIMIT {limit}");
                let query = ctx.sql(&sql).await.expect("the query parses");
                let plan = query.create_physical_plan().await.expect("the query plans");
                let stages: Vec<_> = DefaultDistributedPlanner::new()
                    .plan_query_stages(&"job".into(), plan, ctx.copied_config().options())
                    .expect("the plan splits into stages")
                    .iter()
                    .map(|stage| displayable(stage.as_ref()).indent(false).to_string())
                    .collect();
                assert_eq!(stages.len(), expected, "LIMIT {limit}: {stages:#?}");
                assert!(stages[0].contains("SortExec"), "{stages:#?}");
                let merge = &stages[expected - 1];
                assert!(merge.contains("SortPreservingMergeExec"), "{stages:#?}");
            }
        }

        /// A column can be planned as `LargeUtf8` and written as `Utf8`. The reader
        /// combines its small batches.
        #[tokio::test]
        async fn a_shuffle_file_can_hold_another_string_type_than_planned() {
            let dir = tempfile::tempdir().expect("dir");
            let path = dir.path().join("data.arrow");
            let written = write_shuffle_file(&path);
            let config = SessionConfig::new_with_ballista();
            let rows = read_shuffle_file(&path, Some(3), 1, DataType::LargeUtf8, config).await;
            assert_eq!(rows.expect("the file is read"), [written]);
        }

        /// A map task writes no file for a partition it has no rows for.
        #[tokio::test]
        async fn a_missing_file_is_an_empty_partition_unless_it_had_rows() {
            let dir = tempfile::tempdir().expect("dir");
            let (missing, port) = (dir.path().join("missing.arrow"), serve_shuffle_files());
            let read = async |path: &Path, num_rows| {
                let config = SessionConfig::new_with_ballista();
                read_shuffle_file(path, num_rows, port, DataType::Utf8, config).await
            };

            for num_rows in [Some(0), None] {
                let rows = read(&missing, num_rows).await;
                assert_eq!(rows.expect("an empty partition"), [], "{num_rows:?}");
            }
            // A partition kept in memory is there even without rows.
            let in_memory = format!("memory://{}/1/0", uuid::Uuid::new_v4());
            for (path, num_rows) in [(&*missing, 5), (Path::new(&in_memory), 0)] {
                let lost = read(path, Some(num_rows)).await;
                assert!(matches!(
                    BallistaError::from(lost.expect_err("the partition is lost")),
                    BallistaError::FetchFailed(executor, 1, 0, _) if executor == "executor-1"
                ));
            }
        }

        /// A fetch that cannot connect tries again on a new connection.
        #[tokio::test]
        async fn a_fetch_is_retried_on_a_new_connection() {
            let dir = tempfile::tempdir().expect("dir");
            let path = dir.path().join("data.arrow");
            let written = write_shuffle_file(&path);
            let attempts = Arc::new(AtomicUsize::new(0));
            let counted = Arc::clone(&attempts);
            let config = SessionConfig::new_with_ballista()
                .with_ballista_shuffle_reader_force_remote_read(true)
                .with_ballista_override_create_grpc_client_endpoint(Arc::new(move |endpoint| {
                    match counted.fetch_add(1, Ordering::Relaxed) {
                        0 => Err("connection reset by peer".into()),
                        _ => Ok(endpoint),
                    }
                }));

            let port = serve_shuffle_files();
            let rows = read_shuffle_file(&path, Some(3), port, DataType::Utf8, config).await;
            assert_eq!(rows.expect("the retry succeeds"), [written]);
            assert!(attempts.load(Ordering::Relaxed) > 1);
        }

        /// With TLS on, a fetch dials `https` and passes the endpoint through the override
        /// that gives it the node's certificate.
        #[tokio::test]
        async fn a_fetch_uses_the_clusters_tls_settings() {
            let (dialled, attempts) = std::sync::mpsc::channel();
            let config = SessionConfig::new_with_ballista()
                .with_ballista_use_tls(true)
                .with_ballista_shuffle_reader_force_remote_read(true)
                .with_ballista_override_create_grpc_client_endpoint(Arc::new(move |endpoint| {
                    dialled.send(endpoint.uri().to_string())?;
                    Err("refused by the test".into())
                }));

            let path = Path::new("data.arrow");
            let result = read_shuffle_file(path, Some(1), 1, DataType::Utf8, config).await;
            result.expect_err("the test refuses every connection");
            let mut dialled: Vec<_> = attempts.try_iter().collect();
            dialled.dedup();
            assert_eq!(dialled, ["https://127.0.0.1:1/"]);
        }

        /// The scheduler reruns the map stage only when it is told which fetch failed, and
        /// a failure reaches the task shared and wrapped in an Arrow error.
        #[test]
        fn a_fetch_failure_inside_a_shared_error_is_reported_as_one() {
            let lost =
                BallistaError::FetchFailed("executor-1".to_string(), 2, 3, "gone".to_string());
            let arrow = ArrowError::ExternalError(Box::new(lost));
            let shared = Arc::new(DataFusionError::ArrowError(Box::new(arrow), None));
            let error = BallistaError::from(DataFusionError::Shared(Arc::clone(&shared)));

            let expected = FetchPartitionError {
                executor_id: "executor-1".to_string(),
                map_stage_id: 2,
                map_partition_id: 3,
            };
            assert_eq!(
                FailedTask::from(error).failed_reason,
                Some(FailedReason::FetchPartitionError(expected))
            );
        }

        /// Tasks can keep every thread of their runtime busy. A connection driven there
        /// would miss the answers to its keepalives and close, and the fetch would fail.
        #[tokio::test]
        async fn a_task_fetches_over_a_connection_on_the_poll_loops_runtime() {
            let test = "shared_job_state::tests::ballista_fork::a_task_fetches_over_a_connection_on_the_poll_loops_runtime";
            if !run_test_in_own_process(test) {
                return;
            }
            let dir = tempfile::tempdir().expect("dir");
            let server = SchedulerGrpcServer::new(scheduler_in_memory().await);
            let mut poll_loop = std::pin::pin!(execution_loop::poll_loop(
                SchedulerGrpcClient::new(server),
                executor(dir.path()),
                BallistaCodec::<LogicalPlanNode, PhysicalPlanNode>::default(),
                None,
                None,
                None,
                ExecutorHealth::new(),
            ));
            assert!(futures::poll!(&mut poll_loop).is_pending());

            let path = dir.path().join("data.arrow");
            let (written, port) = (write_shuffle_file(&path), serve_shuffle_files());
            let (connected, connections) = std::sync::mpsc::channel();
            let config = SessionConfig::new_with_ballista()
                .with_ballista_shuffle_reader_force_remote_read(true)
                .with_ballista_override_create_grpc_client_endpoint(Arc::new(move |endpoint| {
                    connected.send(tokio::runtime::Handle::current().id())?;
                    Ok(endpoint)
                }));
            let task = tokio::task::spawn_blocking(move || {
                let runtime = tokio::runtime::Runtime::new().expect("the task's runtime");
                let read = read_shuffle_file(&path, Some(3), port, DataType::Utf8, config);
                runtime.block_on(read)
            });
            let rows = task.await.expect("join").expect("the file is read");
            assert_eq!(rows, [written]);
            let mut connections: Vec<_> = connections.try_iter().collect();
            connections.dedup();
            assert_eq!(connections, [tokio::runtime::Handle::current().id()]);
        }

        /// A peer that sends one batch, and then no more and no end.
        struct StalledPeer(RecordBatch);

        #[async_trait::async_trait]
        impl ResultBackend for StalledPeer {
            async fn fetch(
                &self,
                _: Action,
                _: Ticket,
            ) -> Result<BoxedFlightStream<FlightData>, tonic::Status> {
                let rows = stream::iter([Ok(self.0.clone())]).chain(stream::pending());
                let rows = FlightDataEncoderBuilder::new().build(rows);
                Ok(Box::pin(rows.map_err(tonic::Status::from)))
            }
        }

        /// Reads `first` from a peer that sends no other batch, and returns the read of the
        /// rest. From then on the clock is paused.
        async fn read_until_the_peer_stalls(
            path: &Path,
            port: u16,
            first: &RecordBatch,
            config: SessionConfig,
        ) -> impl Future<Output = datafusion::error::Result<Vec<RecordBatch>>> {
            let config = config
                .with_batch_size(2)
                .with_ballista_shuffle_reader_force_remote_read(true);
            let rows = open_shuffle_file(path, None, port, DataType::Utf8, config);
            let mut rows = rows.expect("the read starts");
            let read = timeout(Duration::from_secs(30), rows.next()).await;
            let read = read.expect("in time").expect("a batch").expect("no error");
            assert_eq!(read, *first);
            tokio::time::pause();
            rows.try_collect()
        }

        /// The cause of the failed fetch that the scheduler is told of.
        fn fetch_failure(error: DataFusionError) -> String {
            let BallistaError::FetchFailed(executor, 1, 0, cause) = error.into() else {
                panic!("the scheduler is not told which fetch failed");
            };
            assert_eq!(executor, "executor-1");
            cause
        }

        /// A peer can stop sending rows and still answer keepalives. The read must fail,
        /// so that the scheduler can rerun the stage, and not wait for ever.
        async fn check_that_a_stalled_read_fails(
            path: &Path,
            port: u16,
            first: &RecordBatch,
            flight: bool,
        ) {
            let config = SessionConfig::new_with_ballista()
                .with_ballista_shuffle_reader_remote_prefer_flight(flight)
                .with_ballista_override_create_grpc_client_endpoint(Arc::new(|endpoint| {
                    // The test moves the clock past any keepalive.
                    Ok(endpoint.http2_keep_alive_interval(Duration::from_hours(24)))
                }));
            let rest = read_until_the_peer_stalls(path, port, first, config).await;
            let mut rest = std::pin::pin!(rest);

            // The time in which the task itself does not read does not count.
            tokio::time::advance(Duration::from_secs(301)).await;
            let early = timeout(Duration::from_secs(299), &mut rest).await;
            assert!(early.is_err(), "a slow reader's fetch fails: {early:?}");
            let rest = timeout(Duration::from_secs(2), rest).await;
            let rest = rest.expect("the read still waits after five minutes");
            let cause = fetch_failure(rest.expect_err("the read fails"));
            assert!(cause.contains("no data received for 300s"), "{cause}");
        }

        /// Serves a [`StalledPeer`], and returns its batch and port.
        fn serve_a_stalled_peer() -> (RecordBatch, u16) {
            let values: ArrayRef = Arc::new(StringArray::from(vec!["a", "b"]));
            let batch = RecordBatch::try_from_iter([("s", values)]).expect("batch");
            let peer = StalledPeer(batch.clone());
            (batch, serve_flight(ServingFlightService::new(peer)))
        }

        #[tokio::test]
        async fn a_read_from_a_peer_that_stops_sending_fails() {
            let (batch, port) = serve_a_stalled_peer();
            check_that_a_stalled_read_fails(Path::new("data.arrow"), port, &batch, true).await;
        }

        /// The same for a read that takes the file's bytes in blocks.
        #[tokio::test]
        async fn a_block_transfer_that_stops_half_way_fails() {
            let dir = tempfile::tempdir().expect("dir");
            let path = dir.path().join("data.arrow");
            let (first, port) = serve_half_a_shuffle_file(&path).await;
            check_that_a_stalled_read_fails(&path, port, &first, false).await;
        }

        /// A busy peer has a minute to answer a keepalive, which here goes out after ten
        /// seconds without data.
        #[tokio::test]
        async fn a_connection_waits_a_minute_for_a_keepalive_answer() {
            let (batch, port) = serve_a_stalled_peer();
            let silenced = Arc::new(tokio::sync::Notify::new());
            let (port, _) = relay(port, u64::MAX, Arc::clone(&silenced)).await;
            let config = SessionConfig::new_with_ballista()
                .with_ballista_override_create_grpc_client_endpoint(Arc::new(|endpoint| {
                    Ok(endpoint.http2_keep_alive_interval(Duration::from_secs(10)))
                }));
            let path = Path::new("data.arrow");
            let rest = read_until_the_peer_stalls(path, port, &batch, config).await;
            let mut rest = std::pin::pin!(rest);
            silenced.notify_one();

            let early = timeout(Duration::from_secs(65), &mut rest).await;
            assert!(early.is_err(), "the connection is closed early: {early:?}");
            let rest = timeout(Duration::from_secs(10), rest).await;
            let rest = rest.expect("the peer is not given up on");
            let cause = fetch_failure(rest.expect_err("the read fails"));
            assert!(!cause.contains("no data received"), "{cause}");
        }

        /// The size of the receive windows a client opens for a stream and for the whole
        /// connection, from the first bytes it sends (RFC 9113, sections 3.4 and 6).
        fn receive_windows(sent: &[u8]) -> (Option<u32>, Option<u32>) {
            let number = |bytes: &[u8]| bytes.iter().fold(0, |n, b| n << 8 | u32::from(*b));
            let mut frames = sent
                .strip_prefix(b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n")
                .expect("the connection preface");
            let (mut stream, mut connection) = (None, None);
            while let Some((header, rest)) = frames.split_at_checked(9) {
                let length = usize::try_from(number(&header[..3])).expect("length");
                let Some((payload, rest)) = rest.split_at_checked(length) else {
                    break;
                };
                match (header[3], number(&header[5..])) {
                    // SETTINGS, of which 4 is SETTINGS_INITIAL_WINDOW_SIZE.
                    (4, 0) if stream.is_none() => {
                        let settings = payload.as_chunks::<6>().0.iter();
                        let mut window = settings.filter(|setting| setting[..2] == [0, 4]);
                        stream = window.next().map(|setting| number(&setting[2..]));
                    }
                    // WINDOW_UPDATE adds to the 65,535 bytes a connection starts with.
                    (8, 0) if connection.is_none() => {
                        connection = Some(65_535 + number(payload));
                    }
                    _ => {}
                }
                frames = rest;
            }
            (stream, connection)
        }

        /// With small receive windows a large shuffle waits for one round trip after another.
        #[tokio::test]
        async fn a_fetch_opens_the_configured_receive_windows() {
            const MIB: u32 = 1024 * 1024;
            let dir = tempfile::tempdir().expect("dir");
            let path = dir.path().join("data.arrow");
            let written = write_shuffle_file(&path);
            let config = SessionConfig::new_with_ballista()
                .with_ballista_shuffle_reader_force_remote_read(true);
            let configured = config
                .clone()
                .set_str("ballista.client.initial_stream_window_size", "3145728")
                .set_str("ballista.client.initial_connection_window_size", "7340032");
            for (config, stream, connection) in
                [(config, 16 * MIB, 64 * MIB), (configured, 3 * MIB, 7 * MIB)]
            {
                let (port, sent) = relay(serve_shuffle_files(), u64::MAX, Arc::default()).await;
                let rows = read_shuffle_file(&path, Some(3), port, DataType::Utf8, config).await;
                assert_eq!(
                    rows.expect("the file is read"),
                    std::slice::from_ref(&written)
                );
                let windows = receive_windows(&sent.lock());
                assert_eq!(windows, (Some(stream), Some(connection)));
            }
        }

        /// Only a Flight read decodes a Vortex shuffle file.
        #[test]
        fn remote_reads_use_flight_by_default() {
            for config in [
                SessionConfig::new_with_ballista(),
                SessionConfig::new().ballista_restricted_configuration(),
            ] {
                assert!(config.ballista_shuffle_reader_remote_prefer_flight());
            }
        }

        /// Spice's executors send none, and register with their first poll.
        #[tokio::test]
        async fn an_executor_without_operating_system_details_registers() {
            let scheduler = scheduler_in_memory().await;
            let polled = scheduler.poll_work(poll()).await;
            polled.expect("the poll is accepted");

            let executors = &scheduler.state.executor_manager;
            let registered = executors.get_executor_metadata("executor-1").await;
            assert_eq!(
                registered.expect("the executor registered").os_info,
                ExecutorOperatingSystemSpecification::default()
            );
        }

        /// The scheduler's event loop waits for each save, so a store that never
        /// answers must not hold it up.
        #[tokio::test(start_paused = true)]
        async fn a_save_that_stalls_is_given_up() {
            let scheduler = scheduler_with_a_finished_job(Duration::from_hours(24)).await;

            let job = JobId::new("j");
            let start = tokio::time::Instant::now();
            let save = scheduler.state.task_manager.update_job(&job);
            timeout(Duration::from_secs(60), save)
                .await
                .expect("the save is given up within a minute")
                .expect("the job goes on");
            assert!(
                start.elapsed() > Duration::from_secs(5),
                "a slow save has time"
            );

            // The scheduler lets go of an ended job after its last save.
            let jobs = scheduler.state.task_manager.get_running_job_cache();
            let graph = Arc::clone(&jobs[&job].execution_graph);
            drop(jobs);
            scheduler.cancel_job(job).await.expect("cancel");
            sleep(Duration::from_secs(60)).await;
            let holders = Arc::strong_count(&graph);
            assert_eq!(holders, 1, "the last save of an ended job is not given up");
        }

        /// Task updates need the job's graph while it is saved, and a later save must
        /// not start before an earlier one ends.
        #[tokio::test(start_paused = true)]
        async fn a_save_is_awaited_and_leaves_the_graph_unlocked() {
            let scheduler = scheduler_with_a_finished_job(Duration::from_secs(2)).await;

            let (tasks, job) = (scheduler.state.task_manager.clone(), JobId::new("j"));
            let graph = Arc::clone(&tasks.get_running_job_cache()[&job].execution_graph);
            let save = tokio::spawn(async move { tasks.update_job(&job).await });
            sleep(Duration::from_secs(1)).await;

            assert!(!save.is_finished(), "the save was not awaited");
            assert!(
                graph.try_write().is_ok(),
                "the graph is locked while it is saved"
            );
            save.await.expect("join").expect("the job goes on");
        }

        /// If a slow save of the running job ended after the save of its failure, clients would
        /// read an ended job as running. Task updates need the graph during both saves.
        #[tokio::test(start_paused = true)]
        async fn a_cancelled_job_is_not_overwritten_by_an_earlier_save() {
            let slow = Arc::new(ThrottledStore::new(
                InMemory::new(),
                ThrottleConfig::default(),
            ));
            let state = Arc::new(test_state_on(Arc::clone(&slow) as _));
            let cluster = Arc::new(InMemoryClusterState::default());
            let scheduler = scheduler(BallistaCluster::new(cluster, state)).await;
            let (job, report) = job_with_a_first_stage_to_report(&scheduler).await;
            let tasks = &scheduler.state.task_manager;
            // The first stage succeeds, and the scheduler saves the job with its next stage.
            assert_eq!(tasks.total_pending_tasks().await, 0);
            slow.config_mut(|config| config.wait_put_per_call = Duration::from_secs(4));
            scheduler.poll_work(report).await.expect("the poll");
            sleep(Duration::from_secs(1)).await;
            assert!(tasks.total_pending_tasks().await > 0, "no next stage");

            let graph = Arc::clone(&tasks.get_running_job_cache()[&job].execution_graph);
            slow.config_mut(|config| config.wait_put_per_call = Duration::from_secs(1));
            scheduler.cancel_job(job.clone()).await.expect("cancel");
            sleep(Duration::from_secs(1)).await;
            let during_save = tasks.get_job_status(&job).await.expect("read the status");
            for _ in 0..40 {
                sleep(Duration::from_millis(500)).await;
                assert!(
                    graph.try_write().is_ok(),
                    "the graph is locked while it is saved"
                );
            }
            let status = tasks.get_job_status(&job).await.expect("read the status");
            let status = status.expect("the job is known").status;
            assert!(
                matches!(&status, Some(Status::Failed(failed)) if failed.error == "Cancelled"),
                "{status:?}"
            );
            let during_save = during_save.expect("the job is known").status;
            assert!(
                matches!(during_save, Some(Status::Running(_))),
                "the cancel did not wait for a save: {during_save:?}"
            );
        }

        /// A scheduler that is shutting down must leave new and orphaned jobs to its peers.
        #[tokio::test]
        async fn a_draining_scheduler_takes_no_new_or_recovered_job() {
            let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
            let (submitter, job) = (test_state_on(Arc::clone(&store)), JobId::new("j"));
            submitter
                .accept_job(&job, "test", 0)
                .expect("the submitting scheduler should accept the job");
            submitter
                .submit_job(job.clone(), &running_graph(&submitter, "s"), None)
                .await
                .expect("the running job should be saved for other schedulers");
            let cluster = Arc::new(InMemoryClusterState::default());
            let cluster = BallistaCluster::new(cluster, Arc::new(test_state_on(store)));
            let scheduler = scheduler(cluster).await;
            scheduler.start_draining();

            let ctx = SessionContext::new_with_config(SessionConfig::new_with_ballista());
            let query = ctx.sql("SELECT 1").await.expect("the query plans");
            let new_job = scheduler
                .submit_job_with_id("new", "", Arc::new(ctx), query.logical_plan(), None)
                .await;
            let new_job = new_job.map(|_| ()).expect_err("no new job");
            let recovered = scheduler.recover_job(&job).await;
            let recovered = recovered.map(|_| ()).expect_err("no recovered job");
            for refused in [new_job, recovered] {
                assert!(
                    matches!(&refused, BallistaError::GrpcError(status)
                        if status.code() == tonic::Code::Unavailable),
                    "{refused}"
                );
            }
            assert_eq!(scheduler.state.task_manager.running_job_number(), 0);
        }

        /// The plan of a stage that has succeeded does not change, so only the first save of
        /// its job encodes it.
        #[tokio::test]
        async fn a_succeeded_stages_plan_is_encoded_once() {
            let state = test_state_on(Arc::new(InMemory::new()));
            let graph = running_graph(&state, "s");
            let ExecutionStage::Successful(succeeded) = &graph.stages()[&1] else {
                panic!("the stage has not succeeded");
            };
            succeeded
                .encoded_plan
                .set(b"the plan kept from an earlier save".to_vec())
                .expect("no save has encoded the plan yet");
            let kept = succeeded.encoded_plan.get().expect("the kept plan");
            let saved = execution_graph_to_bytes(graph.as_ref(), &state.codec);
            let saved = saved.expect("encode the graph");
            assert!(
                saved.windows(kept.len()).any(|bytes| bytes == kept),
                "the save encoded the plan again"
            );

            let graph = running_graph(&state, "s");
            execution_graph_to_bytes(graph.as_ref(), &state.codec).expect("encode the graph");
            let ExecutionStage::Successful(succeeded) = &graph.stages()[&1] else {
                panic!("the stage has not succeeded");
            };
            assert!(
                succeeded.encoded_plan.get().is_some(),
                "the save kept no plan"
            );
        }

        /// Rows that arrive while an earlier write is under way must not wait in memory for
        /// the next batch of a slow source.
        #[test]
        fn a_shuffle_writer_writes_what_it_holds_while_its_input_waits() {
            let batch = |values| {
                let values: ArrayRef = Arc::new(Int64Array::from_iter_values(values));
                RecordBatch::try_from_iter([("v", values)]).expect("one column makes a batch")
            };
            let batches = [batch(0..10_000), batch(10_000..20_000)];

            // Declared before the input, so that the input, which can release the held thread, is
            // dropped first: dropping the runtime waits for its blocking thread.
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .max_blocking_threads(1)
                .build()
                .expect("a runtime with one blocking thread");

            // The writer writes on the runtime's blocking pool, whose one thread takes work in order,
            // so holding it until a third batch is asked for makes the second arrive before any write.
            let (release, held) = std::sync::mpsc::channel::<()>();
            let (expired, mut hold_expired) = tokio::sync::oneshot::channel();
            let (mut release, mut hold) = (Some(release), Some((held, expired)));
            let mut arriving = batches.clone().into_iter();
            let input = stream::poll_fn(move |_| {
                if let Some((held, expired)) = hold.take() {
                    tokio::task::spawn_blocking(move || {
                        let released = held.recv_timeout(Duration::from_secs(5));
                        if released == Err(std::sync::mpsc::RecvTimeoutError::Timeout) {
                            // Fails when the test has already ended.
                            let _ = expired.send(());
                        }
                    });
                }
                let next = arriving.next();
                if next.is_none() {
                    drop(release.take());
                    return Poll::Pending;
                }
                Poll::Ready(next.map(Ok))
            });
            let mut input: SendableRecordBatchStream =
                Box::pin(RecordBatchStreamAdapter::new(batches[0].schema(), input));

            let dir = tempfile::tempdir().expect("a temporary directory for the shuffle file");
            let path = dir.path().join("data.arrow");
            // The batches read back, and how the reading ended: with an error where the file still
            // being written ends inside a message.
            let on_disk = || {
                let mut read = Vec::new();
                let mut read_all = || -> Result<(), ArrowError> {
                    let file = std::fs::File::open(&path)?;
                    for batch in arrow_ipc::reader::StreamReader::try_new(file, None)? {
                        read.push(batch?);
                    }
                    Ok(())
                };
                let ended = read_all();
                (read, ended)
            };
            let values = |batches: &[RecordBatch]| -> Vec<i64> {
                let columns = batches.iter().map(|batch| batch.column(0));
                columns
                    .flat_map(|column| column.as_primitive::<Int64Type>().values().to_vec())
                    .collect()
            };
            runtime.block_on(async {
                let write_time = Time::new();
                let write = write_stream_to_disk(&mut input, &path, &write_time, 8, None);
                let both_written = async {
                    while on_disk().0 != batches {
                        sleep(Duration::from_millis(5)).await;
                    }
                };
                tokio::select! {
                    // An expired hold means the order above was not kept, whatever is on disk.
                    biased;
                    Ok(()) = &mut hold_expired => {
                        panic!("the writer did not ask for a third batch within 5 s while its first write was held")
                    }
                    _ = write => panic!("the writer ended although its input has not"),
                    written = timeout(Duration::from_secs(10), both_written) => if written.is_err() {
                        let (read, ended) = on_disk();
                        let (read, expected) = (values(&read), values(&batches));
                        let wrong = read.iter().zip(&expected).position(|(read, sent)| read != sent);
                        panic!(
                            "both batches are not on disk while the input waits: {} of {} values, \
                             first wrong value at {wrong:?}, reading ended with {ended:?}",
                            read.len(),
                            expected.len()
                        );
                    }
                }
            });
        }

        /// A later poll can start a stage whose event was lost. Until one does, the
        /// scheduler's sweep must, or the stage's tasks do not count as waiting.
        #[tokio::test(start_paused = true)]
        async fn a_stage_whose_event_was_lost_is_started_without_a_poll() {
            let scheduler = scheduler_in_memory().await;
            let (job, report) = job_with_a_first_stage_to_report(&scheduler).await;
            let tasks = &scheduler.state.task_manager;
            let executors = &scheduler.state.executor_manager;
            let executor = executors.get_executor_metadata("executor-1").await;
            let graph = Arc::clone(&tasks.get_running_job_cache()[&job].execution_graph);
            let lost = graph
                .write()
                .await
                .update_task_status(
                    &executor.expect("the executor registered"),
                    report.into_inner().task_status,
                    1,
                    1,
                )
                .expect("the first stage succeeds");
            assert!(
                matches!(&lost[..], [QueryStageSchedulerEvent::JobUpdated(id)] if *id == job),
                "{lost:?}"
            );
            assert_eq!(tasks.total_pending_tasks().await, 0);

            sleep(Duration::from_mins(1)).await;
            assert_eq!(tasks.total_pending_tasks().await, 2);
        }

        /// A lock on the job table held while waiting for one job's graph can block every
        /// thread of the scheduler.
        #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
        async fn waiting_for_a_graph_leaves_the_job_table_unlocked() {
            let scheduler = scheduler_in_memory().await;
            let ctx = Arc::new(SessionContext::new());
            let query = ctx.sql("SELECT 1").await.expect("the query plans");
            let (tasks, job) = (&scheduler.state.task_manager, JobId::new("j"));
            // Submitting the job again writes to the part of the table that holds it.
            let submit = || {
                let (tasks, job, ctx) = (tasks.clone(), job.clone(), Arc::clone(&ctx));
                let plan = query.logical_plan().clone();
                tasks.queue_job(&job, "", 0).expect("queue");
                let submitted =
                    async move { tasks.submit_job(&job, "", ctx, &plan, 0, None).await };
                timeout(Duration::from_secs(30), tokio::spawn(submitted))
            };

            for lost_executor in [true, false] {
                submit()
                    .await
                    .expect("in time")
                    .expect("join")
                    .expect("submit");
                let graph = Arc::clone(&tasks.get_running_job_cache()[&job].execution_graph);
                let _held = graph.write().await;
                let mut waiting = std::pin::pin!(async {
                    if lost_executor {
                        tasks.executor_lost("executor-1").await.map(|_| 0)
                    } else {
                        Ok(tasks.total_pending_tasks().await)
                    }
                });
                assert!(futures::poll!(&mut waiting).is_pending());

                let submitted = submit().await;
                let submitted = submitted.unwrap_or_else(|_| {
                    panic!("the job table is locked (executor lost: {lost_executor})")
                });
                submitted.expect("join").expect("submit");
            }
        }

        /// Only the scheduler's sweep finds a job whose completion event was lost, and
        /// tells the query's client. The job must read as successful at all times: a
        /// client that reads an older status while the final one is saved can time out.
        #[tokio::test(start_paused = true)]
        async fn a_finished_job_is_closed_and_never_reads_as_running() {
            let scheduler = scheduler_with_a_finished_job(Duration::from_secs(2)).await;

            let mut updates = scheduler.subscribe_job_updates();
            let (tasks, job) = (&scheduler.state.task_manager, JobId::new("j"));
            let graph = Arc::clone(&tasks.get_running_job_cache()[&job].execution_graph);
            let done = Status::Successful(SuccessfulJob::default());
            graph.write().await.update_status(JobStatus {
                job_id: "j".to_string(),
                job_name: "test".to_string(),
                status: Some(done),
            });

            for _ in 0..120 {
                assert!(
                    graph.try_write().is_ok(),
                    "the graph is locked while it is saved"
                );
                let status = tasks.get_job_status(&job).await.expect("read the status");
                let status = status.expect("the job is known").status;
                assert!(matches!(status, Some(Status::Successful(_))), "{status:?}");
                sleep(Duration::from_millis(500)).await;
            }
            assert_eq!(tasks.running_job_number(), 0, "the job was never closed");
            let update = updates.try_recv().expect("the client is told");
            assert_eq!(
                (update.job_id, update.state),
                (job, job_state_event::JobState::Completed)
            );
            let holders = Arc::strong_count(&graph);
            assert_eq!(holders, 1, "the scheduler still holds the closed job");
        }

        /// The first retry comes after about 100 ms, and later ones about 30 seconds apart.
        /// Each wait is drawn from within half of its length.
        #[tokio::test(start_paused = true)]
        async fn an_executor_polls_less_often_while_its_scheduler_is_down() {
            let test = "shared_job_state::tests::ballista_fork::an_executor_polls_less_often_while_its_scheduler_is_down";
            if !run_test_in_own_process(test) {
                return;
            }
            let work_dir = tempfile::tempdir().expect("dir");
            let polls = Arc::new(AtomicUsize::new(0));
            let counted = Arc::clone(&polls);
            let client =
                SchedulerGrpcClient::new(tonic::service::interceptor::InterceptedService::new(
                    SchedulerGrpcServer::new(scheduler_in_memory().await),
                    move |request| match counted.fetch_add(1, Ordering::Relaxed) {
                        0 => Ok(request),
                        _ => Err(tonic::Status::unavailable("the scheduler is down")),
                    },
                ));
            let mut poll_loop = std::pin::pin!(execution_loop::poll_loop(
                client,
                executor(work_dir.path()),
                BallistaCodec::<LogicalPlanNode, PhysicalPlanNode>::default(),
                None,
                None,
                None,
                ExecutorHealth::new(),
            ));

            let second = timeout(Duration::from_secs(1), &mut poll_loop).await;
            second.expect_err("the executor goes on");
            let in_a_second = polls.load(Ordering::Relaxed);
            assert!(in_a_second > 4, "{in_a_second} polls in a second");
            // At most 15 waits before they reach 30 seconds, and then 80 to 240 an hour.
            let hour = timeout(Duration::from_hours(1), &mut poll_loop).await;
            hour.expect_err("the executor goes on");
            let later = polls.load(Ordering::Relaxed) - in_a_second;
            assert!((80..=255).contains(&later), "{later} polls in an hour");
        }

        /// The scheduler learns that a task ended from the executor's next poll. A query
        /// must end although the poll that first says so fails.
        #[tokio::test]
        async fn a_task_status_is_sent_again_after_failed_polls() {
            // A poll loop makes its runtime the one that all shuffle fetches of the
            // process connect on.
            let test = "shared_job_state::tests::ballista_fork::a_task_status_is_sent_again_after_failed_polls";
            if !run_test_in_own_process(test) {
                return;
            }
            let scheduler = scheduler_in_memory().await;
            let ctx = SessionContext::new_with_config(SessionConfig::new_with_ballista());
            let plan = ctx.sql("SELECT 1").await.expect("the query plans");
            let job = scheduler
                .submit_job("", Arc::new(ctx), plan.logical_plan(), None)
                .await
                .expect("submit");
            let tasks = &scheduler.state.task_manager;
            let work_dir = tempfile::tempdir().expect("dir");
            let executor = executor(work_dir.path());
            let vcores = Arc::new(tokio::sync::Semaphore::new(8));
            let test = async {
                while tasks.total_pending_tasks().await == 0 {
                    sleep(Duration::from_millis(1)).await;
                }
                // The first poll gets the task. The next ones fail until the task has ended.
                // It gives its vcore back only after it has handed its status to the poll
                // loop, so the last poll that fails carries the status.
                let (mut polls, mut polls_after_end) = (0, 0);
                let (free, output) = (Arc::clone(&vcores), work_dir.path().to_path_buf());
                let client =
                    SchedulerGrpcClient::new(tonic::service::interceptor::InterceptedService::new(
                        SchedulerGrpcServer::new(scheduler.clone()),
                        move |request| {
                            polls += 1;
                            let mut files = std::fs::read_dir(&output)?;
                            if files.next().is_some() && free.available_permits() == 8 {
                                polls_after_end += 1;
                            }
                            if polls == 1 || polls_after_end > 2 {
                                return Ok(request);
                            }
                            Err(tonic::Status::unavailable("the scheduler is down"))
                        },
                    ));
                let codec = BallistaCodec::<LogicalPlanNode, PhysicalPlanNode>::default();
                let health = ExecutorHealth::new();
                let poll_loop = execution_loop::poll_loop(
                    client,
                    executor,
                    codec,
                    None,
                    None,
                    Some(vcores),
                    health,
                );
                let done = async {
                    loop {
                        let status = tasks.get_job_status(&job).await.expect("read the status");
                        match status.expect("the job is known").status {
                            Some(Status::Successful(_)) => break,
                            Some(Status::Failed(failed)) => panic!("{failed:?}"),
                            _ => sleep(Duration::from_millis(10)).await,
                        }
                    }
                };
                tokio::select! {
                    ended = poll_loop => panic!("the poll loop ended: {ended:?}"),
                    () = done => {}
                }
            };
            timeout(Duration::from_secs(30), test)
                .await
                .expect("the query ends");
        }
    }
}
