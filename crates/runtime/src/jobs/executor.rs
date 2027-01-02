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

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use arrow::array::RecordBatch;
use std::time::Duration;
use tokio::sync::RwLock;
use tokio_util::sync::CancellationToken;
use tracing::Instrument;

use runtime_auth::anonymous::LOCAL_OPERATOR_ID;
use runtime_auth::{AuthRequestContext, LocalPrincipal};
use runtime_request_context::{AsyncMarker, Protocol, RequestContext};

use crate::datafusion::DataFusion;
use crate::datafusion::query::{QueryBuilder, QueryHandle, QueryHandleError};
use crate::jobs::SubmitQueryRequest;
use crate::jobs::state::JobErrorCode;

use super::admission::{
    Admission, Budgets, Limits as JobLimits, MAX_JOB_REQUEST_BYTES, MAX_JOB_RESULT_BYTES, Refusal,
    StoredEntry,
};
use super::error::Error;
use super::state::{JobResult, JobState, JobStatus, now_ms_or_zero, now_us_or_zero};
use super::store::JobStore;
use super::{JobCaller, Result};
use runtime_metrics::async_queries::{self as async_query_metrics, ActiveStatus, RejectionReason};

/// How a job comes to be driven by this scheduler.
enum Start {
    /// It was submitted here: start it.
    Submitted,
    /// It was taken over from a scheduler that stopped: this is the state the
    /// takeover wrote.
    TakenOver(Box<JobState>),
}

/// How a job's distributed query and the writing of its results ended, when neither a
/// cancellation nor the timeout stopped them first.
enum JobRun {
    /// Every result chunk was written.
    Finished(JobResult),
    /// The query could not be planned or submitted, it failed, or its results could not be
    /// read back.
    Failed(JobErrorCode, String),
    /// Writing the results to the job store failed.
    WriteFailed(Error),
}

/// When a job submitted at `created_at_ms` with `timeout_seconds` must stop, or `None` when that
/// is too far ahead to represent (in effect, never).
fn job_deadline(created_at_ms: u64, timeout_seconds: u64) -> Option<tokio::time::Instant> {
    let deadline_ms = created_at_ms.saturating_add(timeout_seconds.saturating_mul(1_000));
    let remaining = Duration::from_millis(deadline_ms.saturating_sub(now_ms_or_zero()));
    tokio::time::Instant::now().checked_add(remaining)
}

/// The timeout, in seconds, an async query job runs under: the caller's `timeout_seconds`, or
/// `runtime.query.timeout` (`query_timeout`) when the caller sets none. A `timeout_seconds` longer
/// than `runtime.query.timeout` is refused rather than shortened. A `runtime.query.timeout` with a
/// fraction of a second rounds up to the next second, so a job that sets none never stops before
/// the configured time.
fn job_timeout_seconds(
    requested: Option<u64>,
    query_timeout: Option<Duration>,
) -> Result<Option<u64>> {
    match (requested, query_timeout) {
        (Some(requested), Some(limit)) if Duration::from_secs(requested) > limit => {
            Err(Error::TimeoutAboveQueryTimeout {
                requested,
                limit: format_seconds(limit),
            })
        }
        (Some(requested), _) => Ok(Some(requested)),
        (None, Some(limit)) => Ok(Some(
            limit
                .as_secs()
                .saturating_add(u64::from(limit.subsec_nanos() > 0)),
        )),
        (None, None) => Ok(None),
    }
}

/// `duration` in seconds as a person writes it: `5`, `1.5`, `300`.
fn format_seconds(duration: Duration) -> String {
    let seconds = duration.as_secs_f64();
    format!("{seconds}")
}

/// The error a refused submission gets, counted by reason.
fn refusal_error(refusal: Refusal) -> Error {
    match refusal {
        Refusal::QueueFull { pending } => {
            async_query_metrics::track_submission_rejected(RejectionReason::QueueFull);
            Error::QueueFull { pending }
        }
        Refusal::ResultBudget {
            stored_bytes,
            oldest_expiry_ms,
        } => {
            async_query_metrics::track_submission_rejected(RejectionReason::ResultBudget);
            Error::ResultBudgetFull {
                stored_bytes,
                oldest_expiry_ms,
            }
        }
    }
}

/// Logs how a job's background task ended, and returns the result it keeps when it succeeded
/// here. A driver that another scheduler took the job from stops at its next write; that is not
/// a failure, and the job's result then counts where it finished.
fn report_job_end(
    job_id: &str,
    result: Result<Option<StoredEntry>>,
    what: &str,
) -> Option<StoredEntry> {
    match result {
        Ok(stored) => stored,
        Err(Error::JobTakenOver { .. }) => {
            tracing::debug!(
                job_id,
                "Stopped driving the job: another scheduler took it over"
            );
            None
        }
        Err(e) => {
            tracing::error!(job_id = %job_id, error = %e, "{what}");
            None
        }
    }
}

/// Tracks an active job's cancellation token and query handle (once submitted).
struct ActiveJobInfo {
    cancel_token: CancellationToken,
    /// The Ballista scheduler job ID, set once submitted to the scheduler.
    query_handle: Option<QueryHandle>,
}

/// Manages background execution of async query jobs.
///
/// The `JobExecutor` coordinates asynchronous query execution by:
/// 1. Creating jobs in the `JobStore`
/// 2. Submitting queries via `Query::submit_distributed` to get a `QueryHandle`
/// 3. Polling the `QueryHandle` for completion
/// 4. Writing results to the `JobStore` when complete
pub struct JobExecutor {
    job_store: Arc<JobStore>,
    df: Arc<DataFusion>,
    /// Tracks active jobs by Spice `job_id`
    active_jobs: Arc<RwLock<std::collections::HashMap<String, ActiveJobInfo>>>,
    /// Starts jobs and keeps each caller's budget on this scheduler as they start and finish.
    runner: Runner,
}

/// A job accepted by this scheduler that waits for its caller's running slot.
struct PendingJob {
    owner: String,
    /// The context the job runs under: the submitting request's, or, for a job taken over from
    /// a scheduler that stopped, its owner's rebuilt by [`owner_context`].
    context: Arc<RequestContext>,
    /// Where the job's record is: a job admitted to wait is held here before its record is
    /// written, so a slot freed meanwhile goes to it in submission order.
    record: PendingRecord,
}

/// Whether a queued job's record is written yet.
#[derive(Clone, Copy, PartialEq, Eq)]
enum PendingRecord {
    /// Its submission is still writing it.
    Writing,
    /// A running slot was freed for it while its record was being written: its submission
    /// starts it once the record is written.
    PromotedWhileWriting,
    /// It is written: the job starts when it gets a slot.
    Written,
}

/// What starting a job and keeping its caller's budget needs, shared with the jobs' tasks.
#[derive(Clone)]
struct Runner {
    job_store: Arc<JobStore>,
    df: Arc<DataFusion>,
    active_jobs: Arc<RwLock<std::collections::HashMap<String, ActiveJobInfo>>>,
    /// Jobs this scheduler accepted that wait for a running slot, by job id. A pending job holds
    /// no task and no query resources.
    pending: Arc<parking_lot::Mutex<std::collections::HashMap<String, PendingJob>>>,
    /// Each caller's running, queued and stored results on this scheduler.
    budgets: Arc<Budgets>,
}

/// The message a job gets when the scheduler that held it stopped and it cannot be run under
/// the identity that submitted it.
const RESUBMIT_MESSAGE: &str = "The scheduler running this query stopped before it finished, and the query cannot be resumed under the identity that submitted it. Resubmit the query.";

/// The message a queued job gets when its submission failed after its record was written, so
/// no scheduler holds it.
const ABANDONED_MESSAGE: &str = "The submission of this query failed after the query was recorded, so it never ran. Resubmit the query.";

/// How long a queued job that names this scheduler, but that this scheduler does not hold, is
/// left alone before the recovery sweep fails it: its submission may still be writing it.
const UNHELD_GRACE_MS: u64 = 60_000;

impl Runner {
    /// Starts `job_id` in a task of its own, under `context`, and releases its running slot when
    /// it finishes.
    fn start(&self, job_id: String, owner: String, context: Arc<RequestContext>) {
        let runner = self.clone();
        let span = tracing::info_span!("job_execution", job_id = %job_id);
        let run = async move {
            let cancel_token = CancellationToken::new();
            runner.active_jobs.write().await.insert(
                job_id.clone(),
                ActiveJobInfo {
                    cancel_token: cancel_token.clone(),
                    query_handle: None,
                },
            );
            async_query_metrics::add_active(ActiveStatus::Running, 1);
            let budgets = Arc::clone(&runner.budgets);
            let on_written = |written: u64| budgets.record_written(&owner, &job_id, written);
            let result = JobExecutor::execute_job(
                &runner.job_store,
                Arc::clone(&runner.df),
                &job_id,
                &runner.active_jobs,
                cancel_token,
                Start::Submitted,
                &on_written,
            )
            .await;
            runner.active_jobs.write().await.remove(&job_id);
            async_query_metrics::add_active(ActiveStatus::Running, -1);
            let stored = report_job_end(&job_id, result, "Job execution failed");
            runner.finished(&owner, &job_id, stored);
        }
        .instrument(span);
        // Bind the job to its caller's context so it runs as the caller: results-cache
        // namespacing and principal-scoped authz key off it. A job never runs as the runtime's own
        // work, which may do what a caller cannot.
        tokio::spawn(context.scope(run));
    }

    /// Releases `job_id`'s running slot or queue place on this scheduler, keeps its result in
    /// the caller's stored-results budget until it expires, and starts the caller's next queued
    /// jobs.
    fn finished(&self, owner: &str, job_id: &str, stored: Option<StoredEntry>) {
        let promoted = self.budgets.finish(owner, job_id, stored);
        self.start_promoted(owner, promoted);
    }

    /// Starts the queued jobs of `owner` that just got a running slot here, in submission order.
    /// A job whose record is still being written is started by its submission once written; a
    /// job that cannot run is failed and the slot goes to the next.
    fn start_promoted(&self, owner: &str, promoted: Vec<String>) {
        let mut queue: std::collections::VecDeque<String> = promoted.into();
        while let Some(job_id) = queue.pop_front() {
            let job = {
                let mut pending = self.pending.lock();
                match pending.get_mut(&job_id) {
                    Some(job) if job.record == PendingRecord::Writing => {
                        job.record = PendingRecord::PromotedWhileWriting;
                        continue;
                    }
                    _ => pending.remove(&job_id),
                }
            };
            async_query_metrics::add_active(ActiveStatus::Pending, -i64::from(job.is_some()));
            // A job held here but no longer known to this process runs without its submitting
            // request only when its owner's context can be rebuilt.
            let runnable = match job {
                Some(job) => Some((job.owner, job.context)),
                None => owner_context(owner).map(|context| (owner.to_string(), context)),
            };
            if let Some((job_owner, context)) = runnable {
                self.start(job_id, job_owner, context);
            } else {
                self.fail_unrunnable(&job_id);
                queue.extend(self.budgets.finish(owner, &job_id, None));
            }
        }
    }

    /// Fails, in the background, a queued job of an authenticated caller that cannot be started
    /// under its caller.
    fn fail_unrunnable(&self, job_id: &str) {
        tracing::warn!(
            job_id,
            "Async query job '{job_id}' was waiting on a scheduler that stopped, and it cannot be run under the identity that submitted it, so it is marked failed; resubmit the query."
        );
        let job_store = Arc::clone(&self.job_store);
        let job_id = job_id.to_string();
        tokio::spawn(async move {
            if let Err(e) = job_store
                .fail_pending_job(
                    &job_id,
                    JobErrorCode::SchedulerUnavailable,
                    RESUBMIT_MESSAGE,
                )
                .await
            {
                tracing::warn!(
                    job_id,
                    "Failed to mark async query job '{job_id}' failed: {e}"
                );
            }
        });
    }
}

/// The stored-results entry of a finished job: its result bytes until they expire, if it
/// succeeded.
fn stored_entry(state: &JobState) -> Option<StoredEntry> {
    if state.status != JobStatus::Succeeded {
        return None;
    }
    let result = state.result.as_ref()?;
    Some(StoredEntry {
        bytes: u64::try_from(result.manifest.total_byte_count).unwrap_or(u64::MAX),
        expires_at_ms: state.expires_at_ms?,
    })
}

/// The result-size limit of a job: the caller's `maximum_size`, or [`MAX_JOB_RESULT_BYTES`]
/// when it sets none. A larger `maximum_size` is refused rather than lowered.
fn job_maximum_size(requested: Option<u64>) -> Result<u64> {
    match requested {
        None => Ok(MAX_JOB_RESULT_BYTES),
        Some(requested) if requested > MAX_JOB_RESULT_BYTES => {
            Err(Error::MaximumSizeAboveLimit { requested })
        }
        Some(requested) => Ok(requested),
    }
}

/// Refuses a submission whose SQL and parameters take more than [`MAX_JOB_REQUEST_BYTES`]: the
/// SQL's UTF-8 bytes plus the parameters' compact JSON. The job store keeps both with the job
/// until it finishes, so a request is held to this limit before it is admitted or written.
pub(crate) fn ensure_request_within_limit(request: &SubmitQueryRequest) -> Result<()> {
    let sql_bytes = u64::try_from(request.sql.len()).unwrap_or(u64::MAX);
    let parameter_bytes = request.parameters.as_ref().map_or(0, |parameters| {
        let mut counter = ByteCounter(0);
        // A JSON value always serializes and the counter never fails a write; count an
        // error as too large rather than as nothing.
        match serde_json::to_writer(&mut counter, parameters) {
            Ok(()) => counter.0,
            Err(_) => u64::MAX,
        }
    });
    let bytes = sql_bytes.saturating_add(parameter_bytes);
    if bytes > MAX_JOB_REQUEST_BYTES {
        return Err(Error::RequestAboveLimit { bytes });
    }
    Ok(())
}

/// Counts the bytes written to it, to size a JSON value without allocating its encoding.
struct ByteCounter(u64);

impl std::io::Write for ByteCounter {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0 = self
            .0
            .saturating_add(u64::try_from(buf.len()).unwrap_or(u64::MAX));
        Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl std::fmt::Debug for JobExecutor {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("JobExecutor")
            .field("job_store", &self.job_store)
            .finish_non_exhaustive()
    }
}

/// The request context a job of `owner` runs in once its submitting request is gone, as when it
/// is taken over, running or queued, from a scheduler that stopped: its submitter's, rebuilt from
/// the owner. A job of a caller without credentials (`public`) runs as a client request without a
/// principal, and a job of the local operator as the local operator, so the job may do no more
/// than its submitter could: a remote function or a read-write tool refuses a request without
/// credentials, as it refuses the runtime's own work only when that work is not a client's.
///
/// `None` for an authenticated principal's job: it records only its submitter's opaque storage
/// id, not an identity it can be planned and authorized as, so it is failed with a request to
/// resubmit instead.
fn owner_context(owner: &str) -> Option<Arc<RequestContext>> {
    let context = RequestContext::builder(Protocol::Http).build();
    if owner == LOCAL_OPERATOR_ID {
        // A context just built has no principal yet, so this cannot fail.
        let _ = AuthRequestContext::set_auth_principal(&context, Arc::new(LocalPrincipal));
    } else if owner != super::PUBLIC_JOB_OWNER {
        return None;
    }
    Some(Arc::new(context))
}

impl JobExecutor {
    /// Creates a new job executor.
    #[must_use]
    pub fn new(job_store: Arc<JobStore>, df: Arc<DataFusion>) -> Self {
        Self::with_limits(job_store, df, JobLimits::default())
    }

    /// A job executor with per-caller `limits` other than the product limits.
    #[must_use]
    pub fn with_limits(job_store: Arc<JobStore>, df: Arc<DataFusion>, limits: JobLimits) -> Self {
        async_query_metrics::init();
        let active_jobs = Arc::new(RwLock::new(std::collections::HashMap::new()));
        let runner = Runner {
            job_store: Arc::clone(&job_store),
            df: Arc::clone(&df),
            active_jobs: Arc::clone(&active_jobs),
            pending: Arc::new(parking_lot::Mutex::new(std::collections::HashMap::new())),
            budgets: Arc::new(Budgets::new(limits)),
        };
        Self {
            job_store,
            df,
            active_jobs,
            runner,
        }
    }

    /// Submits a new query job for async execution.
    ///
    /// Returns the job state immediately. The query will be executed in the background.
    pub async fn submit(
        &self,
        mut request: SubmitQueryRequest,
        read_only: bool,
        owner: String,
    ) -> Result<JobState> {
        ensure_request_within_limit(&request)?;
        // `runtime.query.timeout` bounds every query the runtime's query APIs run, so it bounds
        // an async query too: it is the job's timeout when the caller sets none, and a caller's
        // `timeout_seconds` longer than it is refused before the job is created.
        let context = RequestContext::current(AsyncMarker::new().await);
        request.timeout_seconds =
            job_timeout_seconds(request.timeout_seconds, context.query_timeout())?;
        request.maximum_size = Some(job_maximum_size(request.maximum_size)?);

        // The caller's budget on this scheduler decides first, in memory, so a refused
        // submission writes nothing and an admitted one writes only its job.
        let job_id = JobStore::generate_job_id();
        let (admission, submission_order) = self
            .runner
            .budgets
            .admit_ordered(&owner, &job_id, now_us_or_zero())
            .map_err(refusal_error)?;
        if admission == Admission::Pending {
            self.runner.pending.lock().insert(
                job_id.clone(),
                PendingJob {
                    owner: owner.clone(),
                    context: Arc::clone(&context),
                    record: PendingRecord::Writing,
                },
            );
            async_query_metrics::add_active(ActiveStatus::Pending, 1);
        }

        let state = match self
            .job_store
            .create_job_with_id(
                job_id.clone(),
                request,
                read_only,
                owner.clone(),
                Some(submission_order),
            )
            .await
        {
            Ok(state) => state,
            Err(e) => {
                // The job was not written: its slot or place goes back to the caller.
                if self.runner.pending.lock().remove(&job_id).is_some() {
                    async_query_metrics::add_active(ActiveStatus::Pending, -1);
                }
                self.runner.finished(&owner, &job_id, None);
                return Err(e);
            }
        };

        match admission {
            Admission::Run => self.runner.start(job_id, owner, context),
            Admission::Pending => {
                let promoted = {
                    let mut pending = self.runner.pending.lock();
                    match pending.get_mut(&job_id) {
                        Some(job) if job.record == PendingRecord::PromotedWhileWriting => {
                            pending.remove(&job_id).is_some()
                        }
                        Some(job) => {
                            job.record = PendingRecord::Written;
                            false
                        }
                        None => false,
                    }
                };
                if promoted {
                    async_query_metrics::add_active(ActiveStatus::Pending, -1);
                    self.runner.start(job_id, owner, context);
                }
            }
        }

        Ok(state)
    }

    /// Recovers queued jobs for the recovery sweep, from `jobs`, every job's state as the sweep
    /// listed it, and `live_nodes`, the schedulers alive now:
    /// - a queued job this scheduler holds whose record is no longer queued (cancelled or failed
    ///   elsewhere) gives back its place;
    /// - a queued job accepted by a scheduler that is not live is taken over here, oldest first,
    ///   when its caller is public or the local operator and has room in its queue here, and runs
    ///   as its owner ([`owner_context`]); an authenticated principal's is failed with a request
    ///   to resubmit, as a running job is; one that finds no room waits for a later sweep;
    /// - a queued job that names this scheduler but that this scheduler does not hold, whose
    ///   submission failed after writing it, is failed once `UNHELD_GRACE_MS` has passed.
    pub async fn recover_queued(
        &self,
        jobs: &[JobState],
        live_nodes: &std::collections::HashSet<String>,
    ) {
        let node = self.job_store.node_id().to_string();
        let now_ms = now_ms_or_zero();
        let by_id: std::collections::HashMap<&str, &JobState> =
            jobs.iter().map(|job| (job.job_id.as_str(), job)).collect();

        let held: Vec<(String, String)> = self
            .runner
            .pending
            .lock()
            .iter()
            .filter(|(_, job)| job.record == PendingRecord::Written)
            .map(|(job_id, job)| (job_id.clone(), job.owner.clone()))
            .collect();
        for (job_id, owner) in held {
            // A record listed as no longer queued; one written after the listing is not listed.
            let ended = by_id
                .get(job_id.as_str())
                .is_some_and(|job| job.status != JobStatus::Pending);
            if ended && self.runner.pending.lock().remove(&job_id).is_some() {
                async_query_metrics::add_active(ActiveStatus::Pending, -1);
                tracing::debug!(job_id = %job_id, "Dropped a queued async query that is no longer waiting");
                self.runner.finished(&owner, &job_id, None);
            }
        }

        let mut orphaned: Vec<&JobState> =
            jobs.iter()
                .filter(|job| {
                    job.status == JobStatus::Pending
                        && job.scheduler_node.as_ref().is_some_and(|accepted| {
                            *accepted != node && !live_nodes.contains(accepted)
                        })
                })
                .collect();
        // In the order the stopped scheduler queued them: creation times alone tie for jobs
        // submitted within the same millisecond. The job id breaks any tie left, so the order
        // never depends on the listing's.
        orphaned.sort_by(|a, b| {
            (a.takeover_order(), a.created_at_ms, &a.job_id).cmp(&(
                b.takeover_order(),
                b.created_at_ms,
                &b.job_id,
            ))
        });
        for job in orphaned {
            let job_id = job.job_id.as_str();
            let owner = job.owner_scope().to_string();
            let Some(context) = owner_context(&owner) else {
                tracing::warn!(
                    job_id,
                    "Async query job '{job_id}' was waiting on a scheduler that stopped, and it cannot be run under the identity that submitted it, so it is marked failed; resubmit the query."
                );
                if let Err(e) = self
                    .job_store
                    .fail_pending_job(job_id, JobErrorCode::SchedulerUnavailable, RESUBMIT_MESSAGE)
                    .await
                {
                    tracing::warn!(
                        job_id,
                        "Failed to mark async query job '{job_id}' failed: {e}"
                    );
                }
                continue;
            };
            let Some((admission, submission_order)) =
                self.runner
                    .budgets
                    .take_over_pending(&owner, job_id, now_us_or_zero())
            else {
                tracing::debug!(
                    job_id,
                    "Not taking over the queued async query yet: its caller's queue here is full"
                );
                continue;
            };
            match self
                .job_store
                .take_over_pending_job(job, submission_order)
                .await
            {
                Ok(Some(_)) => {
                    tracing::info!(
                        job_id,
                        "Taking over a queued async query from a scheduler that stopped"
                    );
                    match admission {
                        Admission::Run => self.runner.start(job_id.to_string(), owner, context),
                        Admission::Pending => {
                            self.runner.pending.lock().insert(
                                job_id.to_string(),
                                PendingJob {
                                    owner,
                                    context,
                                    record: PendingRecord::Written,
                                },
                            );
                            async_query_metrics::add_active(ActiveStatus::Pending, 1);
                        }
                    }
                }
                Ok(None) => self.runner.finished(&owner, job_id, None),
                Err(e) => {
                    tracing::debug!(job_id, "Failed to take over the queued async query: {e}");
                    self.runner.finished(&owner, job_id, None);
                }
            }
        }

        for job in jobs.iter().filter(|job| {
            job.status == JobStatus::Pending
                && job.scheduler_node.as_deref() == Some(node.as_str())
                && now_ms.saturating_sub(job.created_at_ms) > UNHELD_GRACE_MS
                && !self.runner.budgets.holds(job.owner_scope(), &job.job_id)
        }) {
            if let Err(e) = self
                .job_store
                .fail_pending_job(
                    &job.job_id,
                    JobErrorCode::SubmissionFailed,
                    ABANDONED_MESSAGE,
                )
                .await
            {
                tracing::debug!(job_id = %job.job_id, "Failed to fail an abandoned async query: {e}");
            }
        }
    }

    /// Re-drives an existing job whose owning scheduler was lost, resuming its
    /// distributed execution on this scheduler. No-op if this scheduler is
    /// already driving the job locally.
    ///
    /// `job` is the state in which the recovery sweep found the job orphaned.
    /// The takeover, or the failure of a principal's job, lands only while the
    /// job is still in that state, so of the schedulers that recover the same
    /// job only one acts on it, and the driver it was taken from is refused at
    /// its next write.
    ///
    /// Resuming re-plans the job's SQL on this scheduler, and planning is where a
    /// principal's table access and masking apply. The job records only its
    /// submitter's opaque storage id, not an identity a plan can be authorized
    /// against, so a job submitted by an authenticated principal is failed with a
    /// request to resubmit rather than re-planned without that principal. A job of
    /// a caller without credentials, or of the local operator (which reads every
    /// dataset without restriction, so its plan does not depend on an identity), is
    /// re-planned.
    pub async fn resume(&self, job: &JobState) {
        let job_id = job.job_id.as_str();
        let Some(context) = owner_context(job.owner_scope()) else {
            tracing::warn!(
                job_id,
                "Async query job '{job_id}' was running on a scheduler that stopped, and it cannot be resumed under the identity that submitted it, so it is marked failed; resubmit the query."
            );
            match self
                .job_store
                .fail_orphaned_job(job, JobErrorCode::SchedulerUnavailable, RESUBMIT_MESSAGE)
                .await
            {
                Ok(Some(_)) => {}
                Ok(None) => tracing::debug!(
                    job_id,
                    "Not recovering the job: another scheduler took it over first, or it finished"
                ),
                Err(e) => tracing::warn!(
                    job_id,
                    "Failed to mark async query job '{job_id}' failed after its scheduler stopped: {e}"
                ),
            }
            return;
        };

        // The job counts against this scheduler once taken over, so it is taken over only when
        // its caller has a running slot free here; otherwise a later sweep, here or on another
        // scheduler, takes it.
        let owner = job.owner_scope().to_string();
        let cancel_token = CancellationToken::new();
        {
            let mut active = self.active_jobs.write().await;
            if active.contains_key(job_id) {
                return;
            }
            if !self.runner.budgets.take_over_running(&owner, job_id) {
                tracing::debug!(
                    job_id,
                    "Not recovering the job yet: its caller has no running slot free here"
                );
                return;
            }
            active.insert(
                job_id.to_string(),
                ActiveJobInfo {
                    cancel_token: cancel_token.clone(),
                    query_handle: None,
                },
            );
        }

        let taken = match self.job_store.take_over_job(job).await {
            Ok(Some(taken)) => Some(taken),
            Ok(None) => {
                tracing::debug!(
                    job_id,
                    "Not recovering the job: another scheduler took it over first, or it finished"
                );
                None
            }
            Err(e) => {
                report_job_end(job_id, Err(e), "Job recovery failed");
                None
            }
        };
        let Some(taken) = taken else {
            self.active_jobs.write().await.remove(job_id);
            self.runner.finished(&owner, job_id, None);
            return;
        };

        let job_store = Arc::clone(&self.job_store);
        let df = Arc::clone(&self.df);
        let active_jobs = Arc::clone(&self.active_jobs);
        let job_id_owned = job_id.to_string();
        let runner = self.runner.clone();

        // The job runs as its owner, rebuilt, as it ran on the scheduler it was taken from: not
        // as the runtime's own work, which may do what a caller cannot.
        tokio::spawn(
            context.scope(
                async move {
                    // A job taken over runs here, so it counts as running here, as a job started
                    // here does.
                    async_query_metrics::add_active(ActiveStatus::Running, 1);
                    let budgets = Arc::clone(&runner.budgets);
                    let on_written =
                        |written: u64| budgets.record_written(&owner, &job_id_owned, written);
                    let result = Self::execute_job(
                        &job_store,
                        df,
                        &job_id_owned,
                        &active_jobs,
                        cancel_token,
                        Start::TakenOver(Box::new(taken)),
                        &on_written,
                    )
                    .await;

                    {
                        let mut active = active_jobs.write().await;
                        active.remove(&job_id_owned);
                    }
                    async_query_metrics::add_active(ActiveStatus::Running, -1);

                    let stored = report_job_end(&job_id_owned, result, "Job recovery failed");
                    runner.finished(&owner, &job_id_owned, stored);
                }
                .instrument(tracing::info_span!("job_recovery", job_id = %job_id)),
            ),
        );
    }

    /// Requests cancellation of a running job `caller` may reach (see [`JobCaller`]).
    pub async fn cancel(&self, job_id: &str, caller: &JobCaller) -> Result<JobState> {
        // Resolve ownership before signalling: a caller that did not submit
        // the job must not be able to stop it.
        self.owned_job(job_id, caller).await?;

        // Signal cancellation to the running task
        {
            let active = self.active_jobs.read().await;
            if let Some(info) = active.get(job_id) {
                info.cancel_token.cancel();
            }
        }

        // Update job state
        let state = self.job_store.cancel_job(job_id).await?;

        // A queued job held here holds no task to release its place, so it is released here. A
        // running job releases its slot when its task ends; a job queued on another scheduler is
        // released there by its next recovery sweep.
        let held = self.runner.pending.lock().remove(job_id);
        if let Some(job) = held {
            async_query_metrics::add_active(ActiveStatus::Pending, -1);
            self.runner.finished(&job.owner, job_id, None);
        }
        Ok(state)
    }

    /// Gets the current state of a job `caller` may reach.
    pub async fn get_status(&self, job_id: &str, caller: &JobCaller) -> Result<JobState> {
        self.owned_job(job_id, caller).await
    }

    /// Reads a job's state and authorizes `caller` against it.
    ///
    /// Ownership is resolved before expiry so every job `caller` does not own
    /// answers identically, whether it is live, expired, or absent.
    async fn owned_job(&self, job_id: &str, caller: &JobCaller) -> Result<JobState> {
        let state = self.job_store.get_job_ignoring_expiry(job_id).await?;
        Self::require_owner(&state, caller)?;
        if state.is_expired() {
            return Err(super::error::Error::JobResultsExpired {
                job_id: job_id.to_string(),
            });
        }
        Ok(state)
    }

    /// Rejects access to a job `caller` may not reach.
    ///
    /// Reports the job as missing rather than forbidden so the API does not
    /// confirm that a job id exists to a principal that cannot read it.
    fn require_owner(state: &JobState, caller: &JobCaller) -> Result<()> {
        if caller.may_access(state) {
            return Ok(());
        }
        tracing::debug!(
            job_id = %state.job_id,
            "Refusing access to a job submitted by a different principal"
        );
        Err(super::error::Error::JobNotFound {
            job_id: state.job_id.clone(),
        })
    }

    /// Reads a result chunk for a completed job `caller` may reach.
    pub async fn get_chunk(
        &self,
        job_id: &str,
        chunk_index: usize,
        caller: &JobCaller,
    ) -> Result<Vec<RecordBatch>> {
        let state = self.owned_job(job_id, caller).await?;

        if state.status != JobStatus::Succeeded {
            return Err(super::error::Error::JobNotComplete {
                job_id: job_id.to_string(),
                status: state.status.to_string(),
            });
        }

        // If the job completed with no rows, there are no chunks to read.
        if let Some(result) = &state.result
            && result.manifest.total_chunk_count == 0
        {
            return Err(super::error::Error::NoRowsReturned {
                job_id: job_id.to_string(),
            });
        }

        // A driver the job was taken over from can leave chunks past the ones
        // the result lists; only listed chunks hold the job's results.
        if let Some(result) = &state.result
            && !result.chunk_indices.contains(&chunk_index)
        {
            return Err(super::error::Error::ChunkNotFound {
                job_id: job_id.to_string(),
                chunk_index,
            });
        }

        self.job_store.read_chunk(job_id, chunk_index).await
    }

    /// Lists the jobs `caller` may reach, optionally filtered by status, newest first, and at
    /// most `limit` of them.
    ///
    /// Each job is listed as a summary: its SQL is cut to the preview a listing shows
    /// ([`super::sql_preview`]) and its parameters and result are left out. Only the jobs of
    /// the scopes `caller` reaches are read, through the job store's owner index, and reading
    /// stops once `limit` are kept, so the listing's cost does not depend on other callers'
    /// jobs.
    pub async fn list_jobs(
        &self,
        status_filter: Option<JobStatus>,
        caller: &JobCaller,
        limit: Option<usize>,
    ) -> Result<Vec<JobState>> {
        let owners = caller.scopes();
        self.job_store
            .list_owned_jobs(&owners, status_filter, limit, |mut job| {
                if !caller.may_access(&job) {
                    return None;
                }
                if let std::borrow::Cow::Owned(preview) = super::sql_preview(&job.sql) {
                    job.sql = preview;
                }
                job.parameters = None;
                job.result = None;
                Some(job)
            })
            .await
    }

    /// Counts `bytes` of results expiring at `expires_at_ms` against `owner`'s budget here, as a
    /// finished query's result.
    #[cfg(any(test, feature = "test-support"))]
    #[doc(hidden)]
    pub fn keep_stored_for_test(&self, owner: &str, bytes: u64, expires_at_ms: u64) {
        self.runner.budgets.keep_stored(
            owner,
            StoredEntry {
                bytes,
                expires_at_ms,
            },
        );
    }

    /// The query engine jobs run on.
    pub(crate) fn datafusion(&self) -> &Arc<DataFusion> {
        &self.df
    }

    /// Deletes, with their result chunks, the jobs whose results expired and the
    /// jobs that failed or were cancelled at least the result TTL ago.
    ///
    /// Returns how many jobs were deleted.
    pub async fn cleanup_expired_jobs(&self) -> Result<usize> {
        self.job_store.cleanup_expired_jobs().await
    }

    /// Lists every job regardless of who submitted it.
    ///
    /// For internal schedulers only — the recovery sweep has to see jobs
    /// across all principals to re-drive the ones orphaned by a lost peer.
    /// Never reachable from a client request; API surfaces use
    /// [`Self::list_jobs`], which is scoped to the caller.
    pub async fn list_all_jobs(&self, status_filter: Option<JobStatus>) -> Result<Vec<JobState>> {
        self.job_store.list_jobs(status_filter).await
    }

    /// Executes a job using `Query::submit_distributed` and writes results to the store.
    async fn execute_job(
        job_store: &JobStore,
        df: Arc<DataFusion>,
        job_id: &str,
        active_jobs: &RwLock<std::collections::HashMap<String, ActiveJobInfo>>,
        cancel: CancellationToken,
        start: Start,
        on_written: &(dyn Fn(u64) + Send + Sync),
    ) -> Result<Option<StoredEntry>> {
        let resume = matches!(start, Start::TakenOver(_));
        let state = match start {
            Start::Submitted => match job_store.set_job_running(job_id).await {
                Ok(state) => state,
                // Cancelled (or otherwise finished) before this task started it.
                Err(Error::JobAlreadyFinished { .. }) => return Ok(None),
                Err(e) => return Err(e),
            },
            Start::TakenOver(state) => *state,
        };
        // Every write this task makes for the job is refused once another
        // scheduler takes the job over.
        let driver = state.driver().ok_or_else(|| Error::JobTakenOver {
            job_id: job_id.to_string(),
        })?;

        // Check for early cancellation
        if cancel.is_cancelled() {
            // Don't call cancel_job here - executor.cancel() already updates the
            // job state via its own cancel_job call.
            return Ok(None);
        }

        // The job stops at its deadline, `timeout_seconds` after it was submitted, wherever it is:
        // planning and submitting the distributed query, waiting for it, or reading its results
        // back and writing them to the job store. The deadline is fixed by the submission time,
        // so a scheduler that takes the job over keeps it rather than starting the clock again.
        let deadline = state
            .timeout_seconds
            .and_then(|secs| job_deadline(state.created_at_ms, secs));
        let timeout_fut: Pin<Box<dyn Future<Output = ()> + Send>> = match deadline {
            Some(deadline) => Box::pin(tokio::time::sleep_until(deadline)),
            None => Box::pin(std::future::pending()),
        };

        let run = async {
            let mut query_builder =
                QueryBuilder::new(&state.sql, Arc::clone(&df)).read_only(state.read_only);
            if let Some(p) = state.parameters.clone() {
                match crate::datafusion::param_utils::convert_json_to_param_values(p) {
                    Ok(params) => query_builder = query_builder.parameters(Some(params)),
                    Err(e) => {
                        return JobRun::Failed(JobErrorCode::ParameterBindingFailed, e.to_string());
                    }
                }
            }
            let query = query_builder.build();

            let submit_result = if resume {
                query.resume_distributed(job_id).await
            } else {
                query.submit_distributed(job_id).await
            };
            let query_handle = match submit_result {
                Ok(handle) => handle,
                Err(e) => return JobRun::Failed(Self::query_error_to_code(&e), e.to_string()),
            };

            tracing::debug!(
                job_id,
                ballista_job_id = %query_handle.ballista_job_id(),
                is_cached = %query_handle.is_cached(),
                "Query submitted for distributed execution"
            );

            // Store the Ballista job ID for cancellation
            if let Some(info) = active_jobs.write().await.get_mut(job_id) {
                info.query_handle = Some(query_handle.clone());
            }

            let result_stream = match query_handle.into_stream().await {
                Ok(stream) => stream,
                Err(e) => {
                    let (error_code, error_msg) = Self::handle_error_to_code_and_msg(&e);
                    return JobRun::Failed(error_code, error_msg);
                }
            };
            match job_store
                .write_result_chunks_from_stream(job_id, &driver, result_stream, on_written)
                .await
            {
                Ok(result) => JobRun::Finished(result),
                Err(e) => JobRun::WriteFailed(e),
            }
        };

        tokio::select! {
            () = cancel.cancelled() => {
                tracing::debug!(job_id = %job_id, "Job cancelled before completion");
                if let Some(query_handle) = Self::submitted_query(active_jobs, job_id).await
                    && let Err(e) = query_handle.cancel().await
                {
                    tracing::error!("Failed to cancel the distributed query '{job_id}': {e}");
                }
                // Don't call cancel_job here - executor.cancel() already updates the
                // job state. Doing it here would race with the OCC write and cause
                // ConcurrentModification errors.
                Ok(None)
            },
            () = timeout_fut => {
                tracing::debug!(job_id = %job_id, "Job timed out");
                if let Some(query_handle) = Self::submitted_query(active_jobs, job_id).await
                    && let Err(e) = query_handle.cancel().await
                {
                    tracing::error!("Failed to cancel the timed-out query '{job_id}': {e}");
                }
                job_store.fail_job(job_id, &driver, JobErrorCode::Timeout, "Job execution timed out".to_string()).await?;
                Ok(None)
            }
            outcome = run => match outcome {
                JobRun::Finished(job_result) => {
                    let state = job_store.complete_job(job_id, &driver, job_result).await?;
                    Ok(stored_entry(&state))
                }
                JobRun::Failed(error_code, error_msg) => {
                    job_store.fail_job(job_id, &driver, error_code, error_msg).await?;
                    Ok(None)
                }
                JobRun::WriteFailed(e @ Error::JobTakenOver { .. }) => Err(e),
                JobRun::WriteFailed(e @ Error::MaximumJobSizeExceeded { .. }) => {
                    tracing::warn!(job_id = %job_id, "{e}");
                    job_store
                        .fail_job(job_id, &driver, JobErrorCode::FetchingResultsFailed, e.to_string())
                        .await?;
                    job_store.delete_job_chunks(job_id).await;
                    Ok(None)
                }
                JobRun::WriteFailed(e) => {
                    job_store
                        .fail_job(job_id, &driver, JobErrorCode::FetchingResultsFailed, e.to_string())
                        .await?;
                    Ok(None)
                }
            }
        }
    }

    /// The distributed query of job `job_id`, once it was submitted.
    async fn submitted_query(
        active_jobs: &RwLock<std::collections::HashMap<String, ActiveJobInfo>>,
        job_id: &str,
    ) -> Option<QueryHandle> {
        active_jobs
            .read()
            .await
            .get(job_id)
            .and_then(|info| info.query_handle.clone())
    }

    /// Converts a `Query::Error` to an error code string.
    fn query_error_to_code(e: &crate::datafusion::query::Error) -> JobErrorCode {
        use crate::datafusion::query::Error;
        match e {
            Error::SchedulerUnavailable => JobErrorCode::SchedulerUnavailable,
            Error::SessionCreationFailed { .. } | Error::JobSubmissionFailed { .. } => {
                JobErrorCode::SubmissionFailed
            }
            Error::UnableToExecuteQuery { .. }
            | Error::TableAccessDisallowed { .. }
            | Error::AcceleratedTableNotSupportedInDistributedQuery { .. }
            | Error::CayenneCatalogTableNotSupportedInDistributedQuery { .. }
            | Error::TaskHistoryNotSupportedInDistributedQuery { .. }
            | Error::VolatileCteNotSupportedInDistributedQuery { .. } => {
                JobErrorCode::ExecutionFailed
            }
            Error::BindingParameters { .. } => JobErrorCode::ParameterBindingFailed,
            _ => JobErrorCode::Internal,
        }
    }

    /// Converts a `QueryHandleError` to an error code string and message.
    fn handle_error_to_code_and_msg(e: &QueryHandleError) -> (JobErrorCode, String) {
        match e {
            QueryHandleError::JobCancelled => (JobErrorCode::Cancelled, e.to_string()),
            QueryHandleError::JobFailed { message } => {
                (JobErrorCode::ExecutionFailed, message.clone())
            }
            QueryHandleError::StatusError { message } => (JobErrorCode::Internal, message.clone()),
            QueryHandleError::PartitionLocationError { .. } => {
                (JobErrorCode::Internal, e.to_string())
            }
            QueryHandleError::JobNotFound { .. } => (JobErrorCode::NotFound, e.to_string()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::dataaccelerator::AcceleratorEngineRegistry;
    use crate::datafusion::builder::DataFusionBuilder;
    use crate::jobs::PUBLIC_JOB_OWNER;
    use object_store::memory::InMemory;
    use runtime_status::RuntimeStatus;
    use tokio::runtime::Handle;

    const OWNER: &str = "apikey:0123456789abcdef";
    const OTHER: &str = "apikey:fedcba9876543210";

    fn executor(job_store: Arc<JobStore>) -> JobExecutor {
        let df = Arc::new(
            DataFusionBuilder::new(
                RuntimeStatus::new(),
                Arc::new(AcceleratorEngineRegistry::new()),
                Handle::current(),
            )
            .build(),
        );
        JobExecutor::new(job_store, df)
    }

    /// `runtime.query.timeout` is the job timeout when the caller sets none, and a longer
    /// `timeout_seconds` is refused, never shortened; a fraction of a second rounds up so a job
    /// that sets none never stops early.
    #[test]
    fn job_timeout_is_bounded_by_the_query_timeout() {
        let limit = Some(Duration::from_secs(30));
        assert_eq!(job_timeout_seconds(None, None).ok(), Some(None));
        assert_eq!(job_timeout_seconds(Some(600), None).ok(), Some(Some(600)));
        assert_eq!(job_timeout_seconds(None, limit).ok(), Some(Some(30)));
        assert_eq!(job_timeout_seconds(Some(30), limit).ok(), Some(Some(30)));
        assert_eq!(job_timeout_seconds(Some(10), limit).ok(), Some(Some(10)));
        assert_eq!(job_timeout_seconds(Some(0), limit).ok(), Some(Some(0)));
        assert_eq!(
            job_timeout_seconds(None, Some(Duration::from_millis(1_500))).ok(),
            Some(Some(2))
        );
        assert_eq!(
            job_timeout_seconds(Some(1), Some(Duration::from_millis(1_500))).ok(),
            Some(Some(1))
        );
        let Err(e) = job_timeout_seconds(Some(31), limit) else {
            panic!("a timeout_seconds above runtime.query.timeout must be refused");
        };
        assert_eq!(
            e.to_string(),
            "`timeout_seconds` is 31, above 30 seconds, this runtime's `runtime.query.timeout` and the longest an async query may run. Omit it to use 30 seconds, or set a smaller value. See https://spiceai.org/docs/api/http/queries"
        );
        let Err(e) = job_timeout_seconds(Some(2), Some(Duration::from_millis(1_500))) else {
            panic!("a timeout_seconds above a fractional runtime.query.timeout must be refused");
        };
        assert!(e.to_string().contains("above 1.5 seconds"), "{e}");
    }

    /// A job's deadline counts from its submission, so a job taken over by another scheduler
    /// after its timeout passed stops at once instead of starting the clock again.
    #[tokio::test]
    async fn job_deadline_counts_from_submission() {
        let now_ms = now_ms_or_zero();
        let submitted_long_ago = job_deadline(now_ms - 60_000, 30).expect("a deadline");
        assert!(submitted_long_ago <= tokio::time::Instant::now());
        let submitted_now = job_deadline(now_ms, 30).expect("a deadline");
        let remaining = submitted_now - tokio::time::Instant::now();
        assert!(
            remaining > Duration::from_secs(25) && remaining <= Duration::from_secs(30),
            "{remaining:?}"
        );
        // A timeout too long to represent is no deadline, or one too far ahead to matter.
        let year = Duration::from_hours(365 * 24);
        assert!(
            job_deadline(now_ms, u64::MAX)
                .is_none_or(|deadline| deadline > tokio::time::Instant::now() + year)
        );
    }

    /// Creates a job owned by `owner` directly through the store, so the test
    /// exercises the read path without needing a live distributed executor.
    async fn seed_job(job_store: &JobStore, owner: &str) -> String {
        job_store
            .create_job(
                SubmitQueryRequest {
                    sql: "SELECT 1".to_string(),
                    parameters: None,
                    timeout_seconds: None,
                    maximum_size: None,
                },
                true,
                owner.to_string(),
            )
            .await
            .expect("job should be created")
            .job_id
    }

    /// Waits until `job_id` leaves the running state, for at most ten seconds.
    async fn wait_until_finished(job_store: &JobStore, job_id: &str) -> JobState {
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        loop {
            let state = job_store.get_job(job_id).await.expect("job exists");
            if state.is_terminal() {
                return state;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "job {job_id} still {} after 10s",
                state.status
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    /// Resuming re-plans the job's SQL, and planning is where a principal's access and
    /// masking apply. The job records only its submitter's opaque id, so a principal's
    /// job is failed with a request to resubmit rather than re-planned without them.
    #[tokio::test]
    async fn resume_fails_a_principals_job_instead_of_running_it_without_the_principal() {
        let job_store = Arc::new(JobStore::new(Arc::new(InMemory::new()), "test", "node-1"));
        let job_id = seed_job(&job_store, OWNER).await;
        let running = job_store
            .set_job_running(&job_id)
            .await
            .expect("the lost scheduler had started the job");

        let executor = executor(Arc::clone(&job_store));
        executor.resume(&running).await;

        assert!(
            executor.active_jobs.read().await.is_empty(),
            "the job must not be re-driven"
        );
        let state = job_store.get_job(&job_id).await.expect("job exists");
        assert_eq!(state.status, JobStatus::Failed);
        let error = state.error.expect("the failure is recorded");
        assert!(
            matches!(error.error_code, JobErrorCode::SchedulerUnavailable),
            "{:?}",
            error.error_code
        );
        assert!(error.message.contains("Resubmit"), "{}", error.message);
    }

    /// A job submitted without a principal carries no identity to lose, so it is still
    /// re-driven. With no distributed scheduler here the re-drive fails, but with the
    /// submission error rather than the identity refusal.
    #[tokio::test]
    async fn resume_still_redrives_a_public_job() {
        let job_store = Arc::new(JobStore::new(Arc::new(InMemory::new()), "test", "node-1"));
        let job_id = seed_job(&job_store, PUBLIC_JOB_OWNER).await;
        let running = job_store
            .set_job_running(&job_id)
            .await
            .expect("the lost scheduler had started the job");

        let executor = executor(Arc::clone(&job_store));
        executor.resume(&running).await;

        let state = wait_until_finished(&job_store, &job_id).await;
        let message = state.error.map_or_default(|e| e.message);
        assert!(
            !message.contains("identity that submitted it"),
            "a public job is re-driven, not refused: {message}"
        );
    }

    /// A stream of one batch per entry of `batches`, each in an `id` column.
    fn int_batches(batches: Vec<Vec<i32>>) -> datafusion::execution::SendableRecordBatchStream {
        use arrow::array::Int32Array;
        use arrow::datatypes::{DataType, Field, Schema};
        use datafusion::physical_plan::stream::RecordBatchStreamAdapter;

        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));
        let batches: Vec<_> = batches
            .into_iter()
            .map(|values| {
                Ok(RecordBatch::try_new(
                    Arc::clone(&schema),
                    vec![Arc::new(Int32Array::from(values))],
                )
                .expect("a batch"))
            })
            .collect();
        Box::pin(RecordBatchStreamAdapter::new(
            schema,
            futures::stream::iter(batches),
        ))
    }

    /// A former driver leaves two chunks; the driver that took the job over
    /// receives the same rows in one batch and completes the job with one
    /// chunk. The second chunk is not a result.
    #[tokio::test]
    async fn get_chunk_refuses_an_index_the_result_does_not_list() {
        let store: Arc<dyn object_store::ObjectStore> = Arc::new(InMemory::new());
        let former = JobStore::new(Arc::clone(&store), "test", "node-a").with_chunk_size(2);
        let successor =
            Arc::new(JobStore::new(Arc::clone(&store), "test", "node-b").with_chunk_size(2));
        let job_id = seed_job(&former, PUBLIC_JOB_OWNER).await;
        let started = former.set_job_running(&job_id).await.expect("to start");
        let left = former
            .write_result_chunks_from_stream(
                &job_id,
                &started.driver().expect("a driver"),
                int_batches(vec![vec![9, 9], vec![9, 9]]),
                &|_| {},
            )
            .await
            .expect("the former driver writes while it drives");
        assert_eq!(left.chunk_indices, vec![0, 1]);

        let taken = successor
            .take_over_job(&started)
            .await
            .expect("to take over")
            .expect("the job is still driven as observed");
        let driver = taken.driver().expect("a driver");
        let result = successor
            .write_result_chunks_from_stream(
                &job_id,
                &driver,
                int_batches(vec![vec![1, 2, 3, 4]]),
                &|_| {},
            )
            .await
            .expect("the driver writes results");
        assert_eq!(result.chunk_indices, vec![0]);
        successor
            .complete_job(&job_id, &driver, result)
            .await
            .expect("the driver completes the job");

        let executor = executor(successor);
        executor
            .get_chunk(&job_id, 0, &JobCaller::owning(PUBLIC_JOB_OWNER))
            .await
            .expect("the listed chunk");
        let err = executor
            .get_chunk(&job_id, 1, &JobCaller::owning(PUBLIC_JOB_OWNER))
            .await
            .expect_err("chunk 1 is not in the result");
        assert!(
            matches!(err, Error::ChunkNotFound { chunk_index: 1, .. }),
            "{err:?}"
        );
    }

    /// Object store that fails the first write marking an async-query job
    /// failed.
    #[derive(Debug)]
    struct FailFirstFailedWrite {
        inner: Arc<dyn object_store::ObjectStore>,
        failed: std::sync::atomic::AtomicBool,
    }

    impl std::fmt::Display for FailFirstFailedWrite {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "FailFirstFailedWrite")
        }
    }

    #[async_trait::async_trait]
    impl object_store::ObjectStore for FailFirstFailedWrite {
        async fn get_opts(
            &self,
            location: &object_store::path::Path,
            options: object_store::GetOptions,
        ) -> object_store::Result<object_store::GetResult> {
            self.inner.get_opts(location, options).await
        }
        async fn put_opts(
            &self,
            location: &object_store::path::Path,
            payload: object_store::PutPayload,
            opts: object_store::PutOptions,
        ) -> object_store::Result<object_store::PutResult> {
            let marks_failed = payload
                .iter()
                .any(|chunk| chunk.windows(8).any(|w| w == b"\"FAILED\""));
            if marks_failed && !self.failed.swap(true, std::sync::atomic::Ordering::SeqCst) {
                return Err(object_store::Error::Generic {
                    store: "test",
                    source: "the write did not land".into(),
                });
            }
            self.inner.put_opts(location, payload, opts).await
        }
        async fn put_multipart_opts(
            &self,
            location: &object_store::path::Path,
            opts: object_store::PutMultipartOptions,
        ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
            self.inner.put_multipart_opts(location, opts).await
        }
        fn list(
            &self,
            prefix: Option<&object_store::path::Path>,
        ) -> futures::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>>
        {
            self.inner.list(prefix)
        }
        fn delete_stream(
            &self,
            locations: futures::stream::BoxStream<
                'static,
                object_store::Result<object_store::path::Path>,
            >,
        ) -> futures::stream::BoxStream<'static, object_store::Result<object_store::path::Path>>
        {
            self.inner.delete_stream(locations)
        }
        async fn list_with_delimiter(
            &self,
            prefix: Option<&object_store::path::Path>,
        ) -> object_store::Result<object_store::ListResult> {
            self.inner.list_with_delimiter(prefix).await
        }
        async fn copy_opts(
            &self,
            from: &object_store::path::Path,
            to: &object_store::path::Path,
            options: object_store::CopyOptions,
        ) -> object_store::Result<()> {
            self.inner.copy_opts(from, to, options).await
        }
    }

    /// A principal's orphaned job whose failure write does not land stays
    /// orphaned, so the next recovery sweep fails it.
    #[tokio::test]
    async fn resume_fails_a_principals_job_on_a_later_sweep_after_a_failed_write() {
        let inner: Arc<dyn object_store::ObjectStore> = Arc::new(InMemory::new());
        let lost = JobStore::new(Arc::clone(&inner), "test", "node-lost");
        let job_id = seed_job(&lost, OWNER).await;
        let running = lost
            .set_job_running(&job_id)
            .await
            .expect("the lost scheduler had started the job");
        let flaky: Arc<dyn object_store::ObjectStore> = Arc::new(FailFirstFailedWrite {
            inner: Arc::clone(&inner),
            failed: std::sync::atomic::AtomicBool::new(false),
        });
        let recoverer = Arc::new(JobStore::new(flaky, "test", "node-b"));
        let executor = executor(Arc::clone(&recoverer));

        executor.resume(&running).await;
        let orphaned = recoverer.get_job(&job_id).await.expect("job exists");
        assert_eq!(orphaned.status, JobStatus::Running);
        assert_eq!(
            orphaned.scheduler_node.as_deref(),
            Some("node-lost"),
            "the job is still orphaned for the next sweep"
        );

        executor.resume(&orphaned).await;
        let state = recoverer.get_job(&job_id).await.expect("job exists");
        assert_eq!(state.status, JobStatus::Failed);
    }

    /// How a takeover write that landed reports back.
    #[derive(Debug, Clone, Copy)]
    enum LostResponse {
        /// The response never arrived.
        Error,
        /// The write was sent again after it landed, and its condition failed.
        Conflict,
    }

    /// Object store whose first write marking an async-query job running lands
    /// and then reports `lost`.
    #[derive(Debug)]
    struct LoseFirstRunningWrite {
        inner: Arc<dyn object_store::ObjectStore>,
        lost: LostResponse,
        reported: std::sync::atomic::AtomicBool,
    }

    impl std::fmt::Display for LoseFirstRunningWrite {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "LoseFirstRunningWrite")
        }
    }

    #[async_trait::async_trait]
    impl object_store::ObjectStore for LoseFirstRunningWrite {
        async fn get_opts(
            &self,
            location: &object_store::path::Path,
            options: object_store::GetOptions,
        ) -> object_store::Result<object_store::GetResult> {
            self.inner.get_opts(location, options).await
        }
        async fn put_opts(
            &self,
            location: &object_store::path::Path,
            payload: object_store::PutPayload,
            opts: object_store::PutOptions,
        ) -> object_store::Result<object_store::PutResult> {
            let marks_running = payload
                .iter()
                .any(|chunk| chunk.windows(9).any(|w| w == b"\"RUNNING\""));
            let written = self.inner.put_opts(location, payload, opts).await?;
            if marks_running
                && !self
                    .reported
                    .swap(true, std::sync::atomic::Ordering::SeqCst)
            {
                return Err(match self.lost {
                    LostResponse::Error => object_store::Error::Generic {
                        store: "test",
                        source: "the response did not arrive".into(),
                    },
                    LostResponse::Conflict => object_store::Error::Precondition {
                        path: location.to_string(),
                        source: "the object changed".into(),
                    },
                });
            }
            Ok(written)
        }
        async fn put_multipart_opts(
            &self,
            location: &object_store::path::Path,
            opts: object_store::PutMultipartOptions,
        ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
            self.inner.put_multipart_opts(location, opts).await
        }
        fn list(
            &self,
            prefix: Option<&object_store::path::Path>,
        ) -> futures::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>>
        {
            self.inner.list(prefix)
        }
        fn delete_stream(
            &self,
            locations: futures::stream::BoxStream<
                'static,
                object_store::Result<object_store::path::Path>,
            >,
        ) -> futures::stream::BoxStream<'static, object_store::Result<object_store::path::Path>>
        {
            self.inner.delete_stream(locations)
        }
        async fn list_with_delimiter(
            &self,
            prefix: Option<&object_store::path::Path>,
        ) -> object_store::Result<object_store::ListResult> {
            self.inner.list_with_delimiter(prefix).await
        }
        async fn copy_opts(
            &self,
            from: &object_store::path::Path,
            to: &object_store::path::Path,
            options: object_store::CopyOptions,
        ) -> object_store::Result<()> {
            self.inner.copy_opts(from, to, options).await
        }
    }

    /// Object store that records the request context of every write, as
    /// `<protocol>/<principal>` (`none` when there is no principal), so a test can see whom the
    /// work that wrote ran as.
    #[derive(Debug)]
    struct RecordWriters {
        inner: Arc<dyn object_store::ObjectStore>,
        writers: parking_lot::Mutex<Vec<String>>,
    }

    impl std::fmt::Display for RecordWriters {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "RecordWriters")
        }
    }

    #[async_trait::async_trait]
    impl object_store::ObjectStore for RecordWriters {
        async fn get_opts(
            &self,
            location: &object_store::path::Path,
            options: object_store::GetOptions,
        ) -> object_store::Result<object_store::GetResult> {
            self.inner.get_opts(location, options).await
        }
        async fn put_opts(
            &self,
            location: &object_store::path::Path,
            payload: object_store::PutPayload,
            opts: object_store::PutOptions,
        ) -> object_store::Result<object_store::PutResult> {
            let context =
                RequestContext::current(runtime_request_context::AsyncMarker::new().await);
            let principal = AuthRequestContext::auth_principal(context.as_ref())
                .map_or_else(|| "none".to_string(), |p| p.username().to_string());
            self.writers
                .lock()
                .push(format!("{}/{principal}", context.protocol().as_str()));
            self.inner.put_opts(location, payload, opts).await
        }
        async fn put_multipart_opts(
            &self,
            location: &object_store::path::Path,
            opts: object_store::PutMultipartOptions,
        ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
            self.inner.put_multipart_opts(location, opts).await
        }
        fn list(
            &self,
            prefix: Option<&object_store::path::Path>,
        ) -> futures::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>>
        {
            self.inner.list(prefix)
        }
        fn delete_stream(
            &self,
            locations: futures::stream::BoxStream<
                'static,
                object_store::Result<object_store::path::Path>,
            >,
        ) -> futures::stream::BoxStream<'static, object_store::Result<object_store::path::Path>>
        {
            self.inner.delete_stream(locations)
        }
        async fn list_with_delimiter(
            &self,
            prefix: Option<&object_store::path::Path>,
        ) -> object_store::Result<object_store::ListResult> {
            self.inner.list_with_delimiter(prefix).await
        }
        async fn copy_opts(
            &self,
            from: &object_store::path::Path,
            to: &object_store::path::Path,
            options: object_store::CopyOptions,
        ) -> object_store::Result<()> {
            self.inner.copy_opts(from, to, options).await
        }
    }

    /// A job taken over from a lost scheduler runs as its owner did: a caller without
    /// credentials as a client request with no principal, the local operator as itself, and
    /// neither as the runtime's own work, which may do what a caller cannot. The takeover is
    /// written by the recovery sweep itself; everything after it runs as the job (here it
    /// fails, as this test has no scheduler to run it on, and records that it failed).
    #[tokio::test]
    async fn a_resumed_job_runs_as_its_owner() {
        for (owner, expected) in [
            (PUBLIC_JOB_OWNER, "http/none"),
            (LOCAL_OPERATOR_ID, "http/local"),
        ] {
            let inner: Arc<dyn object_store::ObjectStore> = Arc::new(InMemory::new());
            let lost = JobStore::new(Arc::clone(&inner), "test", "node-lost");
            let job_id = seed_job(&lost, owner).await;
            let running = lost
                .set_job_running(&job_id)
                .await
                .expect("the lost scheduler had started the job");
            let store = Arc::new(RecordWriters {
                inner,
                writers: parking_lot::Mutex::new(Vec::new()),
            });
            let recoverer = Arc::new(JobStore::new(
                Arc::clone(&store) as Arc<dyn object_store::ObjectStore>,
                "test",
                "node-b",
            ));
            let executor = executor(Arc::clone(&recoverer));

            executor.resume(&running).await;
            let state = wait_until_finished(&recoverer, &job_id).await;
            assert_eq!(state.status, JobStatus::Failed, "{owner}: {state:?}");
            let writers = store.writers.lock().clone();
            assert_eq!(
                writers.first().map(String::as_str),
                Some("internal/none"),
                "{owner}: the takeover is the recovery sweep's own write: {writers:?}"
            );
            assert!(
                writers.len() >= 2,
                "{owner}: the job wrote after its takeover: {writers:?}"
            );
            assert!(
                writers[1..].iter().all(|writer| writer == expected),
                "{owner}: every write after the takeover runs as {expected}: {writers:?}"
            );
        }
    }

    /// A takeover write that lands but reports an error: the recoverer reads
    /// the job back, finds it holds the job, and drives it.
    #[tokio::test]
    async fn resume_drives_a_job_whose_takeover_landed_but_reported_an_error() {
        for lost in [LostResponse::Error, LostResponse::Conflict] {
            let inner: Arc<dyn object_store::ObjectStore> = Arc::new(InMemory::new());
            let lost_scheduler = JobStore::new(Arc::clone(&inner), "test", "node-lost");
            let job_id = seed_job(&lost_scheduler, PUBLIC_JOB_OWNER).await;
            let running = lost_scheduler
                .set_job_running(&job_id)
                .await
                .expect("the lost scheduler had started the job");
            let store: Arc<dyn object_store::ObjectStore> = Arc::new(LoseFirstRunningWrite {
                inner: Arc::clone(&inner),
                lost,
                reported: std::sync::atomic::AtomicBool::new(false),
            });
            let recoverer = Arc::new(JobStore::new(store, "test", "node-b"));
            let executor = executor(Arc::clone(&recoverer));

            executor.resume(&running).await;

            assert!(
                executor.active_jobs.read().await.contains_key(&job_id),
                "{lost:?}: the recoverer drives the job it took over"
            );
            let state = wait_until_finished(&recoverer, &job_id).await;
            assert_eq!(state.scheduler_node.as_deref(), Some("node-b"), "{lost:?}");
            assert_eq!(state.generation, Some(2), "{lost:?}");
        }
    }

    #[tokio::test]
    async fn get_status_refuses_a_job_another_principal_submitted() {
        let job_store = Arc::new(JobStore::new(Arc::new(InMemory::new()), "test", "node-1"));
        let executor = executor(Arc::clone(&job_store));
        let job_id = seed_job(&job_store, OWNER).await;

        executor
            .get_status(&job_id, &JobCaller::owning(OWNER))
            .await
            .expect("the submitting principal should read its own job");

        let err = executor
            .get_status(&job_id, &JobCaller::owning(OTHER))
            .await
            .expect_err("another principal must not read the job");
        assert!(
            matches!(err, super::super::error::Error::JobNotFound { .. }),
            "a job owned by someone else must report as missing, not as forbidden: {err:?}"
        );
    }

    /// Ownership is resolved before expiry, so a non-owner cannot tell an
    /// expired job from one that never existed. Without this ordering the
    /// expired job answers `JobResultsExpired` (HTTP 410) while a missing id
    /// answers `JobNotFound` (404), which confirms someone else's job id.
    #[tokio::test]
    async fn an_expired_job_reads_as_missing_to_a_non_owner() {
        let job_store = Arc::new(JobStore::new(Arc::new(InMemory::new()), "test", "node-1"));
        let executor = executor(Arc::clone(&job_store));
        let job_id = seed_job(&job_store, OWNER).await;

        let mut state = job_store
            .get_job(&job_id)
            .await
            .expect("the freshly created job should be readable");
        state.expires_at_ms = Some(1);
        job_store
            .update_job(&mut state)
            .await
            .expect("the job should be marked expired");

        let owner_err = executor
            .get_status(&job_id, &JobCaller::owning(OWNER))
            .await
            .expect_err("the owner should be told its results expired");
        assert!(
            matches!(
                owner_err,
                super::super::error::Error::JobResultsExpired { .. }
            ),
            "the owner keeps the precise expiry error: {owner_err:?}"
        );

        let other_err = executor
            .get_status(&job_id, &JobCaller::owning(OTHER))
            .await
            .expect_err("another principal must not read the job");
        assert!(
            matches!(other_err, super::super::error::Error::JobNotFound { .. }),
            "an expired job must be indistinguishable from a missing one: {other_err:?}"
        );
    }

    #[tokio::test]
    async fn get_chunk_refuses_a_job_another_principal_submitted() {
        let job_store = Arc::new(JobStore::new(Arc::new(InMemory::new()), "test", "node-1"));
        let executor = executor(Arc::clone(&job_store));
        let job_id = seed_job(&job_store, OWNER).await;

        let err = executor
            .get_chunk(&job_id, 0, &JobCaller::owning(OTHER))
            .await
            .expect_err("another principal must not read result chunks");
        assert!(
            matches!(err, super::super::error::Error::JobNotFound { .. }),
            "ownership must be resolved before the job's completion state: {err:?}"
        );
    }

    #[tokio::test]
    async fn cancel_refuses_a_job_another_principal_submitted() {
        let job_store = Arc::new(JobStore::new(Arc::new(InMemory::new()), "test", "node-1"));
        let executor = executor(Arc::clone(&job_store));
        let job_id = seed_job(&job_store, OWNER).await;

        let err = executor
            .cancel(&job_id, &JobCaller::owning(OTHER))
            .await
            .expect_err("another principal must not cancel the job");
        assert!(
            matches!(err, super::super::error::Error::JobNotFound { .. }),
            "cancellation must be refused before the job is signalled: {err:?}"
        );

        let state = executor
            .get_status(&job_id, &JobCaller::owning(OWNER))
            .await
            .expect("the job should still be readable by its owner");
        assert_eq!(
            state.status,
            JobStatus::Pending,
            "a refused cancellation must leave the job running"
        );
    }

    /// The local operator reaches the jobs of callers without credentials, among them every job
    /// submitted before it had a scope of its own, and its own jobs. A caller without
    /// credentials still reaches only `public` jobs, so not the operator's, and an API key only
    /// its own.
    #[tokio::test]
    async fn the_local_operator_reaches_public_jobs_and_keeps_its_own() {
        let job_store = Arc::new(JobStore::new(Arc::new(InMemory::new()), "test", "node-1"));
        let executor = executor(Arc::clone(&job_store));
        let public_job = seed_job(&job_store, PUBLIC_JOB_OWNER).await;
        let operator_job = seed_job(&job_store, LOCAL_OPERATOR_ID).await;
        let key_job = seed_job(&job_store, OWNER).await;
        let operator = JobCaller::local_operator();
        let anonymous = JobCaller::owning(PUBLIC_JOB_OWNER);
        let ids = |jobs: Vec<JobState>| {
            let mut ids: Vec<String> = jobs.into_iter().map(|job| job.job_id).collect();
            ids.sort();
            ids
        };
        let sorted = |mut ids: Vec<String>| {
            ids.sort();
            ids
        };

        assert_eq!(
            ids(executor
                .list_jobs(None, &operator, None)
                .await
                .expect("listing should succeed")),
            sorted(vec![public_job.clone(), operator_job.clone()])
        );
        assert_eq!(
            ids(executor
                .list_jobs(None, &anonymous, None)
                .await
                .expect("listing should succeed")),
            vec![public_job.clone()]
        );

        for (job, caller) in [
            (&operator_job, &anonymous),
            (&public_job, &JobCaller::owning(OWNER)),
            (&key_job, &operator),
        ] {
            let err = executor
                .get_status(job, caller)
                .await
                .expect_err("the job is out of the caller's reach");
            assert!(
                matches!(err, super::super::error::Error::JobNotFound { .. }),
                "{caller:?} reading {job}: {err:?}"
            );
            let err = executor
                .cancel(job, caller)
                .await
                .expect_err("the job is out of the caller's reach");
            assert!(
                matches!(err, super::super::error::Error::JobNotFound { .. }),
                "{caller:?} cancelling {job}: {err:?}"
            );
        }

        let read = executor
            .get_status(&public_job, &operator)
            .await
            .expect("the local operator reads a public job");
        assert_eq!(read.status, JobStatus::Pending);
        let cancelled = executor
            .cancel(&public_job, &operator)
            .await
            .expect("the local operator cancels a public job");
        assert_eq!(cancelled.status, JobStatus::Cancelled);
        assert_eq!(
            executor
                .get_status(&operator_job, &operator)
                .await
                .expect("the local operator reads its own job")
                .status,
            JobStatus::Pending
        );
    }

    #[tokio::test]
    async fn list_jobs_returns_only_the_callers_jobs() {
        let job_store = Arc::new(JobStore::new(Arc::new(InMemory::new()), "test", "node-1"));
        let executor = executor(Arc::clone(&job_store));
        let mine = seed_job(&job_store, OWNER).await;
        let theirs = seed_job(&job_store, OTHER).await;

        let listed = executor
            .list_jobs(None, &JobCaller::owning(OWNER), None)
            .await
            .expect("listing should succeed");
        let ids: Vec<&str> = listed.iter().map(|j| j.job_id.as_str()).collect();
        assert_eq!(ids, vec![mine.as_str()]);

        let unauthenticated = executor
            .list_jobs(None, &JobCaller::owning(PUBLIC_JOB_OWNER), None)
            .await
            .expect("listing should succeed");
        assert!(
            unauthenticated.is_empty(),
            "the public scope must not see jobs submitted by a principal"
        );

        let all = executor
            .list_all_jobs(None)
            .await
            .expect("internal listing should succeed");
        assert_eq!(
            all.len(),
            2,
            "the internal recovery sweep still sees every job"
        );
        assert!(all.iter().any(|j| j.job_id == theirs));
    }

    /// An object store that refuses every write of a job record, and serves everything else
    /// from memory: a submission whose job write fails after its admission.
    #[derive(Debug)]
    struct FailingJobWrites {
        inner: InMemory,
    }

    impl std::fmt::Display for FailingJobWrites {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "FailingJobWrites")
        }
    }

    #[async_trait::async_trait]
    impl object_store::ObjectStore for FailingJobWrites {
        async fn get_opts(
            &self,
            location: &object_store::path::Path,
            options: object_store::GetOptions,
        ) -> object_store::Result<object_store::GetResult> {
            self.inner.get_opts(location, options).await
        }
        async fn put_opts(
            &self,
            location: &object_store::path::Path,
            payload: object_store::PutPayload,
            opts: object_store::PutOptions,
        ) -> object_store::Result<object_store::PutResult> {
            if location.as_ref().contains("/jobs/") {
                return Err(object_store::Error::Generic {
                    store: "FailingJobWrites",
                    source: "injected job write failure".into(),
                });
            }
            self.inner.put_opts(location, payload, opts).await
        }
        async fn put_multipart_opts(
            &self,
            location: &object_store::path::Path,
            opts: object_store::PutMultipartOptions,
        ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
            self.inner.put_multipart_opts(location, opts).await
        }
        fn list(
            &self,
            prefix: Option<&object_store::path::Path>,
        ) -> futures::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>>
        {
            self.inner.list(prefix)
        }
        fn delete_stream(
            &self,
            locations: futures::stream::BoxStream<
                'static,
                object_store::Result<object_store::path::Path>,
            >,
        ) -> futures::stream::BoxStream<'static, object_store::Result<object_store::path::Path>>
        {
            self.inner.delete_stream(locations)
        }
        async fn list_with_delimiter(
            &self,
            prefix: Option<&object_store::path::Path>,
        ) -> object_store::Result<object_store::ListResult> {
            self.inner.list_with_delimiter(prefix).await
        }
        async fn copy_opts(
            &self,
            from: &object_store::path::Path,
            to: &object_store::path::Path,
            options: object_store::CopyOptions,
        ) -> object_store::Result<()> {
            self.inner.copy_opts(from, to, options).await
        }
    }

    fn limited_executor(job_store: Arc<JobStore>, limits: JobLimits) -> JobExecutor {
        let df = Arc::new(
            DataFusionBuilder::new(
                RuntimeStatus::new(),
                Arc::new(AcceleratorEngineRegistry::new()),
                Handle::current(),
            )
            .build(),
        );
        JobExecutor::with_limits(job_store, df, limits)
    }

    fn select_one() -> SubmitQueryRequest {
        SubmitQueryRequest {
            sql: "SELECT 1".to_string(),
            parameters: None,
            timeout_seconds: None,
            maximum_size: None,
        }
    }

    /// A submission whose job record fails to be written gives back the slot it was admitted
    /// to, so the failed submission holds nothing.
    #[tokio::test]
    async fn a_job_write_that_fails_gives_back_its_slot() {
        let job_store = Arc::new(JobStore::new(
            Arc::new(FailingJobWrites {
                inner: InMemory::new(),
            }),
            "test",
            "node-1",
        ));
        let executor = limited_executor(Arc::clone(&job_store), ONE_EACH);
        for _ in 0..2 {
            let error = executor
                .submit(select_one(), true, OWNER.to_string())
                .await
                .expect_err("the job write fails");
            assert!(matches!(error, Error::ObjectStoreWrite { .. }), "{error:?}");
            assert_eq!(
                executor.runner.budgets.counts(OWNER),
                (0, 0),
                "the failed submission holds no slot or place"
            );
        }
    }

    /// The budget decides before the job is written, so a refused submission writes no job.
    #[tokio::test]
    async fn a_refused_submission_writes_no_job() {
        let job_store = Arc::new(JobStore::new(Arc::new(InMemory::new()), "test", "node-1"));
        let executor = limited_executor(Arc::clone(&job_store), QUEUE_ONLY);
        let queued = executor
            .submit(select_one(), true, OWNER.to_string())
            .await
            .expect("the first query waits");
        assert_eq!(queued.status, JobStatus::Pending);
        let error = executor
            .submit(select_one(), true, OWNER.to_string())
            .await
            .expect_err("the queue is full");
        assert!(
            matches!(error, Error::QueueFull { pending: 1 }),
            "{error:?}"
        );
        let jobs = job_store.list_jobs(None).await.expect("jobs listed");
        assert_eq!(
            jobs.iter()
                .map(|job| job.job_id.as_str())
                .collect::<Vec<_>>(),
            vec![queued.job_id.as_str()],
            "only the admitted query has a job"
        );
    }

    /// Each scheduler keeps its own budget: one scheduler's full queue for a caller does not
    /// refuse that caller on another scheduler over the same job store.
    #[tokio::test]
    async fn each_scheduler_admits_up_to_its_own_limits() {
        let store: Arc<dyn object_store::ObjectStore> = Arc::new(InMemory::new());
        let store_a = Arc::new(JobStore::new(Arc::clone(&store), "test", "node-a"));
        let store_b = Arc::new(JobStore::new(Arc::clone(&store), "test", "node-b"));
        let a = limited_executor(store_a, QUEUE_ONLY);
        let b = limited_executor(store_b, QUEUE_ONLY);

        a.submit(select_one(), true, OWNER.to_string())
            .await
            .expect("a admits one");
        let refused = a
            .submit(select_one(), true, OWNER.to_string())
            .await
            .expect_err("a's queue for the caller is full");
        assert!(
            matches!(refused, Error::QueueFull { pending: 1 }),
            "{refused:?}"
        );
        let on_b = b
            .submit(select_one(), true, OWNER.to_string())
            .await
            .expect("b admits the caller up to b's own limit");
        assert_eq!(on_b.status, JobStatus::Pending);
        assert_eq!(a.runner.budgets.counts(OWNER), (0, 1));
        assert_eq!(b.runner.budgets.counts(OWNER), (0, 1));
    }

    /// Queued queries start in submission order as running ones finish. A placeholder holds the
    /// one running slot while two queries queue; when it finishes, the older queued query
    /// starts first. Every query fails at once here, since there is no distributed scheduler,
    /// and frees the slot for the next.
    #[tokio::test]
    async fn queued_queries_start_in_submission_order() {
        let job_store = Arc::new(JobStore::new(Arc::new(InMemory::new()), "test", "node-1"));
        let executor = limited_executor(Arc::clone(&job_store), ONE_EACH_TWO_QUEUED);
        assert_eq!(
            executor
                .runner
                .budgets
                .admit(PUBLIC_JOB_OWNER, "placeholder", 0),
            Ok(Admission::Run)
        );
        let mut ids = Vec::new();
        for _ in 0..2 {
            let queued = executor
                .submit(select_one(), true, PUBLIC_JOB_OWNER.to_string())
                .await
                .expect("admitted");
            assert_eq!(queued.status, JobStatus::Pending);
            ids.push(queued.job_id);
        }
        executor
            .runner
            .finished(PUBLIC_JOB_OWNER, "placeholder", None);
        let older = wait_until_finished(&job_store, &ids[0]).await;
        let newer = wait_until_finished(&job_store, &ids[1]).await;
        let older_done = older.completed_at_ms.expect("finished");
        let newer_started = newer.started_at_ms.expect("started");
        assert!(
            newer_started >= older_done,
            "the newer query started at {newer_started}, before the older finished at {older_done}"
        );
        assert_eq!(executor.runner.budgets.counts(PUBLIC_JOB_OWNER), (0, 0));
    }

    /// An object store whose writes of job records wait until the test opens the gate, and
    /// that serves everything else from memory.
    #[derive(Debug)]
    struct GatedJobWrites {
        inner: InMemory,
        gate: Arc<tokio::sync::Semaphore>,
    }

    impl std::fmt::Display for GatedJobWrites {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "GatedJobWrites")
        }
    }

    #[async_trait::async_trait]
    impl object_store::ObjectStore for GatedJobWrites {
        async fn get_opts(
            &self,
            location: &object_store::path::Path,
            options: object_store::GetOptions,
        ) -> object_store::Result<object_store::GetResult> {
            self.inner.get_opts(location, options).await
        }
        async fn put_opts(
            &self,
            location: &object_store::path::Path,
            payload: object_store::PutPayload,
            opts: object_store::PutOptions,
        ) -> object_store::Result<object_store::PutResult> {
            if location.as_ref().contains("/jobs/") {
                drop(self.gate.acquire().await);
            }
            self.inner.put_opts(location, payload, opts).await
        }
        async fn put_multipart_opts(
            &self,
            location: &object_store::path::Path,
            opts: object_store::PutMultipartOptions,
        ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
            self.inner.put_multipart_opts(location, opts).await
        }
        fn list(
            &self,
            prefix: Option<&object_store::path::Path>,
        ) -> futures::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>>
        {
            self.inner.list(prefix)
        }
        fn delete_stream(
            &self,
            locations: futures::stream::BoxStream<
                'static,
                object_store::Result<object_store::path::Path>,
            >,
        ) -> futures::stream::BoxStream<'static, object_store::Result<object_store::path::Path>>
        {
            self.inner.delete_stream(locations)
        }
        async fn list_with_delimiter(
            &self,
            prefix: Option<&object_store::path::Path>,
        ) -> object_store::Result<object_store::ListResult> {
            self.inner.list_with_delimiter(prefix).await
        }
        async fn copy_opts(
            &self,
            from: &object_store::path::Path,
            to: &object_store::path::Path,
            options: object_store::CopyOptions,
        ) -> object_store::Result<()> {
            self.inner.copy_opts(from, to, options).await
        }
    }

    /// A queued query whose slot frees while its record is still being written starts once the
    /// record is written, so the freed slot is not lost.
    #[tokio::test]
    async fn a_query_promoted_while_its_record_is_written_starts_once_written() {
        let gate = Arc::new(tokio::sync::Semaphore::new(0));
        let job_store = Arc::new(JobStore::new(
            Arc::new(GatedJobWrites {
                inner: InMemory::new(),
                gate: Arc::clone(&gate),
            }),
            "test",
            "node-1",
        ));
        let executor = Arc::new(limited_executor(Arc::clone(&job_store), ONE_EACH));
        assert_eq!(
            executor
                .runner
                .budgets
                .admit(PUBLIC_JOB_OWNER, "placeholder", 0),
            Ok(Admission::Run)
        );
        let submitting = tokio::spawn({
            let executor = Arc::clone(&executor);
            async move {
                executor
                    .submit(select_one(), true, PUBLIC_JOB_OWNER.to_string())
                    .await
            }
        });
        // The submission waits in the queue while its record write is held.
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        while executor.runner.budgets.counts(PUBLIC_JOB_OWNER) != (1, 1) {
            assert!(
                std::time::Instant::now() < deadline,
                "the submission never queued"
            );
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        // Its slot frees now, before its record exists.
        executor
            .runner
            .finished(PUBLIC_JOB_OWNER, "placeholder", None);
        assert_eq!(executor.runner.budgets.counts(PUBLIC_JOB_OWNER), (1, 0));
        gate.add_permits(1_000);
        let queued = submitting
            .await
            .expect("the submission task")
            .expect("admitted");
        let finished = wait_until_finished(&job_store, &queued.job_id).await;
        assert!(finished.started_at_ms.is_some(), "the query was started");
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        while executor.runner.budgets.counts(PUBLIC_JOB_OWNER) != (0, 0) {
            assert!(
                std::time::Instant::now() < deadline,
                "the slot was not released"
            );
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }

    /// Cancelling a queued query held here frees its place at once.
    #[tokio::test]
    async fn cancelling_a_queued_query_frees_its_place() {
        let job_store = Arc::new(JobStore::new(Arc::new(InMemory::new()), "test", "node-1"));
        let executor = limited_executor(Arc::clone(&job_store), QUEUE_ONLY);
        let queued = executor
            .submit(select_one(), true, OWNER.to_string())
            .await
            .expect("waits");
        executor
            .cancel(&queued.job_id, &JobCaller::owning(OWNER))
            .await
            .expect("cancelled");
        assert_eq!(executor.runner.budgets.counts(OWNER), (0, 0));
        let next = executor
            .submit(select_one(), true, OWNER.to_string())
            .await
            .expect("the freed place admits the next query");
        assert_eq!(next.status, JobStatus::Pending);
    }

    /// A queued query held here whose record was cancelled through another scheduler gives back
    /// its place at the next recovery sweep.
    #[tokio::test]
    async fn a_held_query_cancelled_elsewhere_gives_back_its_place() {
        let job_store = Arc::new(JobStore::new(Arc::new(InMemory::new()), "test", "node-1"));
        let executor = limited_executor(Arc::clone(&job_store), QUEUE_ONLY);
        let queued = executor
            .submit(select_one(), true, OWNER.to_string())
            .await
            .expect("waits");
        job_store
            .cancel_job(&queued.job_id)
            .await
            .expect("cancelled elsewhere");
        let jobs = job_store.list_jobs(None).await.expect("jobs listed");
        executor
            .recover_queued(&jobs, &std::collections::HashSet::new())
            .await;
        assert_eq!(executor.runner.budgets.counts(OWNER), (0, 0));
    }

    /// The scheduler that holds or drives `job_id`, as its record names it.
    async fn driver_of(job_store: &JobStore, job_id: &str) -> Option<String> {
        job_store
            .get_job(job_id)
            .await
            .expect("job exists")
            .scheduler_node
    }

    /// A job record written by `node`, as that scheduler's submission writes it.
    async fn job_written_by(
        store: &Arc<dyn object_store::ObjectStore>,
        node: &str,
        owner: &str,
    ) -> JobState {
        JobStore::new(Arc::clone(store), "test", node)
            .create_job(select_one(), true, owner.to_string())
            .await
            .expect("job written")
    }

    /// A running query taken over from a scheduler that stopped counts against the scheduler
    /// that takes it over, so it is taken over only while its caller has a running slot free
    /// there; otherwise it waits for a later sweep.
    #[tokio::test]
    async fn running_queries_are_taken_over_only_within_the_limit() {
        let store: Arc<dyn object_store::ObjectStore> = Arc::new(InMemory::new());
        let gone = JobStore::new(Arc::clone(&store), "test", "node-gone");
        let job = job_written_by(&store, "node-gone", PUBLIC_JOB_OWNER).await;
        let orphan = gone.set_job_running(&job.job_id).await.expect("ran there");
        let job_store = Arc::new(JobStore::new(Arc::clone(&store), "test", "node-1"));
        let executor = limited_executor(Arc::clone(&job_store), ONE_EACH);

        // The caller's one running slot here is taken: the orphan is left where it is.
        assert_eq!(
            executor.runner.budgets.admit(PUBLIC_JOB_OWNER, "local", 0),
            Ok(Admission::Run)
        );
        executor.resume(&orphan).await;
        assert_eq!(
            driver_of(&job_store, &orphan.job_id).await.as_deref(),
            Some("node-gone")
        );
        assert_eq!(executor.runner.budgets.counts(PUBLIC_JOB_OWNER), (1, 0));

        // Once the slot is free, the next sweep takes it over.
        executor.runner.finished(PUBLIC_JOB_OWNER, "local", None);
        executor.resume(&orphan).await;
        assert_eq!(
            driver_of(&job_store, &orphan.job_id).await.as_deref(),
            Some("node-1")
        );
    }

    /// Queued queries of a scheduler that stopped: a public caller's are taken over oldest first
    /// while its queue here has room, and an authenticated caller's are failed with a request to
    /// resubmit.
    #[tokio::test]
    async fn queued_queries_of_a_stopped_scheduler_are_taken_over_or_failed() {
        let store: Arc<dyn object_store::ObjectStore> = Arc::new(InMemory::new());
        let first = job_written_by(&store, "node-gone", PUBLIC_JOB_OWNER).await;
        let second = job_written_by(&store, "node-gone", PUBLIC_JOB_OWNER).await;
        let theirs = job_written_by(&store, "node-gone", OWNER).await;
        let job_store = Arc::new(JobStore::new(Arc::clone(&store), "test", "node-1"));
        let executor = limited_executor(Arc::clone(&job_store), QUEUE_ONLY);
        // Listed newest first, as the job listing returns them, with `second` written later.
        let mut later = second.clone();
        later.created_at_ms = first.created_at_ms + 1;
        executor
            .recover_queued(
                &[later, theirs.clone(), first.clone()],
                &std::collections::HashSet::new(),
            )
            .await;

        let first = job_store.get_job(&first.job_id).await.expect("exists");
        let second = job_store.get_job(&second.job_id).await.expect("exists");
        let theirs = job_store.get_job(&theirs.job_id).await.expect("exists");
        assert_eq!(
            (first.status, first.scheduler_node.as_deref()),
            (JobStatus::Pending, Some("node-1")),
            "the oldest is taken over"
        );
        assert_eq!(
            (second.status, second.scheduler_node.as_deref()),
            (JobStatus::Pending, Some("node-gone")),
            "no room for the second: it waits for a later sweep"
        );
        assert_eq!(theirs.status, JobStatus::Failed);
        assert!(
            matches!(
                theirs.error.map(|e| e.error_code),
                Some(JobErrorCode::SchedulerUnavailable)
            ),
            "an authenticated caller's queued query is failed"
        );
        assert_eq!(executor.runner.budgets.counts(PUBLIC_JOB_OWNER), (0, 1));
    }

    /// A queued job taken over from a scheduler that stopped runs as its owner did, as a running
    /// one does (`a_resumed_job_runs_as_its_owner`): a caller without credentials as a client
    /// request with no principal, the local operator as itself, and neither as the runtime's own
    /// work, which may do what a caller cannot. That holds whether it starts at once or, its
    /// owner's running slot here taken, waits in the queue and starts when the slot is freed.
    /// The takeover is written by the recovery sweep itself; everything after it runs as the job
    /// (here it fails, as this test has no scheduler to run it on, and records that it failed).
    #[tokio::test]
    async fn a_queued_job_taken_over_runs_as_its_owner() {
        for ((owner, expected), slot_taken) in [
            (PUBLIC_JOB_OWNER, "http/none"),
            (LOCAL_OPERATOR_ID, "http/local"),
        ]
        .into_iter()
        .flat_map(|case| [(case, false), (case, true)])
        {
            let inner: Arc<dyn object_store::ObjectStore> = Arc::new(InMemory::new());
            let queued = job_written_by(&inner, "node-gone", owner).await;
            let store = Arc::new(RecordWriters {
                inner,
                writers: parking_lot::Mutex::new(Vec::new()),
            });
            let recoverer = Arc::new(JobStore::new(
                Arc::clone(&store) as Arc<dyn object_store::ObjectStore>,
                "test",
                "node-b",
            ));
            let executor = limited_executor(Arc::clone(&recoverer), ONE_EACH);
            if slot_taken {
                assert_eq!(
                    executor.runner.budgets.admit(owner, "local", 0),
                    Ok(Admission::Run),
                    "{owner}: a query of this scheduler's own takes the owner's running slot"
                );
            }

            executor
                .recover_queued(
                    std::slice::from_ref(&queued),
                    &std::collections::HashSet::new(),
                )
                .await;
            if slot_taken {
                let waiting = recoverer.get_job(&queued.job_id).await.expect("exists");
                assert_eq!(
                    (waiting.status, waiting.scheduler_node.as_deref()),
                    (JobStatus::Pending, Some("node-b")),
                    "{owner}: taken over to wait in the queue here"
                );
                assert_eq!(executor.runner.budgets.counts(owner), (1, 1), "{owner}");
                executor.runner.finished(owner, "local", None);
            }
            let state = wait_until_finished(&recoverer, &queued.job_id).await;
            let case = format!("{owner}, slot taken: {slot_taken}");
            assert_eq!(state.status, JobStatus::Failed, "{case}: {state:?}");
            assert!(
                state.started_at_ms.is_some()
                    && state
                        .error
                        .as_ref()
                        .is_some_and(|e| e.message != RESUBMIT_MESSAGE),
                "{case}: the queued job ran rather than being failed for resubmission: {state:?}"
            );
            let writers = store.writers.lock().clone();
            assert_eq!(
                writers.first().map(String::as_str),
                Some("internal/none"),
                "{case}: the takeover is the recovery sweep's own write: {writers:?}"
            );
            assert!(
                writers.len() >= 2,
                "{case}: the job wrote after its takeover: {writers:?}"
            );
            assert!(
                writers[1..].iter().all(|writer| writer == expected),
                "{case}: every write after the takeover runs as {expected}: {writers:?}"
            );
        }
    }

    /// Queued queries a stopped scheduler admitted within the same millisecond are taken over in
    /// the order it admitted them, whichever order the job listing returns them in.
    #[tokio::test]
    async fn queued_queries_submitted_in_one_millisecond_are_taken_over_in_order() {
        let store: Arc<dyn object_store::ObjectStore> = Arc::new(InMemory::new());
        let gone = limited_executor(
            Arc::new(JobStore::new(Arc::clone(&store), "test", "node-gone")),
            QUEUE_TWO,
        );
        let first = gone
            .submit(select_one(), true, PUBLIC_JOB_OWNER.to_string())
            .await
            .expect("waits");
        let second = gone
            .submit(select_one(), true, PUBLIC_JOB_OWNER.to_string())
            .await
            .expect("waits");
        assert!(
            first.submission_order < second.submission_order,
            "admitted in submission order: {:?} then {:?}",
            first.submission_order,
            second.submission_order
        );
        // Created within the same millisecond, and listed with the later one first, as a
        // listing of jobs with equal creation times may return them.
        let mut tied = second.clone();
        tied.created_at_ms = first.created_at_ms;
        let job_store = Arc::new(JobStore::new(Arc::clone(&store), "test", "node-1"));
        let executor = limited_executor(Arc::clone(&job_store), QUEUE_ONLY);
        executor
            .recover_queued(&[tied, first.clone()], &std::collections::HashSet::new())
            .await;

        // Room for one: the one admitted first is taken over, the other waits for a later sweep.
        assert_eq!(
            driver_of(&job_store, &first.job_id).await.as_deref(),
            Some("node-1"),
            "the first admitted is taken over"
        );
        assert_eq!(
            driver_of(&job_store, &second.job_id).await.as_deref(),
            Some("node-gone"),
            "the second admitted waits"
        );
    }

    /// A queued query taken over waits behind the taking scheduler's own, and its record says so:
    /// when that scheduler stops too, the next one starts them in the order it queued them, not
    /// by when each was first submitted.
    #[tokio::test]
    async fn a_taken_over_query_keeps_its_place_through_a_second_takeover() {
        let store: Arc<dyn object_store::ObjectStore> = Arc::new(InMemory::new());
        let first_gone = limited_executor(
            Arc::new(JobStore::new(Arc::clone(&store), "test", "node-gone")),
            QUEUE_ONLY,
        );
        let older = first_gone
            .submit(select_one(), true, PUBLIC_JOB_OWNER.to_string())
            .await
            .expect("waits");

        let second_store = Arc::new(JobStore::new(Arc::clone(&store), "test", "node-1"));
        let second = limited_executor(Arc::clone(&second_store), QUEUE_TWO);
        let own = second
            .submit(select_one(), true, PUBLIC_JOB_OWNER.to_string())
            .await
            .expect("waits");
        let jobs = second_store.list_jobs(None).await.expect("jobs listed");
        second
            .recover_queued(&jobs, &std::collections::HashSet::new())
            .await;
        let older = second_store.get_job(&older.job_id).await.expect("exists");
        assert_eq!(older.scheduler_node.as_deref(), Some("node-1"));
        assert!(
            older.submission_order > own.submission_order,
            "queued behind node-1's own: {:?} after {:?}",
            older.submission_order,
            own.submission_order
        );

        // node-1 stops; node-2, with room for one, takes over the one node-1 queued first.
        let third_store = Arc::new(JobStore::new(Arc::clone(&store), "test", "node-2"));
        let third = limited_executor(Arc::clone(&third_store), QUEUE_ONLY);
        let jobs = third_store.list_jobs(None).await.expect("jobs listed");
        third
            .recover_queued(&jobs, &std::collections::HashSet::new())
            .await;
        assert_eq!(
            driver_of(&third_store, &own.job_id).await.as_deref(),
            Some("node-2"),
            "node-1's own query was first in its queue"
        );
        assert_eq!(
            driver_of(&third_store, &older.job_id).await.as_deref(),
            Some("node-1"),
            "the one node-1 took over waits"
        );
    }

    /// A queued job that names this scheduler but that it does not hold (its submission failed
    /// after the record was written) is failed once the grace period has passed, and left alone
    /// before then.
    #[tokio::test]
    async fn an_unheld_queued_job_is_failed_after_the_grace_period() {
        let store: Arc<dyn object_store::ObjectStore> = Arc::new(InMemory::new());
        let recent = job_written_by(&store, "node-1", OWNER).await;
        let mut stale = job_written_by(&store, "node-1", OWNER).await;
        stale.created_at_ms = stale.created_at_ms.saturating_sub(UNHELD_GRACE_MS + 1_000);
        let job_store = Arc::new(JobStore::new(Arc::clone(&store), "test", "node-1"));
        let executor = limited_executor(Arc::clone(&job_store), QUEUE_ONLY);
        executor
            .recover_queued(
                &[recent.clone(), stale.clone()],
                &std::collections::HashSet::new(),
            )
            .await;
        assert_eq!(
            job_store
                .get_job(&recent.job_id)
                .await
                .expect("exists")
                .status,
            JobStatus::Pending
        );
        assert_eq!(
            job_store
                .get_job(&stale.job_id)
                .await
                .expect("exists")
                .status,
            JobStatus::Failed
        );
    }

    /// Runs one recovery sweep over the stopped scheduler's queued public job, with `fault` (if
    /// any) armed on the take-over write, then a later sweep once the job is past the unheld
    /// grace period, and returns what this scheduler holds after the first sweep and the job
    /// as stored after each sweep.
    async fn take_over_queued_with(
        fault: Option<object_store_sim::fault::Fault>,
    ) -> ((usize, usize), JobState, JobState) {
        let inner: Arc<dyn object_store::ObjectStore> = Arc::new(InMemory::new());
        let job = job_written_by(&inner, "node-gone", PUBLIC_JOB_OWNER).await;
        let faults = Arc::new(object_store_sim::fault::FaultStore::new(inner));
        if let Some(fault) = fault {
            faults.arm(object_store_sim::Op::Cas, |_| true, fault);
        }
        let store: Arc<dyn object_store::ObjectStore> = Arc::clone(&faults) as _;
        let job_store = Arc::new(JobStore::new(store, "test", "node-1"));
        let executor = limited_executor(Arc::clone(&job_store), QUEUE_ONLY);
        executor
            .recover_queued(
                std::slice::from_ref(&job),
                &std::collections::HashSet::new(),
            )
            .await;
        let held = executor.runner.budgets.counts(PUBLIC_JOB_OWNER);
        let after_take_over = job_store.get_job(&job.job_id).await.expect("exists");

        // A later sweep, by when the job is older than the grace an unheld job gets.
        let mut listed = after_take_over.clone();
        listed.created_at_ms = listed.created_at_ms.saturating_sub(UNHELD_GRACE_MS + 1_000);
        executor
            .recover_queued(&[listed], &std::collections::HashSet::new())
            .await;
        let after_next_sweep = job_store.get_job(&job.job_id).await.expect("exists");
        (held, after_take_over, after_next_sweep)
    }

    /// A queued public job taken over from a stopped scheduler is held here and stays queued.
    #[tokio::test]
    async fn a_taken_over_queued_job_is_held_here() {
        let (held, taken, later) = take_over_queued_with(None).await;
        assert_eq!(
            (taken.status, taken.scheduler_node.as_deref()),
            (JobStatus::Pending, Some("node-1"))
        );
        assert_eq!(held, (0, 1), "queued here");
        assert_eq!(later.status, JobStatus::Pending, "a held job is not failed");
    }

    /// The take-over write lands, but its answer is lost (`DropResponse`), or looks like a
    /// conflict because the object store client retried a 5xx and the retry failed its
    /// condition (`RetriedConflict`). This scheduler now owns the job in storage, so it must
    /// hold it, as it does when the answer arrives.
    #[tokio::test]
    async fn a_taken_over_queued_job_is_held_when_the_take_over_answer_is_lost() {
        use object_store_sim::fault::Fault;
        for fault in [Fault::DropResponse, Fault::RetriedConflict] {
            assert_taken_over_queued_job_is_held(fault).await;
        }
    }

    async fn assert_taken_over_queued_job_is_held(fault: object_store_sim::fault::Fault) {
        let (held, taken, later) = take_over_queued_with(Some(fault)).await;
        let observed = format!(
            "{fault:?}: after the take-over: stored {:?} on {:?}, held here {held:?}; after the next sweep: stored {:?}, error {:?}",
            taken.status,
            taken.scheduler_node,
            later.status,
            later.error.as_ref().map(|e| e.message.as_str()),
        );
        assert_eq!(
            (taken.status, taken.scheduler_node.as_deref()),
            (JobStatus::Pending, Some("node-1")),
            "the take-over write landed; {observed}"
        );
        assert_eq!(
            held,
            (0, 1),
            "the job this scheduler took over is queued here; {observed}"
        );
        assert_eq!(
            later.status,
            JobStatus::Pending,
            "the job this scheduler took over is not failed as an abandoned submission; {observed}"
        );
    }

    /// A result budget full on this scheduler refuses the caller here, naming when the oldest
    /// result expires.
    #[tokio::test]
    async fn a_full_result_budget_refuses_with_the_oldest_expiry() {
        let job_store = Arc::new(JobStore::new(Arc::new(InMemory::new()), "test", "node-1"));
        let executor = limited_executor(
            Arc::clone(&job_store),
            JobLimits {
                running: 1,
                pending: 1,
                stored_bytes: 1 << 30,
            },
        );
        let expires_at_ms = now_ms_or_zero() + 3_600_000;
        executor.runner.budgets.keep_stored(
            OWNER,
            StoredEntry {
                bytes: 1 << 30,
                expires_at_ms,
            },
        );
        let error = executor
            .submit(select_one(), true, OWNER.to_string())
            .await
            .expect_err("the result budget is full");
        let Error::ResultBudgetFull {
            stored_bytes,
            oldest_expiry_ms,
        } = error
        else {
            panic!("{error:?}");
        };
        assert_eq!(stored_bytes, 1 << 30);
        assert_eq!(
            oldest_expiry_ms,
            Some(expires_at_ms.div_ceil(60_000) * 60_000)
        );
        assert!(job_store.list_jobs(None).await.expect("listed").is_empty());
    }

    /// Limits that admit one running and one queued query per caller.
    const ONE_EACH: JobLimits = JobLimits {
        running: 1,
        pending: 1,
        stored_bytes: u64::MAX,
    };

    /// Limits that admit one running and two queued queries per caller.
    const ONE_EACH_TWO_QUEUED: JobLimits = JobLimits {
        running: 1,
        pending: 2,
        stored_bytes: u64::MAX,
    };

    /// Limits under which every query waits, two per caller, so nothing starts.
    const QUEUE_TWO: JobLimits = JobLimits {
        running: 0,
        pending: 2,
        stored_bytes: u64::MAX,
    };

    /// Limits under which every query waits, one per caller, so nothing starts.
    const QUEUE_ONLY: JobLimits = JobLimits {
        running: 0,
        pending: 1,
        stored_bytes: u64::MAX,
    };
}
