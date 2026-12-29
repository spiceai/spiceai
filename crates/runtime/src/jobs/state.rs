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

use object_store::UpdateVersion;
use serde::{Deserialize, Serialize};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

/// Version for job state schema, incremented on breaking changes
pub const JOB_SCHEMA_VERSION: u32 = 1;

/// Default time-to-live for job results (12 hours, matching Databricks)
pub const DEFAULT_RESULT_TTL: Duration = Duration::from_hours(12);

/// Default chunk size for results (10,000 rows)
pub const DEFAULT_CHUNK_SIZE: usize = 10_000;

/// The most characters of SQL a query listing shows, and all a finished job keeps of its SQL.
const SQL_PREVIEW_CHARS: usize = 100;

/// The most bytes of error message a failed job keeps: 4 KiB. An error can quote the query it
/// failed on, and a failed job is kept for the result TTL.
const MAX_JOB_ERROR_MESSAGE_BYTES: usize = 4 << 10;

/// `sql` as a query listing shows it: whole when it is at most 100 characters, otherwise its
/// first 97 characters and `...`.
#[must_use]
pub fn sql_preview(sql: &str) -> std::borrow::Cow<'_, str> {
    if sql.char_indices().nth(SQL_PREVIEW_CHARS).is_none() {
        return std::borrow::Cow::Borrowed(sql);
    }
    let end = sql
        .char_indices()
        .nth(SQL_PREVIEW_CHARS - 3)
        .map_or(sql.len(), |(index, _)| index);
    std::borrow::Cow::Owned(format!("{}...", sql.get(..end).unwrap_or(sql)))
}

/// `message` cut to at most [`MAX_JOB_ERROR_MESSAGE_BYTES`] at a character boundary, with `…`
/// when it was cut.
fn bounded_error_message(mut message: String) -> String {
    if message.len() > MAX_JOB_ERROR_MESSAGE_BYTES {
        message.truncate(message.floor_char_boundary(MAX_JOB_ERROR_MESSAGE_BYTES));
        message.push('…');
    }
    message
}

/// Owner scope used when the runtime has no authenticated principal, and the
/// scope a job persisted before [`JobState::owner`] existed is read back as.
///
/// Must stay equal to `CacheNamespace::Public.storage_id()` so an
/// unauthenticated deployment keeps reaching its own jobs across upgrades;
/// `public_owner_matches_public_cache_namespace` pins that.
pub const PUBLIC_JOB_OWNER: &str = "public";

/// The current status of a job.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub enum JobStatus {
    /// Job is queued but not yet running
    Pending,
    /// Job is actively executing
    Running,
    /// Job completed successfully, results available
    Succeeded,
    /// Job execution failed
    Failed,
    /// Job was cancelled by user
    Cancelled,
    /// Job results have been cleaned up / expired
    Closed,
}

impl std::fmt::Display for JobStatus {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Pending => write!(f, "PENDING"),
            Self::Running => write!(f, "RUNNING"),
            Self::Succeeded => write!(f, "SUCCEEDED"),
            Self::Failed => write!(f, "FAILED"),
            Self::Cancelled => write!(f, "CANCELLED"),
            Self::Closed => write!(f, "CLOSED"),
        }
    }
}

#[derive(Debug, Copy, Clone, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub enum JobErrorCode {
    SchedulerUnavailable,
    SubmissionFailed,
    ExecutionFailed,
    FetchingResultsFailed,
    Cancelled,
    ParameterBindingFailed,
    NotFound,
    Internal,
    Timeout,
}

/// Error details when a job fails.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct JobError {
    /// Error code categorizing the failure
    pub error_code: JobErrorCode,
    /// Human-readable error message
    pub message: String,
    /// SQL state code if applicable
    #[serde(skip_serializing_if = "Option::is_none")]
    pub sql_state: Option<String>,
}

/// Schema information for a column in the result.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ColumnSchema {
    /// Column name
    pub name: String,
    /// Arrow data type name
    pub type_name: String,
    /// Type precision for numeric types
    #[serde(skip_serializing_if = "Option::is_none")]
    pub type_precision: Option<u32>,
    /// Type scale for decimal types
    #[serde(skip_serializing_if = "Option::is_none")]
    pub type_scale: Option<i32>,
    /// Whether the column can contain nulls
    pub nullable: bool,
    /// Column position (0-indexed)
    pub position: usize,
}

/// Schema information for the result set.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct JobSchema {
    /// Number of columns
    pub column_count: usize,
    /// Column definitions
    pub columns: Vec<ColumnSchema>,
}

/// Manifest describing the complete result set.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct JobResultManifest {
    /// Data format (always `ARROW_IPC` for now)
    pub format: String,
    /// Result schema
    pub schema: JobSchema,
    /// Total number of rows across all chunks
    pub total_row_count: usize,
    /// Total number of chunks
    pub total_chunk_count: usize,
    /// Total size in bytes (approximate)
    pub total_byte_count: usize,
}

/// Result information for a completed job.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct JobResult {
    /// The result manifest with schema and counts
    pub manifest: JobResultManifest,
    /// List of chunk indices available
    pub chunk_indices: Vec<usize>,
    /// Cumulative starting row offset of each chunk, aligned with `chunk_indices`.
    ///
    /// Chunks are flushed once a row threshold is reached but are built by appending
    /// whole record batches, so a chunk routinely holds more than `chunk_size` rows.
    /// The starting offset therefore cannot be derived as `chunk_index * chunk_size`;
    /// it is recorded here as the cumulative row count of all preceding chunks.
    ///
    /// Defaults to empty for results persisted before this field existed; readers must
    /// fall back gracefully when an offset is absent.
    #[serde(default)]
    pub chunk_row_offsets: Vec<usize>,
}

/// Complete state of a job.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct JobState {
    /// Schema version for forward compatibility
    pub schema_version: u32,
    /// Unique job identifier
    pub job_id: String,
    /// Current status
    pub status: JobStatus,
    /// The SQL statement being executed
    pub sql: String,
    /// Query parameters if any
    #[serde(skip_serializing_if = "Option::is_none")]
    pub parameters: Option<serde_json::Value>,
    /// The scheduler run driving this job: the id its scheduler took when it
    /// started.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub scheduler_node: Option<String>,
    /// The generation under which `scheduler_node` drives the job. Starting
    /// the job takes generation 1 and every takeover the next one, so a
    /// driver that another scheduler took the job from no longer matches.
    /// `None` when a version that does not record it wrote the job last; no
    /// driver holds `None`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub generation: Option<u64>,
    /// Error details if status is Failed
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<JobError>,
    /// Result information if status is Succeeded
    #[serde(skip_serializing_if = "Option::is_none")]
    pub result: Option<JobResult>,
    /// When the job was created (Unix timestamp ms)
    pub created_at_ms: u64,
    /// When execution started (Unix timestamp ms)
    #[serde(skip_serializing_if = "Option::is_none")]
    pub started_at_ms: Option<u64>,
    /// When execution completed (Unix timestamp ms)
    #[serde(skip_serializing_if = "Option::is_none")]
    pub completed_at_ms: Option<u64>,
    /// When results will expire (Unix timestamp ms)
    #[serde(skip_serializing_if = "Option::is_none")]
    pub expires_at_ms: Option<u64>,
    /// Optional timeout for the job in seconds
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timeout_seconds: Option<u64>,
    /// Optional maximum size of results for the job in bytes
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub maximum_size: Option<u64>,
    /// Whether this job must execute only read-only SQL operations.
    #[serde(default)]
    pub read_only: bool,
    /// The scope that submitted this job: the storage id of the submitting
    /// request's cache namespace — [`PUBLIC_JOB_OWNER`] when no principal is
    /// authenticated, or the principal's stable opaque id.
    ///
    /// `None` for jobs persisted before this field existed; those read back as
    /// [`PUBLIC_JOB_OWNER`], so an authenticated principal cannot reach a job
    /// submitted before the upgrade.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owner: Option<String>,
    /// Where the scheduler that accepted this job placed it among its submissions: microseconds
    /// since the Unix epoch at admission, strictly increasing on that scheduler. A scheduler that
    /// takes over the queued jobs of one that stopped starts them in this order, so jobs
    /// submitted within the same millisecond keep their submission order.
    ///
    /// A scheduler that takes a queued job over gives it a new order, so the record follows the
    /// job's place in that scheduler's queue.
    ///
    /// `None` for jobs persisted before this field existed, or rewritten by a release that does
    /// not know it; those order by `created_at_ms`, as before this field.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub submission_order: Option<u64>,
    /// Object store version for conditional writes (e-tag tracking).
    /// This is not serialized - it's set after reading from object store.
    #[serde(skip)]
    pub version: Option<UpdateVersion>,
}

impl JobState {
    /// Creates a new pending job state.
    #[must_use]
    pub fn new_pending(job_id: String, sql: String, parameters: Option<serde_json::Value>) -> Self {
        let now_ms = now_ms_or_zero();
        Self {
            schema_version: JOB_SCHEMA_VERSION,
            job_id,
            status: JobStatus::Pending,
            sql,
            parameters,
            scheduler_node: None,
            generation: None,
            error: None,
            result: None,
            created_at_ms: now_ms,
            started_at_ms: None,
            completed_at_ms: None,
            expires_at_ms: None,
            timeout_seconds: None,
            maximum_size: None,
            read_only: false,
            owner: None,
            submission_order: None,
            version: None,
        }
    }

    /// The scope that owns this job, resolving a job persisted before
    /// [`Self::owner`] existed to [`PUBLIC_JOB_OWNER`].
    #[must_use]
    pub fn owner_scope(&self) -> &str {
        self.owner.as_deref().unwrap_or(PUBLIC_JOB_OWNER)
    }

    /// Records where the accepting scheduler placed this job among its submissions.
    #[must_use]
    pub(crate) fn with_submission_order(mut self, submission_order: Option<u64>) -> Self {
        self.submission_order = submission_order;
        self
    }

    /// The key a scheduler taking over queued jobs starts them in: the accepting scheduler's
    /// [`Self::submission_order`], or, for a job persisted before it existed, its creation time
    /// in the same unit.
    #[must_use]
    pub(crate) fn takeover_order(&self) -> u64 {
        self.submission_order
            .unwrap_or_else(|| self.created_at_ms.saturating_mul(1_000))
    }

    /// Whether `caller` — the storage id of the requesting principal's cache
    /// namespace — submitted this job and may therefore read or cancel it.
    #[must_use]
    pub fn is_owned_by(&self, caller: &str) -> bool {
        self.owner_scope() == caller
    }

    /// Transitions job to running state, driven by `scheduler_node` under the
    /// generation after the job's current one.
    pub fn set_running(&mut self, scheduler_node: String) {
        self.status = JobStatus::Running;
        self.scheduler_node = Some(scheduler_node);
        self.generation = Some(object_store_occ::lease::next_generation(
            self.generation.unwrap_or(0),
        ));
        self.started_at_ms = Some(now_ms_or_zero());
    }

    /// The driver this state names, if it names one.
    #[must_use]
    pub fn driver(&self) -> Option<JobDriver> {
        Some(JobDriver {
            node: self.scheduler_node.clone()?,
            generation: self.generation?,
        })
    }

    /// Whether `driver` still drives this job: no other scheduler took it over.
    #[must_use]
    pub fn is_driven_by(&self, driver: &JobDriver) -> bool {
        self.scheduler_node.as_deref() == Some(driver.node.as_str())
            && self.generation == Some(driver.generation)
    }

    /// Transitions job to succeeded state with results.
    pub fn set_succeeded(&mut self, result: JobResult, result_ttl: Duration) {
        let now = now_ms_or_zero();
        self.status = JobStatus::Succeeded;
        self.result = Some(result);
        self.completed_at_ms = Some(now);
        // Convert TTL to milliseconds, saturating at u64::MAX for extremely large TTLs
        // (effectively "never expires" - over 500 million years)
        let ttl_ms = u64::try_from(result_ttl.as_millis()).unwrap_or(u64::MAX);
        // Saturate at u64::MAX if overflow would occur (effectively "never expires")
        self.expires_at_ms = Some(now.saturating_add(ttl_ms));
        self.release_request();
    }

    /// Transitions job to failed state with error, keeping at most 4 KiB of its message.
    pub fn set_failed(&mut self, mut error: JobError) {
        error.message = bounded_error_message(error.message);
        self.status = JobStatus::Failed;
        self.error = Some(error);
        self.completed_at_ms = Some(now_ms_or_zero());
        self.release_request();
    }

    /// Transitions job to cancelled state.
    pub fn set_cancelled(&mut self) {
        self.status = JobStatus::Cancelled;
        self.completed_at_ms = Some(now_ms_or_zero());
        self.release_request();
    }

    /// Drops, once the job finished, what only running it needs: its SQL down to the preview a
    /// listing shows, and its parameters. A finished job is kept until its results expire, or
    /// for the result TTL when it failed or was cancelled, so it keeps only what is read back.
    fn release_request(&mut self) {
        if let std::borrow::Cow::Owned(preview) = sql_preview(&self.sql) {
            self.sql = preview;
        }
        self.parameters = None;
    }

    /// Checks if the job has expired.
    #[must_use]
    pub fn is_expired(&self) -> bool {
        if let Some(expires_at) = self.expires_at_ms {
            now_ms_or_zero() >= expires_at
        } else {
            false
        }
    }

    /// Whether cleanup may delete this job and its result chunks at `now_ms`: its
    /// results expired, or it failed or was cancelled at least `retention` ago.
    #[must_use]
    pub fn is_reclaimable(&self, now_ms: u64, retention: Duration) -> bool {
        if self
            .expires_at_ms
            .is_some_and(|expires_at| now_ms >= expires_at)
        {
            return true;
        }
        let retention_ms = u64::try_from(retention.as_millis()).unwrap_or(u64::MAX);
        matches!(self.status, JobStatus::Failed | JobStatus::Cancelled)
            && self
                .completed_at_ms
                .is_some_and(|completed_at| now_ms >= completed_at.saturating_add(retention_ms))
    }

    /// Checks if the job is in a terminal state.
    #[must_use]
    pub fn is_terminal(&self) -> bool {
        matches!(
            self.status,
            JobStatus::Succeeded | JobStatus::Failed | JobStatus::Cancelled | JobStatus::Closed
        )
    }

    #[must_use]
    pub fn succeeded(&self) -> bool {
        self.status == JobStatus::Succeeded
    }

    #[must_use]
    pub(crate) fn with_owner(mut self, owner: String) -> Self {
        self.owner = Some(owner);
        self
    }

    #[must_use]
    pub(crate) fn with_timeout_seconds(mut self, timeout_seconds: Option<u64>) -> Self {
        self.timeout_seconds = timeout_seconds;
        self
    }

    #[must_use]
    pub(crate) fn with_maximum_size(mut self, maximum_size: Option<u64>) -> Self {
        self.maximum_size = maximum_size;
        self
    }
}

/// The process that drives a running job and the generation it drives it
/// under. Every write the driver makes for the job checks both, so a driver
/// that another scheduler took the job from is refused at its next write.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JobDriver {
    node: String,
    generation: u64,
}

/// Gets the current Unix timestamp in microseconds, logging a warning if the system clock is
/// before the Unix epoch and returning 0 as a fallback.
pub(crate) fn now_us_or_zero() -> u64 {
    match SystemTime::now().duration_since(UNIX_EPOCH) {
        Ok(d) => u64::try_from(d.as_micros()).unwrap_or(u64::MAX),
        Err(e) => {
            tracing::warn!(error = %e, "System time is before Unix epoch, using 0 for timestamp");
            0
        }
    }
}

/// Gets the current Unix timestamp in milliseconds, logging a warning if the system
/// clock is before the Unix epoch and returning 0 as a fallback.
pub(crate) fn now_ms_or_zero() -> u64 {
    match SystemTime::now().duration_since(UNIX_EPOCH) {
        Ok(d) => u64::try_from(d.as_millis()).unwrap_or(u64::MAX),
        Err(e) => {
            // This should only happen if system time is before Unix epoch,
            // which indicates a misconfigured system clock
            tracing::warn!(error = %e, "System time is before Unix epoch, using 0 for timestamp");
            0
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use runtime_request_context::CacheNamespace;

    fn job() -> JobState {
        JobState::new_pending("job-1".to_string(), "SELECT 1".to_string(), None)
    }

    /// The owner scope and the cache namespace must agree on the
    /// unauthenticated scope, or an unauthenticated deployment stops seeing
    /// its own jobs.
    #[test]
    fn public_owner_matches_public_cache_namespace() {
        assert_eq!(PUBLIC_JOB_OWNER, CacheNamespace::Public.storage_id());
    }

    #[test]
    fn owner_scope_defaults_to_public_for_a_job_stored_without_one() {
        let state = job();
        assert_eq!(state.owner, None);
        assert_eq!(state.owner_scope(), PUBLIC_JOB_OWNER);
        assert!(state.is_owned_by(PUBLIC_JOB_OWNER));
        assert!(!state.is_owned_by("apikey:0123456789abcdef"));
    }

    #[test]
    fn a_job_is_owned_only_by_its_submitting_scope() {
        let state = job().with_owner("apikey:0123456789abcdef".to_string());
        assert!(state.is_owned_by("apikey:0123456789abcdef"));
        assert!(!state.is_owned_by("apikey:fedcba9876543210"));
        assert!(!state.is_owned_by(PUBLIC_JOB_OWNER));
    }

    /// Job state persisted before `owner` existed must still deserialize, and
    /// must read back as the public scope rather than as any principal's.
    #[test]
    fn state_persisted_without_an_owner_deserializes_as_public() {
        let stored = serde_json::to_value(job()).expect("job state should serialize");
        assert!(
            stored.get("owner").is_none(),
            "an absent owner must not be written out"
        );

        let state: JobState =
            serde_json::from_value(stored).expect("legacy job state should deserialize");
        assert_eq!(state.owner_scope(), PUBLIC_JOB_OWNER);
    }

    #[test]
    fn owner_round_trips_through_serialization() {
        let state = job().with_owner("mtls:dn:CN=client-1".to_string());
        let encoded = serde_json::to_vec(&state).expect("job state should serialize");
        let decoded: JobState =
            serde_json::from_slice(&encoded).expect("job state should deserialize");
        assert_eq!(decoded.owner_scope(), "mtls:dn:CN=client-1");
    }

    fn failure(message: String) -> JobError {
        JobError {
            error_code: JobErrorCode::ExecutionFailed,
            message,
            sql_state: None,
        }
    }

    /// A finished job keeps of its SQL only the listing's preview (100 characters, or 97 and
    /// `...`, counted in characters, not bytes) and none of its parameters, however it finished.
    #[test]
    fn a_finished_job_keeps_only_its_sql_preview() {
        let long_sql = "é".repeat(101);
        let preview = format!("{}...", "é".repeat(97));
        let finishes: [fn(&mut JobState); 3] = [
            |state| state.set_failed(failure("boom".to_string())),
            JobState::set_cancelled,
            |state| {
                state.set_succeeded(
                    JobResult {
                        manifest: JobResultManifest {
                            format: "ARROW_IPC".to_string(),
                            schema: JobSchema {
                                column_count: 0,
                                columns: Vec::new(),
                            },
                            total_row_count: 0,
                            total_chunk_count: 0,
                            total_byte_count: 0,
                        },
                        chunk_indices: Vec::new(),
                        chunk_row_offsets: Vec::new(),
                    },
                    DEFAULT_RESULT_TTL,
                );
            },
        ];
        for finish in finishes {
            let mut state = JobState::new_pending(
                "job".to_string(),
                long_sql.clone(),
                Some(serde_json::json!(["x".repeat(1_000)])),
            );
            finish(&mut state);
            assert!(state.is_terminal());
            assert_eq!(state.sql, preview, "status {}", state.status);
            assert!(state.parameters.is_none(), "status {}", state.status);
        }

        // SQL of exactly 100 characters is its own preview and is kept whole.
        let mut state = JobState::new_pending("job".to_string(), "é".repeat(100), None);
        state.set_cancelled();
        assert_eq!(state.sql, "é".repeat(100));
    }

    /// A failed job keeps at most 4 KiB of its error message, cut at a character boundary.
    #[test]
    fn a_failed_job_keeps_at_most_4_kib_of_its_error_message() {
        let at_limit = "a".repeat(4_096);
        let mut state = job();
        state.set_failed(failure(at_limit.clone()));
        assert_eq!(state.error.expect("failed").message, at_limit);

        // A two-byte character spans bytes 4,095 and 4,096, so the cut falls before it.
        let mut state = job();
        state.set_failed(failure(format!(
            "{}é{}",
            "a".repeat(4_095),
            "b".repeat(10_000)
        )));
        assert_eq!(
            state.error.expect("failed").message,
            format!("{}…", "a".repeat(4_095))
        );
    }
}
