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

//! Async SQL Query/Jobs API for distributed queries in cluster mode.
//!
//! This module provides a Spark/Databricks/Snowflake-style async query API where:
//! - Queries are submitted and return a job/statement ID immediately
//! - Clients poll for status and retrieve results when ready
//! - Results are chunked and stored in the shared object store
//! - Only works in cluster mode (requires scheduler state location)

mod admission;
mod error;
mod executor;
mod state;
mod store;

use runtime_request_context::{AsyncMarker, RequestContext};

pub use admission::{Limits as JobLimits, MAX_JOB_RESULT_BYTES};
pub use error::{Error, Result};
pub use executor::JobExecutor;
pub use state::JobErrorCode;
pub use state::{
    DEFAULT_CHUNK_SIZE, DEFAULT_RESULT_TTL, JobDriver, JobResult, JobResultManifest, JobSchema,
    JobState, JobStatus, PUBLIC_JOB_OWNER,
};
pub use store::JobStore;

/// The scope the calling request submits jobs under, and the only scope it may
/// read or cancel jobs in.
///
/// This is the request's cache-namespace storage id, so job ownership follows
/// exactly the principal boundary the caches already enforce: every request is
/// `public` when no principal is authenticated, and each authenticated
/// principal gets its own stable opaque scope.
pub async fn current_job_owner() -> String {
    let context = RequestContext::current(AsyncMarker::new().await);
    context.cache_namespace().storage_id().to_string()
}

/// Milliseconds since the Unix epoch now.
#[must_use]
pub(crate) fn now_ms() -> u64 {
    state::now_ms_or_zero()
}

/// Request body for submitting a new query.
#[derive(Debug, serde::Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct SubmitQueryRequest {
    /// The SQL statement to execute.
    pub sql: String,
    /// Optional query parameters (bind variables).
    #[serde(default)]
    pub parameters: Option<serde_json::Value>,
    /// Optional timeout for async jobs.
    /// Jobs running for longer than this, writing their results included, will automatically timeout and fail.
    /// When `runtime.query.timeout` is set, it is the timeout of a job that sets none, and a longer value is refused with `400`.
    #[serde(default)]
    pub timeout_seconds: Option<u64>,
    /// Optional maximum size of results for async jobs, in bytes: at most 107374182400 (100 GiB), which is also the limit when it is omitted.
    /// Jobs with results larger than this will be failed with an error for exceeding the maximum size, and their results discarded.
    #[serde(default)]
    pub maximum_size: Option<u64>,
}
