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

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::time::Duration;

use arrow::array::{Array, ArrayRef, AsArray, RecordBatch, RecordBatchOptions};
use arrow::datatypes::{DataType, SchemaRef};
use arrow_ipc::reader::StreamReader;
use arrow_ipc::writer::StreamWriter;
use arrow_select::dictionary::garbage_collect_any_dictionary;
use datafusion::execution::SendableRecordBatchStream;
use futures::StreamExt;
use object_store::path::Path;
use object_store::{
    Error as ObjectStoreError, ObjectStore, ObjectStoreExt, PutPayload, UpdateVersion,
};
use object_store_occ::lease::{Fenced, FencedPutError, fenced_put};
use object_store_occ::{
    Attempt, ConditionalWriteError, ConflictRetry, Expected, RetryOnConflictError, conditional_put,
    retry_on_conflict,
};
use parking_lot::Mutex;
use runtime_state_location::StateFeature;
use snafu::prelude::*;
use uuid::Uuid;

use crate::jobs::SubmitQueryRequest;
use crate::jobs::state::JobErrorCode;

use super::error::{
    DeserializeChunkSnafu, DeserializeStateSnafu, JobAlreadyFinishedSnafu, ObjectStoreDeleteSnafu,
    ObjectStoreIndexWriteSnafu, ObjectStoreListSnafu, ObjectStoreReadSnafu, Result,
    SerializeChunkSnafu, SerializeStateSnafu,
};
use super::state::{
    ColumnSchema, DEFAULT_CHUNK_SIZE, DEFAULT_RESULT_TTL, JobDriver, JobResult, JobResultManifest,
    JobSchema, JobState, JobStatus, now_ms_or_zero,
};

/// The most Arrow IPC bytes a result chunk holds: 4 MiB. Retrieving a chunk reads it whole and
/// converts it to a response several times its size, so a chunk is cut at this size as well as at
/// the row threshold. Only a row too large to slice further, or a record batch holding a
/// dictionary nested inside another type (which is not sliced), takes a chunk past it by more
/// than one slice.
const MAX_CHUNK_BYTES: usize = 4 << 20;

/// How many of a chunk's bytes one record batch may add to it, by its in-memory size. A batch
/// larger than this is written as slices, so a chunk overshoots `MAX_CHUNK_BYTES` by at most about
/// one slice.
const CHUNK_SLICE_DIVISOR: usize = 4;

/// The directory, under the base prefix, of the owner index: one empty object per job, named
/// by its job id, under a key derived from the job's owner.
const OWNER_INDEX_DIR: &str = "job-owners";

/// How old an owner index entry without a job must be before cleanup deletes it. A submission
/// writes the entry just before the job, so a younger entry may belong to a job being written.
const ORPHAN_INDEX_ENTRY_AGE_MS: u64 = 60 * 60 * 1000;

/// The owner index key of `owner`: the lower-case hex SHA-256 of the owner scope, so any scope
/// fits in one path segment of fixed length. Jobs are still checked against their recorded
/// owner when read, so two scopes sharing a key would not reach each other's jobs.
fn owner_index_key(owner: &str) -> String {
    use sha2::{Digest, Sha256};
    use std::fmt::Write as _;

    let digest = Sha256::digest(owner.as_bytes());
    let mut key = String::with_capacity(digest.len() * 2);
    for byte in digest {
        let _ = write!(key, "{byte:02x}");
    }
    key
}

/// The result bytes a job may still store: `maximum_size` less the bytes of the chunks it
/// already `written`.
#[derive(Debug, Clone, Copy)]
struct ChunkBudget {
    written: usize,
    maximum_size: Option<u64>,
}

/// The chunks a job has stored so far.
#[derive(Debug, Default)]
struct ChunkProgress {
    /// Encoded bytes of all stored chunks.
    total_bytes: usize,
    /// Index of every stored chunk, in order.
    chunk_indices: Vec<usize>,
    /// Cumulative starting row offset of each stored chunk (rows in all prior chunks).
    chunk_row_offsets: Vec<usize>,
    /// Rows already committed to prior chunks; the starting offset of the next chunk.
    committed_rows: usize,
    /// Index the next chunk is stored at.
    chunk_index: usize,
}

impl ChunkProgress {
    /// Records a chunk of `rows` rows and `bytes` encoded bytes stored at `chunk_index`.
    fn record(&mut self, bytes: usize, rows: usize) -> Result<()> {
        self.total_bytes = self.total_bytes.checked_add(bytes).ok_or_else(|| {
            super::error::Error::IntegerOverflow {
                field: "total_byte_count".to_string(),
                left_value: self.total_bytes,
                right_value: bytes,
            }
        })?;
        self.chunk_indices.push(self.chunk_index);
        self.chunk_row_offsets.push(self.committed_rows);
        self.committed_rows = self.committed_rows.checked_add(rows).ok_or_else(|| {
            super::error::Error::IntegerOverflow {
                field: "chunk_row_offset".to_string(),
                left_value: self.committed_rows,
                right_value: rows,
            }
        })?;
        self.chunk_index = self.chunk_index.checked_add(1).ok_or_else(|| {
            super::error::Error::IntegerOverflow {
                field: "chunk_index".to_string(),
                left_value: self.chunk_index,
                right_value: 1,
            }
        })?;
        Ok(())
    }
}

/// A result chunk being encoded as an Arrow IPC stream.
struct ChunkEncoder {
    writer: StreamWriter<Vec<u8>>,
    rows: usize,
}

impl ChunkEncoder {
    fn try_new(schema: &SchemaRef) -> Result<Self> {
        Ok(Self {
            writer: StreamWriter::try_new(Vec::new(), schema).context(SerializeChunkSnafu)?,
            rows: 0,
        })
    }

    fn write(&mut self, batch: &RecordBatch) -> Result<()> {
        self.writer.write(batch).context(SerializeChunkSnafu)?;
        let batch_rows = batch.num_rows();
        self.rows = self.rows.checked_add(batch_rows).ok_or_else(|| {
            super::error::Error::IntegerOverflow {
                field: "chunk_row_count".to_string(),
                left_value: self.rows,
                right_value: batch_rows,
            }
        })?;
        Ok(())
    }

    /// The bytes encoded so far.
    fn encoded_len(&self) -> usize {
        self.writer.get_ref().len()
    }

    /// Ends the IPC stream and returns its bytes.
    fn finish(self) -> Result<Vec<u8>> {
        self.writer.into_inner().context(SerializeChunkSnafu)
    }
}

/// `batch` as consecutive row slices of at most about `slice_bytes` bytes each, and at least one
/// row each. A batch within `slice_bytes`, or with no rows, is returned whole.
///
/// Every chunk is its own Arrow IPC stream and so carries the full dictionary of each dictionary
/// column its batches hold. A slice of a dictionary column would otherwise keep the whole
/// dictionary of its batch, and every chunk of slices would store it again: a large dictionary
/// would be stored once per chunk, and no chunk would be smaller than it. So the dictionaries of
/// a batch that is split, and of each of its slices, are cut down to the values their rows use,
/// and a slice stores no more than its own rows' values. A batch with a dictionary nested inside
/// another type, which cannot be cut down that way, is returned whole: splitting it would store
/// that dictionary once per chunk.
fn byte_bounded_slices(batch: &RecordBatch, slice_bytes: usize) -> Result<Vec<RecordBatch>> {
    let rows = batch.num_rows();
    if rows == 0 || batch_bytes(batch) <= slice_bytes || has_nested_dictionary(batch) {
        return Ok(vec![batch.clone()]);
    }
    let batch = compact_dictionaries(batch)?;
    let bytes = batch_bytes(&batch);
    if bytes <= slice_bytes {
        return Ok(vec![batch]);
    }
    let rows_per_slice = (rows.saturating_mul(slice_bytes) / bytes).max(1);
    let mut slices = Vec::with_capacity(rows.div_ceil(rows_per_slice));
    let mut offset = 0;
    while offset < rows {
        let len = rows_per_slice.min(rows - offset);
        slices.push(compact_dictionaries(&batch.slice(offset, len))?);
        offset += len;
    }
    Ok(slices)
}

/// The bytes the rows of `batch` hold: for each column, the part of its buffers its rows cover,
/// or, for a type that cannot be measured that way, its whole in-memory size. A column that is a
/// slice of larger buffers, such as the output of a limit, counts only its own rows, though a
/// list still counts all of its values.
fn batch_bytes(batch: &RecordBatch) -> usize {
    batch
        .columns()
        .iter()
        .map(|column| {
            column
                .to_data()
                .get_slice_memory_size()
                .unwrap_or_else(|_| column.get_array_memory_size())
        })
        .fold(0usize, usize::saturating_add)
}

/// Whether a column of `batch` holds a dictionary inside another type, including inside the
/// values of a dictionary, where [`compact_dictionaries`] cannot reach it.
fn has_nested_dictionary(batch: &RecordBatch) -> bool {
    batch
        .schema_ref()
        .fields()
        .iter()
        .any(|field| match field.data_type() {
            DataType::Dictionary(_, values) => contains_dictionary(values),
            other => contains_dictionary(other),
        })
}

/// Whether `data_type` is or holds a dictionary.
fn contains_dictionary(data_type: &DataType) -> bool {
    match data_type {
        DataType::Dictionary(..) => true,
        DataType::List(field)
        | DataType::ListView(field)
        | DataType::FixedSizeList(field, _)
        | DataType::LargeList(field)
        | DataType::LargeListView(field)
        | DataType::Map(field, _) => contains_dictionary(field.data_type()),
        DataType::Struct(fields) => fields
            .iter()
            .any(|field| contains_dictionary(field.data_type())),
        DataType::Union(fields, _) => fields
            .iter()
            .any(|(_, field)| contains_dictionary(field.data_type())),
        DataType::RunEndEncoded(run_ends, values) => {
            contains_dictionary(run_ends.data_type()) || contains_dictionary(values.data_type())
        }
        _ => false,
    }
}

/// `batch` with the dictionary of each dictionary column cut down to the values its rows use.
/// Rows, their values and the schema are unchanged.
fn compact_dictionaries(batch: &RecordBatch) -> Result<RecordBatch> {
    if !batch
        .columns()
        .iter()
        .any(|column| column.as_any_dictionary_opt().is_some())
    {
        return Ok(batch.clone());
    }
    let columns = batch
        .columns()
        .iter()
        .map(|column| match column.as_any_dictionary_opt() {
            Some(dictionary) => garbage_collect_any_dictionary(dictionary),
            None => Ok(Arc::clone(column)),
        })
        .collect::<std::result::Result<Vec<ArrayRef>, _>>()
        .context(SerializeChunkSnafu)?;
    RecordBatch::try_new_with_options(
        batch.schema(),
        columns,
        &RecordBatchOptions::new().with_row_count(Some(batch.num_rows())),
    )
    .context(SerializeChunkSnafu)
}

/// Stores job state and results in the shared object store.
///
/// Layout:
/// ```text
/// {base_prefix}/
/// ├── jobs/
/// │   ├── {job_id}.json          # Job state
/// │   └── {job_id}/
/// │       ├── chunk_0.arrow      # Result chunk 0
/// │       ├── chunk_1.arrow      # Result chunk 1
/// │       └── ...
/// └── job-owners/
///     └── {sha256(owner)}/
///         └── {job_id}           # Empty: the job belongs to this owner
/// ```
///
/// The owner index lets a caller's listing read only that caller's jobs, so its cost does not
/// depend on how many jobs other callers keep. A job's entry is written before the job and
/// deleted after it; cleanup writes the entry of a job that lacks one (one written by a release
/// without the index) and deletes entries whose job is gone.
pub struct JobStore {
    store: Arc<dyn ObjectStore>,
    base_prefix: String,
    node_id: String,
    result_ttl: Duration,
    chunk_size: usize,
    max_chunk_bytes: usize,
}

impl std::fmt::Debug for JobStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("JobStore")
            .field("base_prefix", &self.base_prefix)
            .field("node_id", &self.node_id)
            .field("result_ttl", &self.result_ttl)
            .field("chunk_size", &self.chunk_size)
            .field("max_chunk_bytes", &self.max_chunk_bytes)
            .finish_non_exhaustive()
    }
}

impl JobStore {
    /// Creates a new `JobStore` with the given object store and configuration.
    #[must_use]
    pub fn new(
        store: Arc<dyn ObjectStore>,
        base_prefix: impl Into<String>,
        node_id: impl Into<String>,
    ) -> Self {
        Self {
            store,
            base_prefix: base_prefix.into(),
            node_id: node_id.into(),
            result_ttl: object_store_occ::cleanup::age(DEFAULT_RESULT_TTL),
            chunk_size: DEFAULT_CHUNK_SIZE,
            max_chunk_bytes: MAX_CHUNK_BYTES,
        }
    }

    /// Sets the result TTL.
    #[must_use]
    pub fn with_result_ttl(mut self, ttl: Duration) -> Self {
        self.result_ttl = ttl;
        self
    }

    /// Sets the chunk size.
    #[must_use]
    pub fn with_chunk_size(mut self, size: usize) -> Self {
        self.chunk_size = size;
        self
    }

    /// Sets the most Arrow IPC bytes a result chunk holds.
    #[cfg(test)]
    #[must_use]
    fn with_max_chunk_bytes(mut self, bytes: usize) -> Self {
        self.max_chunk_bytes = bytes;
        self
    }

    /// The scheduler this store writes as.
    #[must_use]
    pub(crate) fn node_id(&self) -> &str {
        &self.node_id
    }

    /// Takes over a queued job whose scheduler stopped: this store's node holds it from now on.
    /// The takeover lands only while the job is still queued and held as in `observed`, so of
    /// the schedulers that recover the same job one takes it over and the others get `None`.
    ///
    /// A takeover write can land and still report an error, or be retried after it landed and
    /// report a conflict. The job is then read back: when it is queued under this node, which
    /// `observed` does not name, the takeover is this store's.
    pub async fn take_over_pending_job(
        &self,
        observed: &JobState,
        submission_order: Option<u64>,
    ) -> Result<Option<JobState>> {
        let node = self.node_id.clone();
        let taken_here = |state: &JobState| {
            state.status == JobStatus::Pending
                && state.scheduler_node.as_deref() == Some(node.as_str())
                && observed.scheduler_node.as_deref() != Some(node.as_str())
        };
        let taken = match self
            .modify_job(&observed.job_id, |state| {
                if state.status != JobStatus::Pending
                    || state.scheduler_node != observed.scheduler_node
                {
                    return Ok(false);
                }
                state.scheduler_node = Some(node.clone());
                if submission_order.is_some() {
                    state.submission_order = submission_order;
                }
                Ok(true)
            })
            .await
        {
            Ok((state, written)) => (written || taken_here(&state)).then_some(state),
            Err(e) => match self.get_job(&observed.job_id).await {
                Ok(state) if taken_here(&state) => Some(state),
                _ => return Err(e),
            },
        };
        Ok(taken)
    }

    /// Marks a job that is still waiting to run as failed, without running it: one whose
    /// scheduler stopped before it could start it under its caller.
    pub async fn fail_pending_job(
        &self,
        job_id: &str,
        error_code: JobErrorCode,
        message: impl Into<String>,
    ) -> Result<Option<JobState>> {
        let error = super::state::JobError {
            error_code,
            message: message.into(),
            sql_state: None,
        };
        let (state, failed) = self
            .modify_job(job_id, |state| {
                if state.status != JobStatus::Pending {
                    return Ok(false);
                }
                state.set_failed(error.clone());
                Ok(true)
            })
            .await?;
        Ok(failed.then_some(state))
    }

    /// Generates a new unique job ID.
    ///
    /// Returns a Databricks-style formatted ID like "01ABC-DEF-456-7890AB".
    /// Uses `UUIDv7` which contains a millisecond timestamp plus random bits.
    #[must_use]
    pub fn generate_job_id() -> String {
        // Format: 01ABC-DEF-456-7890AB style (Databricks-like)
        // UUIDv7 hex structure (32 chars):
        //   0-11:  48-bit ms timestamp
        //   12:    version nibble (always '7')
        //   13-15: 12-bit random
        //   16:    variant nibble (always '8'-'b', only 2 random bits)
        //   17-31: 60-bit random
        //
        // For uniqueness we use timestamp prefix + random suffix from chars 17+
        let uuid = Uuid::now_v7();
        let hex = uuid.simple().to_string();
        format!(
            "{}-{}-{}-{}",
            &hex[0..5],   // timestamp
            &hex[5..8],   // timestamp
            &hex[8..11],  // timestamp
            &hex[17..23]  // 6 chars (24 bits) of pure randomness
        )
        .to_uppercase()
    }

    /// Creates a new pending job and stores it.
    pub async fn create_job(
        &self,
        request: SubmitQueryRequest,
        read_only: bool,
        owner: String,
    ) -> Result<JobState> {
        self.create_job_with_id(Self::generate_job_id(), request, read_only, owner, None)
            .await
    }

    /// Creates a new pending job under `job_id` and stores it, with the
    /// `submission_order` the accepting scheduler admitted it in.
    pub async fn create_job_with_id(
        &self,
        job_id: String,
        request: SubmitQueryRequest,
        read_only: bool,
        owner: String,
        submission_order: Option<u64>,
    ) -> Result<JobState> {
        let mut state = JobState::new_pending(job_id, request.sql, request.parameters)
            .with_owner(owner)
            .with_timeout_seconds(request.timeout_seconds)
            .with_maximum_size(request.maximum_size)
            .with_submission_order(submission_order);
        state.read_only = read_only;
        // The scheduler that accepted the job holds it until it starts, so the recovery sweep
        // can tell a queued job whose scheduler stopped.
        state.scheduler_node = Some(self.node_id.clone());
        // The index entry goes first, so every job a submission wrote is listed by its owner.
        // A submission that fails after it leaves an entry without a job, which listings skip
        // and cleanup deletes.
        self.write_owner_index_entry(state.owner_scope(), &state.job_id)
            .await?;
        self.write_job_state(&mut state).await?;
        Ok(state)
    }

    /// Writes the owner index entry of `job_id`, owned by `owner`. Writing it again is
    /// harmless.
    async fn write_owner_index_entry(&self, owner: &str, job_id: &str) -> Result<()> {
        self.store
            .put(&self.owner_index_path(owner, job_id), PutPayload::default())
            .await
            .context(ObjectStoreIndexWriteSnafu)?;
        Ok(())
    }

    /// Deletes, best effort, the owner index entry of `job_id`, owned by `owner`.
    async fn delete_owner_index_entry(&self, owner: &str, job_id: &str) {
        self.delete_index_object(&self.owner_index_path(owner, job_id), job_id)
            .await;
    }

    /// Deletes, best effort, the owner index entry at `path`, of `job_id`.
    async fn delete_index_object(&self, path: &Path, job_id: &str) {
        match self.store.delete(path).await {
            Ok(()) | Err(ObjectStoreError::NotFound { .. }) => {}
            Err(err) => tracing::debug!(
                job_id,
                path = %path,
                error = %err,
                "Failed to delete an async query's owner index entry; cleanup retries it"
            ),
        }
    }

    /// Gets the current state of a job, refusing one whose results expired.
    pub async fn get_job(&self, job_id: &str) -> Result<JobState> {
        let state = self.get_job_ignoring_expiry(job_id).await?;
        if state.is_expired() {
            return Err(super::error::Error::JobResultsExpired {
                job_id: job_id.to_string(),
            });
        }
        Ok(state)
    }

    /// Gets the current state of a job without applying the expiry check.
    ///
    /// Callers that authorize by owner use this so ownership is resolved
    /// before expiry: otherwise an expired job answers a non-owner with
    /// `JobResultsExpired` while a missing one answers `JobNotFound`, which
    /// tells a caller that someone else's job id exists.
    pub async fn get_job_ignoring_expiry(&self, job_id: &str) -> Result<JobState> {
        let path = self.job_state_path(job_id);
        let result = self.store.get(&path).await.map_err(|e| match e {
            ObjectStoreError::NotFound { .. } => super::error::Error::JobNotFound {
                job_id: job_id.to_string(),
            },
            other => super::error::Error::ObjectStoreRead { source: other },
        })?;

        // Extract version information for conditional writes
        let version = UpdateVersion {
            e_tag: result.meta.e_tag.clone(),
            version: result.meta.version.clone(),
        };

        let bytes = result.bytes().await.context(ObjectStoreReadSnafu)?;
        let mut state: JobState = serde_json::from_slice(&bytes).context(DeserializeStateSnafu)?;

        // Store the version for conditional writes
        state.version = Some(version);

        Ok(state)
    }

    /// Updates the job state with conditional write for consistency.
    pub async fn update_job(&self, state: &mut JobState) -> Result<()> {
        self.write_job_state(state).await
    }

    /// Marks a job as running, driven by this store's node under the next
    /// generation.
    ///
    /// A job that already finished is not run again: a cancel that lands between
    /// submission and the executor starting the job would otherwise be flipped back to
    /// running, and the executor, seeing the cancellation, would leave it running forever.
    pub async fn set_job_running(&self, job_id: &str) -> Result<JobState> {
        let mut state = self.get_job(job_id).await?;
        ensure!(
            !state.is_terminal(),
            JobAlreadyFinishedSnafu {
                job_id,
                status: state.status.to_string(),
            }
        );
        state.set_running(self.node_id.clone());
        self.write_job_state(&mut state).await?;
        Ok(state)
    }

    /// Takes over a running job whose driver is gone: this store's node drives
    /// it under the next generation. The takeover lands only while the job is
    /// still running and driven as in `observed`, so of the schedulers that
    /// recover the same job one takes it over and the others get `None`.
    ///
    /// A takeover write can land and still report an error, or be retried after
    /// it landed. The job is then read back: when it is running under this
    /// node at the next generation, the takeover is this store's.
    pub async fn take_over_job(&self, observed: &JobState) -> Result<Option<JobState>> {
        let mut intended = observed.clone();
        intended.set_running(self.node_id.clone());
        let taken = match self
            .modify_job(&observed.job_id, |state| {
                if !still_driven_as(state, observed) {
                    return Ok(false);
                }
                state.set_running(self.node_id.clone());
                Ok(true)
            })
            .await
        {
            Ok((state, written)) => {
                (written || still_driven_as(&state, &intended)).then_some(state)
            }
            Err(e) => match self.get_job(&observed.job_id).await {
                Ok(state) if still_driven_as(&state, &intended) => Some(state),
                _ => return Err(e),
            },
        };
        Ok(taken)
    }

    /// Marks a running job whose driver is gone as failed, without driving it.
    /// The failure lands only while the job is still running and driven as in
    /// `observed`; otherwise this returns `None`. A job left as it was stays
    /// orphaned, so the next recovery sweep tries again.
    pub async fn fail_orphaned_job(
        &self,
        observed: &JobState,
        error_code: JobErrorCode,
        message: impl Into<String>,
    ) -> Result<Option<JobState>> {
        let error = super::state::JobError {
            error_code,
            message: message.into(),
            sql_state: None,
        };
        let (state, failed) = self
            .modify_job(&observed.job_id, |state| {
                if !still_driven_as(state, observed) {
                    return Ok(false);
                }
                state.set_failed(error.clone());
                Ok(true)
            })
            .await?;
        Ok(failed.then_some(state))
    }

    /// Marks a job as cancelled. A job that already finished keeps its status.
    pub async fn cancel_job(&self, job_id: &str) -> Result<JobState> {
        self.modify_job(job_id, |state| {
            if state.is_terminal() {
                return Ok(false);
            }
            state.set_cancelled();
            Ok(true)
        })
        .await
        .map(|(state, _)| state)
    }

    /// Writes result chunks for a completed job from a stream of record batches.
    ///
    /// Streams `RecordBatch`es and encodes them as Arrow IPC chunks as they arrive,
    /// avoiding loading all results into memory at once. A chunk is flushed once it
    /// reaches the configured `chunk_size` row threshold or `max_chunk_bytes` encoded
    /// bytes, whichever comes first; a batch larger than a fraction of `max_chunk_bytes`
    /// is split into row slices so that no chunk grows far past it, each slice keeping only
    /// the dictionary values its rows use.
    ///
    /// Each chunk is written only while `driver` still drives the job, over a
    /// chunk a former driver may have left at its index.
    ///
    /// Returns the job result manifest.
    pub async fn write_result_chunks_from_stream(
        &self,
        job_id: &str,
        driver: &JobDriver,
        mut stream: SendableRecordBatchStream,
        on_written: &(dyn Fn(u64) + Send + Sync),
    ) -> Result<JobResult> {
        let state = self.get_job(job_id).await?;

        let schema: SchemaRef = stream.schema();

        let mut total_rows = 0usize;
        let mut progress = ChunkProgress::default();
        // The chunk being encoded, until it reaches the row or byte threshold.
        let mut current: Option<ChunkEncoder> = None;
        let slice_bytes = (self.max_chunk_bytes / CHUNK_SLICE_DIVISOR).max(1);

        while let Some(batch_result) = stream.next().await {
            let batch = batch_result.map_err(|e| super::error::Error::StreamRead {
                source: Box::new(e),
            })?;

            let batch_rows = batch.num_rows();
            total_rows = total_rows.checked_add(batch_rows).ok_or_else(|| {
                super::error::Error::IntegerOverflow {
                    field: "total_row_count".to_string(),
                    left_value: total_rows,
                    right_value: batch_rows,
                }
            })?;

            for piece in byte_bounded_slices(&batch, slice_bytes)? {
                if current.is_none() {
                    current = Some(ChunkEncoder::try_new(&piece.schema())?);
                }
                let Some(encoder) = current.as_mut() else {
                    continue;
                };
                encoder.write(&piece)?;

                if encoder.rows >= self.chunk_size || encoder.encoded_len() >= self.max_chunk_bytes
                {
                    let Some(full) = current.take() else {
                        continue;
                    };
                    self.flush_chunk(job_id, driver, full, &mut progress, state.maximum_size)
                        .await?;
                    on_written(u64::try_from(progress.total_bytes).unwrap_or(u64::MAX));
                }
            }
        }

        // Flush remaining batches
        if let Some(rest) = current.take() {
            self.flush_chunk(job_id, driver, rest, &mut progress, state.maximum_size)
                .await?;
        }

        Ok(Self::build_job_result(
            &schema,
            total_rows,
            progress.total_bytes,
            progress.chunk_indices.len(),
            progress.chunk_indices,
            progress.chunk_row_offsets,
        ))
    }

    /// Stores the chunk `encoder` holds at the next chunk index and records it in `progress`.
    async fn flush_chunk(
        &self,
        job_id: &str,
        driver: &JobDriver,
        encoder: ChunkEncoder,
        progress: &mut ChunkProgress,
        maximum_size: Option<u64>,
    ) -> Result<()> {
        let rows = encoder.rows;
        let buffer = encoder.finish()?;
        let bytes = self
            .write_chunk(
                job_id,
                driver,
                progress.chunk_index,
                buffer,
                ChunkBudget {
                    written: progress.total_bytes,
                    maximum_size,
                },
            )
            .await?;
        progress.record(bytes, rows)
    }

    /// Builds a `JobResult` from the given schema and result statistics.
    fn build_job_result(
        schema: &SchemaRef,
        total_rows: usize,
        total_bytes: usize,
        total_chunks: usize,
        chunk_indices: Vec<usize>,
        chunk_row_offsets: Vec<usize>,
    ) -> JobResult {
        // Build schema info - use Display instead of Debug for stable type names
        let columns: Vec<ColumnSchema> = schema
            .fields()
            .iter()
            .enumerate()
            .map(|(i, field)| {
                // Extract precision and scale for decimal types
                let (type_precision, type_scale) = match field.data_type() {
                    arrow::datatypes::DataType::Decimal128(precision, scale)
                    | arrow::datatypes::DataType::Decimal256(precision, scale) => {
                        (Some(u32::from(*precision)), Some(i32::from(*scale)))
                    }
                    _ => (None, None),
                };
                ColumnSchema {
                    name: field.name().clone(),
                    type_name: field.data_type().to_string(),
                    type_precision,
                    type_scale,
                    nullable: field.is_nullable(),
                    position: i,
                }
            })
            .collect();

        JobResult {
            manifest: JobResultManifest {
                format: "ARROW_IPC".to_string(),
                schema: JobSchema {
                    column_count: columns.len(),
                    columns,
                },
                total_row_count: total_rows,
                total_chunk_count: total_chunks,
                total_byte_count: total_bytes,
            },
            chunk_indices,
            chunk_row_offsets,
        }
    }

    /// Writes a single encoded chunk to the object store while `driver` drives the job.
    async fn write_chunk(
        &self,
        job_id: &str,
        driver: &JobDriver,
        chunk_index: usize,
        buffer: Vec<u8>,
        budget: ChunkBudget,
    ) -> Result<usize> {
        let path = self.chunk_path(job_id, chunk_index);
        let bytes_len = buffer.len();

        // Checked before the chunk is stored, so a job that fails for its size never leaves
        // more than `maximum_size` bytes of results behind.
        if let Some(maximum_size) = budget.maximum_size
            && u64::try_from(budget.written.saturating_add(bytes_len)).unwrap_or(u64::MAX)
                > maximum_size
        {
            return Err(super::error::Error::MaximumJobSizeExceeded {
                job_id: job_id.to_string(),
                maximum_size,
            });
        }

        let written = fenced_put(
            self.store.as_ref(),
            &path,
            buffer.into(),
            &ConflictRetry::default(),
            || async {
                Ok(self
                    .get_job_ignoring_expiry(job_id)
                    .await?
                    .is_driven_by(driver))
            },
        )
        .await
        .map_err(|e| match e {
            FencedPutError::Check(e) => e,
            FencedPutError::Store(source) => super::error::Error::ObjectStoreWrite { source },
            FencedPutError::Contention { .. } => super::error::Error::ConcurrentModification {
                job_id: job_id.to_string(),
            },
        })?;
        match written {
            Fenced::Written(_) => Ok(bytes_len),
            Fenced::Refused => Err(super::error::Error::JobTakenOver {
                job_id: job_id.to_string(),
            }),
        }
    }

    /// Reads a result chunk from the object store.
    pub async fn read_chunk(&self, job_id: &str, chunk_index: usize) -> Result<Vec<RecordBatch>> {
        let path = self.chunk_path(job_id, chunk_index);

        let result = self.store.get(&path).await.map_err(|e| match e {
            ObjectStoreError::NotFound { .. } => super::error::Error::ChunkNotFound {
                job_id: job_id.to_string(),
                chunk_index,
            },
            other => super::error::Error::ObjectStoreRead { source: other },
        })?;

        let bytes = result.bytes().await.context(ObjectStoreReadSnafu)?;
        let cursor = std::io::Cursor::new(bytes.as_ref());
        let reader = StreamReader::try_new(cursor, None).context(DeserializeChunkSnafu)?;

        // Collect all batches, propagating any errors that occur during deserialization
        let batches: Vec<RecordBatch> = reader
            .collect::<std::result::Result<Vec<_>, _>>()
            .context(DeserializeChunkSnafu)?;

        Ok(batches)
    }

    /// Marks a job as succeeded with the given results, while `driver` drives it.
    ///
    /// The first terminal state wins: a job that was cancelled or failed while its
    /// results were being written stays that way.
    pub async fn complete_job(
        &self,
        job_id: &str,
        driver: &JobDriver,
        result: JobResult,
    ) -> Result<JobState> {
        self.modify_job(job_id, |state| {
            if state.is_terminal() {
                tracing::debug!(
                    job_id,
                    status = %state.status,
                    "Job already finished; not marking it succeeded"
                );
                return Ok(false);
            }
            ensure_driven_by(state, driver)?;
            state.set_succeeded(result.clone(), self.result_ttl);
            Ok(true)
        })
        .await
        .map(|(state, _)| state)
    }

    /// Marks a job as failed with the given error, while `driver` drives it.
    ///
    /// The first terminal state wins: a job that already succeeded or was cancelled
    /// keeps that status.
    pub async fn fail_job(
        &self,
        job_id: &str,
        driver: &JobDriver,
        error_code: JobErrorCode,
        message: impl Into<String>,
    ) -> Result<JobState> {
        let error = super::state::JobError {
            error_code,
            message: message.into(),
            sql_state: None,
        };
        self.modify_job(job_id, |state| {
            if state.is_terminal() {
                tracing::debug!(
                    job_id,
                    status = %state.status,
                    "Job already finished; not marking it failed"
                );
                return Ok(false);
            }
            ensure_driven_by(state, driver)?;
            state.set_failed(error.clone());
            Ok(true)
        })
        .await
        .map(|(state, _)| state)
    }

    /// Deletes a job and all its result chunks, and returns how many objects it
    /// deleted.
    ///
    /// This method attempts to delete all chunks before deleting the job state.
    /// If any chunk deletions fail, the operation returns an error without
    /// deleting the job state to avoid orphaning chunks.
    pub async fn delete_job(&self, job_id: &str) -> Result<usize> {
        // Delete all chunks first
        let chunks_prefix = self.job_chunks_prefix(job_id);
        let mut stream = self.store.list(Some(&chunks_prefix));

        let mut total_chunks = 0usize;
        let mut failed_deletions = 0usize;
        let mut deleted = 0usize;

        while let Some(entry) = stream.next().await {
            let meta = entry.context(ObjectStoreListSnafu)?;
            total_chunks = total_chunks.saturating_add(1);

            match self.store.delete(&meta.location).await {
                Ok(()) => deleted = deleted.saturating_add(1),
                Err(ObjectStoreError::NotFound { .. }) => {}
                Err(err) => {
                    tracing::warn!(
                        job_id,
                        path = %meta.location,
                        error = %err,
                        "Failed to delete job chunk from object store"
                    );
                    failed_deletions = failed_deletions.saturating_add(1);
                }
            }
        }

        // If any chunks failed to delete, return an error to avoid orphaning data
        if failed_deletions > 0 {
            return Err(super::error::Error::PartialChunkDeletion {
                job_id: job_id.to_string(),
                failed_deletions,
                total_chunks,
            });
        }

        // Delete job state. Another scheduler's cleanup may have deleted it first.
        let path = self.job_state_path(job_id);
        match self.store.delete(&path).await {
            Ok(()) => Ok(deleted.saturating_add(1)),
            Err(ObjectStoreError::NotFound { .. }) => Ok(deleted),
            Err(source) => Err(source).context(ObjectStoreDeleteSnafu),
        }
    }

    /// Lists all jobs, optionally filtered by status.
    ///
    /// Returns an error if any job state file fails to be read or deserialized.
    pub async fn list_jobs(&self, status_filter: Option<JobStatus>) -> Result<Vec<JobState>> {
        self.list_jobs_selecting(status_filter, Some).await
    }

    /// Lists the unexpired jobs, optionally filtered by status, keeping what `select` returns
    /// for each as it is read, newest first. Only the job being read is held whole, so a
    /// `select` that drops or shrinks jobs bounds the memory of the listing.
    ///
    /// Returns an error if any job state file fails to be read or deserialized.
    pub(crate) async fn list_jobs_selecting(
        &self,
        status_filter: Option<JobStatus>,
        mut select: impl FnMut(JobState) -> Option<JobState> + Send,
    ) -> Result<Vec<JobState>> {
        let jobs_prefix = self.jobs_prefix();
        let mut stream = self.store.list(Some(&jobs_prefix));
        let mut jobs = Vec::new();

        while let Some(entry) = stream.next().await {
            let meta = entry.context(ObjectStoreListSnafu)?;

            // Only process .json files (job state, not chunks)
            if !std::path::Path::new(meta.location.as_ref())
                .extension()
                .is_some_and(|ext| ext.eq_ignore_ascii_case("json"))
            {
                continue;
            }

            let result = self
                .store
                .get(&meta.location)
                .await
                .context(ObjectStoreReadSnafu)?;
            let bytes = result.bytes().await.context(ObjectStoreReadSnafu)?;
            let state: JobState = serde_json::from_slice(&bytes).context(DeserializeStateSnafu)?;

            // Apply status filter
            if status_filter.is_some_and(|filter| state.status != filter) {
                continue;
            }

            // Skip expired jobs
            if state.is_expired() {
                continue;
            }

            if let Some(state) = select(state) {
                jobs.push(state);
            }
        }

        // Sort by created_at descending (newest first)
        jobs.sort_by_key(|b| std::cmp::Reverse(b.created_at_ms));

        Ok(jobs)
    }

    /// Lists the unexpired jobs owned by one of `owners`, optionally filtered by status, newest
    /// first, keeping what `select` returns for each as it is read, and at most `limit` of them.
    ///
    /// The owner index avoids reading other owners' job state when it is
    /// available. Unindexed state is still considered, including when an older
    /// scheduler is writing jobs during an upgrade.
    ///
    /// Returns an error if job metadata cannot be listed or state cannot be read.
    pub(crate) async fn list_owned_jobs(
        &self,
        owners: &[&str],
        status_filter: Option<JobStatus>,
        limit: Option<usize>,
        mut select: impl FnMut(JobState) -> Option<JobState> + Send,
    ) -> Result<Vec<JobState>> {
        let prefixes: Vec<Path> = owners
            .iter()
            .map(|owner| self.owner_index_prefix(owner))
            .collect();
        // A job written after this index scan remains visible through its state.
        let indexed = self.owner_index_entries().await?;
        let jobs_prefix = self.jobs_prefix();
        let mut stream = self.store.list(Some(&jobs_prefix));
        let mut job_ids = Vec::new();
        while let Some(entry) = stream.next().await {
            let meta = entry.context(ObjectStoreListSnafu)?;
            let Some(job_id) = meta
                .location
                .filename()
                .and_then(|name| name.strip_suffix(".json"))
            else {
                continue;
            };
            if indexed
                .get(job_id)
                .is_none_or(|(path, _)| prefixes.iter().any(|prefix| path.prefix_matches(prefix)))
            {
                job_ids.push(job_id.to_string());
            }
        }
        let limit = limit.unwrap_or(usize::MAX);
        let mut jobs = BTreeMap::new();
        for job_id in job_ids {
            let state = match self.get_job_ignoring_expiry(&job_id).await {
                Ok(state) => state,
                // An entry whose job was deleted, or whose submission failed.
                Err(super::error::Error::JobNotFound { .. }) => continue,
                Err(e) => return Err(e),
            };
            if !owners.iter().any(|owner| *owner == state.owner_scope())
                || status_filter.is_some_and(|filter| state.status != filter)
                || state.is_expired()
            {
                continue;
            }
            if let Some(state) = select(state) {
                jobs.insert((state.created_at_ms, job_id), state);
                if jobs.len() > limit {
                    jobs.pop_first();
                }
            }
        }

        Ok(jobs.into_values().rev().collect())
    }

    /// The owner index entries under this store's base prefix, by job id, with when each was
    /// written (milliseconds since the Unix epoch).
    async fn owner_index_entries(&self) -> Result<HashMap<String, (Path, u64)>> {
        let root = join_path(&self.base_prefix, OWNER_INDEX_DIR);
        let mut stream = self.store.list(Some(&root));
        let mut entries = HashMap::new();
        while let Some(entry) = stream.next().await {
            let meta = entry.context(ObjectStoreListSnafu)?;
            let Some(job_id) = meta.location.filename().map(str::to_string) else {
                continue;
            };
            let written_ms = u64::try_from(meta.last_modified.timestamp_millis()).unwrap_or(0);
            entries.insert(job_id, (meta.location, written_ms));
        }
        Ok(entries)
    }

    /// Deletes, with their result chunks, the jobs whose results expired and the
    /// jobs that failed or were cancelled at least the result TTL ago.
    ///
    /// This method uses best-effort cleanup. For listing errors, individual job state
    /// retrieval errors, and deletion errors, the operation logs warnings and continues
    /// to clean up as many expired jobs as possible.
    ///
    /// Returns the count of successfully deleted jobs.
    pub async fn cleanup_expired_jobs(&self) -> Result<usize> {
        let now_ms = now_ms_or_zero();
        // Listed before the jobs, so an entry written after this listing is never taken for an
        // entry without a job.
        let mut index_entries = match self.owner_index_entries().await {
            Ok(entries) => Some(entries),
            Err(e) => {
                tracing::warn!(
                    "Failed to list the async query owner index during cleanup: {e}. Index entries are repaired on a later cleanup pass."
                );
                None
            }
        };
        let jobs_prefix = self.jobs_prefix();
        let mut stream = self.store.list(Some(&jobs_prefix));
        let mut deleted_count = 0usize;
        let mut deleted_objects = 0usize;

        while let Some(entry) = stream.next().await {
            let meta = match entry {
                Ok(m) => m,
                Err(e) => {
                    // Log and continue to process remaining entries in the stream
                    tracing::warn!(
                        "Failed to list distributed job during expired job cleanup: {e}. This job will be skipped."
                    );
                    continue;
                }
            };

            // Only process .json files
            if !std::path::Path::new(meta.location.as_ref())
                .extension()
                .is_some_and(|ext| ext.eq_ignore_ascii_case("json"))
            {
                continue;
            }

            // A listed job keeps its index entry; whether the entry is missing is checked
            // once its owner is read.
            let indexed = match (&mut index_entries, meta.location.filename()) {
                (Some(entries), Some(file)) => file
                    .strip_suffix(".json")
                    .is_some_and(|job_id| entries.remove(job_id).is_some()),
                _ => true,
            };

            let result = match self.store.get(&meta.location).await {
                Ok(r) => r,
                Err(ObjectStoreError::NotFound { .. }) => {
                    // Job was deleted between list and get - this is expected
                    tracing::debug!(path = %meta.location, "Job state file not found during cleanup (likely deleted during list operation), skipping");
                    continue;
                }
                Err(e) => {
                    tracing::warn!(
                        "Failed to read distributed job state at path '{path}' during cleanup: {e}. This job will be skipped.",
                        path = meta.location
                    );
                    continue;
                }
            };

            let bytes = match result.bytes().await {
                Ok(b) => b,
                Err(e) => {
                    tracing::warn!(
                        "Failed to read distributed job state bytes at path '{path}' during cleanup: {e}. This job will be skipped.",
                        path = meta.location
                    );
                    continue;
                }
            };

            let state = match serde_json::from_slice::<JobState>(&bytes) {
                Ok(s) => s,
                Err(e) => {
                    tracing::warn!(
                        "Failed to read distributed job state at path '{path}' during cleanup: {e}. This job will be skipped.",
                        path = meta.location
                    );
                    continue;
                }
            };

            if state.is_reclaimable(now_ms, self.result_ttl) {
                match self.delete_job(&state.job_id).await {
                    Ok(objects) => {
                        self.delete_owner_index_entry(state.owner_scope(), &state.job_id)
                            .await;
                        // Saturate at MAX on overflow - cleanup count is informational only
                        deleted_count = deleted_count.saturating_add(1);
                        deleted_objects = deleted_objects.saturating_add(objects);
                    }
                    Err(e) => {
                        tracing::warn!(
                            "Failed to delete expired distributed job '{job_id}' during cleanup: {e}",
                            job_id = state.job_id
                        );
                    }
                }
            } else if !indexed {
                // A job written by a release without the owner index: index it so its owner's
                // listing shows it.
                if let Err(e) = self
                    .write_owner_index_entry(state.owner_scope(), &state.job_id)
                    .await
                {
                    tracing::debug!(
                        job_id = %state.job_id,
                        "Failed to index an async query by its owner during cleanup: {e}"
                    );
                }
            }
        }

        // Entries left belong to no listed job: their job was deleted, or its submission failed
        // after writing the entry. Only entries old enough that their job cannot still be being
        // written are deleted.
        if let Some(entries) = index_entries {
            for (job_id, (path, written_ms)) in entries {
                if now_ms.saturating_sub(written_ms) < ORPHAN_INDEX_ENTRY_AGE_MS {
                    continue;
                }
                if let Err(ObjectStoreError::NotFound { .. }) =
                    self.store.head(&self.job_state_path(&job_id)).await
                {
                    self.delete_index_object(&path, &job_id).await;
                }
            }
        }

        runtime_state_location::metrics::record_cleanup_deleted(
            StateFeature::Scheduler,
            deleted_objects,
        );
        Ok(deleted_count)
    }

    /// Deletes, best effort, the result chunks of `job_id`, as for a job whose results are
    /// discarded. Returns how many it deleted.
    pub(crate) async fn delete_job_chunks(&self, job_id: &str) -> usize {
        let mut stream = self.store.list(Some(&self.job_chunks_prefix(job_id)));
        let mut deleted = 0usize;
        while let Some(entry) = stream.next().await {
            let Ok(meta) = entry else { continue };
            if self.store.delete(&meta.location).await.is_ok() {
                deleted = deleted.saturating_add(1);
            }
        }
        deleted
    }

    fn jobs_prefix(&self) -> Path {
        join_path(&self.base_prefix, "jobs")
    }

    fn owner_index_prefix(&self, owner: &str) -> Path {
        join_path(
            &self.base_prefix,
            &format!("{OWNER_INDEX_DIR}/{}", owner_index_key(owner)),
        )
    }

    fn owner_index_path(&self, owner: &str, job_id: &str) -> Path {
        join_path(
            &self.base_prefix,
            &format!("{OWNER_INDEX_DIR}/{}/{job_id}", owner_index_key(owner)),
        )
    }

    fn job_state_path(&self, job_id: &str) -> Path {
        join_path(&self.base_prefix, &format!("jobs/{job_id}.json"))
    }

    fn job_chunks_prefix(&self, job_id: &str) -> Path {
        join_path(&self.base_prefix, &format!("jobs/{job_id}"))
    }

    fn chunk_path(&self, job_id: &str, chunk_index: usize) -> Path {
        join_path(
            &self.base_prefix,
            &format!("jobs/{job_id}/chunk_{chunk_index}.arrow"),
        )
    }

    /// Applies `change` to the job's current state and writes it back, starting
    /// again from a fresh read when another writer changed the job first.
    /// `change` returns `false` to leave the job as it is; the result says
    /// whether the change was written.
    async fn modify_job(
        &self,
        job_id: &str,
        change: impl FnMut(&mut JobState) -> Result<bool> + Send,
    ) -> Result<(JobState, bool)> {
        let change = Mutex::new(change);
        retry_on_conflict(&ConflictRetry::default(), || async {
            let mut state = self.get_job(job_id).await?;
            if !(*change.lock())(&mut state)? {
                return Ok(Attempt::Done((state, false)));
            }
            match self.write_job_state(&mut state).await {
                Ok(()) => Ok(Attempt::Done((state, true))),
                Err(super::error::Error::ConcurrentModification { .. }) => Ok(Attempt::Conflict),
                Err(e) => Err(e),
            }
        })
        .await
        .map_err(|err| match err {
            RetryOnConflictError::ConflictsExhausted { .. } => {
                super::error::Error::ConcurrentModification {
                    job_id: job_id.to_string(),
                }
            }
            RetryOnConflictError::Failed(err) => err,
        })
    }

    /// Writes the job's state if it is still at the version it was read at, or
    /// creates it when it has no version yet.
    async fn write_job_state(&self, state: &mut JobState) -> Result<()> {
        let path = self.job_state_path(&state.job_id);
        let payload = serde_json::to_vec(state).context(SerializeStateSnafu)?;

        let expected = match &state.version {
            Some(version) => Expected::at_version(version.clone()).ok_or_else(|| {
                super::error::Error::ObjectStoreWrite {
                    source: ConditionalWriteError::Unsupported {
                        path: path.to_string(),
                        source: ObjectStoreError::NotSupported {
                            source: "the store reported neither an ETag nor a version".into(),
                        },
                    },
                }
            })?,
            None => Expected::Absent,
        };

        let result = conditional_put(self.store.as_ref(), &path, payload.into(), &expected)
            .await
            .map_err(|e| match e {
                ConditionalWriteError::Conflict { .. } => {
                    super::error::Error::ConcurrentModification {
                        job_id: state.job_id.clone(),
                    }
                }
                source => super::error::Error::ObjectStoreWrite { source },
            })?;

        // Update the version for future writes
        state.version = Some(UpdateVersion::from(result));

        Ok(())
    }
}

/// Whether `state` is still running and driven as in `observed`.
fn still_driven_as(state: &JobState, observed: &JobState) -> bool {
    state.status == JobStatus::Running
        && state.scheduler_node == observed.scheduler_node
        && state.generation == observed.generation
}

/// Refuses a write by `driver` to a job that another scheduler took over.
fn ensure_driven_by(state: &JobState, driver: &JobDriver) -> Result<()> {
    if state.is_driven_by(driver) {
        Ok(())
    } else {
        Err(super::error::Error::JobTakenOver {
            job_id: state.job_id.clone(),
        })
    }
}

fn join_path(prefix: &str, suffix: &str) -> Path {
    if prefix.is_empty() {
        Path::from(suffix)
    } else {
        Path::from(format!("{prefix}/{suffix}"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::Int32Array;
    use arrow::datatypes::{DataType, Field, Schema};
    use object_store::memory::InMemory;

    use crate::jobs::SubmitQueryRequest;

    fn test_owner() -> String {
        crate::jobs::PUBLIC_JOB_OWNER.to_string()
    }

    /// Starts the job, and returns the driver its writes go through.
    async fn start(job_store: &JobStore, job_id: &str) -> JobDriver {
        job_store
            .set_job_running(job_id)
            .await
            .expect("to start the job")
            .driver()
            .expect("a started job has a driver")
    }

    fn make_request(sql: impl Into<String>) -> SubmitQueryRequest {
        SubmitQueryRequest {
            sql: sql.into(),
            parameters: None,
            timeout_seconds: None,
            maximum_size: None,
        }
    }

    /// Two schedulers take over the same queued job of a stopped one: exactly one gets it, and
    /// reading the job back after an uncertain write never tells the other it won.
    #[tokio::test]
    async fn one_of_two_schedulers_takes_over_a_queued_job() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let gone = JobStore::new(Arc::clone(&store), "test", "node-gone");
        let job = gone
            .create_job(make_request("SELECT 1"), false, test_owner())
            .await
            .expect("to create job");
        assert_eq!(job.scheduler_node.as_deref(), Some("node-gone"));
        let first = JobStore::new(Arc::clone(&store), "test", "node-1");
        let second = JobStore::new(Arc::clone(&store), "test", "node-2");

        let (a, b) = tokio::join!(
            first.take_over_pending_job(&job, None),
            second.take_over_pending_job(&job, None)
        );
        let (a, b) = (a.expect("first take-over"), b.expect("second take-over"));
        assert_eq!(
            usize::from(a.is_some()) + usize::from(b.is_some()),
            1,
            "exactly one scheduler takes the job over: {a:?} {b:?}"
        );
        let (winner, loser) = if a.is_some() {
            ("node-1", &second)
        } else {
            ("node-2", &first)
        };
        let stored = gone.get_job(&job.job_id).await.expect("to get job");
        assert_eq!(
            (stored.status, stored.scheduler_node.as_deref()),
            (JobStatus::Pending, Some(winner))
        );
        assert!(
            loser
                .take_over_pending_job(&job, None)
                .await
                .expect("a later take-over")
                .is_none(),
            "the job the other scheduler took over stays its"
        );
    }

    /// A take-over that lost the race to another scheduler is not claimed, whether its answer
    /// arrives as a conflict or is lost: its write reaches storage after the winner's and fails
    /// its condition, and reading the job back finds the winner.
    #[tokio::test]
    async fn a_take_over_that_lost_the_race_is_not_claimed() {
        use object_store_sim::fault::{Fault, FaultStore};
        for drop_answer in [false, true] {
            let inner: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
            let gone = JobStore::new(Arc::clone(&inner), "test", "node-gone");
            let job = gone
                .create_job(make_request("SELECT 1"), false, test_owner())
                .await
                .expect("to create job");

            // The loser reads the job while it is still the stopped scheduler's, and its write
            // is held until the winner has taken the job over.
            let faults = Arc::new(FaultStore::new(Arc::clone(&inner)));
            faults.arm(object_store_sim::Op::Cas, |_| true, Fault::Hold);
            let loser = JobStore::new(
                Arc::clone(&faults) as Arc<dyn ObjectStore>,
                "test",
                "node-1",
            );
            let observed = job.clone();
            let attempt =
                tokio::spawn(async move { loser.take_over_pending_job(&observed, None).await });
            let held = tokio::time::timeout(Duration::from_secs(10), async {
                loop {
                    if let Some(id) = faults.held_ids().first().copied() {
                        return id;
                    }
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
            })
            .await
            .expect("the loser's take-over write is held");

            let winner = JobStore::new(Arc::clone(&inner), "test", "node-2");
            assert!(
                winner
                    .take_over_pending_job(&job, None)
                    .await
                    .expect("the winner's take-over")
                    .is_some()
            );
            assert!(
                faults.deliver(held).await.is_err(),
                "the loser's write fails its condition"
            );
            if drop_answer {
                faults.drop_response(held).expect("drop the answer");
            } else {
                faults.answer(held).expect("release the conflict");
            }
            let lost = tokio::time::timeout(Duration::from_secs(10), attempt)
                .await
                .expect("the loser's take-over returns")
                .expect("the loser's task");
            // An arriving conflict is retried from a fresh read, which finds the winner; a
            // lost answer is read back, finds the winner, and reports the write's error.
            if drop_answer {
                assert!(
                    matches!(
                        lost,
                        Err(super::super::error::Error::ObjectStoreWrite { .. })
                    ),
                    "a lost answer leaves the write's error: {lost:?}"
                );
            } else {
                assert!(
                    matches!(lost, Ok(None)),
                    "an arriving conflict is a lost race: {lost:?}"
                );
            }
            let stored = gone.get_job(&job.job_id).await.expect("to get job");
            assert_eq!(
                (stored.status, stored.scheduler_node.as_deref()),
                (JobStatus::Pending, Some("node-2")),
                "drop_answer={drop_answer}"
            );
        }
    }

    #[tokio::test]
    async fn test_create_and_get_job() {
        let store = Arc::new(InMemory::new());
        let job_store = JobStore::new(store, "test", "node-1");

        let state = job_store
            .create_job(make_request("SELECT 1"), false, test_owner())
            .await
            .expect("to create job");

        assert_eq!(state.status, JobStatus::Pending);
        assert_eq!(state.sql, "SELECT 1");

        let retrieved = job_store.get_job(&state.job_id).await.expect("to get job");

        assert_eq!(retrieved.job_id, state.job_id);
        assert_eq!(retrieved.status, JobStatus::Pending);
    }

    #[tokio::test]
    async fn test_job_lifecycle() {
        let store = Arc::new(InMemory::new());
        let job_store = JobStore::new(store, "test", "node-1");

        // Create job
        let state = job_store
            .create_job(make_request("SELECT * FROM test"), false, test_owner())
            .await
            .expect("to create job");
        let job_id = state.job_id.clone();

        // Set running
        let running = job_store
            .set_job_running(&job_id)
            .await
            .expect("to set running");
        assert_eq!(running.status, JobStatus::Running);
        assert_eq!(running.scheduler_node.as_deref(), Some("node-1"));

        let driver = running.driver().expect("a running job has a driver");
        let completed = job_store
            .complete_job(&job_id, &driver, empty_result())
            .await
            .expect("to complete job");
        assert_eq!(completed.status, JobStatus::Succeeded);
        assert!(completed.expires_at_ms.is_some());
    }

    fn empty_result() -> JobResult {
        JobResult {
            manifest: JobResultManifest {
                format: "ARROW_IPC".to_string(),
                schema: JobSchema {
                    column_count: 0,
                    columns: vec![],
                },
                total_row_count: 0,
                total_chunk_count: 0,
                total_byte_count: 0,
            },
            chunk_indices: vec![],
            chunk_row_offsets: vec![],
        }
    }

    /// A cancel that lands before the executor starts the job must stick: starting it
    /// would flip it back to running, and the executor, seeing the cancellation, would
    /// then leave it running forever.
    #[tokio::test]
    async fn a_cancelled_job_is_not_started() {
        let job_store = JobStore::new(Arc::new(InMemory::new()), "test", "node-1");
        let job_id = job_store
            .create_job(make_request("SELECT 1"), false, test_owner())
            .await
            .expect("to create job")
            .job_id;
        job_store.cancel_job(&job_id).await.expect("to cancel");

        let err = job_store
            .set_job_running(&job_id)
            .await
            .expect_err("a cancelled job must not start");
        assert!(
            matches!(err, super::super::error::Error::JobAlreadyFinished { .. }),
            "{err}"
        );
        let state = job_store.get_job(&job_id).await.expect("to get job");
        assert_eq!(state.status, JobStatus::Cancelled);
    }

    /// The first terminal state wins: completing or failing a finished job keeps the
    /// status it finished with.
    #[tokio::test]
    async fn a_finished_job_keeps_its_first_terminal_state() {
        let job_store = JobStore::new(Arc::new(InMemory::new()), "test", "node-1");

        let cancelled = job_store
            .create_job(make_request("SELECT 1"), false, test_owner())
            .await
            .expect("to create job")
            .job_id;
        let driver = start(&job_store, &cancelled).await;
        job_store.cancel_job(&cancelled).await.expect("to cancel");
        let state = job_store
            .complete_job(&cancelled, &driver, empty_result())
            .await
            .expect("completing a cancelled job is a no-op");
        assert_eq!(state.status, JobStatus::Cancelled);

        let succeeded = job_store
            .create_job(make_request("SELECT 2"), false, test_owner())
            .await
            .expect("to create job")
            .job_id;
        let driver = start(&job_store, &succeeded).await;
        job_store
            .complete_job(&succeeded, &driver, empty_result())
            .await
            .expect("to complete");
        let state = job_store
            .fail_job(&succeeded, &driver, JobErrorCode::Internal, "late failure")
            .await
            .expect("failing a succeeded job is a no-op");
        assert_eq!(state.status, JobStatus::Succeeded);
        assert!(state.error.is_none());
    }

    /// Schedulers that finish one job at the same time on one local directory
    /// all succeed and agree on the one terminal state that landed first.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn concurrent_finishers_agree_on_the_first_terminal_state() {
        let dir = tempfile::tempdir().expect("tempdir");
        let store: Arc<dyn ObjectStore> =
            Arc::new(object_store_occ::LocalConditionalPut::new(dir.path()).expect("local store"));
        let stores: Vec<_> = (0..3)
            .map(|n| {
                Arc::new(JobStore::new(
                    Arc::clone(&store),
                    "test",
                    format!("node-{n}"),
                ))
            })
            .collect();
        for round in 0..10 {
            let job_id = stores[0]
                .create_job(make_request(format!("SELECT {round}")), false, test_owner())
                .await
                .expect("to create job")
                .job_id;
            let driver = start(&stores[0], &job_id).await;

            let barrier = Arc::new(tokio::sync::Barrier::new(3));
            let finishers: Vec<_> = stores
                .iter()
                .enumerate()
                .map(|(n, job_store)| {
                    let (job_store, job_id, barrier, driver) = (
                        Arc::clone(job_store),
                        job_id.clone(),
                        Arc::clone(&barrier),
                        driver.clone(),
                    );
                    tokio::spawn(async move {
                        barrier.wait().await;
                        match n {
                            0 => {
                                job_store
                                    .complete_job(&job_id, &driver, empty_result())
                                    .await
                            }
                            1 => {
                                job_store
                                    .fail_job(&job_id, &driver, JobErrorCode::Internal, "failed")
                                    .await
                            }
                            _ => job_store.cancel_job(&job_id).await,
                        }
                    })
                })
                .collect();
            let mut statuses = Vec::new();
            for finisher in finishers {
                statuses.push(
                    finisher
                        .await
                        .expect("finisher task")
                        .expect("a lost race is not an error")
                        .status,
                );
            }
            let landed = stores[0].get_job(&job_id).await.expect("to get job").status;
            assert!(
                statuses.iter().all(|status| *status == landed),
                "round {round}: every finisher must report the stored status {landed:?}: {statuses:?}"
            );
        }
    }

    /// Expired jobs are deleted together with their result chunks; live jobs stay.
    #[tokio::test]
    async fn cleanup_deletes_expired_jobs_and_their_chunks() {
        let store = Arc::new(InMemory::new());
        let expired_store =
            JobStore::new(Arc::clone(&store) as Arc<dyn ObjectStore>, "test", "node-1")
                .with_result_ttl(Duration::ZERO);
        let live_store =
            JobStore::new(Arc::clone(&store) as Arc<dyn ObjectStore>, "test", "node-1");

        let expired = expired_store
            .create_job(make_request("SELECT 1"), false, test_owner())
            .await
            .expect("to create job")
            .job_id;
        let expired_driver = start(&expired_store, &expired).await;
        store
            .put(
                &expired_store.chunk_path(&expired, 0),
                b"chunk".to_vec().into(),
            )
            .await
            .expect("write a chunk");
        expired_store
            .complete_job(&expired, &expired_driver, empty_result())
            .await
            .expect("to complete");

        let live = live_store
            .create_job(make_request("SELECT 2"), false, test_owner())
            .await
            .expect("to create job")
            .job_id;
        let live_driver = start(&live_store, &live).await;
        live_store
            .complete_job(&live, &live_driver, empty_result())
            .await
            .expect("to complete");

        let deleted = live_store
            .cleanup_expired_jobs()
            .await
            .expect("cleanup succeeds");
        assert_eq!(deleted, 1);

        let remaining: Vec<_> = futures::TryStreamExt::try_collect(store.list(None))
            .await
            .expect("list");
        let remaining: Vec<String> = remaining.iter().map(|m| m.location.to_string()).collect();
        assert!(
            remaining
                .iter()
                .all(|path| !path.contains(expired.as_str())),
            "the expired job and its chunks are gone: {remaining:?}"
        );
        assert!(
            remaining.iter().any(|path| path.contains(live.as_str())),
            "the live job stays: {remaining:?}"
        );
    }

    /// Creates a job, writes a result chunk for it, finishes it with `finish`, and
    /// moves its completion time to `finished_ago` before now.
    async fn finished_job(
        job_store: &JobStore,
        finish: JobStatus,
        finished_ago: Duration,
    ) -> String {
        let job_id = job_store
            .create_job(make_request("SELECT 1"), false, test_owner())
            .await
            .expect("to create job")
            .job_id;
        let driver = job_store
            .set_job_running(&job_id)
            .await
            .expect("running")
            .driver()
            .expect("a running job has a driver");
        job_store
            .store
            .put(&job_store.chunk_path(&job_id, 0), b"chunk".to_vec().into())
            .await
            .expect("write a chunk");
        match finish {
            JobStatus::Failed => {
                job_store
                    .fail_job(&job_id, &driver, JobErrorCode::ExecutionFailed, "failed")
                    .await
                    .expect("to fail");
            }
            JobStatus::Cancelled => {
                job_store.cancel_job(&job_id).await.expect("to cancel");
            }
            JobStatus::Succeeded => {
                job_store
                    .complete_job(&job_id, &driver, empty_result())
                    .await
                    .expect("to complete");
            }
            other => panic!("{other} is not a finished status"),
        }
        let finished_ago_ms = u64::try_from(finished_ago.as_millis()).expect("fits in u64");
        job_store
            .modify_job(&job_id, |state| {
                let completed_at = now_ms_or_zero() - finished_ago_ms;
                state.completed_at_ms = Some(completed_at);
                if let Some(expires_at) = state.expires_at_ms.as_mut() {
                    *expires_at = completed_at + 12 * 60 * 60 * 1000;
                }
                Ok(true)
            })
            .await
            .expect("to backdate the job");
        job_id
    }

    async fn stored_paths(store: &InMemory) -> Vec<String> {
        let objects: Vec<_> = futures::TryStreamExt::try_collect(store.list(None))
            .await
            .expect("list");
        objects.iter().map(|m| m.location.to_string()).collect()
    }

    /// Failed and cancelled jobs, with their chunks, go 12 hours after they
    /// finished; until then they stay, as does a running job of any age.
    #[tokio::test]
    async fn failed_and_cancelled_jobs_are_deleted_twelve_hours_after_they_finished() {
        let store = Arc::new(InMemory::new());
        let job_store = JobStore::new(Arc::clone(&store) as Arc<dyn ObjectStore>, "test", "node-1");
        let minute = Duration::from_mins(1);
        let twelve_hours = Duration::from_hours(12);

        let mut deleted = Vec::new();
        let mut kept = Vec::new();
        for status in [
            JobStatus::Failed,
            JobStatus::Cancelled,
            JobStatus::Succeeded,
        ] {
            deleted.push(finished_job(&job_store, status, twelve_hours + minute).await);
            kept.push(finished_job(&job_store, status, twelve_hours.saturating_sub(minute)).await);
        }
        let running = job_store
            .create_job(make_request("SELECT 2"), false, test_owner())
            .await
            .expect("to create job")
            .job_id;
        job_store.set_job_running(&running).await.expect("running");
        kept.push(running);

        let count = job_store
            .cleanup_expired_jobs()
            .await
            .expect("cleanup succeeds");
        assert_eq!(count, deleted.len());

        let remaining = stored_paths(&store).await;
        for job_id in &deleted {
            assert!(
                remaining.iter().all(|path| !path.contains(job_id.as_str())),
                "job {job_id} and its chunk are deleted: {remaining:?}"
            );
        }
        for job_id in &kept {
            assert!(
                remaining.contains(&format!("test/jobs/{job_id}.json")),
                "job {job_id} stays: {remaining:?}"
            );
        }
    }

    /// Two schedulers that clean the same location at once both succeed and
    /// leave nothing of the reclaimable jobs behind.
    #[tokio::test]
    async fn two_schedulers_cleaning_at_once_both_succeed() {
        let store = Arc::new(InMemory::new());
        let first = JobStore::new(Arc::clone(&store) as Arc<dyn ObjectStore>, "test", "node-1");
        let second = JobStore::new(Arc::clone(&store) as Arc<dyn ObjectStore>, "test", "node-2");
        for _ in 0..20 {
            finished_job(&first, JobStatus::Failed, Duration::from_hours(13)).await;
        }

        let (first_pass, second_pass) =
            tokio::join!(first.cleanup_expired_jobs(), second.cleanup_expired_jobs());
        let first_count = first_pass.expect("the first scheduler's cleanup succeeds");
        let second_count = second_pass.expect("the second scheduler's cleanup succeeds");
        assert!(
            first_count + second_count >= 20,
            "every job is deleted by one cleanup or the other: {first_count} + {second_count}"
        );
        assert_eq!(stored_paths(&store).await, Vec::<String>::new());
    }

    /// Two schedulers' cleanups can both try to delete the same job.
    #[tokio::test]
    async fn deleting_an_already_deleted_job_succeeds() {
        let job_store = JobStore::new(Arc::new(InMemory::new()), "test", "node-1");
        let job_id = job_store
            .create_job(make_request("SELECT 1"), false, test_owner())
            .await
            .expect("to create job")
            .job_id;
        job_store.delete_job(&job_id).await.expect("first delete");
        // The first delete removed the job, so the second runs against an
        // absent object.
        let gone = job_store.get_job(&job_id).await;
        assert!(
            matches!(
                &gone,
                Err(super::super::error::Error::JobNotFound { job_id: missing }) if *missing == job_id
            ),
            "the first delete must remove the job, got {gone:?}"
        );
        job_store
            .delete_job(&job_id)
            .await
            .expect("a second delete is not an error");
    }

    /// A caller's listing reads only the jobs in its owner index: another owner's job is not
    /// read, even when it cannot be, and reading stops at the limit, newest first.
    #[tokio::test]
    async fn listing_reads_only_the_callers_jobs_up_to_the_limit() {
        let store = Arc::new(InMemory::new());
        let job_store = JobStore::new(Arc::clone(&store) as Arc<dyn ObjectStore>, "test", "node-1");
        let owner = test_owner();
        for job_id in ["J1", "J2", "J3"] {
            job_store
                .create_job_with_id(
                    job_id.to_string(),
                    make_request("SELECT 1"),
                    false,
                    owner.clone(),
                    None,
                )
                .await
                .expect("to create job");
        }
        job_store
            .create_job_with_id(
                "J9".to_string(),
                make_request("SELECT 2"),
                false,
                "apikey:fedcba9876543210".to_string(),
                None,
            )
            .await
            .expect("to create job");
        store
            .put(
                &job_store.job_state_path("J9"),
                b"not a job".to_vec().into(),
            )
            .await
            .expect("to overwrite the other owner's job");
        assert!(
            job_store.list_jobs(None).await.is_err(),
            "a listing of every job reads the other owner's job"
        );

        let ids = |jobs: Vec<JobState>| -> Vec<String> {
            jobs.into_iter().map(|job| job.job_id).collect()
        };
        let owners = [owner.as_str()];
        assert_eq!(
            ids(job_store
                .list_owned_jobs(&owners, None, Some(2), Some)
                .await
                .expect("the caller's listing reads only its own jobs")),
            vec!["J3", "J2"]
        );
        assert_eq!(
            ids(job_store
                .list_owned_jobs(&owners, None, None, Some)
                .await
                .expect("listed")),
            vec!["J3", "J2", "J1"]
        );
        assert_eq!(
            ids(job_store
                .list_owned_jobs(&owners, Some(JobStatus::Running), None, Some)
                .await
                .expect("listed")),
            Vec::<String>::new()
        );
    }

    /// Jobs written by an older release are visible before cleanup backfills the index.
    /// Deleting a job removes its index entry.
    #[tokio::test]
    async fn cleanup_indexes_unindexed_jobs_and_deletes_the_entries_of_deleted_ones() {
        let store = Arc::new(InMemory::new());
        let job_store = JobStore::new(Arc::clone(&store) as Arc<dyn ObjectStore>, "test", "node-1");
        let owner = test_owner();
        let owners = [owner.as_str()];
        let job_id = job_store
            .create_job(make_request("SELECT 1"), false, owner.clone())
            .await
            .expect("to create job")
            .job_id;
        store
            .delete(&job_store.owner_index_path(&owner, &job_id))
            .await
            .expect("to drop the index entry");
        let listed: Vec<String> = job_store
            .list_owned_jobs(&owners, None, None, Some)
            .await
            .expect("listed before backfill")
            .into_iter()
            .map(|job| job.job_id)
            .collect();
        assert_eq!(listed, vec![job_id.clone()]);

        assert_eq!(
            job_store
                .cleanup_expired_jobs()
                .await
                .expect("cleanup succeeds"),
            0
        );
        let listed: Vec<String> = job_store
            .list_owned_jobs(&owners, None, None, Some)
            .await
            .expect("listed")
            .into_iter()
            .map(|job| job.job_id)
            .collect();
        assert_eq!(listed, vec![job_id.clone()]);

        let reclaimable =
            finished_job(&job_store, JobStatus::Failed, Duration::from_hours(13)).await;
        assert_eq!(
            job_store
                .cleanup_expired_jobs()
                .await
                .expect("cleanup succeeds"),
            1
        );
        let remaining = stored_paths(&store).await;
        assert!(
            remaining
                .iter()
                .all(|path| !path.contains(reclaimable.as_str())),
            "the deleted job's index entry is gone: {remaining:?}"
        );
        assert!(
            remaining.contains(&format!(
                "test/{OWNER_INDEX_DIR}/{}/{job_id}",
                owner_index_key(&owner)
            )),
            "the live job keeps its entry: {remaining:?}"
        );
    }

    #[tokio::test]
    async fn test_cancel_job() {
        let store = Arc::new(InMemory::new());
        let job_store = JobStore::new(store, "test", "node-1");

        let state = job_store
            .create_job(make_request("SELECT 1"), false, test_owner())
            .await
            .expect("to create job");

        let cancelled = job_store
            .cancel_job(&state.job_id)
            .await
            .expect("to cancel job");

        assert_eq!(cancelled.status, JobStatus::Cancelled);
    }

    #[test]
    fn test_generate_job_id() {
        // Generate multiple IDs to verify uniqueness
        let ids: std::collections::HashSet<String> =
            (0..100).map(|_| JobStore::generate_job_id()).collect();

        // All 100 IDs should be unique
        assert_eq!(ids.len(), 100, "All generated job IDs should be unique");

        // Verify format of generated IDs
        for id in &ids {
            assert_eq!(id.len(), 20, "Job ID should be 20 characters"); // 5 + 1 + 3 + 1 + 3 + 1 + 6
            assert_eq!(id.matches('-').count(), 3, "Job ID should have 3 dashes");
        }
    }

    mod write_result_chunks_from_stream {
        use super::*;
        use crate::jobs::Error;
        use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
        use futures::stream;

        fn create_test_stream(
            schema: SchemaRef,
            batches: Vec<RecordBatch>,
        ) -> SendableRecordBatchStream {
            let batch_stream = stream::iter(batches.into_iter().map(Ok));
            Box::pin(RecordBatchStreamAdapter::new(schema, batch_stream))
        }

        #[tokio::test]
        async fn test_empty_stream() {
            let store = Arc::new(InMemory::new());
            let job_store = JobStore::new(store, "test", "node-1");

            let state = job_store
                .create_job(
                    make_request("SELECT * FROM test WHERE 1=0"),
                    false,
                    test_owner(),
                )
                .await
                .expect("to create job");

            let schema = Arc::new(Schema::new(vec![
                Field::new("id", DataType::Int32, false),
                Field::new("value", DataType::Float64, true),
            ]));

            let stream = create_test_stream(Arc::clone(&schema), vec![]);

            let result = job_store
                .write_result_chunks_from_stream(
                    &state.job_id,
                    &start(&job_store, &state.job_id).await,
                    stream,
                    &|_| {},
                )
                .await
                .expect("to write empty stream");

            assert_eq!(result.manifest.total_row_count, 0);
            assert_eq!(result.manifest.total_chunk_count, 0);
            assert_eq!(result.chunk_indices, [] as [usize; 0]);
            assert_eq!(result.chunk_row_offsets, [] as [usize; 0]);

            // Schema should be preserved even with empty stream
            assert_eq!(result.manifest.schema.column_count, 2);
            assert_eq!(result.manifest.schema.columns[0].name, "id");
            assert_eq!(result.manifest.schema.columns[1].name, "value");
        }

        #[tokio::test]
        async fn test_single_batch() {
            let store = Arc::new(InMemory::new());
            let job_store = JobStore::new(store, "test", "node-1").with_chunk_size(100);

            let state = job_store
                .create_job(make_request("SELECT * FROM test"), false, test_owner())
                .await
                .expect("to create job");

            let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));

            let batch = RecordBatch::try_new(
                Arc::clone(&schema),
                vec![Arc::new(Int32Array::from(vec![1, 2, 3]))],
            )
            .expect("to create batch");

            let stream = create_test_stream(Arc::clone(&schema), vec![batch]);

            let result = job_store
                .write_result_chunks_from_stream(
                    &state.job_id,
                    &start(&job_store, &state.job_id).await,
                    stream,
                    &|_| {},
                )
                .await
                .expect("to write single batch stream");

            assert_eq!(result.manifest.total_row_count, 3);
            assert_eq!(result.manifest.total_chunk_count, 1);
            assert_eq!(result.chunk_indices, vec![0]);
            assert_eq!(result.chunk_row_offsets, vec![0]);

            // Verify chunk can be read back
            let chunks = job_store
                .read_chunk(&state.job_id, 0)
                .await
                .expect("to read chunk");
            assert_eq!(chunks.len(), 1);
            assert_eq!(chunks[0].num_rows(), 3);
        }

        #[tokio::test]
        async fn test_multiple_batches_single_chunk() {
            let store = Arc::new(InMemory::new());
            let job_store = JobStore::new(store, "test", "node-1").with_chunk_size(100);

            let state = job_store
                .create_job(make_request("SELECT * FROM test"), false, test_owner())
                .await
                .expect("to create job");

            let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));

            let batch1 = RecordBatch::try_new(
                Arc::clone(&schema),
                vec![Arc::new(Int32Array::from(vec![1, 2]))],
            )
            .expect("to create batch1");

            let batch2 = RecordBatch::try_new(
                Arc::clone(&schema),
                vec![Arc::new(Int32Array::from(vec![3, 4, 5]))],
            )
            .expect("to create batch2");

            let stream = create_test_stream(Arc::clone(&schema), vec![batch1, batch2]);

            let result = job_store
                .write_result_chunks_from_stream(
                    &state.job_id,
                    &start(&job_store, &state.job_id).await,
                    stream,
                    &|_| {},
                )
                .await
                .expect("to write stream");

            assert_eq!(result.manifest.total_row_count, 5);
            // All batches fit in one chunk since chunk_size is 100
            assert_eq!(result.manifest.total_chunk_count, 1);
            assert_eq!(result.chunk_indices, vec![0]);
            assert_eq!(result.chunk_row_offsets, vec![0]);
        }

        #[tokio::test]
        async fn test_multiple_chunks() {
            let store = Arc::new(InMemory::new());
            // Set chunk size to 2 rows to force multiple chunks
            let job_store = JobStore::new(store, "test", "node-1").with_chunk_size(2);

            let state = job_store
                .create_job(make_request("SELECT * FROM test"), false, test_owner())
                .await
                .expect("to create job");

            let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));

            let batch1 = RecordBatch::try_new(
                Arc::clone(&schema),
                vec![Arc::new(Int32Array::from(vec![1, 2]))],
            )
            .expect("to create batch1");

            let batch2 = RecordBatch::try_new(
                Arc::clone(&schema),
                vec![Arc::new(Int32Array::from(vec![3, 4]))],
            )
            .expect("to create batch2");

            let batch3 = RecordBatch::try_new(
                Arc::clone(&schema),
                vec![Arc::new(Int32Array::from(vec![5]))],
            )
            .expect("to create batch3");

            let stream = create_test_stream(Arc::clone(&schema), vec![batch1, batch2, batch3]);

            let result = job_store
                .write_result_chunks_from_stream(
                    &state.job_id,
                    &start(&job_store, &state.job_id).await,
                    stream,
                    &|_| {},
                )
                .await
                .expect("to write stream");

            assert_eq!(result.manifest.total_row_count, 5);
            // chunk_size=2, so:
            // - chunk 0: batch1 (2 rows) -> flushed
            // - chunk 1: batch2 (2 rows) -> flushed
            // - chunk 2: batch3 (1 row) -> flushed at end
            assert_eq!(result.manifest.total_chunk_count, 3);
            assert_eq!(result.chunk_indices, vec![0, 1, 2]);
            // Each batch is exactly chunk_size rows, so offsets are 0, 2, 4.
            assert_eq!(result.chunk_row_offsets, vec![0, 2, 4]);

            // Verify all chunks can be read
            for i in 0..3 {
                let chunks = job_store
                    .read_chunk(&state.job_id, i)
                    .await
                    .expect("to read chunk");
                assert_ne!(chunks, [] as [RecordBatch; 0]);
            }
        }

        #[tokio::test]
        async fn test_chunk_row_offsets_with_oversized_batches() {
            // Regression test for #11271: chunks are flushed once the row threshold is
            // reached but contain whole batches, so a chunk routinely holds MORE than
            // chunk_size rows. The recorded offset must be the cumulative row count of
            // prior chunks, not `chunk_index * chunk_size`.
            let store = Arc::new(InMemory::new());
            // chunk_size=2 but each batch is 3 rows, so every chunk overshoots.
            let job_store = JobStore::new(store, "test", "node-1").with_chunk_size(2);

            let state = job_store
                .create_job(make_request("SELECT * FROM test"), false, test_owner())
                .await
                .expect("to create job");

            let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));

            let make_batch = |vals: Vec<i32>| {
                RecordBatch::try_new(Arc::clone(&schema), vec![Arc::new(Int32Array::from(vals))])
                    .expect("to create batch")
            };

            // Three 3-row batches: each one alone trips the threshold and flushes.
            let batches = vec![
                make_batch(vec![1, 2, 3]),
                make_batch(vec![4, 5, 6]),
                make_batch(vec![7, 8, 9]),
            ];

            let stream = create_test_stream(Arc::clone(&schema), batches);

            let result = job_store
                .write_result_chunks_from_stream(
                    &state.job_id,
                    &start(&job_store, &state.job_id).await,
                    stream,
                    &|_| {},
                )
                .await
                .expect("to write stream");

            assert_eq!(result.manifest.total_row_count, 9);
            assert_eq!(result.manifest.total_chunk_count, 3);
            assert_eq!(result.chunk_indices, vec![0, 1, 2]);
            // True cumulative offsets are 0, 3, 6 — NOT the 0, 2, 4 that the old
            // `chunk_index * chunk_size` formula would have produced.
            assert_eq!(result.chunk_row_offsets, vec![0, 3, 6]);
        }

        #[tokio::test]
        async fn a_batch_larger_than_the_chunk_byte_limit_is_split_across_chunks() {
            // One 100,000-row Int32 batch is about 400,000 bytes. With a 64 KiB chunk limit and
            // no effective row threshold, it must be stored as several chunks, each at most
            // about one 16 KiB slice past the limit, holding every row once and in order.
            const MAX_CHUNK: usize = 64 << 10;
            const ROWS: i32 = 100_000;
            let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
            let job_store = JobStore::new(Arc::clone(&store), "test", "node-1")
                .with_chunk_size(usize::MAX)
                .with_max_chunk_bytes(MAX_CHUNK);

            let state = job_store
                .create_job(make_request("SELECT * FROM test"), false, test_owner())
                .await
                .expect("to create job");

            let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));
            let batch = RecordBatch::try_new(
                Arc::clone(&schema),
                vec![Arc::new(Int32Array::from_iter_values(0..ROWS))],
            )
            .expect("to create batch");
            let stream = create_test_stream(Arc::clone(&schema), vec![batch]);

            let result = job_store
                .write_result_chunks_from_stream(
                    &state.job_id,
                    &start(&job_store, &state.job_id).await,
                    stream,
                    &|_| {},
                )
                .await
                .expect("to write stream");

            let chunks = result.manifest.total_chunk_count;
            assert!(chunks > 1, "expected several chunks, got {chunks}");
            assert_eq!(result.manifest.total_row_count, 100_000);
            assert_eq!(result.chunk_indices, (0..chunks).collect::<Vec<_>>());

            let mut values = Vec::new();
            let mut stored_bytes = 0;
            for i in 0..chunks {
                let stored = store
                    .get(&job_store.chunk_path(&state.job_id, i))
                    .await
                    .expect("to get chunk")
                    .bytes()
                    .await
                    .expect("to read chunk")
                    .len();
                stored_bytes += stored;
                assert!(
                    stored <= MAX_CHUNK + MAX_CHUNK / CHUNK_SLICE_DIVISOR + 1024,
                    "chunk {i} holds {stored} bytes"
                );
                assert_eq!(result.chunk_row_offsets[i], values.len());
                for batch in job_store
                    .read_chunk(&state.job_id, i)
                    .await
                    .expect("to read chunk")
                {
                    let ids = batch
                        .column(0)
                        .as_any()
                        .downcast_ref::<Int32Array>()
                        .expect("an Int32 column");
                    values.extend(ids.values().iter().copied());
                }
            }
            assert_eq!(values, (0..ROWS).collect::<Vec<_>>());
            assert_eq!(result.manifest.total_byte_count, stored_bytes);
        }

        /// Writes `batch` as a job's whole result in chunks of at most about `max_chunk` bytes,
        /// and returns the result, the size of each stored chunk, and the batches read back in
        /// order.
        async fn store_with_chunk_limit(
            batch: RecordBatch,
            max_chunk: usize,
        ) -> (JobResult, Vec<usize>, Vec<RecordBatch>) {
            let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
            let job_store = JobStore::new(Arc::clone(&store), "test", "node-1")
                .with_chunk_size(usize::MAX)
                .with_max_chunk_bytes(max_chunk);
            let state = job_store
                .create_job(make_request("SELECT * FROM test"), false, test_owner())
                .await
                .expect("to create job");
            let stream = create_test_stream(batch.schema(), vec![batch]);
            let result = job_store
                .write_result_chunks_from_stream(
                    &state.job_id,
                    &start(&job_store, &state.job_id).await,
                    stream,
                    &|_| {},
                )
                .await
                .expect("to write stream");

            let mut sizes = Vec::new();
            let mut batches = Vec::new();
            for i in 0..result.manifest.total_chunk_count {
                assert_eq!(
                    result.chunk_row_offsets[i],
                    batches.iter().map(RecordBatch::num_rows).sum::<usize>()
                );
                sizes.push(
                    store
                        .get(&job_store.chunk_path(&state.job_id, i))
                        .await
                        .expect("to get chunk")
                        .bytes()
                        .await
                        .expect("to read chunk")
                        .len(),
                );
                batches.extend(
                    job_store
                        .read_chunk(&state.job_id, i)
                        .await
                        .expect("to read chunk"),
                );
            }
            assert_eq!(
                result.manifest.total_byte_count,
                sizes.iter().sum::<usize>()
            );
            (result, sizes, batches)
        }

        /// The bytes of `batches` encoded as one Arrow IPC stream, as the result of a query
        /// would be stored in a single chunk.
        fn ipc_len(schema: &SchemaRef, batches: &[RecordBatch]) -> usize {
            let mut writer =
                StreamWriter::try_new(Vec::new(), schema).expect("to start an IPC stream");
            for batch in batches {
                writer.write(batch).expect("to encode a batch");
            }
            writer.into_inner().expect("to end the IPC stream").len()
        }

        /// The strings of a `Utf8` or dictionary-of-`Utf8` column, in row order.
        fn strings_of(column: &ArrayRef) -> Vec<String> {
            arrow::compute::cast(column, &DataType::Utf8)
                .expect("to cast to Utf8")
                .as_string::<i32>()
                .iter()
                .map(|value| value.expect("no nulls").to_string())
                .collect()
        }

        /// 2,048 distinct strings of 200 bytes each: about 400 KB.
        fn wide_strings() -> Vec<String> {
            (0..2048).map(|i| format!("{i:0>200}")).collect()
        }

        #[tokio::test]
        async fn a_dictionary_larger_than_the_chunk_byte_limit_is_not_stored_in_every_chunk() {
            // Every row is its own value of a dictionary of about 400 KB, far above a 64 KiB
            // chunk limit. Each chunk is its own IPC stream, so a chunk that kept the whole
            // dictionary would store all 400 KB again. Each chunk must hold only its own rows'
            // values: the chunks together hold about what the same rows hold as plain strings
            // stored as one stream, and each chunk stays within about one 16 KiB slice of the
            // limit.
            use arrow::array::{DictionaryArray, StringArray};
            use arrow::datatypes::Int32Type;

            const MAX_CHUNK: usize = 64 << 10;
            let strings = wide_strings();

            let plain_schema = Arc::new(Schema::new(vec![Field::new("s", DataType::Utf8, false)]));
            let plain = RecordBatch::try_new(
                Arc::clone(&plain_schema),
                vec![Arc::new(StringArray::from_iter_values(&strings))],
            )
            .expect("to create batch");
            let plain_bytes = ipc_len(&plain_schema, &[plain]);

            let dictionary: DictionaryArray<Int32Type> =
                strings.iter().map(String::as_str).collect();
            let schema = Arc::new(Schema::new(vec![Field::new(
                "s",
                DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8)),
                false,
            )]));
            let batch =
                RecordBatch::try_new(schema, vec![Arc::new(dictionary)]).expect("to create batch");

            let (result, sizes, batches) = store_with_chunk_limit(batch, MAX_CHUNK).await;

            assert!(sizes.len() > 1, "expected several chunks, got {sizes:?}");
            assert_eq!(result.manifest.total_row_count, strings.len());
            for (i, size) in sizes.iter().enumerate() {
                assert!(
                    *size <= MAX_CHUNK + MAX_CHUNK / CHUNK_SLICE_DIVISOR + 4096,
                    "chunk {i} holds {size} bytes"
                );
            }
            let stored = result.manifest.total_byte_count;
            assert!(
                stored <= plain_bytes + plain_bytes / 4,
                "stored {stored} bytes for rows that hold {plain_bytes} bytes as plain strings"
            );
            let read: Vec<String> = batches
                .iter()
                .flat_map(|batch| strings_of(batch.column(0)))
                .collect();
            assert_eq!(read, strings);
        }

        #[tokio::test]
        async fn a_batch_with_a_nested_dictionary_is_not_split() {
            // A dictionary inside a struct cannot be cut down to a slice's values, so splitting
            // the batch would store the whole 400 KB dictionary once per chunk. The batch must be
            // stored whole: no more bytes than it encodes to as one stream.
            use arrow::array::{DictionaryArray, StructArray};
            use arrow::datatypes::Int32Type;

            const MAX_CHUNK: usize = 64 << 10;
            let strings = wide_strings();
            let dictionary: DictionaryArray<Int32Type> =
                strings.iter().map(String::as_str).collect();
            let inner = Arc::new(Field::new(
                "s",
                DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8)),
                false,
            ));
            let row = StructArray::from(vec![(inner, Arc::new(dictionary) as ArrayRef)]);
            let schema = Arc::new(Schema::new(vec![Field::new(
                "row",
                row.data_type().clone(),
                false,
            )]));
            let batch = RecordBatch::try_new(Arc::clone(&schema), vec![Arc::new(row)])
                .expect("to create batch");
            let whole_bytes = ipc_len(&schema, std::slice::from_ref(&batch));

            let (result, _, batches) = store_with_chunk_limit(batch, MAX_CHUNK).await;

            assert_eq!(result.manifest.total_row_count, strings.len());
            let stored = result.manifest.total_byte_count;
            assert!(
                stored <= whole_bytes + whole_bytes / 4,
                "stored {stored} bytes for a batch that encodes to {whole_bytes} bytes"
            );
            let read: Vec<String> = batches
                .iter()
                .flat_map(|batch| strings_of(batch.column(0).as_struct().column(0)))
                .collect();
            assert_eq!(read, strings);
        }

        #[tokio::test]
        async fn a_batch_sliced_from_larger_buffers_is_split_by_its_own_rows() {
            // A batch of 2,000 rows of 100 bytes (about 200 KB) that is a slice of 50,000 rows
            // (about 5 MB), as the output of a limit can be. It must be split by the bytes its
            // own rows hold, not by the buffers it shares: split by the shared 5 MB it would be
            // written as hundreds of few-row IPC messages, whose framing would outweigh the data.
            use arrow::array::StringArray;

            const MAX_CHUNK: usize = 64 << 10;
            let all: Vec<String> = (0..50_000).map(|i| format!("{i:0>100}")).collect();
            let schema = Arc::new(Schema::new(vec![Field::new("s", DataType::Utf8, false)]));
            let batch = RecordBatch::try_new(
                Arc::clone(&schema),
                vec![Arc::new(StringArray::from_iter_values(&all))],
            )
            .expect("to create batch")
            .slice(0, 2000);
            let own_bytes = ipc_len(&schema, std::slice::from_ref(&batch));

            let (result, sizes, batches) = store_with_chunk_limit(batch, MAX_CHUNK).await;

            assert!(sizes.len() > 1, "expected several chunks, got {sizes:?}");
            assert_eq!(result.manifest.total_row_count, 2000);
            for (i, size) in sizes.iter().enumerate() {
                assert!(
                    *size <= MAX_CHUNK + MAX_CHUNK / CHUNK_SLICE_DIVISOR + 4096,
                    "chunk {i} holds {size} bytes"
                );
            }
            let stored = result.manifest.total_byte_count;
            assert!(
                stored <= own_bytes + own_bytes / 4,
                "stored {stored} bytes for rows that encode to {own_bytes} bytes"
            );
            let read: Vec<String> = batches
                .iter()
                .flat_map(|batch| strings_of(batch.column(0)))
                .collect();
            assert_eq!(read, all[..2000]);
        }

        #[tokio::test]
        async fn test_schema_with_decimal_types() {
            use arrow::datatypes::DataType;

            let store = Arc::new(InMemory::new());
            let job_store = JobStore::new(store, "test", "node-1");

            let state = job_store
                .create_job(make_request("SELECT * FROM test"), false, test_owner())
                .await
                .expect("to create job");

            let schema = Arc::new(Schema::new(vec![
                Field::new("amount", DataType::Decimal128(10, 2), false),
                Field::new("rate", DataType::Decimal256(20, 5), true),
            ]));

            let stream = create_test_stream(Arc::clone(&schema), vec![]);

            let result = job_store
                .write_result_chunks_from_stream(
                    &state.job_id,
                    &start(&job_store, &state.job_id).await,
                    stream,
                    &|_| {},
                )
                .await
                .expect("to write stream");

            // Verify decimal precision and scale are captured
            assert_eq!(result.manifest.schema.columns[0].type_precision, Some(10));
            assert_eq!(result.manifest.schema.columns[0].type_scale, Some(2));
            assert_eq!(result.manifest.schema.columns[1].type_precision, Some(20));
            assert_eq!(result.manifest.schema.columns[1].type_scale, Some(5));
        }

        #[tokio::test]
        async fn test_total_byte_count() {
            let store = Arc::new(InMemory::new());
            let job_store = JobStore::new(store, "test", "node-1");

            let state = job_store
                .create_job(make_request("SELECT * FROM test"), false, test_owner())
                .await
                .expect("to create job");

            let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));

            let batch = RecordBatch::try_new(
                Arc::clone(&schema),
                vec![Arc::new(Int32Array::from(vec![1, 2, 3, 4, 5]))],
            )
            .expect("to create batch");

            let stream = create_test_stream(Arc::clone(&schema), vec![batch]);

            let result = job_store
                .write_result_chunks_from_stream(
                    &state.job_id,
                    &start(&job_store, &state.job_id).await,
                    stream,
                    &|_| {},
                )
                .await
                .expect("to write stream");

            // Verify byte count is tracked
            assert!(
                result.manifest.total_byte_count > 0,
                "Expected non-zero byte count"
            );
        }

        fn make_request_with_maximum_size(
            sql: impl Into<String>,
            maximum_size: Option<u64>,
        ) -> SubmitQueryRequest {
            SubmitQueryRequest {
                sql: sql.into(),
                parameters: None,
                timeout_seconds: None,
                maximum_size,
            }
        }

        #[tokio::test]
        async fn test_maximum_size_allows_within_limit() {
            let store = Arc::new(InMemory::new());
            let job_store = JobStore::new(store, "test", "node-1");

            // Create job with a generous maximum size limit
            let state = job_store
                .create_job(
                    make_request_with_maximum_size("SELECT * FROM test", Some(10_000)),
                    false,
                    test_owner(),
                )
                .await
                .expect("to create job");

            let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));

            let batch = RecordBatch::try_new(
                Arc::clone(&schema),
                vec![Arc::new(Int32Array::from(vec![1, 2, 3]))],
            )
            .expect("to create batch");

            let stream = create_test_stream(Arc::clone(&schema), vec![batch]);

            // Should succeed since results are within the maximum size limit
            let result = job_store
                .write_result_chunks_from_stream(
                    &state.job_id,
                    &start(&job_store, &state.job_id).await,
                    stream,
                    &|_| {},
                )
                .await
                .expect("to write stream within maximum size limit");

            assert_eq!(result.manifest.total_row_count, 3);
            assert!(result.manifest.total_byte_count > 0);
            assert!(result.manifest.total_byte_count <= 10_000);
        }

        #[tokio::test]
        async fn test_maximum_size_exceeds_limit() {
            let store = Arc::new(InMemory::new());
            // Use small chunk size to force chunk flush and trigger the size check
            let job_store = JobStore::new(store, "test", "node-1").with_chunk_size(2);

            // Create job with a very small maximum size limit (1 byte)
            let state = job_store
                .create_job(
                    make_request_with_maximum_size("SELECT * FROM test", Some(1)),
                    false,
                    test_owner(),
                )
                .await
                .expect("to create job");

            let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));

            // Create batches that will exceed the 1 byte limit
            let batch1 = RecordBatch::try_new(
                Arc::clone(&schema),
                vec![Arc::new(Int32Array::from(vec![1, 2]))],
            )
            .expect("to create batch");

            let batch2 = RecordBatch::try_new(
                Arc::clone(&schema),
                vec![Arc::new(Int32Array::from(vec![3, 4]))],
            )
            .expect("to create batch");

            let stream = create_test_stream(Arc::clone(&schema), vec![batch1, batch2]);

            // Should fail because results exceed the maximum size limit
            let result = job_store
                .write_result_chunks_from_stream(
                    &state.job_id,
                    &start(&job_store, &state.job_id).await,
                    stream,
                    &|_| {},
                )
                .await;

            assert!(
                matches!(result, Err(Error::MaximumJobSizeExceeded { .. })),
                "Expected MaximumJobSizeExceeded error, got: {result:?}"
            );
            // The chunk that would pass the limit is never stored.
            let chunk = job_store.read_chunk(&state.job_id, 0).await;
            assert!(
                matches!(chunk, Err(Error::ChunkNotFound { chunk_index: 0, .. })),
                "a chunk over the maximum size must not be stored, got: {chunk:?}"
            );
        }

        #[tokio::test]
        async fn test_maximum_size_exceeds_on_final_flush() {
            let store = Arc::new(InMemory::new());
            // Large chunk size to ensure flush happens at the end
            let job_store = JobStore::new(store, "test", "node-1").with_chunk_size(100);

            // Create job with a very small maximum size limit
            let state = job_store
                .create_job(
                    make_request_with_maximum_size("SELECT * FROM test", Some(1)),
                    false,
                    test_owner(),
                )
                .await
                .expect("to create job");

            let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));

            let batch = RecordBatch::try_new(
                Arc::clone(&schema),
                vec![Arc::new(Int32Array::from(vec![1, 2, 3]))],
            )
            .expect("to create batch");

            let stream = create_test_stream(Arc::clone(&schema), vec![batch]);

            // Should fail on final flush because results exceed the maximum size limit
            let result = job_store
                .write_result_chunks_from_stream(
                    &state.job_id,
                    &start(&job_store, &state.job_id).await,
                    stream,
                    &|_| {},
                )
                .await;

            assert!(
                matches!(result, Err(Error::MaximumJobSizeExceeded { .. })),
                "Expected MaximumJobSizeExceeded error, got: {result:?}"
            );
        }

        #[tokio::test]
        async fn test_maximum_size_none_allows_any_size() {
            let store = Arc::new(InMemory::new());
            let job_store = JobStore::new(store, "test", "node-1");

            // Create job without a maximum size limit
            let state = job_store
                .create_job(
                    make_request_with_maximum_size("SELECT * FROM test", None),
                    false,
                    test_owner(),
                )
                .await
                .expect("to create job");

            let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));

            // Create a larger batch
            let batch = RecordBatch::try_new(
                Arc::clone(&schema),
                vec![Arc::new(Int32Array::from((0..1000).collect::<Vec<_>>()))],
            )
            .expect("to create batch");

            let stream = create_test_stream(Arc::clone(&schema), vec![batch]);

            // Should succeed since there's no maximum size limit
            let result = job_store
                .write_result_chunks_from_stream(
                    &state.job_id,
                    &start(&job_store, &state.job_id).await,
                    stream,
                    &|_| {},
                )
                .await
                .expect("to write stream without maximum size limit");

            assert_eq!(result.manifest.total_row_count, 1000);
            assert!(result.manifest.total_byte_count > 0);
        }
    }

    mod conditional_writes {
        use super::*;
        use crate::jobs::Error;

        #[tokio::test]
        async fn test_create_job_sets_version() {
            let store = Arc::new(InMemory::new());
            let job_store = JobStore::new(store, "test", "node-1");

            let mut state = job_store
                .create_job(make_request("SELECT 1"), false, test_owner())
                .await
                .expect("to create job");

            // The version create_job returns is the stored object's: a write
            // carrying it is accepted. (A state with no version is written as
            // a create, which the existing object refuses.)
            job_store
                .update_job(&mut state)
                .await
                .expect("a write carrying the creation version should succeed");

            // Once another writer has moved the job on, that version is stale,
            // and the conditional write is refused instead of overwriting the
            // newer state.
            job_store
                .set_job_running(&state.job_id)
                .await
                .expect("another writer sets the job running");
            let err = job_store
                .update_job(&mut state)
                .await
                .expect_err("a write carrying a stale version must be refused");
            assert!(
                matches!(&err, Error::ConcurrentModification { job_id } if *job_id == state.job_id),
                "expected ConcurrentModification for {}, got {err:?}",
                state.job_id
            );
            let stored = job_store.get_job(&state.job_id).await.expect("to get job");
            assert_eq!(stored.status, JobStatus::Running);
        }

        #[tokio::test]
        async fn test_update_preserves_version_tracking() {
            let store = Arc::new(InMemory::new());
            let job_store = JobStore::new(store, "test", "node-1");

            // Create job
            let created = job_store
                .create_job(make_request("SELECT 1"), false, test_owner())
                .await
                .expect("to create job");
            let job_id = created.job_id.clone();

            // Get the job (which retrieves the version)
            let retrieved = job_store.get_job(&job_id).await.expect("to get job");
            let original_version = retrieved.version.clone();
            assert!(original_version.is_some(), "Version should be set");

            // Update via set_job_running
            let updated = job_store
                .set_job_running(&job_id)
                .await
                .expect("to set running");

            // Version should be updated after write
            assert!(updated.version.is_some(), "Version should still be set");
            // The version should have changed
            assert_ne!(
                updated.version, original_version,
                "Version should change after update"
            );
        }

        #[tokio::test]
        async fn test_version_not_serialized() {
            // Verify that version is not included in serialized JSON
            let state = JobState::new_pending("test-123".to_string(), "SELECT 1".to_string(), None);

            let json = serde_json::to_string(&state).expect("to serialize");
            // Check that the UpdateVersion-related fields are not serialized
            // Note: "schema_version" is a valid field, so we check for the specific pattern
            assert!(
                !json.contains("\"version\""),
                "version field should not be serialized: {json}"
            );
            assert!(
                !json.contains("\"e_tag\""),
                "e_tag field should not be serialized: {json}"
            );
        }

        #[tokio::test]
        async fn test_concurrent_modification_detection() {
            let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
            let job_store = JobStore::new(Arc::clone(&store), "test", "node-1");

            // Create job
            let created = job_store
                .create_job(make_request("SELECT 1"), false, test_owner())
                .await
                .expect("to create job");
            let job_id = created.job_id.clone();

            // Simulate two schedulers getting the job concurrently
            let mut state1 = job_store.get_job(&job_id).await.expect("to get job");
            let mut state2 = job_store.get_job(&job_id).await.expect("to get job");

            // First update should succeed
            state1.set_running("node-1".to_string());
            job_store
                .update_job(&mut state1)
                .await
                .expect("first update should succeed");

            // Second update should fail with concurrent modification
            state2.set_running("node-2".to_string());
            let result = job_store.update_job(&mut state2).await;

            assert!(
                matches!(result, Err(Error::ConcurrentModification { .. })),
                "Expected ConcurrentModification error, got: {result:?}"
            );
        }

        #[tokio::test]
        async fn test_sequential_updates_succeed() {
            let store = Arc::new(InMemory::new());
            let job_store = JobStore::new(store, "test", "node-1");

            // Create job
            let created = job_store
                .create_job(make_request("SELECT 1"), false, test_owner())
                .await
                .expect("to create job");
            let job_id = created.job_id.clone();

            // Get and update - should succeed
            let mut state = job_store.get_job(&job_id).await.expect("to get job");
            state.set_running("node-1".to_string());
            job_store
                .update_job(&mut state)
                .await
                .expect("first update should succeed");

            // Get again with new version and update - should succeed
            let mut state2 = job_store.get_job(&job_id).await.expect("to get job");
            state2.set_cancelled();
            job_store
                .update_job(&mut state2)
                .await
                .expect("second update should succeed with fresh version");

            // Verify final state
            let final_state = job_store.get_job(&job_id).await.expect("to get job");
            assert_eq!(final_state.status, JobStatus::Cancelled);
        }

        fn int_stream(values: Vec<i32>) -> SendableRecordBatchStream {
            use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
            use futures::stream;

            let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));
            let batch = RecordBatch::try_new(
                Arc::clone(&schema),
                vec![Arc::new(Int32Array::from(values))],
            )
            .expect("to create batch");
            Box::pin(RecordBatchStreamAdapter::new(
                schema,
                stream::iter(vec![Ok(batch)]),
            ))
        }

        async fn chunk_values(job_store: &JobStore, job_id: &str, index: usize) -> Vec<i32> {
            job_store
                .read_chunk(job_id, index)
                .await
                .expect("to read chunk")
                .iter()
                .flat_map(|batch| {
                    batch
                        .column(0)
                        .as_any()
                        .downcast_ref::<Int32Array>()
                        .expect("an Int32 column")
                        .values()
                        .to_vec()
                })
                .collect()
        }

        /// Another scheduler takes a job over from its driver; the former
        /// driver comes back and is refused at each write it makes for the job.
        #[tokio::test]
        async fn a_driver_whose_job_was_taken_over_is_refused_at_its_next_write() {
            let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
            let former = JobStore::new(Arc::clone(&store), "test", "node-a").with_chunk_size(2);
            let successor = JobStore::new(Arc::clone(&store), "test", "node-b").with_chunk_size(2);
            let job_id = former
                .create_job(make_request("SELECT 1"), false, test_owner())
                .await
                .expect("to create job")
                .job_id;
            let started = former.set_job_running(&job_id).await.expect("to start");
            let former_driver = started.driver().expect("a driver");

            let taken = successor
                .take_over_job(&started)
                .await
                .expect("to take over")
                .expect("the job is still driven as observed");
            assert_eq!(taken.scheduler_node.as_deref(), Some("node-b"));
            assert_eq!(taken.generation, Some(2));
            let successor_driver = taken.driver().expect("a driver");

            let err = former
                .write_result_chunks_from_stream(
                    &job_id,
                    &former_driver,
                    int_stream(vec![7, 7]),
                    &|_| {},
                )
                .await
                .expect_err("the former driver must not write results");
            assert!(matches!(err, Error::JobTakenOver { .. }), "{err:?}");
            assert!(
                store.head(&former.chunk_path(&job_id, 0)).await.is_err(),
                "the refused chunk must not be written"
            );
            for err in [
                former
                    .complete_job(&job_id, &former_driver, empty_result())
                    .await
                    .expect_err("the former driver must not complete the job"),
                former
                    .fail_job(&job_id, &former_driver, JobErrorCode::Internal, "late")
                    .await
                    .expect_err("the former driver must not fail the job"),
            ] {
                assert!(matches!(err, Error::JobTakenOver { .. }), "{err:?}");
            }
            assert_eq!(
                former.get_job(&job_id).await.expect("to get job").status,
                JobStatus::Running
            );

            let result = successor
                .write_result_chunks_from_stream(
                    &job_id,
                    &successor_driver,
                    int_stream(vec![1, 2]),
                    &|_| {},
                )
                .await
                .expect("the driver writes results");
            let done = successor
                .complete_job(&job_id, &successor_driver, result)
                .await
                .expect("the driver completes the job");
            assert_eq!(done.status, JobStatus::Succeeded);
            assert_eq!(chunk_values(&successor, &job_id, 0).await, vec![1, 2]);
        }

        /// A chunk the former driver wrote before the takeover is replaced by the
        /// driver's own, so the results match the driver's manifest.
        #[tokio::test]
        async fn the_driver_replaces_a_chunk_its_former_driver_left() {
            let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
            let former = JobStore::new(Arc::clone(&store), "test", "node-a").with_chunk_size(2);
            let successor = JobStore::new(Arc::clone(&store), "test", "node-b").with_chunk_size(2);
            let job_id = former
                .create_job(make_request("SELECT 1"), false, test_owner())
                .await
                .expect("to create job")
                .job_id;
            let started = former.set_job_running(&job_id).await.expect("to start");
            former
                .write_result_chunks_from_stream(
                    &job_id,
                    &started.driver().expect("a driver"),
                    int_stream(vec![9, 9, 9]),
                    &|_| {},
                )
                .await
                .expect("the driver writes while it drives");

            let taken = successor
                .take_over_job(&started)
                .await
                .expect("to take over")
                .expect("the job is still driven as observed");
            let result = successor
                .write_result_chunks_from_stream(
                    &job_id,
                    &taken.driver().expect("a driver"),
                    int_stream(vec![1, 2]),
                    &|_| {},
                )
                .await
                .expect("the new driver writes over the former driver's chunk");
            assert_eq!(result.chunk_indices, vec![0]);
            assert_eq!(chunk_values(&successor, &job_id, 0).await, vec![1, 2]);
        }

        /// Two schedulers that recover the same orphaned job: one takes it over,
        /// the other finds it already taken and does not drive it.
        #[tokio::test]
        async fn two_schedulers_recovering_one_job_take_it_over_once() {
            let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
            let lost = JobStore::new(Arc::clone(&store), "test", "node-lost");
            let b = JobStore::new(Arc::clone(&store), "test", "node-b");
            let c = JobStore::new(Arc::clone(&store), "test", "node-c");
            let job_id = lost
                .create_job(make_request("SELECT 1"), false, test_owner())
                .await
                .expect("to create job")
                .job_id;
            let orphaned = lost.set_job_running(&job_id).await.expect("to start");

            let (by_b, by_c) = tokio::join!(b.take_over_job(&orphaned), c.take_over_job(&orphaned));
            let takers: Vec<_> = [by_b.expect("b"), by_c.expect("c")]
                .into_iter()
                .flatten()
                .collect();
            assert_eq!(takers.len(), 1, "{takers:?}");
            let stored = b.get_job(&job_id).await.expect("to get job");
            assert_eq!(stored.scheduler_node, takers[0].scheduler_node);
            assert_eq!(stored.generation, Some(2));

            // A recoverer that read the job before the takeover finds it taken.
            assert!(
                c.take_over_job(&orphaned)
                    .await
                    .expect("to take over")
                    .is_none()
            );
        }

        /// A job rewritten by a version that does not record the generation
        /// counts as taken over: no driver holds a job without a generation, so
        /// its former driver is refused, and the next takeover starts a new
        /// generation under a new driver.
        #[tokio::test]
        async fn a_rewrite_that_drops_the_generation_is_a_new_owner() {
            let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
            let former = JobStore::new(Arc::clone(&store), "test", "node-a");
            let next = JobStore::new(Arc::clone(&store), "test", "node-c");
            let job_id = former
                .create_job(make_request("SELECT 1"), false, test_owner())
                .await
                .expect("to create job")
                .job_id;
            let former_driver = former
                .set_job_running(&job_id)
                .await
                .expect("to start")
                .driver()
                .expect("a driver");

            // An older scheduler takes the job over: it writes its own node and
            // drops the field it does not know.
            let path = former.job_state_path(&job_id);
            let mut stored: serde_json::Value = serde_json::from_slice(
                &store
                    .get(&path)
                    .await
                    .expect("to read job")
                    .bytes()
                    .await
                    .expect("to read bytes"),
            )
            .expect("job JSON");
            let fields = stored.as_object_mut().expect("an object");
            assert!(fields.remove("generation").is_some());
            fields.insert("scheduler_node".to_string(), "node-trunk".into());
            store
                .put(&path, serde_json::to_vec(&stored).expect("JSON").into())
                .await
                .expect("the older scheduler's rewrite");

            let err = former
                .complete_job(&job_id, &former_driver, empty_result())
                .await
                .expect_err("the former driver must not complete the job");
            assert!(matches!(err, Error::JobTakenOver { .. }), "{err:?}");

            let rewritten = next.get_job(&job_id).await.expect("to get job");
            assert_eq!(rewritten.generation, None);
            let taken = next
                .take_over_job(&rewritten)
                .await
                .expect("to take over")
                .expect("the job is still as observed");
            assert_eq!(taken.scheduler_node.as_deref(), Some("node-c"));
            assert_eq!(taken.generation, Some(1));
            assert!(
                former
                    .fail_job(&job_id, &former_driver, JobErrorCode::Internal, "late")
                    .await
                    .is_err_and(|err| matches!(err, Error::JobTakenOver { .. })),
                "the former driver stays refused after the next takeover"
            );
        }
    }
}
