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

//! The ingest write-ahead log of an OpenTelemetry dataset in a local directory.
//!
//! An export is appended to the dataset's log and answered once the device holds it. One task
//! for the dataset then commits the acknowledged exports in the order of their records, as
//! staged batches of one slice that each name the part of the log they hold
//! ([`StagedCheckpoint`]). The dataset moves its position for the log in the commit that adds a
//! batch's rows, and commits a batch only at the position the batch follows, so every record
//! commits once whatever fails between a commit and the log's release.
//!
//! Batches are staged several at a time and sent in order. A batch that does not commit stops
//! the batches after it: the task reads the dataset's position back, drops the exports it
//! covers, and stages the rest again in a new slice.

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Weak};
use std::time::Duration;

use arrow::array::RecordBatch;
use arrow::datatypes::SchemaRef;
use arrow::error::ArrowError;
use arrow_ipc::CompressionType;
use arrow_ipc::reader::StreamReader;
use arrow_ipc::writer::{IpcWriteOptions, StreamWriter};
use arrow_tools::batch_bytes::RetainedBatches;
use data_accelerator_api::{HeldRows, StagedBatchForm, StagedCheckpoint, StagedRowsBound};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use futures::future::BoxFuture;
use tokio::sync::{Notify, watch};
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

use super::{
    DEPTH, DatasetName, FLUSH_BYTES, FLUSH_ROWS, FORM, IN_FLIGHT, LOG_RECHECK, OPEN_ROWS, Outcome,
    RESEND_DEADLINE, RESEND_PAUSE, STAGE_DEADLINE, StageBatchAs, StagedBatch, Stager, exports_noun,
    rolls_idle_slice, send_until_definite, sleep_until_late,
};
use crate::datafusion::DataFusion;
use crate::otlp_datasets::OtlpSignal;
use crate::staged_ingest;

/// The size of one segment of a log.
const SEGMENT_BYTES: usize = ingest_wal::Options::SEGMENT_BYTES;

/// The most segments of acknowledged, uncommitted exports a log holds: 1 GiB.
const MAX_SEGMENTS: usize = ingest_wal::Options::MAX_SEGMENTS;

/// The share of its volume's free space, measured when it is opened, that a log may fill.
const FREE_SPACE_SHARE: u64 = 4;

/// How many commits in a row fail before new exports are refused until one succeeds.
const REFUSE_AFTER_FAILURES: u32 = 3;

/// The longest pause before a batch that did not commit is staged again.
const MAX_RETRY_PAUSE: Duration = Duration::from_secs(10);

/// How long an open waits for the log that was open in its directory before to be let go of:
/// an append or a staged send underway when that log closed can still hold it.
const IN_USE_WAIT: Duration = Duration::from_secs(2);

/// How often an open that waits looks again ([`IN_USE_WAIT`]).
const IN_USE_RECHECK: Duration = Duration::from_millis(10);

/// An acknowledged export: record `record` of the log.
struct Acknowledged {
    record: u64,
    schema: SchemaRef,
    batches: Vec<RecordBatch>,
    rows: usize,
    bytes: usize,
    at: tokio::time::Instant,
}

struct Pending {
    /// The record the queue takes next.
    next: u64,
    /// Acknowledged exports that wait for a record before them.
    early: BTreeMap<u64, Acknowledged>,
    /// Acknowledged exports in record order that no batch holds.
    queue: VecDeque<Acknowledged>,
}

#[derive(Default)]
struct Appends {
    /// Exports handed to the log whose acknowledgement is not yet queued for the committer.
    open: usize,
    /// Set once the dataset's location records that the log holds no export: an export
    /// appended after that could be acknowledged where a build without the log opens the
    /// dataset, so the log takes none, and the next export opens the log again.
    sealed: bool,
}

/// What an export is refused with once its log is released ([`IngestLog::release`]); the
/// exporter sends it again, and it opens the log again.
const RELEASED: &str = "its ingest log was closed at a clean stop";

pub(super) struct IngestLog {
    log: ingest_wal::Log,
    /// The runtime whose dataset the log's exports are committed to.
    df: Weak<DataFusion>,
    /// Where the rows of an acknowledged export are held for queries until it commits.
    held: Arc<dyn HeldRows>,
    pending: parking_lot::Mutex<Pending>,
    changed: Notify,
    /// Wakes exporters waiting for an UPDATE's acknowledgement gate when
    /// this log closes, without disturbing their place in the gate's queue.
    closed: CancellationToken,
    /// Why new exports are refused, while there is a reason.
    refusing: parking_lot::Mutex<Option<String>>,
    /// Set when a file of the log cannot be read: the log takes no export until it is opened
    /// again.
    unreadable: Option<UnreadableLog>,
    /// Set once the log closes: its committer starts no batch, drops unsent staging work,
    /// and waits for sends already underway to answer.
    closing: AtomicBool,
    /// The exports being appended, and whether the log takes no more ([`Self::release`]).
    appends: parking_lot::Mutex<Appends>,
    signal: OtlpSignal,
    committer: tokio::sync::Mutex<Option<JoinHandle<()>>>,
    cached_reads: CachedReads,
    /// The record the dataset has committed the log through.
    committed: watch::Sender<u64>,
}

/// A log with a file that cannot be read.
struct UnreadableLog {
    /// What the dataset reports and an export is refused with.
    error: String,
    /// The last record before the one that cannot be read. The records after it are read by
    /// queries and stay in the log: the dataset commits its log in order.
    through: u64,
}

/// What a dataset reports while a file of its ingest log cannot be read.
fn unreadable_log_error(dataset: &str, found: &ingest_wal::Unreadable) -> String {
    let (exports, are) = if found.records == 1 {
        ("export", "is")
    } else {
        ("exports", "are")
    };
    format!(
        "Failed to replay the ingest log of dataset '{dataset}' (cayenne), so {} acknowledged {exports} {are} not readable and queries and new exports to it are refused. Cause: record {} of '{}' failed its checksum. Restore that file from a backup. Removing it can lose acknowledged exports. See: https://spiceai.org/docs/components/data-accelerators/cayenne",
        found.records,
        found.seq,
        found.path.display()
    )
}

fn unreadable_query_error(dataset: &str, found: &ingest_wal::Unreadable) -> String {
    runtime_datafusion::error::unreadable_ingest_log_message(dataset, found.seq, &found.path)
}

/// The line for a log opened without the exports of a file that was moved out of it: the
/// dataset goes on, and those exports are not stored.
fn moved_out_warning(dataset: &str, signal: OtlpSignal, exports: u64) -> String {
    let noun = exports_noun(signal);
    let (noun, held, those, are) = if exports == 1 {
        (noun.trim_end_matches('s'), "it", "That", "is")
    } else {
        (noun, "them", "Those", "are")
    };
    format!(
        "Dataset '{dataset}' (cayenne) continues without {exports} acknowledged OpenTelemetry {noun}: the ingest log file that held {held} was moved out of `ingest-wal`. {those} {noun} {are} not stored; every other acknowledged export is. See: https://spiceai.org/docs/components/data-accelerators/cayenne"
    )
}

/// What tells a file from the one that was read: any write to it, and its replacement.
#[derive(Clone, Debug, PartialEq, Eq)]
struct FileState {
    len: u64,
    modified: Option<std::time::SystemTime>,
    changed: (u64, i64, i64),
}

fn file_state(metadata: &std::fs::Metadata) -> FileState {
    #[cfg(unix)]
    let changed = {
        use std::os::unix::fs::MetadataExt;
        (metadata.ino(), metadata.ctime(), metadata.ctime_nsec())
    };
    #[cfg(not(unix))]
    let changed = (0, 0, 0);
    FileState {
        len: metadata.len(),
        modified: metadata.modified().ok(),
        changed,
    }
}

/// The state of each file in `dir`.
fn file_states(dir: &Path) -> HashMap<PathBuf, FileState> {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return HashMap::new();
    };
    entries
        .flatten()
        .filter_map(|entry| Some((entry.path(), file_state(&entry.metadata().ok()?))))
        .collect()
}

/// Forgets the query results cached from a dataset once for the exports acknowledged together.
#[derive(Default)]
struct CachedReads {
    /// Counts the exports that asked.
    asked: AtomicU64,
    /// The count when the last finished forgetting began.
    forgotten: AtomicU64,
    turn: tokio::sync::Mutex<()>,
}

impl CachedReads {
    /// Returns once the results cached before this call are forgotten: by `forget`, or by a
    /// call of it that began after this one.
    async fn forget_with<F: Future<Output = ()>>(&self, forget: impl FnOnce() -> F) {
        let asked = self.asked.fetch_add(1, Ordering::AcqRel) + 1;
        let _turn = self.turn.lock().await;
        if self.forgotten.load(Ordering::Acquire) >= asked {
            return;
        }
        let through = self.asked.load(Ordering::Acquire);
        forget().await;
        self.forgotten.store(through, Ordering::Release);
    }
}

/// Whether `signal`'s exports are acknowledged at a dataset's ingest log when it keeps one.
pub(crate) const fn logged(signal: OtlpSignal) -> bool {
    matches!(
        signal,
        OtlpSignal::Logs | OtlpSignal::Traces | OtlpSignal::Profiles
    )
}

/// Whether an instance of a cluster keeps the log that a run outside a cluster left in the
/// dataset's folder: only one that holds exports the dataset has not committed, or a file
/// that cannot be read. An instance of a cluster acknowledges an export at its commit, and
/// opens no log of its own.
const fn keeps_left_log(uncommitted: usize, unreadable: bool) -> bool {
    uncommitted > 0 || unreadable
}

fn encode(schema: &SchemaRef, batches: &[RecordBatch]) -> Result<Vec<u8>, ArrowError> {
    let mut writer = StreamWriter::try_new(Vec::new(), schema)?;
    for batch in batches {
        writer.write(batch)?;
    }
    writer.into_inner()
}

/// Count an IPC stream without retaining the encoded output while the exporter
/// waits for space. Arrow can still allocate temporary buffers for an individual batch.
#[derive(Default)]
struct IpcSize(usize);

impl std::io::Write for IpcSize {
    fn write(&mut self, data: &[u8]) -> std::io::Result<usize> {
        self.0 = self
            .0
            .checked_add(data.len())
            .ok_or_else(|| std::io::Error::other("IPC size exceeds address space"))?;
        Ok(data.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

fn raw_size(schema: &SchemaRef, batches: &[RecordBatch]) -> Result<usize, ArrowError> {
    let mut writer = StreamWriter::try_new(IpcSize::default(), schema)?;
    for batch in batches {
        writer.write(batch)?;
    }
    Ok(writer.into_inner()?.0)
}

/// Admission and the direct-commit fallback use the uncompressed stream size.
/// A record that needs direct commit must not have to wait for a free WAL slot.
fn log_record_bytes(
    schema: &SchemaRef,
    batches: &[RecordBatch],
    limit: usize,
) -> Result<Option<usize>, ArrowError> {
    let len = raw_size(schema, batches)?;
    Ok((len <= limit).then_some(len))
}

fn encode_record(
    schema: &SchemaRef,
    batches: &[RecordBatch],
    bytes: usize,
) -> Result<Vec<u8>, ArrowError> {
    let options =
        IpcWriteOptions::default().try_with_compression(Some(CompressionType::LZ4_FRAME))?;
    let mut writer = StreamWriter::try_new_with_options(Vec::new(), schema, options)?;
    for batch in batches {
        writer.write(batch)?;
    }
    let compressed = writer.into_inner()?;
    if compressed.len() < bytes {
        return Ok(compressed);
    }
    drop(compressed);
    let raw = encode(schema, batches)?;
    if raw.len() != bytes {
        return Err(ArrowError::InvalidArgumentError(
            "inconsistent uncompressed IPC length".to_owned(),
        ));
    }
    Ok(raw)
}

/// Only the waiting exporter can submit the result to the log. Closing the log
/// or dropping the request releases the input even if the worker is still queued.
async fn ipc_work<T: Send + 'static>(
    closed: &CancellationToken,
    work: impl FnOnce() -> Result<T, ArrowError> + Send + 'static,
) -> Result<T, StoreError> {
    let (sender, receiver) = tokio::sync::oneshot::channel();
    // A cancelled request releases its admission permit. Keep only a weak reference
    // in the worker queue so further requests cannot strand batches behind it.
    let input = Arc::new(parking_lot::Mutex::new(Some(work)));
    let pending = Arc::downgrade(&input);
    rayon::spawn(move || {
        let Some(work) = pending.upgrade().and_then(|input| input.lock().take()) else {
            return;
        };
        if sender.is_closed() {
            return;
        }
        if let Ok(answer) = std::panic::catch_unwind(std::panic::AssertUnwindSafe(work)) {
            let _ = sender.send(answer);
        }
    });
    tokio::select! {
        biased;
        () = closed.cancelled() => Err(StoreError::NotStored(RELEASED.to_string())),
        answer = receiver => answer.map_err(|error| StoreError::NotStored(error.to_string()))?
            .map_err(|error| StoreError::NotStored(error.to_string())),
    }
}

fn decode(payload: &[u8]) -> Result<(SchemaRef, Vec<RecordBatch>), ArrowError> {
    let reader = StreamReader::try_new(payload, None)?;
    let schema = reader.schema();
    let batches = reader.collect::<Result<Vec<_>, _>>()?;
    Ok((schema, batches))
}

/// A single request has one durability boundary. If its IPC stream
/// exceeds a record, return the whole export for an ordinary staged commit.
/// A failure between separate appends would leave a retryable prefix.
#[derive(Debug, PartialEq)]
enum Append {
    Empty,
    Synced,
    Commit(Vec<RecordBatch>),
}

#[derive(Debug, PartialEq, Eq)]
pub(super) enum StoreError {
    /// Admission or encoding failed before any log write for this export.
    NotStored(String),
    /// A write, sync, cursor publication or task failed after admission.
    OutcomeUnknown(String),
}

fn acknowledged(record: u64, schema: SchemaRef, batches: Vec<RecordBatch>) -> Acknowledged {
    Acknowledged {
        record,
        schema,
        rows: batches.iter().map(RecordBatch::num_rows).sum(),
        bytes: batches.iter().map(RecordBatch::get_array_memory_size).sum(),
        batches,
        at: tokio::time::Instant::now(),
    }
}

/// How many segments the log in `dir` may hold.
fn max_segments(dir: &Path) -> usize {
    let free = data_accelerator_api::storage::disk_space_bytes(&dir.to_string_lossy())
        .map_or(u64::MAX, |(available, _)| available);
    let fit = free / FREE_SPACE_SHARE / u64::try_from(SEGMENT_BYTES).unwrap_or(u64::MAX);
    usize::try_from(fit)
        .unwrap_or(MAX_SEGMENTS)
        .clamp(2, MAX_SEGMENTS)
}

/// Validate the follower's initial suffix before readiness. Later reads
/// capture the current suffix alongside the checkpoint of their own view.
struct ReplicaReadError {
    status: String,
    /// A damaged acknowledged record can name its file in the query error.
    query: Option<String>,
}

pub(super) async fn read_replica(
    home: data_accelerator_api::IngestLogHome,
    after: u64,
    dataset: String,
) -> Result<(), String> {
    let held = Arc::clone(&home.held);
    let query_dataset = dataset.clone();
    let result: Result<(), ReplicaReadError> = tokio::task::spawn_blocking(move || {
        let options = ingest_wal::Options::default();
        let from = after.checked_add(1).ok_or_else(|| ReplicaReadError {
            status: "ingest log position overflow".to_string(),
            query: None,
        })?;
        let read = if home.recovery_required {
            ingest_wal::Log::snapshot_required
        } else {
            ingest_wal::Log::snapshot
        };
        let records = read(&home.dir, options, from).map_err(|error| match error {
            ingest_wal::Error::Unreadable { path, seq } => {
                let message =
                    runtime_datafusion::error::unreadable_ingest_log_message(&dataset, seq, &path);
                ReplicaReadError {
                    status: message.clone(),
                    query: Some(message),
                }
            }
            error @ ingest_wal::Error::Inconsistent { .. } => ReplicaReadError {
                status: format!("its ingest log could not be read: {error}"),
                query: Some(format!(
                    "{} Cause: {error}",
                    runtime_datafusion::error::unrecovered_ingest_log_message(&dataset)
                )),
            },
            error => ReplicaReadError {
                status: format!("its ingest log could not be read: {error}"),
                query: None,
            },
        })?;
        // Install nothing until the entire snapshot has decoded.
        let records = records
            .into_iter()
            .map(|(id, payload)| {
                decode(&payload)
                    .map(|(_, batches)| (id, RetainedBatches::from_ipc_decoded(batches)))
                    .map_err(|error| ReplicaReadError {
                        status: format!(
                            "record {id} of its ingest log does not hold an export: {error}"
                        ),
                        query: None,
                    })
            })
            .collect::<Result<Vec<_>, _>>()?;
        for (id, batches) in records {
            home.held.hold_replayed(id, batches);
        }
        Ok(())
    })
    .await
    .map_err(|error| format!("opening its ingest log stopped: {error}"))?;
    if let Err(error) = result {
        held.finish_inspection(Some(error.query.unwrap_or_else(|| {
            runtime_datafusion::error::unrecovered_ingest_log_message(&query_dataset)
        })));
        return Err(error.status);
    }
    Ok(())
}

/// The log of `stager`'s dataset, opened and replayed, with the task that commits it started;
/// `None` when the dataset keeps none.
///
/// # Errors
///
/// Returns why the log could not be opened, or why it is not known yet whether the dataset
/// keeps one.
pub(super) async fn attach(
    df: &Arc<DataFusion>,
    stager: &Arc<Stager>,
    signal: OtlpSignal,
) -> Result<Option<Arc<IngestLog>>, String> {
    if !logged(signal) {
        return Ok(None);
    }
    let dataset = stager.name.get();
    let Some((store, home)) = staged_ingest::ingest_log(df, &dataset, signal).await? else {
        return Ok(None);
    };
    if home.follow_after.is_some() {
        return Ok(None);
    }
    let clustered = df.cluster_config.effective_role().is_some();
    if clustered && !tokio::fs::try_exists(&home.dir).await.unwrap_or(true) {
        if home.recovery_required {
            return Err(format!(
                "its acknowledged ingest log directory '{}' is missing; restore it from backup before querying",
                home.dir.display()
            ));
        }
        return Ok(None);
    }
    let position = staged_ingest::store_checkpoint(store.as_ref(), &home.checkpoint).await?;
    let dir = home.dir;
    let required = home.recovery_required;
    let (log, replayed, seen) =
        tokio::task::spawn_blocking(move || open_with_requirement(&dir, position, required))
            .await
            .map_err(|error| format!("opening its ingest log stopped: {error}"))?
            .inspect_err(|cause| {
                if required {
                    let refusal =
                        runtime_datafusion::error::unrecovered_ingest_log_message(&dataset);
                    home.held
                        .finish_inspection(Some(format!("{refusal} Cause: {cause}")));
                }
            })?;
    let found = log.unreadable().cloned();
    let readable = replayed.len();
    // Change the compatibility marker only while holding the directory.
    // Otherwise the preceding owner can clear it after we set it, or we
    // could clear it after a successor has already started accepting writes.
    if clustered && !keeps_left_log(readable, found.is_some()) {
        if let Err(cause) = store.set_ingest_log_open(false).await {
            tracing::debug!(
                "Dataset '{dataset}' still records that its ingest log may hold exports, though it holds none: {cause}"
            );
        }
        home.held.finish_replay(None, 0, None);
        let _ = tokio::task::spawn_blocking(move || drop(log)).await;
        return Ok(None);
    }
    store.set_ingest_log_open(true)
        .await
        .map_err(|cause| {
            format!(
                "its ingest log could not be opened: the dataset could not record that it keeps one: {cause}"
            )
        })?;
    // A previous owner could have published a final batch while we waited
    // for its lock. Reopen at the new position before exposing any rows.
    let current = staged_ingest::store_checkpoint(store.as_ref(), &home.checkpoint).await?;
    if current != position {
        let _ = tokio::task::spawn_blocking(move || drop(log)).await;
        return Err(format!(
            "its ingest log checkpoint changed from {position} to {current} while opening"
        ));
    }
    let query_error = found
        .as_ref()
        .map(|found| unreadable_query_error(&stager.name.to_string(), found));
    if let Some(error) = &query_error {
        df.runtime_status().update_dataset(
            &datafusion::common::TableReference::parse_str(&dataset),
            crate::status::ComponentStatus::error_with_message(error.clone()),
        );
    }
    let mut queue = VecDeque::new();
    for (record, schema, batches) in replayed {
        if found.as_ref().is_none_or(|found| record <= found.seq) {
            queue.push_back(acknowledged(record, schema, batches.as_slice().to_vec()));
        }
        home.held.hold_replayed(record, batches);
    }
    if readable > 0 {
        tracing::debug!(
            "Replaying {readable} acknowledged OpenTelemetry {} of dataset '{}' from its ingest log, after record {position}",
            exports_noun(signal),
            stager.name
        );
    }
    if log.skipped() > 0 {
        tracing::warn!(
            "{}",
            moved_out_warning(&stager.name.to_string(), signal, log.skipped())
        );
    }
    let through = queue.back().map_or(position, |last| last.record);
    let unreadable = found.as_ref().map(|found| {
        let error = unreadable_log_error(&stager.name.to_string(), found);
        tracing::error!("{error}");
        UnreadableLog { error, through }
    });
    let log = Arc::new(IngestLog {
        pending: parking_lot::Mutex::new(Pending {
            next: log.first_new_record(),
            early: BTreeMap::new(),
            queue,
        }),
        log,
        df: Arc::downgrade(df),
        held: home.held,
        changed: Notify::new(),
        closed: CancellationToken::new(),
        refusing: parking_lot::Mutex::new(None),
        unreadable,
        closing: AtomicBool::new(false),
        appends: parking_lot::Mutex::default(),
        signal,
        committer: tokio::sync::Mutex::new(None),
        cached_reads: CachedReads::default(),
        committed: watch::Sender::new(position),
    });
    log.held.log_attached();
    if readable > 0 || found.is_some() || log.log.skipped() > 0 {
        staged_ingest::forget_cached_reads(df, &dataset).await;
    }
    if found.is_none() {
        log.held.finish_replay(None, 0, None);
    }
    let owner = next_slice();
    let committer = Committer {
        df: Arc::clone(df),
        dataset: stager.name.clone(),
        source: home.checkpoint,
        signal,
        stager: Arc::clone(stager),
        log: Arc::clone(&log),
        owner_slice_prefix: format!(
            "otlp-{}-{}-{}-log-{owner}-",
            util::instance_id::instance_id(),
            util::instance_id::process_id().simple(),
            signal.name()
        ),
        generation: owner,
        next_number: 1,
        slice_committed: watch::Sender::new(0),
        position,
        taken: position,
        staging: VecDeque::new(),
        sending: VecDeque::new(),
        files_until_committed: false,
        last_staged: None,
        logged_out_of_order: Arc::new(AtomicBool::new(false)),
        failures: 0,
    };
    if let Some(error) = query_error {
        log.held
            .finish_replay(Some(error), through, Some(&committer.owner_slice_prefix));
    }
    *log.committer.lock().await = Some(df.ingest_runtime().spawn(committer.run()));
    if let Some(found) = found {
        df.ingest_runtime().spawn(reopen_once_acted_on(
            Arc::clone(df),
            Arc::clone(stager),
            signal,
            Reopened {
                log: Arc::downgrade(&log),
                path: found.path,
                seen,
                through,
            },
        ));
    }
    Ok(Some(log))
}

/// A log with a file that cannot be read, to be opened again once that file changes.
struct Reopened {
    log: Weak<IngestLog>,
    /// The file, and its state when the log read it; `None` for no file.
    path: PathBuf,
    seen: Option<FileState>,
    through: u64,
}

/// Waits until the file that could not be read is written again, replaced or gone, then has
/// the dataset open its log again: with the file put right every record is read, and without
/// the file the log goes on from the copy kept of its readable records.
fn reopen_once_acted_on(
    df: Arc<DataFusion>,
    stager: Arc<Stager>,
    signal: OtlpSignal,
    reopened: Reopened,
) -> BoxFuture<'static, ()> {
    Box::pin(async move {
        let Reopened {
            log,
            path,
            seen,
            through,
        } = reopened;
        let log = loop {
            tokio::time::sleep(LOG_RECHECK).await;
            // A closed log or retired stager has no repair work.
            let Some(log) = log.upgrade() else {
                return;
            };
            if log.closing.load(Ordering::Acquire) || stager.stopping.is_cancelled() {
                return;
            }
            let now = match tokio::fs::metadata(&path).await {
                Ok(metadata) => Some(file_state(&metadata)),
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => None,
                Err(_) => continue,
            };
            if now != seen {
                break log;
            }
        };
        // The log is opened again from the dataset's position, so the records before the
        // unreadable one commit first. One log holds the directory at a time, so this one
        // closes before the next opens.
        if !readable_prefix_committed(&log, &stager.stopping, through).await {
            return;
        }
        log.close().await;
        stager.forget_log(log).await;
        while !stager.stopping.is_cancelled() && stager.ingest_log(&df, signal).await.is_err() {
            tokio::time::sleep(LOG_RECHECK).await;
        }
    })
}

async fn readable_prefix_committed(
    log: &IngestLog,
    stopping: &CancellationToken,
    through: u64,
) -> bool {
    let mut committed = log.committed.subscribe();
    let ready = tokio::select! {
        biased;
        () = stopping.cancelled() => false,
        () = log.closed.cancelled() => false,
        result = committed.wait_for(|at| *at >= through) => result.is_ok(),
    };
    ready && !stopping.is_cancelled() && !log.closed.is_cancelled()
}

type Replayed = Vec<(u64, SchemaRef, RetainedBatches)>;

/// Opens the log in `dir` and reads the records past `position` that can be read. When a file
/// of the log cannot be read, also returns the state that file was read in. Blocks on file I/O.
#[cfg(test)]
fn open(
    dir: &Path,
    position: u64,
) -> Result<(ingest_wal::Log, Replayed, Option<FileState>), String> {
    open_with_requirement(dir, position, false)
}

fn open_with_requirement(
    dir: &Path,
    position: u64,
    required: bool,
) -> Result<(ingest_wal::Log, Replayed, Option<FileState>), String> {
    let mut replayed = Replayed::new();
    let mut undecoded: Option<String> = None;
    let options =
        ingest_wal::Options::new(SEGMENT_BYTES, max_segments(dir)).with_recovered_size(|payload| {
            let (schema, batches) = decode(payload).ok()?;
            raw_size(&schema, &batches).ok()
        });
    let mut before = file_states(dir);
    let mut read = |record: u64, payload: &[u8]| match decode(payload) {
        // Measure on this blocking thread. Installation waits for the
        // checkpoint recheck in attach, which runs on a Tokio worker.
        Ok((schema, batches)) => {
            replayed.push((record, schema, RetainedBatches::from_ipc_decoded(batches)));
        }
        Err(error) => {
            undecoded.get_or_insert_with(|| {
                format!("record {record} of its ingest log does not hold an export: {error}")
            });
        }
    };
    let started = std::time::Instant::now();
    let log = loop {
        let opened = if required {
            ingest_wal::Log::open_required(dir, options, position + 1, &mut read)
        } else {
            ingest_wal::Log::open(dir, options, position + 1, &mut read)
        };
        match opened {
            Err(ingest_wal::Error::InUse { .. }) if started.elapsed() < IN_USE_WAIT => {
                std::thread::sleep(IN_USE_RECHECK);
            }
            opened => break opened,
        }
    }
    .map_err(|error| format!("its ingest log could not be opened: {error}"))?;
    if let Some(cause) = undecoded {
        return Err(cause);
    }
    let seen = log
        .unreadable()
        .and_then(|found| before.remove(&found.path));
    Ok((log, replayed, seen))
}

impl IngestLog {
    /// Returns the entire export for a staged commit when it cannot
    /// fit in the log. Otherwise the export is already durable on return.
    ///
    /// # Errors
    ///
    /// Reports a refusal before admission or an unknown outcome after admission.
    pub(super) async fn store(
        self: &Arc<Self>,
        df: &Arc<DataFusion>,
        dataset: &str,
        batches: Vec<RecordBatch>,
    ) -> Result<Option<Vec<RecordBatch>>, StoreError> {
        match self.append(df.ingest_runtime(), batches).await? {
            Append::Empty => return Ok(None),
            Append::Commit(batches) => return Ok(Some(batches)),
            Append::Synced => {}
        }
        self.cached_reads
            .forget_with(|| staged_ingest::forget_cached_reads(df, dataset))
            .await;
        // Admission checked this writer's gate. The directory lock covers
        // sync and replay handoff. A later lease change cannot undo the sync,
        // and asking for a resend would store the same rows a second time.
        Ok(None)
    }

    async fn append(
        self: &Arc<Self>,
        runtime: &tokio::runtime::Handle,
        batches: Vec<RecordBatch>,
    ) -> Result<Append, StoreError> {
        if let Some(cause) = self.refusing.lock().clone() {
            return Err(StoreError::NotStored(cause));
        }
        let Some(schema) = batches.first().map(RecordBatch::schema) else {
            return Ok(Append::Empty);
        };
        let limit = self.log.max_record_bytes();
        let (schema, batches, record) = ipc_work(&self.closed, move || {
            let record = log_record_bytes(&schema, &batches, limit)?
                .map(|bytes| {
                    encode_record(&schema, &batches, bytes).map(|payload| (payload, bytes))
                })
                .transpose()?;
            Ok((schema, batches, record))
        })
        .await?;
        let Some((payload, bytes)) = record else {
            if self.closing.load(Ordering::Acquire) {
                return Err(StoreError::NotStored(RELEASED.to_owned()));
            }
            if let Some(cause) = self.refusing.lock().clone() {
                return Err(StoreError::NotStored(cause));
            }
            return Ok(Append::Commit(batches));
        };
        // Wait in the request's future: if the exporter gives up while an
        // UPDATE holds admission, no detached task may write that export
        // later. A closing log wakes the wait so it can release its directory.
        if self.closing.load(Ordering::Acquire) {
            return Err(StoreError::NotStored(RELEASED.to_string()));
        }
        let acknowledgement = tokio::select! {
            biased;
            () = self.closed.cancelled() => {
                return Err(StoreError::NotStored(RELEASED.to_string()));
            }
            permit = self.held.acknowledgement_permits().acquire_owned() => {
                permit.map_err(|error| StoreError::NotStored(format!(
                    "its acknowledgement gate closed before the export was stored: {error}"
                )))?
            }
        };
        if let Some(cause) = self.refusing.lock().clone() {
            return Err(StoreError::NotStored(cause));
        }
        let log = Arc::clone(self);
        // In a task of its own: an exporter that goes away once its export is on the device
        // must not keep the export from the committer, which takes the records in order.
        let appended = runtime.spawn(async move {
            let _acknowledgement = acknowledgement;
            let ack = {
                let mut appends = log.appends.lock();
                if appends.sealed || log.closing.load(Ordering::Acquire) {
                    return Err(StoreError::NotStored(RELEASED.to_string()));
                }
                // The task may resume after the table has lost its lease,
                // even before the runtime learns of a change of writer.
                log.held
                    .ensure_writes_allowed()
                    .map_err(StoreError::NotStored)?;
                appends.open += 1;
                log.log.append_encoded(payload, bytes)
            };
            let stored = match ack.wait().await {
                Ok(record) => {
                    log.held.hold(record, batches.clone());
                    log.queue(acknowledged(record, schema, batches));
                    Ok(Append::Synced)
                }
                Err(error) => {
                    let cause = format!("its ingest log could not be written: {error}");
                    log.refuse(&cause);
                    if matches!(
                        error,
                        ingest_wal::Error::Closed | ingest_wal::Error::RejectedAfterFailure { .. }
                    ) {
                        Err(StoreError::NotStored(cause))
                    } else {
                        Err(StoreError::OutcomeUnknown(cause))
                    }
                }
            };
            log.appends.lock().open -= 1;
            stored
        });
        appended.await.unwrap_or_else(|error| {
            Err(StoreError::OutcomeUnknown(format!(
                "its append stopped: {error}"
            )))
        })
    }

    fn queue(&self, export: Acknowledged) {
        {
            let mut pending = self.pending.lock();
            let pending = &mut *pending;
            pending.early.insert(export.record, export);
            while let Some(entry) = pending.early.first_entry() {
                if *entry.key() != pending.next {
                    break;
                }
                let export = entry.remove();
                pending.queue.push_back(export);
                pending.next += 1;
            }
        }
        self.changed.notify_waiters();
    }

    /// Whether the log's exports are committed to `df`'s dataset. A process may start a second
    /// runtime over the same dataset once the first is gone.
    pub(super) fn commits_to(&self, df: &DataFusion) -> bool {
        std::ptr::eq(self.df.as_ptr(), df)
    }

    /// Ends the log's committer: it starts no batch and drops unsent staging work.
    /// This returns once sends already underway are answered. Exports not committed
    /// then stay in the log.
    /// Only a successful final sync and completed committer allow the
    /// compatibility marker to be cleared. A successful commit retry can
    /// clear an admission refusal, but cannot repair a failed final sync.
    pub(super) async fn close(&self) -> bool {
        let stopped = self
            .start_close()
            .await
            .unwrap_or(Err(ingest_wal::Error::Closed));
        if let Err(error) = &stopped {
            tracing::debug!("The ingest log could not record its last sync: {error}");
        }
        let mut committer = self.committer.lock().await;
        if let Some(running) = committer.take()
            && let Err(error) = running.await
        {
            tracing::debug!("The ingest log committer stopped: {error}");
            return false;
        }
        stopped.is_ok()
    }

    /// Stop admission even when the shutdown budget leaves no time to join.
    pub(super) fn start_close(&self) -> tokio::sync::oneshot::Receiver<ingest_wal::Result<()>> {
        self.closing.store(true, Ordering::Release);
        self.closed.cancel();
        // No new commits will make room. An append waiting for space holds
        // the log and its directory lock until the writer answers it.
        let stopped = self.log.stop();
        self.changed.notify_waiters();
        stopped
    }

    /// Takes no more exports once the log holds none the dataset has not committed, and
    /// returns whether it did. A log with an export still being appended, one not committed,
    /// or a file that cannot be read stays as it is.
    fn seal_if_committed(&self) -> bool {
        if self.unreadable.is_some() {
            return false;
        }
        let mut appends = self.appends.lock();
        if appends.open > 0 {
            return false;
        }
        let committed = {
            let pending = self.pending.lock();
            pending.early.is_empty() && *self.committed.borrow() >= pending.next.saturating_sub(1)
        };
        appends.sealed = committed;
        committed
    }

    /// After [`Self::close`] at a clean stop: once the log holds no export `dataset` has not
    /// committed, records in the dataset's location that it holds none, so that a build
    /// without the log opens the dataset. Otherwise the location goes on recording that the
    /// log may hold exports, as it does when this cannot be recorded: the next start of this
    /// version commits them and records it at its own stop.
    pub(super) async fn release(&self, dataset: &str) {
        if !self.seal_if_committed() {
            return;
        }
        let Some(df) = self.df.upgrade() else {
            return;
        };
        if let Err(cause) =
            staged_ingest::set_ingest_log_open(&df, dataset, self.signal, false).await
        {
            tracing::debug!(
                "Dataset '{dataset}' still records that its ingest log may hold exports, though it holds none: {cause}"
            );
        }
    }

    /// What every export is refused with while a file of the log cannot be read.
    pub(super) fn unreadable(&self) -> Option<&str> {
        self.unreadable
            .as_ref()
            .map(|unreadable| unreadable.error.as_str())
    }

    fn refuse(&self, cause: &str) {
        self.refusing
            .lock()
            .get_or_insert_with(|| cause.to_string());
    }

    /// Returns once the dataset has committed every export acknowledged before this call, or
    /// at `deadline`: `false` when some are not committed then.
    pub(super) async fn committed_by(&self, deadline: tokio::time::Instant) -> bool {
        let last = if let Some(unreadable) = &self.unreadable {
            unreadable.through
        } else {
            let pending = self.pending.lock();
            let queued = pending.next.saturating_sub(1);
            pending
                .early
                .keys()
                .next_back()
                .map_or(queued, |early| queued.max(*early))
        };
        let mut committed = self.committed.subscribe();
        tokio::time::timeout_at(deadline, committed.wait_for(|through| *through >= last))
            .await
            .is_ok_and(|waited| waited.is_ok())
    }
}

/// How many exports at the front of `queue` make the next batch, with their rows and bytes: as
/// many as share the first one's columns, up to a flush.
fn front_batch(queue: &VecDeque<Acknowledged>) -> (usize, usize, usize) {
    let (mut count, mut rows, mut bytes) = (0, 0, 0);
    let Some(first) = queue.front() else {
        return (0, 0, 0);
    };
    for export in queue {
        let same_columns =
            Arc::ptr_eq(&first.schema, &export.schema) || first.schema == export.schema;
        if count > 0
            && (!same_columns
                || rows + export.rows > FLUSH_ROWS
                || bytes + export.bytes > FLUSH_BYTES)
        {
            break;
        }
        count += 1;
        rows += export.rows;
        bytes += export.bytes;
    }
    (count, rows, bytes)
}

/// Whether the committer starts a batch of `rows` and `bytes` while `open` batches are staged
/// or sent and not answered. The first batch starts with whatever waits. Up to [`DEPTH`] are
/// open at once when the batch is staged as files, and more only once a backlog has built up
/// (`overdue`, or at least [`OPEN_ROWS`] or half of [`FLUSH_BYTES`] wait): a batch that would
/// carry its rows waits for the batches ahead of it, so small exports gather into one commit.
fn starts_batch(
    open: usize,
    rows: usize,
    bytes: usize,
    overdue: bool,
    carried: Option<StagedRowsBound>,
) -> bool {
    if open == 0 {
        return true;
    }
    let carries_rows =
        carried.is_some_and(|bound| rows <= bound.max_rows && bytes <= bound.max_bytes);
    if carries_rows || open >= IN_FLIGHT {
        return false;
    }
    open < DEPTH || overdue || rows >= OPEN_ROWS || 2 * bytes >= FLUSH_BYTES
}

/// The log's records past `after` through `position`, as batch `number` of the committer's
/// slice.
struct Batch {
    number: u64,
    after: u64,
    position: u64,
    exports: Vec<Acknowledged>,
}

struct Staging {
    batch: Batch,
    started: tokio::time::Instant,
    task: JoinHandle<Result<data_accelerator_api::StagedBatch, String>>,
}

struct Sending {
    batch: Batch,
    task: JoinHandle<Outcome>,
}

struct Committer {
    df: Arc<DataFusion>,
    dataset: DatasetName,
    /// The name of the checkpoint the log's batches commit with.
    source: String,
    signal: OtlpSignal,
    stager: Arc<Stager>,
    log: Arc<IngestLog>,
    /// All staged slices from this log open share this prefix, including retries.
    owner_slice_prefix: String,
    generation: u64,
    next_number: u64,
    /// The number of the slice's last batch known committed.
    slice_committed: watch::Sender<u64>,
    /// Every record through here is committed.
    position: u64,
    /// Every record through here is committed or in a batch.
    taken: u64,
    /// Batches being staged, in number order; only the front one is sent.
    staging: VecDeque<Staging>,
    /// Batches sent and not answered, in number order.
    sending: VecDeque<Sending>,
    files_until_committed: bool,
    last_staged: Option<tokio::time::Instant>,
    logged_out_of_order: Arc<AtomicBool>,
    /// Commits that failed since the last one that succeeded.
    failures: u32,
}

async fn front_staged(
    staging: &mut VecDeque<Staging>,
) -> Result<data_accelerator_api::StagedBatch, String> {
    match staging.front_mut() {
        Some(batch) => (&mut batch.task)
            .await
            .unwrap_or_else(|error| Err(format!("its staging stopped: {error}"))),
        None => std::future::pending().await,
    }
}

async fn front_sent(sending: &mut VecDeque<Sending>) -> Outcome {
    match sending.front_mut() {
        Some(batch) => (&mut batch.task)
            .await
            .unwrap_or_else(|error| Outcome::Unknown(format!("its send stopped: {error}"))),
        None => std::future::pending().await,
    }
}

/// How long the committer waits before it stages again after `failures` commits in a row
/// failed.
/// Why a batch answered as committed before its send is staged again: the dataset has not
/// committed the log through the batch's last record, `position`.
fn committed_before_cause(position: u64, stored: &Result<u64, String>) -> String {
    match stored {
        Ok(through) => format!(
            "its writer answered that it had committed, and the dataset has committed its ingest log through record {through}, not {position}"
        ),
        Err(error) => format!(
            "its writer answered that it had committed, and reading how far the dataset has committed its ingest log failed: {error}"
        ),
    }
}

/// On a staging failure the failed batch follows the sends still in flight.
/// On a send failure it precedes them. Restore log order before taking a new
/// batch: its last record becomes the checkpoint for every row in that batch.
fn prepare_retry(exports: &mut Vec<Acknowledged>, committed: u64) {
    exports.retain(|export| export.record > committed);
    exports.sort_unstable_by_key(|export| export.record);
}

fn retry_pause(failures: u32) -> Duration {
    (RESEND_PAUSE * failures).min(MAX_RETRY_PAUSE)
}

/// The warning when a dataset's commits from its ingest log keep failing.
fn commits_failing_warning(signal: OtlpSignal, dataset: &str, cause: &str) -> String {
    format!(
        "Failed to commit acknowledged OpenTelemetry {} of dataset '{dataset}' from its ingest log, so new exports to it are refused until a commit succeeds; the acknowledged exports stay in the log and their commit is retried. Cause: {cause}",
        exports_noun(signal)
    )
}

/// The number of the next staged slice of a log in this process. A dataset answers a batch
/// number it has seen in a slice as committed, so no two committers share a slice.
static NEXT_SLICE: AtomicU64 = AtomicU64::new(0);

fn next_slice() -> u64 {
    NEXT_SLICE.fetch_add(1, Ordering::Relaxed)
}

impl Committer {
    fn slice(&self) -> String {
        format!("{}{}", self.owner_slice_prefix, self.generation)
    }

    fn new_slice(&mut self) {
        self.generation = next_slice();
        self.next_number = 1;
        self.slice_committed = watch::Sender::new(0);
        self.last_staged = None;
    }

    fn open(&self) -> usize {
        self.staging.len() + self.sending.len()
    }

    fn stage_as(&self) -> StageBatchAs {
        if self.files_until_committed {
            StageBatchAs::Files
        } else {
            *FORM
        }
    }

    async fn carried_rows_bound(&self) -> Option<StagedRowsBound> {
        if self.stage_as() == StageBatchAs::Files {
            return None;
        }
        staged_ingest::staged_rows_bound(&self.df, &self.dataset.get(), Some(self.signal)).await
    }

    fn late_at(&self) -> Option<tokio::time::Instant> {
        let after = self.stager.late_after()?;
        let oldest = self.log.pending.lock().queue.front()?.at;
        Some(oldest + after)
    }

    fn take(&mut self, carried: Option<StagedRowsBound>) -> Option<Batch> {
        let late_after = self.stager.late_after();
        let exports: Vec<Acknowledged> = {
            let mut pending = self.log.pending.lock();
            let (count, rows, bytes) = front_batch(&pending.queue);
            let overdue = late_after.is_some_and(|after| {
                pending
                    .queue
                    .front()
                    .is_some_and(|oldest| oldest.at.elapsed() >= after)
            });
            if count == 0 || !starts_batch(self.open(), rows, bytes, overdue, carried) {
                return None;
            }
            pending.queue.drain(..count).collect()
        };
        if rolls_idle_slice(
            self.last_staged,
            self.open() == 0,
            tokio::time::Instant::now(),
        ) {
            self.new_slice();
        }
        let position = exports.last()?.record;
        let batch = Batch {
            number: self.next_number,
            after: self.taken,
            position,
            exports,
        };
        self.next_number += 1;
        self.taken = position;
        Some(batch)
    }

    fn stage(&mut self, batch: Batch) {
        let now = tokio::time::Instant::now();
        let slice = self.slice();
        let number = batch.number;
        let checkpoint = StagedCheckpoint {
            name: self.source.clone(),
            after: batch.after,
            position: batch.position,
        };
        let schema = batch
            .exports
            .first()
            .map(|export| Arc::clone(&export.schema));
        let batches: Vec<RecordBatch> = batch
            .exports
            .iter()
            .flat_map(|export| export.batches.iter().cloned())
            .collect();
        let df = Arc::clone(&self.df);
        let dataset = self.dataset.get();
        let signal = self.signal;
        let stage_as = self.stage_as();
        let stager = Arc::clone(&self.stager);
        let task = tokio::spawn(async move {
            let started = tokio::time::Instant::now();
            let Some(schema) = schema else {
                return Err("the batch held no rows".to_string());
            };
            let data: datafusion::execution::SendableRecordBatchStream =
                Box::pin(RecordBatchStreamAdapter::new(
                    schema,
                    futures::stream::iter(
                        batches
                            .into_iter()
                            .map(Ok::<_, datafusion::error::DataFusionError>),
                    ),
                ));
            let result = tokio::time::timeout(
                STAGE_DEADLINE,
                staged_ingest::stage_as(
                    &df,
                    &dataset,
                    data,
                    &slice,
                    number,
                    stage_as,
                    Some(signal),
                    Some(checkpoint),
                ),
            )
            .await
            .unwrap_or_else(|_| {
                Err(format!(
                    "staging took longer than {}s",
                    STAGE_DEADLINE.as_secs()
                ))
            });
            if result.is_ok() {
                stager.staged_in(started.elapsed());
            }
            result
        });
        self.staging.push_back(Staging {
            batch,
            started: now,
            task,
        });
    }

    /// Sends the front batch, now staged, or stops the batches after it when it was not.
    async fn staged(&mut self, staged: Result<data_accelerator_api::StagedBatch, String>) {
        let Some(Staging { batch, started, .. }) = self.staging.pop_front() else {
            return;
        };
        let staged = match staged {
            Ok(staged) => staged,
            Err(cause) => {
                let cause = format!("staging its rows failed: {cause}");
                self.stage_again(batch, cause, true).await;
                return;
            }
        };
        // Closing leaves this acknowledged batch in the log for the next
        // table instance. Its staged files have not been published.
        if self.log.closing.load(Ordering::Acquire) {
            return;
        }
        self.last_staged = Some(started);
        let slice = self.slice();
        let number = batch.number;
        let form = staged.form;
        tracing::debug!(
            "Staged batch {number} of staged slice '{slice}' of dataset '{}', records {} to {} of its ingest log, {}",
            self.dataset,
            batch.after + 1,
            batch.position,
            match form {
                StagedBatchForm::Rows => "carrying its rows",
                StagedBatchForm::Files => "as data files",
            }
        );
        let df = Arc::clone(&self.df);
        let dataset = self.dataset.clone();
        let signal = self.signal;
        let committed = self.slice_committed.subscribe();
        let out_of_order = Arc::clone(&self.logged_out_of_order);
        let closed = self.log.closed.clone();
        // This count is only for the forwarded-records metric. A counter that
        // cannot represent the batch's count must not refuse its durable data.
        let rows = batch.exports.iter().fold(0_u64, |total, export| {
            total.saturating_add(u64::try_from(export.rows).unwrap_or(u64::MAX))
        });
        let batch_sent = StagedBatch {
            slice,
            number,
            encoded: staged.bytes,
            form,
            rows,
        };
        let task = tokio::spawn(async move {
            send_until_definite(
                df,
                dataset,
                signal,
                batch_sent,
                super::SendControl {
                    deadline: RESEND_DEADLINE,
                    closed: Some(closed),
                    preserve_unknown: false,
                    send_progress: None,
                    #[cfg(test)]
                    retry_observed: None,
                },
                committed,
                &out_of_order,
            )
            .await
        });
        self.sending.push_back(Sending { batch, task });
    }

    /// Takes the answer of the front batch sent: its records are committed and leave the log,
    /// or it and the batches after it are staged again.
    async fn answered(&mut self, outcome: Outcome) {
        let Some(Sending { batch, .. }) = self.sending.pop_front() else {
            return;
        };
        if self.log.closing.load(Ordering::Acquire) {
            // Keep every unresolved record in the log. An in-flight send
            // that answered as committed can advance the dataset checkpoint.
            // The stopped log keeps its segments. The publisher admits a later batch only
            // after its predecessors.
            if matches!(outcome, Outcome::Committed { .. }) {
                self.committed(&batch);
            }
            return;
        }
        match outcome {
            Outcome::Committed { .. } => self.committed(&batch),
            // The log gives up its one copy of the records, so the dataset's position has to
            // say that they are stored: the answer alone does not.
            Outcome::CommittedBefore { .. } => {
                let dataset = self.dataset.get();
                let stored = tokio::select! {
                    () = self.log.closed.cancelled() => return,
                    result = staged_ingest::staged_checkpoint(
                        &self.df,
                        &dataset,
                        self.signal,
                        &self.source,
                    ) => result,
                };
                match stored {
                    Ok(through) if through >= batch.position => self.committed(&batch),
                    Ok(through) => {
                        let cause = committed_before_cause(batch.position, &Ok(through));
                        self.stage_again(batch, cause, true).await;
                    }
                    Err(error) => {
                        let cause = committed_before_cause(batch.position, &Err(error));
                        self.stage_again(batch, cause, true).await;
                    }
                }
            }
            Outcome::StageAgainAsFiles(cause) => {
                self.files_until_committed = true;
                self.stage_again(batch, cause, false).await;
            }
            Outcome::Failed(cause) | Outcome::Unknown(cause) => {
                self.stage_again(batch, cause, true).await;
            }
            Outcome::Stopped => {
                self.stage_again(
                    batch,
                    "its ingest log closed before its writer's outcome was known".to_string(),
                    true,
                )
                .await;
            }
        }
    }

    fn committed(&mut self, batch: &Batch) {
        self.slice_committed.send_replace(batch.number);
        self.files_until_committed = false;
        self.committed_through(batch.position);
    }

    fn committed_through(&mut self, position: u64) {
        self.position = position;
        self.log.log.release_through(position);
        self.log.held.release_through(position);
        self.log.committed.send_replace(position);
        self.failures = 0;
        *self.log.refusing.lock() = None;
    }

    /// Stops every batch after `first`, which did not commit, and puts back in the queue, in
    /// order, the exports the dataset has not committed. A batch that was sent may commit
    /// after this reads the dataset's position: the batch that holds its records again then
    /// follows a position the dataset has left, is refused, and comes back here.
    async fn stage_again(&mut self, first: Batch, cause: String, failed: bool) {
        if self.log.closing.load(Ordering::Acquire) {
            return;
        }
        let mut exports = first.exports;
        for sent in self.sending.drain(..) {
            sent.task.abort();
            exports.extend(sent.batch.exports);
        }
        // A staging task drained for retry finishes on its own; its files are
        // left to the orphan sweep.
        for staging in self.staging.drain(..) {
            exports.extend(staging.batch.exports);
        }
        self.new_slice();
        if self.log.closing.load(Ordering::Acquire) {
            return;
        }
        if failed {
            self.failures += 1;
            tracing::debug!(
                "Batch {} of dataset '{}' from its ingest log, records {} to {}, was not committed ({} in a row): {cause}",
                first.number,
                self.dataset,
                first.after + 1,
                first.position,
                self.failures
            );
            if self.failures == REFUSE_AFTER_FAILURES {
                tracing::warn!(
                    "{}",
                    commits_failing_warning(self.signal, &self.dataset.to_string(), &cause)
                );
            }
            if self.failures >= REFUSE_AFTER_FAILURES {
                self.log.refuse(&format!(
                    "the exports acknowledged before it are not committed yet: {cause}"
                ));
            }
        }
        let committed = loop {
            let dataset = self.dataset.get();
            let checkpoint = tokio::select! {
                () = self.log.closed.cancelled() => return,
                result = staged_ingest::staged_checkpoint(
                    &self.df,
                    &dataset,
                    self.signal,
                    &self.source,
                ) => result,
            };
            match checkpoint {
                Ok(position) => break position,
                // The exports stay in the log, for whoever opens it next.
                Err(_) if self.log.closing.load(Ordering::Acquire) => return,
                Err(error) => {
                    tracing::debug!(
                        "Failed to read how far dataset '{}' has committed its ingest log; reading it again: {error}",
                        self.dataset
                    );
                    tokio::select! {
                        () = tokio::time::sleep(RESEND_PAUSE) => {}
                        () = self.log.closed.cancelled() => return,
                    }
                }
            }
        };
        if committed > self.position {
            self.committed_through(committed);
        }
        prepare_retry(&mut exports, committed);
        self.taken = committed;
        {
            let mut pending = self.log.pending.lock();
            for export in exports.into_iter().rev() {
                pending.queue.push_front(export);
            }
        }
        if failed && self.failures > 0 && !self.log.closing.load(Ordering::Acquire) {
            tokio::select! {
                () = tokio::time::sleep(retry_pause(self.failures)) => {}
                () = self.log.closed.cancelled() => {}
            }
        }
    }

    async fn run(mut self) {
        loop {
            let log = Arc::clone(&self.log);
            let changed = log.changed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            let closing = self.log.closing.load(Ordering::Acquire);
            if closing {
                // Staging cannot have published rows. Its files are left to
                // the orphan sweep, while its exports remain in the log.
                for staging in self.staging.drain(..) {
                    staging.task.abort();
                }
            }
            if closing && self.open() == 0 {
                return;
            }
            let room = !closing && self.open() < IN_FLIGHT;
            let mut late_at = None;
            if room {
                let carried = if self.open() == 0 {
                    None
                } else {
                    tokio::select! {
                        () = self.log.closed.cancelled() => continue,
                        bound = self.carried_rows_bound() => bound,
                    }
                };
                if let Some(batch) = self.take(carried) {
                    self.stage(batch);
                    continue;
                }
                late_at = self.late_at();
            }
            tokio::select! {
                biased;
                outcome = front_sent(&mut self.sending) => self.answered(outcome).await,
                staged = front_staged(&mut self.staging) => self.staged(staged).await,
                () = self.log.closed.cancelled(), if !closing => {}
                () = changed.as_mut(), if room => {}
                () = sleep_until_late(late_at), if late_at.is_some() => {}
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use arrow::array::{ArrayRef, Int64Array, StringArray};
    use arrow::datatypes::{DataType, Field, Schema};

    use super::*;

    #[tokio::test]
    async fn a_log_send_task_that_stops_without_an_answer_has_an_unknown_outcome() {
        let mut sending = VecDeque::from([Sending {
            batch: Batch {
                number: 1,
                after: 0,
                position: 1,
                exports: Vec::new(),
            },
            task: tokio::spawn(async { panic!("injected send task failure") }),
        }]);
        assert!(
            matches!(front_sent(&mut sending).await, Outcome::Unknown(_)),
            "a stopped send may have reached its writer"
        );
    }

    fn schema() -> SchemaRef {
        Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("body", DataType::Utf8, true),
        ]))
    }

    fn batch(schema: &SchemaRef, ids: std::ops::Range<i64>) -> RecordBatch {
        let bodies: StringArray = ids
            .clone()
            .map(|id| (id % 3 != 0).then(|| format!("body {id}")))
            .collect();
        RecordBatch::try_new(
            Arc::clone(schema),
            vec![
                Arc::new(Int64Array::from_iter_values(ids)) as ArrayRef,
                Arc::new(bodies) as ArrayRef,
            ],
        )
        .expect("batch")
    }

    fn ids(batches: &[RecordBatch]) -> Vec<i64> {
        batches
            .iter()
            .flat_map(|batch| {
                batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .expect("ids")
                    .values()
                    .to_vec()
            })
            .collect()
    }

    /// The rows held at each record, in the order they were held.
    #[derive(Debug)]
    struct Held(
        parking_lot::Mutex<Vec<(u64, Vec<i64>)>>,
        Arc<tokio::sync::Semaphore>,
    );

    impl Default for Held {
        fn default() -> Self {
            Self(
                parking_lot::Mutex::default(),
                Arc::new(tokio::sync::Semaphore::new(u32::MAX as usize)),
            )
        }
    }

    impl HeldRows for Held {
        fn ensure_writes_allowed(&self) -> Result<(), String> {
            Ok(())
        }

        fn inspection_error(&self) -> Option<String> {
            None
        }

        fn acknowledgement_permits(&self) -> Arc<tokio::sync::Semaphore> {
            Arc::clone(&self.1)
        }

        fn hold(&self, position: u64, rows: Vec<RecordBatch>) {
            self.0.lock().push((position, ids(&rows)));
        }

        fn hold_replayed(&self, position: u64, rows: RetainedBatches) {
            self.0.lock().push((position, ids(rows.as_slice())));
        }

        fn release_through(&self, position: u64) {
            self.0.lock().retain(|(held, _)| *held > position);
        }

        fn log_attached(&self) {}

        fn finish_inspection(&self, _error: Option<String>) {}

        fn finish_replay(
            &self,
            _error: Option<String>,
            _verified_through: u64,
            _replay_slice: Option<&str>,
        ) {
        }
    }

    fn ingest_log(log: ingest_wal::Log) -> (IngestLog, Arc<Held>) {
        let held = Arc::new(Held::default());
        let log = IngestLog {
            pending: parking_lot::Mutex::new(Pending {
                next: log.first_new_record(),
                early: BTreeMap::new(),
                queue: VecDeque::new(),
            }),
            log,
            df: Weak::new(),
            held: Arc::clone(&held) as Arc<dyn HeldRows>,
            changed: Notify::new(),
            closed: CancellationToken::new(),
            refusing: parking_lot::Mutex::new(None),
            unreadable: None,
            closing: AtomicBool::new(false),
            appends: parking_lot::Mutex::default(),
            signal: OtlpSignal::Logs,
            committer: tokio::sync::Mutex::new(None),
            cached_reads: CachedReads::default(),
            committed: watch::Sender::new(0),
        };
        (log, held)
    }

    #[derive(Debug)]
    struct LeaseEndsAtSync {
        rows: Arc<Held>,
        expired: AtomicBool,
    }

    impl HeldRows for LeaseEndsAtSync {
        fn ensure_writes_allowed(&self) -> Result<(), String> {
            if self.expired.load(Ordering::Acquire) {
                Err("writer lease expired".to_string())
            } else {
                Ok(())
            }
        }

        fn inspection_error(&self) -> Option<String> {
            None
        }

        fn acknowledgement_permits(&self) -> Arc<tokio::sync::Semaphore> {
            self.rows.acknowledgement_permits()
        }

        fn hold(&self, position: u64, rows: Vec<RecordBatch>) {
            self.rows.hold(position, rows);
            self.expired.store(true, Ordering::Release);
        }

        fn hold_replayed(&self, position: u64, rows: RetainedBatches) {
            self.rows.hold_replayed(position, rows);
            self.expired.store(true, Ordering::Release);
        }

        fn release_through(&self, position: u64) {
            self.rows.release_through(position);
        }

        fn log_attached(&self) {}

        fn finish_inspection(&self, _error: Option<String>) {}

        fn finish_replay(
            &self,
            _error: Option<String>,
            _verified_through: u64,
            _replay_slice: Option<&str>,
        ) {
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn an_export_synced_before_lease_expiry_is_acknowledged_once() {
        let dir = tempfile::tempdir().expect("a directory for the ingest log");
        let (wal, _, _) = open(dir.path(), 0).expect("open the ingest log");
        let (mut log, held) = ingest_log(wal);
        let lease = Arc::new(LeaseEndsAtSync {
            rows: Arc::clone(&held),
            expired: AtomicBool::new(false),
        });
        log.held = Arc::<LeaseEndsAtSync>::clone(&lease);
        let log = Arc::new(log);
        let df = Arc::new(
            DataFusion::builder(
                crate::status::RuntimeStatus::new(),
                Arc::new(crate::dataaccelerator::AcceleratorEngineRegistry::default()),
                tokio::runtime::Handle::current(),
            )
            .build(),
        );
        let schema = schema();
        let rows = batch(&schema, 0..20);

        assert_eq!(
            log.store(&df, "otel_logs", vec![rows])
                .await
                .expect("the synced export is acknowledged"),
            None
        );
        assert!(lease.expired.load(Ordering::Acquire));
        assert_eq!(*held.0.lock(), vec![(1, (0..20).collect())]);
        assert_eq!(
            log.append(
                &tokio::runtime::Handle::current(),
                vec![batch(&schema, 20..40)]
            )
            .await,
            Err(StoreError::NotStored("writer lease expired".to_string())),
            "a new export must be refused after the lease expires"
        );
        drop(log);
        let (_, replayed, _) = open(dir.path(), 0).expect("reopen the synced log");
        assert_eq!(replayed.len(), 1);
        assert_eq!(ids(replayed[0].2.as_slice()), (0..20).collect::<Vec<_>>());
    }

    #[test]
    fn the_warning_for_a_moved_out_file_names_the_dataset_the_exports_and_what_is_kept() {
        assert_eq!(
            moved_out_warning("otel_logs", OtlpSignal::Logs, 3),
            "Dataset 'otel_logs' (cayenne) continues without 3 acknowledged OpenTelemetry log exports: the ingest log file that held them was moved out of `ingest-wal`. Those log exports are not stored; every other acknowledged export is. See: https://spiceai.org/docs/components/data-accelerators/cayenne"
        );
        assert_eq!(
            moved_out_warning("spans", OtlpSignal::Traces, 1),
            "Dataset 'spans' (cayenne) continues without 1 acknowledged OpenTelemetry trace export: the ingest log file that held it was moved out of `ingest-wal`. That trace export is not stored; every other acknowledged export is. See: https://spiceai.org/docs/components/data-accelerators/cayenne"
        );
    }

    /// A log takes no export once it is found to hold none that is not committed, and one
    /// with an export not committed stays open.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_log_is_sealed_only_once_every_export_it_took_is_committed() {
        let dir = tempfile::tempdir().expect("a directory");
        let (wal, _, _) = open(dir.path(), 0).expect("open the log");
        let (log, _held) = ingest_log(wal);
        let log = Arc::new(log);
        let schema = schema();
        let runtime = tokio::runtime::Handle::current();

        assert_eq!(
            log.append(&runtime, vec![batch(&schema, 0..3)])
                .await
                .expect("append an export"),
            Append::Synced
        );
        assert!(!log.seal_if_committed(), "its export is not committed");
        assert_eq!(
            log.append(&runtime, vec![batch(&schema, 3..6)])
                .await
                .expect("a log that is not sealed takes an export"),
            Append::Synced
        );

        log.committed.send_replace(2);
        assert!(log.seal_if_committed(), "both exports are committed");
        assert_eq!(
            log.append(&runtime, vec![batch(&schema, 6..9)]).await,
            Err(StoreError::NotStored(RELEASED.to_string()))
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_closed_writer_proves_its_unwritten_export_was_not_stored() {
        let dir = tempfile::tempdir().expect("temporary ingest log");
        let (wal, _, _) = open(dir.path(), 0).expect("open ingest log");
        let (log, _held) = ingest_log(wal);
        let log = Arc::new(log);
        log.log
            .stop()
            .await
            .expect("receive writer stop")
            .expect("stop the writer cleanly");

        let schema = schema();
        assert_eq!(
            log.append(
                &tokio::runtime::Handle::current(),
                vec![batch(&schema, 0..1)]
            )
            .await,
            Err(StoreError::NotStored(
                "its ingest log could not be written: the log is closed".to_string()
            ))
        );
        drop(log);
        assert_eq!(
            ingest_wal::Log::snapshot(dir.path(), ingest_wal::Options::default(), 1)
                .expect("no rows were written"),
            [] as [(u64, Vec<u8>); 0],
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn exports_acknowledged_together_forget_the_cached_results_once() {
        let cached = Arc::new(CachedReads::default());
        let forgets = Arc::new(AtomicU64::new(0));
        let (started, mut first_started) = tokio::sync::mpsc::unbounded_channel();
        let release = Arc::new(tokio::sync::Semaphore::new(0));
        let ask = |cached: &Arc<CachedReads>| {
            let (cached, forgets) = (Arc::clone(cached), Arc::clone(&forgets));
            let (started, release) = (started.clone(), Arc::clone(&release));
            tokio::spawn(async move {
                cached
                    .forget_with(|| async {
                        forgets.fetch_add(1, Ordering::AcqRel);
                        let _ = started.send(());
                        release.acquire().await.expect("open").forget();
                    })
                    .await;
            })
        };
        let first = ask(&cached);
        first_started
            .recv()
            .await
            .expect("the first forgetting began");
        // These ask while the first forgetting runs: it began before they asked, so it does
        // not answer for them, and one more does for all of them.
        let later: Vec<_> = (0..8).map(|_| ask(&cached)).collect();
        while cached.asked.load(Ordering::Acquire) < 9 {
            tokio::task::yield_now().await;
        }
        release.add_permits(9);
        first.await.expect("first");
        for task in later {
            task.await.expect("later");
        }
        assert_eq!(forgets.load(Ordering::Acquire), 2);
    }

    #[test]
    fn an_open_waits_for_the_log_that_was_open_in_its_directory_to_be_let_go_of() {
        let dir = tempfile::tempdir().expect("directory");
        let (held, _, _) = open(dir.path(), 0).expect("open");
        let holder = std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(100));
            drop(held);
        });
        let (log, replayed, _) = open(dir.path(), 0).expect("open once the log is let go of");
        assert_eq!(replayed, Replayed::new());
        assert_eq!(log.first_new_record(), 1);
        holder.join().expect("the holder");
    }

    #[test]
    fn a_batch_answered_as_committed_before_names_how_far_the_dataset_is() {
        assert_eq!(
            committed_before_cause(9, &Ok(6)),
            "its writer answered that it had committed, and the dataset has committed its ingest log through record 6, not 9"
        );
        assert_eq!(
            committed_before_cause(9, &Err("the dataset is not loaded".to_string())),
            "its writer answered that it had committed, and reading how far the dataset has committed its ingest log failed: the dataset is not loaded"
        );
    }

    #[test]
    fn the_error_of_an_unreadable_log_names_the_file_and_what_to_do_with_it() {
        let found = |records| ingest_wal::Unreadable {
            path: PathBuf::from("/data/logs/ingest-wal/000007.seg"),
            seq: 1841,
            records,
        };
        assert_eq!(
            unreadable_log_error("logs", &found(3)),
            "Failed to replay the ingest log of dataset 'logs' (cayenne), so 3 acknowledged exports are not readable and queries and new exports to it are refused. Cause: record 1841 of '/data/logs/ingest-wal/000007.seg' failed its checksum. Restore that file from a backup. Removing it can lose acknowledged exports. See: https://spiceai.org/docs/components/data-accelerators/cayenne"
        );
        assert_eq!(
            unreadable_log_error("logs", &found(1)),
            "Failed to replay the ingest log of dataset 'logs' (cayenne), so 1 acknowledged export is not readable and queries and new exports to it are refused. Cause: record 1841 of '/data/logs/ingest-wal/000007.seg' failed its checksum. Restore that file from a backup. Removing it can lose acknowledged exports. See: https://spiceai.org/docs/components/data-accelerators/cayenne"
        );
        assert_eq!(
            unreadable_query_error("logs", &found(1)),
            "Failed to query dataset 'logs' (cayenne): acknowledged ingest log record 1841 of '/data/logs/ingest-wal/000007.seg' is unreadable, so a complete result cannot be returned. Restore the file from backup; new exports remain unavailable until recovery. See: https://spiceai.org/docs/components/data-accelerators/cayenne"
        );
    }

    /// The offset in `segment` of the frame of record `seq`, each record a write of its own.
    fn frame_of(segment: &[u8], seq: u64) -> usize {
        (4096..segment.len())
            .step_by(4096)
            .find(|at| {
                segment[*at..*at + 8] == seq.to_le_bytes()
                    && segment[*at + 20..*at + 24] == 0u32.to_le_bytes()
            })
            .expect("the record's frame")
    }

    #[test]
    fn a_log_with_an_unreadable_record_reads_the_rest_and_goes_on_once_its_file_is_moved_out() {
        let dir = tempfile::tempdir().expect("a temporary directory");
        let schema = schema();
        {
            let (log, replayed, seen) = open(dir.path(), 0).expect("a new log");
            assert!(replayed.is_empty() && seen.is_none());
            for record in 1..=3i64 {
                let payload = encode(&schema, &[batch(&schema, record * 10..record * 10 + 2)])
                    .expect("encode");
                assert_eq!(
                    log.append(payload).wait_blocking().expect("acknowledged"),
                    u64::try_from(record).expect("record")
                );
            }
        }
        let read = |replayed: &Replayed| -> Vec<(u64, Vec<i64>)> {
            replayed
                .iter()
                .map(|(record, _, batches)| (*record, ids(batches.as_slice())))
                .collect()
        };
        let segment = dir.path().join("000000.seg");
        let mut bytes = std::fs::read(&segment).expect("the segment");
        let payload = frame_of(&bytes, 2) + 40;
        bytes[payload] ^= 0x40;
        std::fs::write(&segment, &bytes).expect("damage the second record");

        let (log, replayed, seen) = open(dir.path(), 0).expect("the log opens to be read");
        assert_eq!(read(&replayed), vec![(1, vec![10, 11]), (3, vec![30, 31])]);
        assert_eq!(
            log.unreadable(),
            Some(&ingest_wal::Unreadable {
                path: segment.clone(),
                seq: 2,
                records: 1,
            })
        );
        assert_eq!(
            seen,
            Some(file_state(
                &std::fs::metadata(&segment).expect("the segment's metadata")
            )),
            "the state the file was read in, which a later write or replacement changes"
        );
        let refused = log
            .append(vec![0])
            .wait_blocking()
            .expect_err("an append to a log with an unreadable file is refused");
        assert_eq!(
            refused.to_string(),
            format!("record 2 of '{}' failed its checksum", segment.display())
        );
        drop(log);

        // Past the record before the unreadable one, as after that record's commit.
        let (log, replayed, _) = open(dir.path(), 1).expect("the log opens to be read");
        assert_eq!(read(&replayed), vec![(3, vec![30, 31])]);
        assert_eq!(log.unreadable().map(|found| found.records), Some(1));
        drop(log);

        std::fs::rename(&segment, dir.path().join("000000.seg.unreadable")).expect("move it out");
        let (log, replayed, seen) = open(dir.path(), 1).expect("the log goes on without the file");
        assert_eq!(read(&replayed), vec![(3, vec![30, 31])]);
        assert_eq!((log.unreadable(), log.skipped(), seen), (None, 1, None));
        let payload = encode(&schema, &[batch(&schema, 40..42)]).expect("encode");
        assert_eq!(
            log.append(payload).wait_blocking().expect("acknowledged"),
            4
        );
        drop(log);
        let (_, replayed, _) = open(dir.path(), 1).expect("reopen");
        assert_eq!(read(&replayed), vec![(3, vec![30, 31]), (4, vec![40, 41])]);
    }

    fn export(record: u64, schema: &SchemaRef, rows: usize) -> Acknowledged {
        let rows = i64::try_from(rows).expect("rows");
        acknowledged(record, Arc::clone(schema), vec![batch(schema, 0..rows)])
    }

    #[test]
    fn cancelling_queued_ipc_work_drops_its_batches_before_the_worker_runs() {
        let pool = rayon::ThreadPoolBuilder::new()
            .num_threads(1)
            .build()
            .expect("one worker");
        pool.install(|| {
            // Keep the only worker occupied through cancellation.
            for close in [false, true] {
                let token = CancellationToken::new();
                let batches = Arc::new(vec![batch(&schema(), 0..64)]);
                let input = Arc::downgrade(&batches);
                let mut request = Box::pin(ipc_work(&token, move || Ok(batches)));
                let mut context = std::task::Context::from_waker(std::task::Waker::noop());
                assert!(request.as_mut().poll(&mut context).is_pending());
                assert_eq!(input.strong_count(), 1);
                if close {
                    token.cancel();
                    assert_eq!(
                        request.as_mut().poll(&mut context),
                        std::task::Poll::Ready(Err(StoreError::NotStored(RELEASED.to_owned())))
                    );
                }
                drop(request);
                assert_eq!(input.strong_count(), 0);
            }
        });
    }

    #[test]
    fn an_ipc_stream_that_does_not_shrink_keeps_its_original_bytes() {
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Int64Array::from(vec![42]))],
        )
        .expect("one number");
        let mut raw = StreamWriter::try_new(Vec::new(), &schema).expect("raw writer");
        raw.write(&batch).expect("raw batch");
        let raw = raw.into_inner().expect("reference bytes");
        let options = IpcWriteOptions::default()
            .try_with_compression(Some(CompressionType::LZ4_FRAME))
            .expect("compression enabled");
        let mut compressed = StreamWriter::try_new_with_options(Vec::new(), &schema, options)
            .expect("compressed writer");
        compressed.write(&batch).expect("compressed batch");
        let compressed = compressed.into_inner().expect("reference compressed bytes");
        assert_ne!(compressed, raw);
        assert!(compressed.len() >= raw.len());
        let inputs = std::slice::from_ref(&batch);
        let bytes = log_record_bytes(&schema, inputs, raw.len())
            .expect("exact fit")
            .expect("record");
        assert_eq!(bytes, raw.len());
        assert_eq!(encode_record(&schema, inputs, bytes).expect("encode"), raw);
    }

    #[tokio::test]
    async fn the_log_replays_mixed_raw_and_compressed_exports_in_order() {
        let schema = schema();
        let first = vec![batch(&schema, 0..5)];
        let second = vec![batch(&schema, 5..2048), batch(&schema, 2048..4096)];
        let mut reference = StreamWriter::try_new(Vec::new(), &schema).expect("reference writer");
        for batch in &second {
            reference.write(batch).expect("reference batch");
        }
        let raw = reference.into_inner().expect("uncompressed IPC");
        assert_eq!(
            log_record_bytes(&schema, &second, raw.len() - 1).expect("size"),
            None
        );
        let dir = tempfile::tempdir().expect("log directory");
        let (wal, _, _) = open(dir.path(), 0).expect("open");
        let old = encode(&schema, &first).expect("raw stream");
        assert_eq!(wal.append(old.clone()).wait().await.expect("raw export"), 1);
        drop(wal);
        let (wal, previous, _) = open(dir.path(), 0).expect("reopen raw log");
        let exports = |rows: Replayed| {
            rows.into_iter()
                .map(|(record, schema, batches)| (record, schema, batches.into_parts().0))
                .collect::<Vec<_>>()
        };
        assert_eq!(exports(previous), [(1, Arc::clone(&schema), first.clone())]);
        let (log, held) = ingest_log(wal);
        let log = Arc::new(log);
        assert_eq!(
            log.append(&tokio::runtime::Handle::current(), second.clone())
                .await,
            Ok(Append::Synced)
        );
        assert_eq!(*held.0.lock(), vec![(2, (5..4096).collect())]);
        drop(log);
        let bytes =
            ingest_wal::Log::snapshot_required(dir.path(), ingest_wal::Options::default(), 1)
                .expect("replica");
        assert_eq!(bytes.len(), 2);
        assert_eq!(bytes[0], (1, old));
        assert_eq!(bytes[1].0, 2);
        assert!(bytes[1].1.len() < raw.len());
        let (_wal, replay, _) = open(dir.path(), 0).expect("writer replay");
        assert_eq!(
            exports(replay),
            vec![(1, Arc::clone(&schema), first), (2, schema, second)]
        );
    }

    #[test]
    fn an_export_reads_back_from_its_record_as_it_was_written() {
        let schema = schema();
        let batches = vec![batch(&schema, 0..5), batch(&schema, 5..6)];
        let payload = encode(&schema, &batches).expect("encode");
        let (read_schema, read) = decode(&payload).expect("decode");
        assert_eq!(read_schema, schema);
        assert_eq!(read, batches, "rows, nulls and batch boundaries");
        let cut = decode(&payload[..payload.len() / 2]).expect_err("half a record does not decode");
        assert!(matches!(cut, ArrowError::IoError(..)), "{cut:?}");
    }

    #[tokio::test]
    async fn an_oversized_export_reaches_the_commit_path_intact_without_a_logged_prefix() {
        let dir = tempfile::tempdir().expect("temporary directory");
        let options = ingest_wal::Options::new(8192, 2);
        let wal = ingest_wal::Log::open(dir.path(), options, 1, &mut |_, _| {}).expect("writer");
        let (log, held) = ingest_log(wal);
        let log = Arc::new(log);
        let schema = schema();
        let runtime = tokio::runtime::Handle::current();
        let batches = vec![batch(&schema, 0..400), batch(&schema, 400..1000)];
        assert_eq!(
            log.append(&runtime, batches.clone())
                .await
                .expect("stage the export"),
            Append::Commit(batches)
        );
        assert_eq!(*held.0.lock(), Vec::<(u64, Vec<i64>)>::new());
        assert_eq!(
            log.append(&runtime, vec![batch(&schema, 1000..1001)])
                .await
                .expect("sync"),
            Append::Synced
        );
        assert_eq!(*held.0.lock(), vec![(1, vec![1000])]);
        drop(log);
        let mut replayed = Vec::new();
        let _writer = ingest_wal::Log::open(dir.path(), options, 1, &mut |id, bytes| {
            let (_, rows) = decode(bytes).expect("decode");
            replayed.push((id, ids(&rows)));
        })
        .expect("reopen");
        assert_eq!(replayed, vec![(1, vec![1000])]);
    }

    #[test]
    fn a_retry_cannot_checkpoint_past_an_earlier_send() {
        let schema = schema();
        for records in [[3, 1, 2, 4], [1, 2, 3, 4]] {
            for committed in 0..=4 {
                let mut exports: Vec<_> = records
                    .into_iter()
                    .map(|record| export(record, &schema, 1))
                    .collect();
                prepare_retry(&mut exports, committed);
                let mut queue = VecDeque::from(exports);
                // Force each batch to end after one record, so a reordered
                // suffix cannot hide behind a correct final checkpoint.
                for entry in &mut queue {
                    entry.bytes = FLUSH_BYTES;
                }
                for expected in committed + 1..=4 {
                    assert_eq!(front_batch(&queue), (1, 1, FLUSH_BYTES));
                    assert_eq!(queue.pop_front().expect("retry").record, expected);
                }
                assert!(queue.is_empty());
            }
        }
    }

    #[test]
    fn a_batch_takes_exports_up_to_a_flush_and_stops_where_the_columns_change() {
        let schema = schema();
        let other = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        let mut queue = VecDeque::new();
        assert_eq!(front_batch(&queue), (0, 0, 0));
        queue.push_back(export(1, &schema, 10));
        // Equal columns under another allocation, as a replayed export has.
        queue.push_back(export(2, &self::schema(), 20));
        queue.push_back(Acknowledged {
            record: 3,
            schema: Arc::clone(&other),
            batches: Vec::new(),
            rows: 5,
            bytes: 40,
            at: tokio::time::Instant::now(),
        });
        queue.push_back(export(4, &schema, 1));
        let bytes = queue[0].bytes + queue[1].bytes;
        assert_eq!(front_batch(&queue), (2, 30, bytes));

        let mut queue: VecDeque<Acknowledged> = VecDeque::new();
        for record in 1..=3 {
            queue.push_back(Acknowledged {
                record,
                schema: Arc::clone(&schema),
                batches: Vec::new(),
                rows: FLUSH_ROWS / 2,
                bytes: 8,
                at: tokio::time::Instant::now(),
            });
        }
        assert_eq!(
            front_batch(&queue),
            (2, FLUSH_ROWS, 16),
            "rows up to a flush"
        );
        queue[0].rows = FLUSH_ROWS + 1;
        assert_eq!(
            front_batch(&queue),
            (1, FLUSH_ROWS + 1, 8),
            "an export past a flush goes alone"
        );
        queue[0].rows = 1;
        queue[0].bytes = FLUSH_BYTES;
        assert_eq!(
            front_batch(&queue),
            (1, 1, FLUSH_BYTES),
            "bytes up to a flush"
        );
    }

    #[test]
    fn the_committer_opens_more_batches_only_for_a_backlog() {
        let small = Some(StagedRowsBound {
            max_rows: 100,
            max_bytes: 1000,
        });
        assert!(
            starts_batch(0, 1, 1, false, small),
            "the first batch takes what waits"
        );
        assert!(
            !starts_batch(1, 100, 1000, true, small),
            "a batch that would carry its rows waits for the batch ahead of it"
        );
        assert!(starts_batch(1, 101, 1000, false, small));
        assert!(starts_batch(DEPTH - 1, 101, 1, false, None));
        assert!(
            !starts_batch(DEPTH, 101, 1, false, None),
            "past the depth, only for a backlog"
        );
        assert!(starts_batch(DEPTH, OPEN_ROWS, 1, false, None));
        assert!(starts_batch(DEPTH, 1, FLUSH_BYTES / 2, false, None));
        assert!(
            starts_batch(DEPTH, 1, 1, true, None),
            "or once an export is late"
        );
        assert!(
            !starts_batch(IN_FLIGHT, FLUSH_ROWS, FLUSH_BYTES, true, None),
            "never past the dataset's bound on open batches"
        );
    }

    #[test]
    fn a_failed_commit_is_retried_after_a_pause_that_grows_to_a_bound() {
        assert_eq!(retry_pause(1), RESEND_PAUSE);
        assert_eq!(retry_pause(3), 3 * RESEND_PAUSE);
        assert_eq!(retry_pause(1000), MAX_RETRY_PAUSE);
    }

    #[test]
    fn the_warning_for_failing_commits_names_the_dataset_the_effect_and_the_cause() {
        assert_eq!(
            commits_failing_warning(
                OtlpSignal::Logs,
                "logs",
                "its writer refused it: no space left on device"
            ),
            "Failed to commit acknowledged OpenTelemetry log exports of dataset 'logs' from its ingest log, so new exports to it are refused until a commit succeeds; the acknowledged exports stay in the log and their commit is retried. Cause: its writer refused it: no space left on device"
        );
    }

    #[test]
    fn exports_reach_the_queue_in_record_order_however_their_acknowledgements_are_handled() {
        let dir = tempfile::tempdir().expect("directory");
        let (log, replayed, _) = open(dir.path(), 0).expect("open");
        assert_eq!(replayed, Replayed::new());
        let (log, _) = ingest_log(log);
        let schema = schema();
        let queued = |log: &IngestLog| -> Vec<u64> {
            log.pending
                .lock()
                .queue
                .iter()
                .map(|export| export.record)
                .collect()
        };
        log.queue(export(3, &schema, 1));
        log.queue(export(2, &schema, 1));
        assert_eq!(
            queued(&log),
            Vec::<u64>::new(),
            "record 1 is not acknowledged yet"
        );
        log.queue(export(1, &schema, 1));
        assert_eq!(queued(&log), vec![1, 2, 3]);
        log.queue(export(4, &schema, 1));
        assert_eq!(queued(&log), vec![1, 2, 3, 4]);
    }

    #[tokio::test]
    async fn a_reopened_log_gives_back_the_exports_past_the_committed_position() {
        let dir = tempfile::tempdir().expect("directory");
        let schema = schema();
        let runtime = tokio::runtime::Handle::current();
        {
            let (log, replayed, _) = open(dir.path(), 0).expect("open");
            assert_eq!(replayed, Replayed::new());
            let (log, held) = ingest_log(log);
            let log = Arc::new(log);
            for start in [0, 10, 20] {
                assert_eq!(
                    log.append(&runtime, vec![batch(&schema, start..start + 10)])
                        .await
                        .expect("acknowledged"),
                    Append::Synced
                );
            }
            assert_eq!(
                log.append(&runtime, Vec::new())
                    .await
                    .expect("an export of no rows"),
                Append::Empty
            );
            assert_eq!(
                *held.0.lock(),
                vec![
                    (1, (0..10).collect::<Vec<_>>()),
                    (2, (10..20).collect()),
                    (3, (20..30).collect())
                ],
                "each acknowledged export's rows are held for queries at its record"
            );
            let queued: Vec<(u64, usize)> = log
                .pending
                .lock()
                .queue
                .iter()
                .map(|export| (export.record, export.rows))
                .collect();
            assert_eq!(queued, vec![(1, 10), (2, 10), (3, 10)]);
            log.refuse("the exports acknowledged before it are not committed yet: no space");
            assert_eq!(
                log.append(&runtime, vec![batch(&schema, 30..40)])
                    .await
                    .expect_err("refused"),
                StoreError::NotStored(
                    "the exports acknowledged before it are not committed yet: no space"
                        .to_string()
                )
            );
        }
        // The dataset committed record 1: the log gives back the two after it.
        let (log, replayed, _) = open(dir.path(), 1).expect("reopen");
        assert_eq!(log.first_new_record(), 4);
        let replayed: Vec<(u64, Vec<i64>)> = replayed
            .iter()
            .map(|(record, read_schema, batches)| {
                assert_eq!(read_schema, &schema);
                (*record, ids(batches.as_slice()))
            })
            .collect();
        assert_eq!(
            replayed,
            vec![(2, (10..20).collect()), (3, (20..30).collect())]
        );
    }

    #[tokio::test]
    async fn closing_a_log_releases_a_repair_waiting_for_its_readable_prefix() {
        let dir = tempfile::tempdir().expect("ingest log directory");
        let (wal, replayed, unreadable) = open(dir.path(), 0).expect("open ingest log");
        assert_eq!(replayed.len(), 0);
        assert!(unreadable.is_none());
        let (log, _held) = ingest_log(wal);
        let log = Arc::new(log);
        let weak = Arc::downgrade(&log);
        let waiting_log = Arc::clone(&log);
        let stopping = CancellationToken::new();
        let waiting =
            tokio::spawn(
                async move { readable_prefix_committed(&waiting_log, &stopping, 1).await },
            );
        tokio::task::yield_now().await;
        assert!(!waiting.is_finished(), "record 1 has not committed");
        assert!(
            log.close().await,
            "the log closes with no committer running"
        );
        assert!(
            !tokio::time::timeout(Duration::from_secs(1), waiting)
                .await
                .expect("closing releases the repair waiter")
                .expect("the repair waiter finishes"),
            "a closed log cannot continue its repair"
        );
        drop(log);
        assert!(weak.upgrade().is_none(), "repair released the closed log");
    }
}
