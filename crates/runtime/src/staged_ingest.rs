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

//! Staged ingest between instances that share an acceleration: any instance
//! writes a batch of rows as data files in the dataset's location (it
//! *stages* the batch), and sends the batch's declaration, never its rows, to
//! the one instance that publishes (writes) the dataset, which commits it.
//!
//! The channel is the `Publish` RPC of the internal
//! `PublisherService`, whose request and reply are the
//! `PublishRequest` and `PublishReply` messages of
//! `runtime-proto`. With `runtime.params.cayenne_vnext: enabled`, a server
//! that shares `runtime.state.location` serves it on its internal port
//! (`--node-bind-address`), never a public one ([`serves_publisher`]): over
//! cluster mTLS, which admits only a client the cluster CA signed, or in
//! plaintext under `--allow-insecure-connections` without it. The publisher
//! is the instance the dataset's writer lease names, reached at the internal
//! address that lease names ([`util::instance_id::endpoint_of`];
//! [`internal_endpoint`] is what this instance names, `https` when it serves
//! mTLS). Both ends use cluster mTLS or neither does: a stager with mTLS never
//! sends a batch in plaintext, and one without it cannot reach a publisher
//! that serves mTLS. Without either, this instance commits only the batches
//! it publishes itself.
//!
//! Every send ends one of three ways: a definite outcome from the publisher
//! (committed, already committed, refused, out of order: its slice has not
//! committed the batch before it yet, or a conflict: the dataset changed after
//! the batch was staged, so its rows are staged again), *not sent* (nothing reached a
//! publisher, so sending again is safe), or *outcome unknown* (the batch may
//! have committed). A batch commits at most once whatever is resent: its
//! slice and number are recorded with its files, so a resend after an unknown
//! outcome is answered as already committed.
//!
//! A dataset whose acceleration takes no staged batches (one with a primary
//! key, for example) has its rows sent to the publisher instead, as Arrow IPC
//! ([`append_elsewhere`]), and the publisher writes them as it writes its own
//! appends. Such an append has no slice: one whose outcome is unknown may
//! have committed, and sending its rows again stores them twice unless the
//! dataset's primary key drops them.

pub(crate) mod merges;

use std::collections::HashMap;
use std::sync::{Arc, LazyLock};
use std::time::Duration;

use arrow::array::{
    Array, ArrayRef, AsArray, GenericByteViewArray, GenericByteViewBuilder, RecordBatch,
    UInt32Array,
};
use arrow::buffer::Buffer;
use arrow::datatypes::{ByteViewType, SchemaRef};
use arrow::error::ArrowError;
use arrow_ipc::reader::StreamReader;
use arrow_ipc::writer::StreamWriter;
use cache::Caching;
use data_accelerator_api::{
    AcceleratedStore, IngestLogHome, PublishOutcome, StageBatchAs, StagedBatch, StagedCheckpoint,
    StagedRowsBound,
};
use datafusion::common::TableReference;
use opentelemetry::metrics::{Counter, Histogram};
use opentelemetry::{KeyValue, global};
use runtime_proto::{
    PublishAlreadyCommitted, PublishCommitted, PublishConflict, PublishNotPublisher,
    PublishOutOfOrder, PublishRefused, PublishReply, PublishRequest, TakeMergeReply,
    TakeMergeRequest, publish_reply::Outcome as ReplyOutcome, publish_request::Change,
    publisher_service_client::PublisherServiceClient, publisher_service_server::PublisherService,
};
use runtime_request_context::{AsyncMarker, RequestContext};
use snafu::prelude::*;
use tonic::Status;

use crate::accelerated::{
    AcceleratedTable,
    write::{CayenneWriteTarget, dual_write::extract_cayenne_write_target},
};
use crate::cluster::ResolvedClusterConfig;
use crate::config::Role;
use crate::datafusion::{DataFusion, request_context_extension::get_current_datafusion};
use crate::dataupdate::{DataUpdate, UpdateType};
use crate::otlp_datasets::OtlpSignal;

/// The RPC that sends a staged batch to its dataset's publisher.
const RPC: &str = "Publish";

/// The wire format of [`RPC`]'s request and reply this build writes and
/// reads.
const FORMAT: u32 = 1;

/// The format of a request whose batch holds one OpenTelemetry signal's
/// records (`PublishRequest.signal`), which the publisher commits only while
/// the dataset stores that signal. A publisher that reads only [`FORMAT`]
/// refuses it before committing anything, rather than commit it unchecked.
const SIGNAL_FORMAT: u32 = 2;

const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);

/// How long a send waits for the publisher's answer once the batch is sent:
/// past it the outcome is unknown.
const ANSWER_TIMEOUT: Duration = Duration::from_secs(120);

/// A staged batch's request is its declaration, with its rows only for a
/// small batch that carries them, of at most [`MAX_STAGED_ROWS_BYTES`]; an
/// inline append's rows go in requests of at most [`MAX_INLINE_ROWS_BYTES`].
const MAX_MESSAGE_BYTES: usize = 64 * 1024 * 1024;

/// The most bytes of Arrow IPC one inline append request carries
/// ([`append_elsewhere`]), well within [`MAX_MESSAGE_BYTES`].
const MAX_INLINE_ROWS_BYTES: usize = 32 * 1024 * 1024;

/// The most bytes one record of an inline append takes, which leaves the rest
/// of [`MAX_MESSAGE_BYTES`] to the request's other fields.
const MAX_INLINE_RECORD_BYTES: usize = MAX_MESSAGE_BYTES - 1024 * 1024;

/// The most bytes of rows a staged batch carries in its request
/// ([`stage_as`]), as stored by its engine: a batch with more is staged as
/// data files, so every staged batch fits one request, well within
/// [`MAX_MESSAGE_BYTES`].
const MAX_STAGED_ROWS_BYTES: usize = MAX_INLINE_ROWS_BYTES;

/// What the publisher did with a batch sent to it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Sent {
    /// The batch committed now, adding `rows`.
    Committed { rows: u64 },
    /// The dataset already held the batch; nothing was added.
    AlreadyCommitted { position: u64 },
    /// The batch was not committed, and sending it again as it is does not
    /// commit it.
    Refused { reason: String },
    /// The batch was not committed, as its slice has committed only through
    /// batch `position`, short of the batch before it. Sent again once its
    /// predecessors have committed, it commits.
    OutOfOrder { position: u64, reason: String },
    /// The batch was not committed, as the dataset changed after it was
    /// staged in a way it does not fit. Staged again from its rows, it may
    /// commit.
    Conflict { reason: String },
}

/// A publisher's answer to a batch sent to it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Answer {
    /// What the publisher did with the batch.
    pub sent: Sent,
    /// Whether the publisher, on another instance, said that its table takes
    /// no batch that carries its rows for now
    /// ([`AcceleratedStore::staged_rows_bound`] is `None` there): its write
    /// buffer is behind its flushes, or it keeps no rows inline. A stager on
    /// another instance cannot see that table, so it goes by this: it stages
    /// its batches as data files until an answer says otherwise. `false`
    /// from a publisher that does not report it, and for a batch committed
    /// on this instance, whose stager reads the table itself.
    pub publisher_takes_no_rows: bool,
    /// Whether another instance gave the answer.
    pub forwarded: bool,
}

impl Answer {
    /// `sent`, from a publisher that said nothing of the rows it takes.
    fn of(sent: Sent) -> Self {
        Self {
            sent,
            publisher_takes_no_rows: false,
            forwarded: false,
        }
    }
}

#[derive(Debug, Snafu)]
pub enum Error {
    /// Nothing reached a publisher: the batch did not commit, and may be sent
    /// again.
    #[snafu(display(
        "Failed to send a staged batch of dataset '{dataset}' to the instance that writes it, so it was not committed: {cause}. Send it again"
    ))]
    NotSent { dataset: String, cause: String },

    /// The batch reached the publisher and no definite answer came back: it
    /// may have committed. Sending it again commits it at most once.
    #[snafu(display(
        "The outcome of a staged batch of dataset '{dataset}' sent to the instance that writes it is unknown: {cause}. Send it again; a batch that committed is not committed twice"
    ))]
    OutcomeUnknown { dataset: String, cause: String },

    /// The writer stopped writing the dataset while it stored the rows of an
    /// append, which may have committed. The dataset keeps one row per primary
    /// key, so they may be sent again ([`AppendAgain`]).
    #[snafu(display(
        "The outcome of rows of dataset '{dataset}' sent to the instance that writes it is unknown: {cause}. Send them again; the dataset keeps one row per primary key"
    ))]
    WriterChanged { dataset: String, cause: String },

    /// Another instance writes the dataset, and this instance has neither
    /// cluster mTLS nor the insecure opt-in for the cluster channel. Nothing
    /// was sent.
    #[snafu(display(
        "Failed to send a staged batch of dataset '{dataset}' to instance '{writer}', which writes it, so it was not committed: this instance sends batches to other instances only over the cluster channel, which needs cluster mTLS (the `--node-mtls-*` flags, with certificates from `spice cluster tls init`) on every instance, or `--allow-insecure-connections` on every instance on a trusted network."
    ))]
    ClusterChannelRequired { dataset: String, writer: String },
}

pub type Result<T, E = Error> = std::result::Result<T, E>;

/// The engine handle that stages and commits `dataset`'s batches on this
/// instance, or the status to answer a request for it with. With `signal`,
/// the batches hold that OpenTelemetry signal's records, and a dataset that
/// does not store it ([`crate::otlp_datasets::connector_store`]) is
/// [`StoreLookup::Replaced`].
async fn staging_store(
    df: &DataFusion,
    dataset: &str,
    signal: Option<OtlpSignal>,
) -> std::result::Result<Arc<dyn AcceleratedStore>, StoreLookup> {
    df.refuse_read_replica_write(&TableReference::parse_str(dataset))
        .map_err(|error| StoreLookup::Unsupported(error.to_string()))?;
    let provider = df
        .get_accelerated_table_provider(dataset)
        .await
        .map_err(|error| StoreLookup::NotLoaded(error.to_string()))?;
    if let Some(signal) = signal
        && crate::otlp_datasets::connector_store(&provider)
            .is_none_or(|store| store.signal != signal)
    {
        return Err(StoreLookup::Replaced(replaced_reason(dataset, signal)));
    }
    let accelerated = spice_table::find_layer::<AcceleratedTable>(
        provider.as_ref(),
        spice_table::LayerWalk::Read,
    )
    .ok_or_else(|| StoreLookup::NotLoaded(format!("dataset '{dataset}' is not accelerated")))?;
    match extract_cayenne_write_target(&accelerated.get_accelerator()) {
        Some(CayenneWriteTarget::Staged(store)) => Ok(store),
        _ => Err(StoreLookup::Unsupported(format!(
            "dataset '{dataset}' is not accelerated by a table that commits staged batches"
        ))),
    }
}

/// Forgets the query results and plans cached from `dataset` once a staged
/// batch of it commits here, as a direct write does, so a query after the
/// commit sees its rows. A batch answered as already committed forgets them
/// too: its first commit may still be forgetting them when the resend is
/// answered. A write acknowledged at the dataset's ingest log forgets them at
/// its acknowledgement, from when queries read its rows.
pub(crate) async fn forget_cached_reads(df: &DataFusion, dataset: &str) {
    let table = TableReference::parse_str(dataset);
    forget_cached_reads_in(&df.caching(), table).await;
}

async fn forget_cached_reads_in(caching: &Arc<Caching>, table: TableReference) {
    if let Err(error) = caching.invalidate_for_table(table.clone()).await {
        tracing::warn!(
            "Failed to forget the query results cached from dataset '{table}' after a staged batch of it committed, so a repeated query may answer without the batch's rows until its cached result expires. Cause: {error}"
        );
    }
}

/// Whether `dataset`'s acceleration takes staged batches
/// ([`AcceleratedStore::stages_batches`]), so its writes can go through
/// [`stage`] and [`send`]. A dataset not loaded here yet counts as one that
/// does: staging it then fails as retryable until it loads, rather than its
/// write going another way meanwhile.
pub(crate) async fn commits_staged_batches(df: &DataFusion, dataset: &str) -> bool {
    match staging_store(df, dataset, None).await {
        Ok(store) => store.stages_batches(),
        Err(StoreLookup::NotLoaded(_) | StoreLookup::Replaced(_)) => true,
        Err(StoreLookup::Unsupported(_)) => false,
    }
}

enum StoreLookup {
    /// The dataset is not (yet) loaded here: it may be once it is.
    NotLoaded(String),
    /// The dataset's acceleration cannot commit staged batches.
    Unsupported(String),
    /// The dataset no longer stores the OpenTelemetry signal whose records
    /// the batch holds: an edit changed what it stores since they were routed.
    Replaced(String),
}

/// Why a change holding `signal`'s records is not committed into `dataset`.
fn replaced_reason(dataset: &str, signal: OtlpSignal) -> String {
    format!(
        "dataset '{dataset}' no longer stores OpenTelemetry {}, so the records routed to it before its definition changed are not committed into it; retry them",
        signal.name()
    )
}

/// The OpenTelemetry signal a [`PublishRequest`] says its change holds, or
/// `None` for other rows.
///
/// # Errors
///
/// The status refusing a request that names a signal this instance does not
/// know, which it cannot check its dataset against.
fn request_signal(request: &PublishRequest) -> std::result::Result<Option<OtlpSignal>, Status> {
    // Only a format 2 request holds a signal's records, and it always names the signal.
    if (request.format == SIGNAL_FORMAT) == request.signal.is_empty() {
        return Err(Status::invalid_argument(format!(
            "{RPC} request for dataset '{}' is format {} but {} OpenTelemetry signal; finish upgrading every instance",
            request.dataset,
            request.format,
            if request.signal.is_empty() {
                "names no"
            } else {
                "names an"
            }
        )));
    }
    if request.signal.is_empty() {
        return Ok(None);
    }
    OtlpSignal::from_path(&request.signal)
        .map(Some)
        .ok_or_else(|| {
            Status::invalid_argument(format!(
                "{RPC} request for dataset '{}' holds records of OpenTelemetry signal '{}', which this instance does not know; finish upgrading every instance",
                request.dataset, request.signal
            ))
        })
}

/// `PublisherService`: commits the batches other instances staged for the
/// datasets this instance publishes, and appends the rows they send for them.
/// Served on the internal port only, by [`serves_publisher`] instances.
pub(crate) struct Publisher {
    df: Arc<DataFusion>,
    /// One permit per commit kept for the ingest runtime, up to
    /// [`PUBLISHER_MAX_WAITING_COMMITS`], shared with this instance's own
    /// commits ([`send`] to itself).
    admission: Arc<tokio::sync::Semaphore>,
    /// One permit per KiB of declarations waiting for an `admission`
    /// permit, up to [`PUBLISHER_MAX_QUEUED_BYTES`].
    queue: tokio::sync::Semaphore,
    /// The places of returned merges, which wait for storage and for other
    /// maintenance: their own, so that no batch waits for them.
    merge_admission: Arc<tokio::sync::Semaphore>,
    merge_queue: tokio::sync::Semaphore,
}

impl Publisher {
    pub(crate) fn new(df: Arc<DataFusion>) -> Self {
        let admission = Arc::clone(&df.staged_commit_admission);
        Self {
            df,
            admission,
            queue: tokio::sync::Semaphore::new(PUBLISHER_QUEUE_PERMITS),
            merge_admission: Arc::new(tokio::sync::Semaphore::new(PUBLISHER_MAX_WAITING_COMMITS)),
            merge_queue: tokio::sync::Semaphore::new(PUBLISHER_QUEUE_PERMITS),
        }
    }
}

#[tonic::async_trait]
impl PublisherService for Publisher {
    async fn publish(
        &self,
        request: tonic::Request<PublishRequest>,
    ) -> std::result::Result<tonic::Response<PublishReply>, Status> {
        let request = request.into_inner();
        let (admission, queue) = match &request.change {
            Some(Change::ReplaceFiles(_)) => (&self.merge_admission, &self.merge_queue),
            _ => (&self.admission, &self.queue),
        };
        handle_commit(&self.df, admission, queue, request)
            .await
            .map(tonic::Response::new)
    }

    async fn take_merge(
        &self,
        request: tonic::Request<TakeMergeRequest>,
    ) -> std::result::Result<tonic::Response<TakeMergeReply>, Status> {
        merges::hand_out(&self.df, request.into_inner())
            .await
            .map(tonic::Response::new)
    }
}

/// The largest request `PublisherService` reads: a staged batch's
/// declaration, or an inline append's rows.
pub(crate) const PUBLISHER_MAX_DECODING_MESSAGE_SIZE: usize = MAX_MESSAGE_BYTES;

/// The most commits of staged batches a publisher keeps for its ingest
/// runtime at once, waiting or running, whether another instance sent the
/// batch or the publisher itself did. Once kept, a commit runs to its end
/// even when its sender stops waiting, so while the ingest runtime's workers
/// are all busy, senders that give up and send again would otherwise leave a
/// commit behind each time. A dataset's commits take its write lock one at a
/// time, so more waiting adds memory, not throughput.
pub(crate) const PUBLISHER_MAX_WAITING_COMMITS: usize = 32;

/// The most bytes of declarations a publisher keeps waiting for one of the
/// [`PUBLISHER_MAX_WAITING_COMMITS`] places, in the order they arrived. A
/// waiting send has started nothing and holds only its declaration: its
/// sender that stops waiting leaves nothing behind. A send whose declaration
/// does not fit in what is left is answered busy at once.
pub(crate) const PUBLISHER_MAX_QUEUED_BYTES: usize = 256 * 1024 * 1024;

/// [`PUBLISHER_MAX_QUEUED_BYTES`] in the KiB a queue permit stands for.
pub(crate) const PUBLISHER_QUEUE_PERMITS: usize = PUBLISHER_MAX_QUEUED_BYTES / 1024;

/// The queue permits a waiting declaration of `bytes` takes: one per KiB or
/// part of one, and at least one.
fn queue_permits(bytes: usize) -> u32 {
    u32::try_from(bytes.div_ceil(1024).max(1)).unwrap_or(u32::MAX)
}

/// How long a send waits for a place before it is answered busy, well within
/// the time its sender waits for an answer ([`ANSWER_TIMEOUT`]).
const PUBLISHER_QUEUE_WAIT: Duration = Duration::from_secs(30);

/// Answer [`RPC`]: commit the change the request carries on this instance (a
/// staged batch, or an inline append's rows), when it publishes the dataset.
/// Only the internal port serves it, and only under the insecure opt-in. A
/// status is an answer whose outcome the sender cannot tell, except the
/// refusals of a request this instance cannot read.
pub(crate) async fn handle_commit(
    df: &Arc<DataFusion>,
    admission: &Arc<tokio::sync::Semaphore>,
    queue: &tokio::sync::Semaphore,
    request: PublishRequest,
) -> std::result::Result<PublishReply, Status> {
    if request.format != FORMAT && request.format != SIGNAL_FORMAT {
        return Err(Status::invalid_argument(format!(
            "{RPC} request format {} is not supported by this instance, which reads formats {FORMAT} and {SIGNAL_FORMAT}; finish upgrading every instance",
            request.format
        )));
    }
    let signal = request_signal(&request)?;
    let Some(change) = request.change else {
        return Err(Status::invalid_argument(format!(
            "{RPC} request for dataset '{}' carries no batch this instance can commit; finish upgrading every instance",
            request.dataset
        )));
    };
    let (Change::StagedFiles(bytes) | Change::InlineRows(bytes) | Change::ReplaceFiles(bytes)) =
        &change;
    let bytes = bytes.len();
    let busy = || match &change {
        Change::ReplaceFiles(_) => publisher_busy(&request.dataset, "merge", "merges"),
        _ => publisher_busy(&request.dataset, "batch", "staged batches"),
    };
    // Kept for the ingest runtime only while fewer than the bound are. Past
    // it the send waits its turn, starting nothing (its sender that stops
    // waiting leaves nothing behind), unless too many already wait or its
    // turn does not come in time: then it is answered busy, and its sender
    // may send it again.
    let permit = if let Ok(permit) = Arc::clone(admission).try_acquire_owned() {
        permit
    } else {
        let Ok(_queued) = queue.try_acquire_many(queue_permits(bytes)) else {
            return Err(busy());
        };
        match tokio::time::timeout(PUBLISHER_QUEUE_WAIT, Arc::clone(admission).acquire_owned())
            .await
        {
            Ok(Ok(permit)) => permit,
            Ok(Err(_)) | Err(_) => return Err(busy()),
        }
    };
    // The commit decodes the declaration, rebuilds its statistics and
    // writes the dataset's log: work for the ingest runtime, not the runtime
    // that serves this port beside `/health`. Once spawned it runs to its end
    // even if the sender stops waiting.
    let commit = {
        let df = Arc::clone(df);
        let dataset = request.dataset.clone();
        async move {
            let _permit = permit;
            let batch = match change {
                Change::StagedFiles(batch) => batch,
                Change::InlineRows(rows) => {
                    return append_inline_rows(&df, &dataset, &rows, signal)
                        .await
                        .map(|outcome| (outcome, false));
                }
                Change::ReplaceFiles(merged) => {
                    return merges::commit(&df, &dataset, &merged)
                        .await
                        .map(|outcome| (outcome, false));
                }
            };
            match staging_store(&df, &dataset, signal).await {
                Ok(store) => {
                    let outcome = store
                        .publish_staged_batch(&batch)
                        .await
                        .map_err(|error| Status::internal(error.to_string()));
                    if matches!(
                        outcome,
                        Ok(PublishOutcome::Committed { .. }
                            | PublishOutcome::AlreadyCommitted { .. })
                    ) {
                        forget_cached_reads(&df, &dataset).await;
                    }
                    // Read once the batch is answered, so it counts what the
                    // batch added: the sender, which cannot see this table,
                    // stages its next batches by it.
                    outcome.map(|outcome| (outcome, store.staged_rows_bound().is_none()))
                }
                Err(StoreLookup::NotLoaded(cause)) => Err(Status::unavailable(cause)),
                Err(StoreLookup::Unsupported(reason) | StoreLookup::Replaced(reason)) => {
                    Ok((PublishOutcome::Refused { reason }, false))
                }
            }
        }
    };
    // Without a dedicated query runtime (`runtime.params.dedicated_thread_pool:
    // disabled`), queries run on the runtime spiced started on, and so does
    // the commit.
    let ingest_runtime = df.ingest_runtime();
    let (outcome, takes_no_rows) = ingest_runtime.spawn(commit).await.map_err(|error| {
        Status::internal(format!(
            "the commit of a staged batch of dataset '{}' stopped: {error}",
            request.dataset
        ))
    })??;
    if test_drops_reply(&outcome) {
        return Err(Status::unavailable(
            "the reply to a committed staged batch was dropped for a test",
        ));
    }
    let outcome = match outcome {
        PublishOutcome::Committed { rows } => ReplyOutcome::Committed(PublishCommitted { rows }),
        PublishOutcome::AlreadyCommitted { position } => {
            ReplyOutcome::AlreadyCommitted(PublishAlreadyCommitted { position })
        }
        PublishOutcome::Refused { reason } => ReplyOutcome::Refused(PublishRefused { reason }),
        PublishOutcome::OutOfOrder { position, reason } => {
            ReplyOutcome::OutOfOrder(PublishOutOfOrder { position, reason })
        }
        PublishOutcome::NotPublisher => ReplyOutcome::NotPublisher(PublishNotPublisher {
            publisher: known_writer(df, &request.dataset).unwrap_or_default(),
        }),
        PublishOutcome::Conflict { reason } => ReplyOutcome::Conflict(PublishConflict { reason }),
    };
    Ok(PublishReply {
        format: FORMAT,
        outcome: Some(outcome),
        takes_no_rows,
    })
}

/// The answer to a batch of `dataset` sent while the publisher already keeps
/// [`PUBLISHER_MAX_WAITING_COMMITS`] commits and either the declarations
/// waiting for a place leave no room for its own
/// ([`PUBLISHER_MAX_QUEUED_BYTES`]) or the batch waited
/// [`PUBLISHER_QUEUE_WAIT`]: nothing was started, and its sender, which reads
/// it as an unknown outcome, may send it again.
fn publisher_busy(dataset: &str, sent: &str, others: &str) -> Status {
    Status::unavailable(format!(
        "the {sent} of dataset '{dataset}' was not committed, as this instance already has {PUBLISHER_MAX_WAITING_COMMITS} {others} committing and more waiting; send it again"
    ))
}

/// For end-to-end tests that lose the answer to a committed batch: the number
/// of committed batches or inline appends another instance sent, counted from
/// the first, whose reply is dropped. Not a setting.
const TEST_DROP_REPLIES_ENV: &str = "SPICE_TEST_STAGED_BATCH_DROP_REPLIES";

static TEST_DROPPED_REPLIES: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

static TEST_DROP_REPLIES: std::sync::LazyLock<u64> = std::sync::LazyLock::new(|| {
    std::env::var(TEST_DROP_REPLIES_ENV)
        .ok()
        .and_then(|count| count.parse().ok())
        .unwrap_or(0)
});

fn test_drops_reply(outcome: &PublishOutcome) -> bool {
    matches!(outcome, PublishOutcome::Committed { .. })
        && TEST_DROPPED_REPLIES.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
            < *TEST_DROP_REPLIES
}

/// The instance this instance knows writes `dataset`, by instance ID.
///
/// The status keeps a dataset's writer under the name the dataset loaded with. The table that
/// serves `dataset` records that name ([`AcceleratedTable::dataset_name`]), so any name of the
/// table (`public.events` for `events`) finds the writer of the table it names now. Only a table
/// loaded for that same table counts: one of another dataset, reached through this one's source
/// (a `localpod:` parent), does not. Before a
/// table serves the name (its load recorded the writer and has not registered the table yet),
/// the writer is the one every name of the same table that keeps one agrees on, and none when
/// they disagree: a stale entry under one spelling never sends a batch of the table to another
/// writer than the rest name. No name of a table in another catalog or schema counts.
fn known_writer(df: &DataFusion, dataset: &str) -> Option<String> {
    let status = df.runtime_status();
    let name = TableReference::parse_str(dataset);
    let table = crate::datafusion::resolve_table_reference(name.clone());
    let served = df.get_table_sync(&name).and_then(|provider| {
        spice_table::find_layer::<AcceleratedTable>(provider.as_ref(), spice_table::LayerWalk::Read)
            .map(|accelerated| accelerated.dataset_name().clone())
            .filter(|loaded_as| {
                crate::datafusion::resolve_table_reference(loaded_as.clone()) == table
            })
    });
    if let Some(loaded_as) = served {
        return writer_id(status.dataset_writer(&loaded_as));
    }
    let mut known = names_of(&table)
        .into_iter()
        .map(|other| status.dataset_writer(&other))
        .filter(|known| !matches!(known, runtime_status::WriterKnown::Unknown))
        .map(writer_id);
    let first = known.next()?;
    known.all(|other| other == first).then_some(first).flatten()
}

/// The instance `known` names as the writer, by instance ID: this instance when it alone writes.
fn writer_id(known: runtime_status::WriterKnown) -> Option<String> {
    match known {
        runtime_status::WriterKnown::Shared(writer) => writer,
        runtime_status::WriterKnown::NotShared => {
            Some(util::instance_id::instance_id().to_string())
        }
        runtime_status::WriterKnown::ReadReplica(_) | runtime_status::WriterKnown::Unknown => None,
    }
}

/// Every name of `table`: in full; without its catalog when that is the default catalog; and
/// without its schema too when that is the default schema. A shorter name resolves to the
/// default catalog and schema, so it names `table` only when `table` is in them.
fn names_of(table: &datafusion::common::ResolvedTableReference) -> Vec<TableReference> {
    let mut names = vec![TableReference::full(
        Arc::clone(&table.catalog),
        Arc::clone(&table.schema),
        Arc::clone(&table.table),
    )];
    if &*table.catalog == crate::datafusion::SPICE_DEFAULT_CATALOG {
        names.push(TableReference::partial(
            Arc::clone(&table.schema),
            Arc::clone(&table.table),
        ));
        if &*table.schema == crate::datafusion::SPICE_DEFAULT_SCHEMA {
            names.push(TableReference::bare(Arc::clone(&table.table)));
        }
    }
    names
}

/// Where a batch of a dataset goes.
enum Destination {
    /// This instance publishes the dataset.
    Here,
    /// Another instance does, reached at `endpoint` on its internal port,
    /// over cluster mTLS (`tls`) or in plaintext by the insecure opt-in.
    At {
        id: String,
        endpoint: Arc<str>,
        tls: Option<tonic::transport::ClientTlsConfig>,
    },
}

fn find_publisher(df: &DataFusion, dataset: &str) -> Result<Destination> {
    let not_sent = |cause: String| Error::NotSent {
        dataset: dataset.to_string(),
        cause,
    };
    df.refuse_read_replica_write(&TableReference::parse_str(dataset))
        .map_err(|error| not_sent(error.to_string()))?;
    let Some(id) = known_writer(df, dataset) else {
        return Err(not_sent("no instance is known to write it yet".to_string()));
    };
    if id == util::instance_id::instance_id() {
        return Ok(Destination::Here);
    }
    let (endpoint, tls) = reach(df, dataset, &id)?;
    Ok(Destination::At { id, endpoint, tls })
}

/// The internal address of instance `id`, which writes `dataset`, and how
/// this instance reaches it ([`cluster_channel`]).
fn reach(
    df: &DataFusion,
    dataset: &str,
    id: &str,
) -> Result<(Arc<str>, Option<tonic::transport::ClientTlsConfig>)> {
    let tls = cluster_channel(&df.cluster_config, dataset, id)?;
    let Some(endpoint) = util::instance_id::endpoint_of(id) else {
        if !util::instance_id::names_no_endpoint(id) {
            return NotSentSnafu {
                dataset,
                cause: format!("instance '{id}' is taking writing it over"),
            }
            .fail();
        }
        return NotSentSnafu {
            dataset,
            cause: format!(
                "its writer '{id}' names no internal address other instances reach it at; it serves staged batches only as a server with `runtime.params.cayenne_vnext: enabled` and cluster mTLS or `--allow-insecure-connections`"
            ),
        }
        .fail();
    };
    Ok((endpoint, tls))
}

/// How long an append waits for the instance that takes over writing its
/// dataset ([`append_elsewhere`]): past a killed writer's lease (30 s) and the
/// new writer's reopening of the dataset.
pub(crate) const WRITER_WAIT: Duration = Duration::from_secs(60);

/// The pause between two looks at which instance writes a dataset whose
/// writer is changing.
const WRITER_POLL: Duration = Duration::from_millis(250);

/// The most MiB of encoded rows that wait on this instance for a new writer,
/// and that one append sends. Past it, an append fails at once and its
/// exporter keeps the rows.
const MAX_WAITING_MIB: u32 = 512;

static WAITING_MIB: tokio::sync::Semaphore =
    tokio::sync::Semaphore::const_new(MAX_WAITING_MIB as usize);

/// Bounds the appends encoded at once, and so the memory they use together;
/// others wait with only their batches.
static ENCODERS: tokio::sync::Semaphore = tokio::sync::Semaphore::const_new(4);

/// The share of [`MAX_WAITING_MIB`] an append of `bytes` takes.
fn waiting_mib(bytes: usize) -> u32 {
    u32::try_from(bytes.div_ceil(1024 * 1024))
        .unwrap_or(MAX_WAITING_MIB)
        .clamp(1, MAX_WAITING_MIB)
}

/// Where an append to a dataset is written now.
enum AppendTo {
    /// This instance writes the dataset, or its write says why it does not.
    Here,
    /// The instance of this ID writes it.
    Instance(String),
    /// This instance is taking the dataset over and writes nothing to it
    /// until it has reopened it.
    TakingOver(String),
}

/// The instance that writes `dataset`, when this instance knows another one
/// does. `None` when this instance writes it, alone or as its shared
/// acceleration's writer, or when no writer is known.
pub(crate) fn writer_elsewhere(df: &DataFusion, dataset: &str) -> Option<String> {
    known_writer(df, dataset).filter(|id| id != util::instance_id::instance_id())
}

fn append_to(df: &DataFusion, dataset: &str) -> AppendTo {
    if let Some(id) = writer_elsewhere(df, dataset) {
        return AppendTo::Instance(id);
    }
    match refuses_writes_now(df, dataset) {
        Some(refusal) => AppendTo::TakingOver(refusal),
        None => AppendTo::Here,
    }
}

/// Whether an append to `dataset` is written by this instance now.
pub(crate) fn writes_here(df: &DataFusion, dataset: &str) -> bool {
    matches!(append_to(df, dataset), AppendTo::Here)
}

/// Why `dataset`'s acceleration takes no write on this instance now, before
/// any of the write runs ([`AcceleratedStore::ensure_writes_allowed`]); `None`
/// when it takes one, or is not loaded or shared.
fn refuses_writes_now(df: &DataFusion, dataset: &str) -> Option<String> {
    let provider = df.get_table_sync(&TableReference::parse_str(dataset))?;
    let accelerated = spice_table::find_layer::<AcceleratedTable>(
        provider.as_ref(),
        spice_table::LayerWalk::Read,
    )?;
    match extract_cayenne_write_target(&accelerated.get_accelerator()) {
        Some(CayenneWriteTarget::Staged(store)) => store
            .ensure_writes_allowed()
            .err()
            .map(|refusal| refusal.to_string()),
        _ => None,
    }
}

/// Why an append this instance did not complete may be sent again, to the
/// instance that writes its dataset now.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum AppendAgain {
    /// None of it ran.
    Unwritten,
    /// Its rows may have been stored, in a dataset that keeps one row per
    /// primary key: stored twice, they are kept once.
    Keyed,
}

impl AppendAgain {
    /// The metadata key that marks an error status as [`Self::Keyed`]. An
    /// instance that does not know it reads an unknown outcome.
    const KEYED: &'static str = "spice-append-again";

    /// For an append to `dataset` that failed with `error`: `None` when this
    /// instance still writes it, or its rows might be stored twice.
    fn of(df: &DataFusion, dataset: &str, error: &crate::datafusion::Error) -> Option<Self> {
        refuses_writes_now(df, dataset)?;
        match error {
            crate::datafusion::Error::UnableToPlanTableInsert { .. } => Some(Self::Unwritten),
            crate::datafusion::Error::UnableToExecuteTableInsert { .. }
                if keeps_one_row_per_key(df, dataset) =>
            {
                Some(Self::Keyed)
            }
            _ => None,
        }
    }

    fn keyed_status(error: &crate::datafusion::Error) -> Status {
        let mut status = Status::aborted(error.to_string());
        status.metadata_mut().insert(
            Self::KEYED,
            tonic::metadata::MetadataValue::from_static("keyed"),
        );
        status
    }

    fn is_keyed(status: &Status) -> bool {
        status.code() == tonic::Code::Aborted
            && status
                .metadata()
                .get(Self::KEYED)
                .is_some_and(|value| value == "keyed")
    }
}

/// Whether `dataset`'s acceleration has a primary key, of which it keeps one row.
fn keeps_one_row_per_key(df: &DataFusion, dataset: &str) -> bool {
    df.get_table_sync(&TableReference::parse_str(dataset))
        .and_then(|provider| {
            spice_table::find_layer::<AcceleratedTable>(
                provider.as_ref(),
                spice_table::LayerWalk::Read,
            )
            .map(AcceleratedTable::get_accelerator)
        })
        .is_some_and(|accelerator| {
            accelerator.constraints().is_some_and(|constraints| {
                constraints.iter().any(|constraint| {
                    matches!(
                        constraint,
                        datafusion::common::Constraint::PrimaryKey(key) if !key.is_empty()
                    )
                })
            })
        })
}

/// Why [`append`] did not store the rows.
pub(crate) enum AppendFailure {
    /// This instance's own write failed.
    Here(String),
    /// Another instance writes the dataset ([`append_elsewhere`]).
    Elsewhere(String),
    /// This instance never takes the write, so a retry here cannot succeed
    /// ([`crate::datafusion::scheduler_refusal_reason`]).
    Unsupported(String),
}

impl From<crate::datafusion::Error> for AppendFailure {
    fn from(error: crate::datafusion::Error) -> Self {
        match crate::datafusion::scheduler_refusal_reason(&error) {
            Some(reason) => Self::Unsupported(reason.to_string()),
            None => Self::Here(error.to_string()),
        }
    }
}

impl From<runtime_query_engine::query_engine::Error> for AppendFailure {
    fn from(error: runtime_query_engine::query_engine::Error) -> Self {
        match crate::datafusion::scheduler_write_refusal(&error) {
            Some(reason) => Self::Unsupported(reason.to_string()),
            None => Self::Here(error.to_string()),
        }
    }
}

/// Append `batches`, in `schema`, to `table` while it stores `signal`,
/// wherever the dataset is written now: here, or at the instance that writes
/// it ([`append_elsewhere`]), waiting until `deadline` while its writer
/// changes.
///
/// # Errors
///
/// Why the rows are not all known to be stored, and where.
pub(crate) async fn append(
    df: &DataFusion,
    table: &TableReference,
    schema: SchemaRef,
    batches: Vec<RecordBatch>,
    signal: OtlpSignal,
    deadline: tokio::time::Instant,
) -> std::result::Result<(), AppendFailure> {
    let dataset = crate::otlp_staging::staged_name(table);
    let mut may_be_stored = false;
    loop {
        if append_elsewhere(df, &dataset, &batches, Some(signal), deadline)
            .await
            .map_err(|cause| AppendFailure::Elsewhere(after_attempt(may_be_stored, cause)))?
            .is_some()
        {
            return Ok(());
        }
        let update = DataUpdate {
            schema: Arc::clone(&schema),
            data: batches.clone(),
            update_type: UpdateType::Append,
        };
        match df.write_data_storing(table, update, signal).await {
            Ok(()) => return Ok(()),
            Err(error) => {
                let Some(again) = AppendAgain::of(df, &dataset, &error)
                    .filter(|_| tokio::time::Instant::now() < deadline)
                else {
                    return Err(match error.into() {
                        AppendFailure::Here(cause) => {
                            AppendFailure::Here(after_attempt(may_be_stored, cause))
                        }
                        other => other,
                    });
                };
                may_be_stored |= again == AppendAgain::Keyed;
                tokio::time::sleep(WRITER_POLL).await;
            }
        }
    }
}

/// Append `batches`' rows to `dataset` at the instance that writes it, when
/// that is not this one: over the cluster channel, where the writer writes
/// them as it writes its own appends. Returns the rows committed, or `None`
/// when this instance writes the dataset, and the caller writes them itself.
///
/// While the writer changes (it stopped, or this instance is taking the
/// dataset over), nothing was sent, and the rows wait for the new writer until
/// `deadline`. Rows are sent again only when none were written, or when
/// writing them twice stores them once ([`AppendAgain`]).
///
/// The rows go as Arrow IPC, in requests of at most [`MAX_INLINE_ROWS_BYTES`]
/// sent one after another. Once any has been sent, this instance forgets its
/// cached reads of the dataset, as a direct write does, so a query here sees
/// the rows.
///
/// # Errors
///
/// Why the rows are not all known to be stored: no instance took them by
/// `deadline`, the writer refused a request, or a request's outcome is
/// unknown, so it may have committed. The requests before it committed.
async fn append_elsewhere(
    df: &DataFusion,
    dataset: &str,
    batches: &[RecordBatch],
    signal: Option<OtlpSignal>,
    deadline: tokio::time::Instant,
) -> std::result::Result<Option<u64>, String> {
    df.refuse_read_replica_write(&TableReference::parse_str(dataset))
        .map_err(|error| error.to_string())?;
    if matches!(append_to(df, dataset), AppendTo::Here) {
        return Ok(None);
    }
    let Some(first) = batches.first() else {
        return Ok(Some(0));
    };
    let schema = first.schema();
    let batches = batches.to_vec();
    let encoder = ENCODERS
        .acquire()
        .await
        .map_err(|error| format!("its rows could not be encoded: {error}"))?;
    let requests = tokio::task::spawn_blocking(move || {
        // Held to the end of the work, which a dropped append does not stop.
        let _encoder = encoder;
        let batch = arrow::compute::concat_batches(&schema, &batches)?;
        encode_inline_rows(&batch, MAX_INLINE_ROWS_BYTES)
    })
    .await
    .map_err(|error| format!("its rows could not be encoded: {error}"))?
    .map_err(|error| format!("its rows could not be encoded: {error}"))?;
    // Found before any request commits, so its retries do not store the
    // records before it again.
    if let Some(record) = requests
        .iter()
        .find(|request| request.len() > MAX_INLINE_RECORD_BYTES)
    {
        return Err(format!(
            "nothing was sent: one record takes {} bytes, and at most {MAX_INLINE_RECORD_BYTES} can be sent to the instance that writes the dataset",
            record.len()
        ));
    }
    let mut committed = 0;
    let size = waiting_mib(requests.iter().map(Vec::len).sum());
    let mut waiting = None;
    for rows in requests {
        let appended =
            append_request(df, dataset, rows, signal, deadline, size, &mut waiting).await;
        // Before the next request, which may wait and be dropped there.
        forget_cached_reads(df, dataset).await;
        committed += appended?;
    }
    Ok(Some(committed))
}

/// `cause`, why an append failed, after an earlier attempt that `may_be_stored`.
fn after_attempt(may_be_stored: bool, cause: String) -> String {
    if may_be_stored {
        format!(
            "the rows may have been stored by an instance that then stopped writing the dataset, and were sent again: {cause}"
        )
    } else {
        cause
    }
}

/// Append one request's `rows` where `dataset` is written, waiting for its
/// writer until `deadline` ([`append_elsewhere`]). An append that waits holds
/// `size` of [`WAITING_MIB`] in `waiting` until it ends.
async fn append_request(
    df: &DataFusion,
    dataset: &str,
    rows: Vec<u8>,
    signal: Option<OtlpSignal>,
    deadline: tokio::time::Instant,
    size: u32,
    waiting: &mut Option<tokio::sync::SemaphorePermit<'static>>,
) -> std::result::Result<u64, String> {
    let mut may_be_stored = false;
    append_until(
        df,
        dataset,
        rows,
        signal,
        deadline,
        size,
        waiting,
        &mut may_be_stored,
    )
    .await
    .map_err(|cause| after_attempt(may_be_stored, cause))
}

/// [`append_request`], noting whether an attempt `may_be_stored`.
#[expect(clippy::too_many_arguments)]
async fn append_until(
    df: &DataFusion,
    dataset: &str,
    rows: Vec<u8>,
    signal: Option<OtlpSignal>,
    deadline: tokio::time::Instant,
    size: u32,
    waiting: &mut Option<tokio::sync::SemaphorePermit<'static>>,
    may_be_stored: &mut bool,
) -> std::result::Result<u64, String> {
    loop {
        let not_sent = match append_to(df, dataset) {
            AppendTo::Here => match append_inline_rows(df, dataset, &rows, signal).await {
                Ok(PublishOutcome::Committed { rows }) => return Ok(rows),
                Ok(PublishOutcome::NotPublisher) => {
                    "no instance is known to write it yet".to_string()
                }
                Ok(PublishOutcome::Refused { reason }) => return Err(reason),
                Ok(other) => return Err(format!("this instance answered {other:?}")),
                Err(status) if AppendAgain::is_keyed(&status) => {
                    *may_be_stored = true;
                    status.message().to_string()
                }
                Err(status) => {
                    return Err(format!(
                        "the rows may have been stored: {}",
                        status.message()
                    ));
                }
            },
            AppendTo::TakingOver(refusal) => refusal,
            AppendTo::Instance(writer) => {
                let sent = match reach(df, dataset, &writer) {
                    Ok((endpoint, tls)) => {
                        let change = Change::InlineRows(rows.clone());
                        send_change_to(dataset, &writer, &endpoint, tls, change, signal)
                            .await
                            .map(|answer| answer.sent)
                    }
                    // Handed the dataset, the writer names its address once it
                    // takes the dataset over.
                    Err(Error::NotSent { cause, .. })
                        if !util::instance_id::names_no_endpoint(&writer) =>
                    {
                        Err(Error::NotSent {
                            dataset: dataset.to_string(),
                            cause,
                        })
                    }
                    // A writer this instance cannot reach by its configuration
                    // is no better reached later.
                    Err(error) => return Err(error.to_string()),
                };
                match sent {
                    Ok(Sent::Committed { rows }) => {
                        if let Some(signal) = signal {
                            count_forwarded(dataset, signal, rows);
                        }
                        return Ok(rows);
                    }
                    Ok(Sent::Refused { reason }) => {
                        return Err(format!(
                            "instance '{writer}', which writes it, refused the rows: {reason}"
                        ));
                    }
                    Ok(other) => {
                        return Err(format!(
                            "instance '{writer}', which writes it, answered {other:?}"
                        ));
                    }
                    Err(Error::NotSent { cause, .. }) => cause,
                    Err(Error::WriterChanged { cause, .. }) => {
                        *may_be_stored = true;
                        cause
                    }
                    Err(Error::OutcomeUnknown { cause, .. }) => {
                        return Err(format!("the rows may have been stored: {cause}"));
                    }
                    Err(error @ Error::ClusterChannelRequired { .. }) => {
                        return Err(error.to_string());
                    }
                }
            }
        };
        let now = tokio::time::Instant::now();
        if now >= deadline {
            return Err(format!("the rows were not sent: {not_sent}"));
        }
        if waiting.is_none() {
            let Ok(permit) = WAITING_MIB.try_acquire_many(size) else {
                return Err(format!(
                    "the rows were not sent, and this instance already holds {MAX_WAITING_MIB} MiB of rows that wait for a new writer: {not_sent}"
                ));
            };
            *waiting = Some(permit);
            tracing::debug!(
                "Rows for dataset '{dataset}' wait for the instance that takes over writing it. Cause: {not_sent}"
            );
        }
        tokio::time::sleep_until(deadline.min(now + WRITER_POLL)).await;
    }
}

/// `batch` as Arrow IPC streams of at most `max` bytes each, in row order: a
/// batch whose stream would be larger is split by rows, and a single row
/// larger than `max` goes alone. IPC writes a view column's whole buffers, so
/// each batch is compacted first ([`compact_views`]).
///
/// # Errors
///
/// When a batch cannot be encoded, or the streams take more than
/// [`MAX_WAITING_MIB`] together.
fn encode_inline_rows(
    batch: &RecordBatch,
    max: usize,
) -> std::result::Result<Vec<Vec<u8>>, ArrowError> {
    let mut encoded = Vec::new();
    let mut total = 0_usize;
    // The first row and the number of rows of each part of `batch`, so that a
    // part waiting its turn holds no copy.
    let mut pending = vec![(0, batch.num_rows())];
    while let Some((start, rows)) = pending.pop() {
        let part = compact_views(&batch.slice(start, rows), rows < batch.num_rows())?;
        let mut writer = StreamWriter::try_new(Vec::new(), part.schema_ref())?;
        writer.write(&part)?;
        writer.finish()?;
        let stream = writer.into_inner()?;
        if stream.len() <= max || rows <= 1 {
            total += stream.len();
            if total > MAX_WAITING_MIB as usize * 1024 * 1024 {
                return Err(ArrowError::MemoryError(format!(
                    "they take more than {MAX_WAITING_MIB} MiB; send them in smaller exports"
                )));
            }
            encoded.push(stream);
        } else {
            let half = rows / 2;
            pending.push((start + half, rows - half));
            pending.push((start, half));
        }
    }
    Ok(encoded)
}

/// `batch` with each top-level view column rebuilt to hold each text its rows
/// use once, when it is a `part` of a batch, its rows use fewer bytes than its
/// buffers hold, or a NULL row points at a text. Rows share a text when their views are equal, so a shared
/// text is read once, not once for each row.
fn compact_views(batch: &RecordBatch, part: bool) -> std::result::Result<RecordBatch, ArrowError> {
    fn compact<T: ByteViewType>(
        array: &GenericByteViewArray<T>,
        part: bool,
    ) -> std::result::Result<Option<ArrayRef>, ArrowError> {
        let held = array.data_buffers().iter().map(Buffer::len).sum::<usize>();
        let null_with_text = || {
            let mut views = array.views().iter().enumerate();
            views.any(|(row, view)| *view != 0 && array.is_null(row))
        };
        if held == 0 || !(part || array.total_buffer_bytes_used() < held || null_with_text()) {
            return Ok(None);
        }
        // The first is the NULL that every NULL row takes, so that none points
        // at a text, which a reader checks for each row that does.
        let mut texts = GenericByteViewBuilder::<T>::new();
        texts.append_null();
        let mut places = HashMap::new();
        let rows = array
            .views()
            .iter()
            .enumerate()
            .map(|(row, view)| {
                if array.is_null(row) {
                    return 0;
                }
                let next = u32::try_from(places.len() + 1).unwrap_or(u32::MAX);
                *places.entry(*view).or_insert_with(|| {
                    texts.append_value(array.value(row));
                    next
                })
            })
            .collect::<Vec<u32>>();
        arrow::compute::take(&texts.finish(), &UInt32Array::from(rows), None).map(Some)
    }
    let columns = batch
        .columns()
        .iter()
        .map(|column| {
            let compacted = if let Some(text) = column.as_string_view_opt() {
                compact(text, part)?
            } else if let Some(bytes) = column.as_binary_view_opt() {
                compact(bytes, part)?
            } else {
                None
            };
            Ok(compacted.unwrap_or_else(|| Arc::clone(column)))
        })
        .collect::<std::result::Result<_, ArrowError>>()?;
    RecordBatch::try_new(batch.schema(), columns)
}

/// The schema and rows of an inline append's Arrow IPC stream.
fn decode_inline_rows(
    stream: &[u8],
) -> std::result::Result<(SchemaRef, Vec<RecordBatch>), ArrowError> {
    let reader = StreamReader::try_new(std::io::Cursor::new(stream), None)?;
    let schema = reader.schema();
    let rows = reader.collect::<std::result::Result<Vec<_>, _>>()?;
    Ok((schema, rows))
}

/// Write the rows of an inline append ([`append_elsewhere`]) to `dataset` on this
/// instance, as its own appends are written, when this instance writes the
/// dataset; not the publisher, it writes nothing. Rows of `signal` are
/// refused unless the dataset stores it ([`DataFusion::write_data_storing`]).
async fn append_inline_rows(
    df: &DataFusion,
    dataset: &str,
    stream: &[u8],
    signal: Option<OtlpSignal>,
) -> std::result::Result<PublishOutcome, Status> {
    if known_writer(df, dataset).as_deref() != Some(util::instance_id::instance_id()) {
        return Ok(PublishOutcome::NotPublisher);
    }
    // Taking the dataset over, this instance has not reopened it yet: nothing
    // is written, so the sender may send the rows again.
    if refuses_writes_now(df, dataset).is_some() {
        return Ok(PublishOutcome::NotPublisher);
    }
    let (schema, data) = match decode_inline_rows(stream) {
        Ok(decoded) => decoded,
        Err(error) => {
            return Ok(PublishOutcome::Refused {
                reason: format!("its rows could not be read: {error}"),
            });
        }
    };
    let rows = data.iter().map(RecordBatch::num_rows).sum::<usize>();
    match df
        .write_data_checked(
            &TableReference::parse_str(dataset),
            DataUpdate {
                schema,
                data,
                update_type: UpdateType::Append,
            },
            signal,
        )
        .await
    {
        Ok(()) => {}
        Err(error) => {
            return match (error, signal) {
                (crate::datafusion::Error::TableReplaced { .. }, Some(signal)) => {
                    Ok(PublishOutcome::Refused {
                        reason: replaced_reason(dataset, signal),
                    })
                }
                (error, _) => match AppendAgain::of(df, dataset, &error) {
                    Some(AppendAgain::Unwritten) => Ok(PublishOutcome::NotPublisher),
                    Some(AppendAgain::Keyed) => Err(AppendAgain::keyed_status(&error)),
                    None => Err(Status::internal(error.to_string())),
                },
            };
        }
    }
    Ok(PublishOutcome::Committed {
        rows: u64::try_from(rows).unwrap_or(u64::MAX),
    })
}

/// How this instance may send another a batch over the cluster channel:
/// over cluster mTLS when it is configured (the client configuration, which
/// presents this instance's cluster certificate), else in plaintext by the
/// insecure opt-in (`None`).
///
/// # Errors
///
/// [`Error::ClusterChannelRequired`] when neither cluster mTLS nor the
/// insecure opt-in is configured.
fn cluster_channel(
    cluster: &ResolvedClusterConfig,
    dataset: &str,
    writer: &str,
) -> Result<Option<tonic::transport::ClientTlsConfig>> {
    if let Some(tls) = cluster.client_tls_config() {
        return Ok(Some(tls));
    }
    ensure!(
        cluster.allow_insecure_connections(),
        ClusterChannelRequiredSnafu { dataset, writer }
    );
    Ok(None)
}

/// Stage `data` as batch `number` of `slice` of `dataset` on this instance,
/// for its publisher to commit; returns the encoded batch. The engine picks
/// the batch's form: a small batch carries its rows, and any other is written
/// as data files.
///
/// # Errors
///
/// Returns the reason the batch could not be staged.
pub async fn stage(
    df: &DataFusion,
    dataset: &str,
    data: datafusion::execution::SendableRecordBatchStream,
    slice: &str,
    number: u64,
    signal: Option<OtlpSignal>,
) -> std::result::Result<Vec<u8>, String> {
    stage_as(
        df,
        dataset,
        data,
        slice,
        number,
        StageBatchAs::EngineChoice,
        signal,
        None,
    )
    .await
    .map(|staged| staged.bytes)
}

/// The largest batch of `dataset` this instance stages carrying its rows when
/// the engine picks the form ([`stage`]): its engine's bound, with at most
/// [`MAX_STAGED_ROWS_BYTES`] of rows. `None` when every batch of it is staged
/// as data files: its engine stages none as rows, or the dataset is not
/// loaded here, or, with `signal`, does not store that OpenTelemetry signal.
pub(crate) async fn staged_rows_bound(
    df: &DataFusion,
    dataset: &str,
    signal: Option<OtlpSignal>,
) -> Option<StagedRowsBound> {
    let bound = staging_store(df, dataset, signal)
        .await
        .ok()?
        .staged_rows_bound()?;
    Some(StagedRowsBound {
        max_rows: bound.max_rows,
        max_bytes: bound.max_bytes.min(MAX_STAGED_ROWS_BYTES),
    })
}

/// [`stage`], in the form `stage_as` names; returns the batch with the form
/// it was staged in. A batch carries its rows only when they fit one
/// [`RPC`] request ([`MAX_STAGED_ROWS_BYTES`]). With `checkpoint`, the batch
/// holds that part of a source and commits only where the dataset's position
/// for the source is the one the part follows.
///
/// # Errors
///
/// Returns the reason the batch could not be staged, or not in that form.
#[expect(
    clippy::too_many_arguments,
    reason = "one batch's rows, its place in its slice and in its source, and how to stage it"
)]
pub(crate) async fn stage_as(
    df: &DataFusion,
    dataset: &str,
    data: datafusion::execution::SendableRecordBatchStream,
    slice: &str,
    number: u64,
    stage_as: StageBatchAs,
    signal: Option<OtlpSignal>,
    checkpoint: Option<StagedCheckpoint>,
) -> std::result::Result<StagedBatch, String> {
    let store = match staging_store(df, dataset, signal).await {
        Ok(store) => store,
        Err(
            StoreLookup::NotLoaded(cause)
            | StoreLookup::Unsupported(cause)
            | StoreLookup::Replaced(cause),
        ) => {
            return Err(cause);
        }
    };
    store
        .stage_batch(
            data,
            slice,
            number,
            stage_as,
            MAX_STAGED_ROWS_BYTES,
            checkpoint,
        )
        .await
        .map_err(|error| error.to_string())
}

/// Where `dataset` keeps its ingest write-ahead log
/// ([`AcceleratedStore::ingest_log`]): `None` when its table keeps none.
///
/// # Errors
///
/// Returns why the answer is not known yet: the dataset is not loaded here,
/// or no longer stores `signal`.
pub(crate) async fn ingest_log(
    df: &DataFusion,
    dataset: &str,
    signal: OtlpSignal,
) -> std::result::Result<Option<(Arc<dyn AcceleratedStore>, IngestLogHome)>, String> {
    match staging_store(df, dataset, Some(signal)).await {
        Ok(store) => {
            let home = store
                .ingest_log()
                .await
                .map_err(|error| error.to_string())?;
            Ok(home.map(|home| (store, home)))
        }
        Err(StoreLookup::Unsupported(_)) => Ok(None),
        Err(StoreLookup::NotLoaded(cause) | StoreLookup::Replaced(cause)) => Err(cause),
    }
}

/// Records in `dataset`'s location whether its ingest log may hold exports the dataset has
/// not committed ([`AcceleratedStore::set_ingest_log_open`]).
///
/// # Errors
///
/// Returns why it was not recorded.
pub(crate) async fn set_ingest_log_open(
    df: &DataFusion,
    dataset: &str,
    signal: OtlpSignal,
    open: bool,
) -> std::result::Result<(), String> {
    let store = match staging_store(df, dataset, Some(signal)).await {
        Ok(store) => store,
        Err(
            StoreLookup::NotLoaded(cause)
            | StoreLookup::Unsupported(cause)
            | StoreLookup::Replaced(cause),
        ) => return Err(cause),
    };
    store
        .set_ingest_log_open(open)
        .await
        .map_err(|error| error.to_string())
}

/// The position `dataset` has committed for the source `name` of its staged
/// batches ([`AcceleratedStore::staged_checkpoints`]): `0` before any.
///
/// # Errors
///
/// Returns why the position could not be read.
pub(crate) async fn staged_checkpoint(
    df: &DataFusion,
    dataset: &str,
    signal: OtlpSignal,
    name: &str,
) -> std::result::Result<u64, String> {
    let store = match staging_store(df, dataset, Some(signal)).await {
        Ok(store) => store,
        Err(
            StoreLookup::NotLoaded(cause)
            | StoreLookup::Unsupported(cause)
            | StoreLookup::Replaced(cause),
        ) => return Err(cause),
    };
    store_checkpoint(store.as_ref(), name).await
}

/// Read the checkpoint on the same store that supplied the ingest log.
/// A second lookup by name could follow a concurrent dataset replacement.
pub(crate) async fn store_checkpoint(
    store: &dyn AcceleratedStore,
    name: &str,
) -> std::result::Result<u64, String> {
    let positions = store
        .staged_checkpoints()
        .await
        .map_err(|error| error.to_string())?;
    Ok(positions
        .into_iter()
        .find_map(|(source, position)| (source == name).then_some(position))
        .unwrap_or(0))
}

/// Send the staged batch `batch` of `dataset` to the instance that publishes
/// the dataset, and return what it did with it.
///
/// # Errors
///
/// [`Error::NotSent`] when nothing reached a publisher, and
/// [`Error::OutcomeUnknown`] when the batch may have committed. Sending the
/// batch again is safe after either.
pub async fn send(
    df: &DataFusion,
    dataset: &str,
    batch: &[u8],
    signal: Option<OtlpSignal>,
) -> Result<Answer> {
    match find_publisher(df, dataset)? {
        // This instance writes the dataset, so its stager reads the table
        // itself for each batch ([`staged_rows_bound`]): nothing is reported.
        Destination::Here => commit_here(df, dataset, batch, signal)
            .await
            .map(Answer::of),
        Destination::At { id, endpoint, tls } => {
            send_change_to(
                dataset,
                &id,
                &endpoint,
                tls,
                Change::StagedFiles(batch.to_vec()),
                signal,
            )
            .await
        }
    }
}

/// Commit `batch` of `dataset` on this instance, which publishes it, as a
/// batch another instance sent is committed: kept for the ingest runtime under
/// the same bound ([`PUBLISHER_MAX_WAITING_COMMITS`]), and run to its end there
/// once kept, holding its permit until it ends, even when the caller stops
/// waiting. Past the bound the caller waits for a permit; a caller that stops
/// waiting before it has one has started nothing.
async fn commit_here(
    df: &DataFusion,
    dataset: &str,
    batch: &[u8],
    signal: Option<OtlpSignal>,
) -> Result<Sent> {
    let Ok(permit) = Arc::clone(&df.staged_commit_admission)
        .acquire_owned()
        .await
    else {
        return NotSentSnafu {
            dataset,
            cause: "this instance is shutting down".to_string(),
        }
        .fail();
    };
    let store = match staging_store(df, dataset, signal).await {
        Ok(store) => store,
        // Definite: the dataset does not take the batch, however often it is sent.
        Err(StoreLookup::Replaced(reason)) => return Ok(Sent::Refused { reason }),
        Err(StoreLookup::NotLoaded(cause) | StoreLookup::Unsupported(cause)) => {
            return NotSentSnafu { dataset, cause }.fail();
        }
    };
    let commit = {
        let batch = batch.to_vec();
        let caching = df.caching();
        let table = TableReference::parse_str(dataset);
        async move {
            let _permit = permit;
            let outcome = store.publish_staged_batch(&batch).await;
            if matches!(
                outcome,
                Ok(PublishOutcome::Committed { .. } | PublishOutcome::AlreadyCommitted { .. })
            ) {
                forget_cached_reads_in(&caching, table).await;
            }
            outcome
        }
    };
    let ingest_runtime = df.ingest_runtime();
    let committed = ingest_runtime
        .spawn(commit)
        .await
        .map_err(|error| Error::OutcomeUnknown {
            dataset: dataset.to_string(),
            cause: format!("its commit stopped: {error}"),
        })?;
    match committed {
        Ok(PublishOutcome::Committed { rows }) => Ok(Sent::Committed { rows }),
        Ok(PublishOutcome::AlreadyCommitted { position }) => {
            Ok(Sent::AlreadyCommitted { position })
        }
        Ok(PublishOutcome::Refused { reason }) => Ok(Sent::Refused { reason }),
        Ok(PublishOutcome::OutOfOrder { position, reason }) => {
            Ok(Sent::OutOfOrder { position, reason })
        }
        Ok(PublishOutcome::NotPublisher) => NotSentSnafu {
            dataset,
            cause: "this instance is taking writing it over".to_string(),
        }
        .fail(),
        Ok(PublishOutcome::Conflict { reason }) => Ok(Sent::Conflict { reason }),
        Err(error) => OutcomeUnknownSnafu {
            dataset,
            cause: error.to_string(),
        }
        .fail(),
    }
}

#[cfg(test)]
async fn send_to(
    dataset: &str,
    id: &str,
    url: &str,
    tls: Option<tonic::transport::ClientTlsConfig>,
    batch: &[u8],
    signal: Option<OtlpSignal>,
) -> Result<Sent> {
    send_change_to(
        dataset,
        id,
        url,
        tls,
        Change::StagedFiles(batch.to_vec()),
        signal,
    )
    .await
    .map(|answer| answer.sent)
}

/// Rows of OpenTelemetry signals this instance forwarded to the instance that
/// writes their dataset, and that committed there.
static FORWARDED_RECORDS: LazyLock<Counter<u64>> = LazyLock::new(|| {
    global::meter("otlp")
        .u64_counter("otlp_forwarded_records")
        .with_description(
            "Cumulative number of OpenTelemetry records this instance forwarded to the instance that writes their dataset, and that were stored there.",
        )
        .build()
});

static FORWARD_DURATION_MS: LazyLock<Histogram<f64>> = LazyLock::new(|| {
    global::meter("otlp")
        .f64_histogram("otlp_forward_duration_ms")
        .with_description(
            "Time from sending OpenTelemetry records to the instance that writes their dataset until its answer, per request.",
        )
        .with_unit("ms")
        .with_boundaries(telemetry::DURATION_MS_HISTOGRAM_BUCKETS.to_vec())
        .build()
});

/// The `outcome` label of [`FORWARD_DURATION_MS`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ForwardOutcome {
    Stored,
    NotStored,
    Unknown,
}

impl ForwardOutcome {
    fn of(result: &Result<Answer>) -> Self {
        match result {
            Ok(answer) => match answer.sent {
                Sent::Committed { .. } | Sent::AlreadyCommitted { .. } => Self::Stored,
                Sent::Refused { .. } | Sent::OutOfOrder { .. } | Sent::Conflict { .. } => {
                    Self::NotStored
                }
            },
            Err(Error::NotSent { .. } | Error::ClusterChannelRequired { .. }) => Self::NotStored,
            Err(Error::OutcomeUnknown { .. } | Error::WriterChanged { .. }) => Self::Unknown,
        }
    }

    const fn name(self) -> &'static str {
        match self {
            Self::Stored => "stored",
            Self::NotStored => "not_stored",
            Self::Unknown => "unknown",
        }
    }
}

/// Count `rows` of `signal` that another instance stored in `dataset` for
/// this one: once for each batch, when its commit is known.
pub(crate) fn count_forwarded(dataset: &str, signal: OtlpSignal, rows: u64) {
    FORWARDED_RECORDS.add(
        rows,
        &[
            KeyValue::new("dataset", dataset.to_string()),
            KeyValue::new("signal", signal.name()),
        ],
    );
}

/// Send `change` of `dataset` to instance `id` at `url` ([`request_change`]),
/// and record how long it took and how it ended.
async fn send_change_to(
    dataset: &str,
    id: &str,
    url: &str,
    tls: Option<tonic::transport::ClientTlsConfig>,
    change: Change,
    signal: Option<OtlpSignal>,
) -> Result<Answer> {
    let started = std::time::Instant::now();
    let result = request_change(dataset, id, url, tls, change, signal).await;
    if let Some(signal) = signal {
        FORWARD_DURATION_MS.record(
            started.elapsed().as_secs_f64() * 1000.0,
            &[
                KeyValue::new("dataset", dataset.to_string()),
                KeyValue::new("signal", signal.name()),
                KeyValue::new("outcome", ForwardOutcome::of(&result).name()),
            ],
        );
    }
    result
}

async fn request_change(
    dataset: &str,
    id: &str,
    url: &str,
    tls: Option<tonic::transport::ClientTlsConfig>,
    change: Change,
    signal: Option<OtlpSignal>,
) -> Result<Answer> {
    let unknown = |cause: String| Error::OutcomeUnknown {
        dataset: dataset.to_string(),
        cause,
    };
    // Connected before anything is sent: a failure here sent nothing.
    let mut client = connect(dataset, id, url, tls).await?;
    let request = publish_request(dataset, change, signal);
    // From here on the batch may reach the publisher.
    let reply = match tokio::time::timeout(ANSWER_TIMEOUT, client.publish(request)).await {
        Ok(Ok(reply)) => reply.into_inner(),
        Ok(Err(status)) => return classify_status(&status, dataset, id).map(Answer::of),
        Err(_) => {
            return Err(unknown(format!(
                "its writer '{id}' did not answer within {ANSWER_TIMEOUT:?}"
            )));
        }
    };
    let publisher_takes_no_rows = reply.takes_no_rows;
    classify_reply(reply, dataset, id).map(|sent| Answer {
        sent,
        publisher_takes_no_rows,
        forwarded: true,
    })
}

/// A connection to `dataset`'s writer `id` at `url`, on its internal port.
///
/// # Errors
///
/// [`Error::NotSent`] when it cannot be reached the way this instance may.
async fn connect(
    dataset: &str,
    id: &str,
    url: &str,
    tls: Option<tonic::transport::ClientTlsConfig>,
) -> Result<PublisherServiceClient<tonic::transport::Channel>> {
    let not_sent = |cause: String| Error::NotSent {
        dataset: dataset.to_string(),
        cause,
    };
    let endpoint = tonic::transport::Endpoint::from_shared(url.to_string())
        .map_err(|e| not_sent(format!("its writer's address '{url}' is invalid: {e}")))?
        .connect_timeout(CONNECT_TIMEOUT);
    // Both ends use cluster mTLS or neither does: a batch never goes out in
    // the clear from an instance that has mTLS, and an instance without it
    // cannot reach a writer that accepts only mTLS.
    let endpoint = match (tls, url.starts_with("https://")) {
        (Some(tls), true) => {
            let tls = server_name_for(&endpoint, tls);
            endpoint.tls_config(tls).map_err(|e| {
            not_sent(format!(
                "the cluster mTLS configuration for its writer '{id}' at '{url}' is invalid: {e}"
            ))
        })?
        }
        (None, false) => endpoint,
        (Some(_), false) => {
            return Err(not_sent(format!(
                "its writer '{id}' at '{url}' serves staged batches in plaintext, and this instance sends them only over cluster mTLS; give every instance the same cluster mTLS configuration"
            )));
        }
        (None, true) => {
            return Err(not_sent(format!(
                "its writer '{id}' at '{url}' accepts only cluster mTLS, which this instance does not have; give every instance the same cluster mTLS configuration"
            )));
        }
    };
    let channel = endpoint.connect().await.map_err(|e| {
        not_sent(format!(
            "connecting to its writer '{id}' at '{url}' failed: {e}"
        ))
    })?;
    Ok(PublisherServiceClient::new(channel)
        .max_decoding_message_size(MAX_MESSAGE_BYTES)
        .max_encoding_message_size(MAX_MESSAGE_BYTES))
}

/// The request that sends `change` of `dataset`, holding `signal`'s records if any, in the
/// format that tells a publisher to check the signal ([`SIGNAL_FORMAT`]) when there is one.
fn publish_request(dataset: &str, change: Change, signal: Option<OtlpSignal>) -> PublishRequest {
    PublishRequest {
        format: if signal.is_some() {
            SIGNAL_FORMAT
        } else {
            FORMAT
        },
        dataset: dataset.to_string(),
        change: Some(change),
        signal: signal.map_or_default(|signal| signal.name().to_string()),
    }
}

/// The outcome a publisher's reply states.
fn classify_reply(reply: PublishReply, dataset: &str, id: &str) -> Result<Sent> {
    if reply.format != FORMAT {
        return OutcomeUnknownSnafu {
            dataset,
            cause: format!(
                "its writer '{id}' answered in format {}, which this instance cannot read",
                reply.format
            ),
        }
        .fail();
    }
    match reply.outcome {
        Some(ReplyOutcome::Committed(PublishCommitted { rows })) => Ok(Sent::Committed { rows }),
        Some(ReplyOutcome::AlreadyCommitted(PublishAlreadyCommitted { position })) => {
            Ok(Sent::AlreadyCommitted { position })
        }
        Some(ReplyOutcome::Refused(PublishRefused { reason })) => Ok(Sent::Refused { reason }),
        Some(ReplyOutcome::OutOfOrder(PublishOutOfOrder { position, reason })) => {
            Ok(Sent::OutOfOrder { position, reason })
        }
        Some(ReplyOutcome::Conflict(PublishConflict { reason })) => Ok(Sent::Conflict { reason }),
        // It committed nothing: sending again, to the writer the leases name
        // then, is safe.
        Some(ReplyOutcome::NotPublisher(PublishNotPublisher { publisher })) => NotSentSnafu {
            dataset,
            cause: if publisher.is_empty() {
                format!("instance '{id}' does not write it")
            } else {
                format!("instance '{id}' does not write it; it names '{publisher}' as its writer")
            },
        }
        .fail(),
        None => OutcomeUnknownSnafu {
            dataset,
            cause: format!("its writer '{id}' answered with no outcome"),
        }
        .fail(),
    }
}

/// The outcome an error status from the publisher leaves: the refusals of a
/// request it could not read or the caller may not make are definite, since
/// they come before the commit; anything else may have committed.
fn classify_status(status: &Status, dataset: &str, id: &str) -> Result<Sent> {
    if AppendAgain::is_keyed(status) {
        return WriterChangedSnafu {
            dataset,
            cause: format!("its writer '{id}' answered: {status}"),
        }
        .fail();
    }
    match status.code() {
        tonic::Code::InvalidArgument
        | tonic::Code::PermissionDenied
        | tonic::Code::Unauthenticated => Ok(Sent::Refused {
            reason: format!("its writer '{id}' refused it: {}", status.message()),
        }),
        _ => OutcomeUnknownSnafu {
            dataset,
            cause: format!("its writer '{id}' answered: {status}"),
        }
        .fail(),
    }
}

/// Whether this instance serves `PublisherService` on its internal port
/// (`--node-bind-address`), once `runtime.params.cayenne_vnext` is enabled
/// ([`Runtime::serves_publisher`](crate::Runtime)): only a server (`--role
/// server`, the default) that shares state with other instances through
/// `runtime.state.location` (`shares_state`), and only over cluster mTLS or,
/// without it, in plaintext by `--allow-insecure-connections`. Without
/// shared state no other instance stages batches for it. A cluster scheduler
/// or executor keeps its accelerations on the `SQLite` metastore, which
/// shares none.
#[must_use]
pub fn serves_publisher(cluster: &ResolvedClusterConfig, shares_state: bool) -> bool {
    shares_state
        && cluster.role() == Role::Server
        && (cluster.tls_enabled() || cluster.allow_insecure_connections())
}

/// `tls` checking the writer's certificate against the host of `endpoint`'s
/// address, given without the brackets of an IPv6 address, which the TLS
/// connector would otherwise take for part of a DNS name and refuse.
fn server_name_for(
    endpoint: &tonic::transport::Endpoint,
    tls: tonic::transport::ClientTlsConfig,
) -> tonic::transport::ClientTlsConfig {
    match endpoint.uri().host() {
        Some(host) if host.starts_with('[') => {
            tls.domain_name(host.trim_start_matches('[').trim_end_matches(']'))
        }
        _ => tls,
    }
}

/// Where other instances send this one staged batches:
/// `https://<host>:<internal port>` (`http://` without cluster mTLS), when it
/// serves `PublisherService`
/// ([`serves_publisher`]); `None` otherwise, and an instance that names no
/// address commits only the batches it stages itself. The host is the node
/// advertise address, else the internal bind address when it names one
/// interface, else an address of the bind address's family this host's name
/// resolves to. Under cluster mTLS the host must be one the instance's
/// certificate names, and this host's name is tried before its address; when
/// the certificate names none of them, the instance names no address.
#[must_use]
pub fn internal_endpoint(cluster: &ResolvedClusterConfig, shares_state: bool) -> Option<String> {
    internal_endpoint_resolving(cluster, shares_state, |host, port| {
        std::net::ToSocketAddrs::to_socket_addrs(&(host, port)).map_or_default(Iterator::collect)
    })
}

/// [`internal_endpoint`], resolving this host's name with `resolve`.
fn internal_endpoint_resolving(
    cluster: &ResolvedClusterConfig,
    shares_state: bool,
    resolve: impl FnOnce(&str, u16) -> Vec<std::net::SocketAddr>,
) -> Option<String> {
    if !serves_publisher(cluster, shares_state) {
        return None;
    }
    let tls = cluster.tls_config();
    // Over cluster mTLS when it is configured, in plaintext otherwise.
    let scheme = if tls.is_some() { "https" } else { "http" };
    let bind = cluster.node_bind_address();
    let port = bind.port();
    // Under mTLS a stager checks the writer's certificate against the host it
    // dials, so only a host the certificate names will do; the hostname is
    // then tried before its address, as certificates usually name hosts.
    let named = |host: &str| tls.is_none_or(|tls| tls.self_certificate_names_host(host));
    let url = |host: &str| {
        if host.contains(':') && !host.starts_with('[') {
            format!("{scheme}://[{host}]:{port}")
        } else {
            format!("{scheme}://{host}:{port}")
        }
    };
    // An address set to advertise is the one other instances dial.
    if let Some(host) = cluster
        .node_advertise_address()
        .filter(|host| !host.is_empty())
    {
        return named(host).then(|| url(host));
    }
    let hostname = gethostname::gethostname().to_string_lossy().into_owned();
    if !bind.ip().is_unspecified() {
        let host = bind.ip().to_string();
        if named(&host) {
            return Some(url(&host));
        }
        // A listener on one address is reached by this host's name only
        // where the name resolves to that address.
        return (named(&hostname)
            && resolve(&hostname, port)
                .iter()
                .any(|addr| addr.ip() == bind.ip()))
        .then(|| url(&hostname));
    }
    if tls.is_some() && named(&hostname) {
        return Some(url(&hostname));
    }
    // A wildcard listener accepts only its own family's connections: the
    // first such address of this host the certificate names, if any.
    resolve(&hostname, port)
        .into_iter()
        .filter(|addr| {
            addr.is_ipv4() == bind.is_ipv4()
                && !addr.ip().is_loopback()
                && !addr.ip().is_unspecified()
        })
        .map(|addr| addr.ip().to_string())
        .find(|host| named(host))
        .map(|host| url(&host))
}

/// Logged when an instance serves `PublisherService` over cluster mTLS but
/// names no address for it ([`internal_endpoint`]): its certificate names no
/// host other instances could dial, of those [`internal_endpoint`] tries for
/// `bind_address` and `advertise_address` (`--node-advertise-address`).
#[must_use]
pub fn unnamed_publisher_message(
    bind_address: std::net::SocketAddr,
    advertise_address: Option<&str>,
) -> String {
    let unnamed = match advertise_address.filter(|host| !host.is_empty()) {
        Some(host) => {
            format!("its cluster certificate does not name `--node-advertise-address` '{host}'")
        }
        None if bind_address.ip().is_unspecified() => "its cluster certificate names neither this host's name nor an address that name resolves to, of the bind address's family and not a loopback address".to_string(),
        None => format!(
            "its cluster certificate names neither the bind address {} nor a name of this host that resolves to it",
            bind_address.ip()
        ),
    };
    format!(
        "Other instances cannot send staged batches to this instance's internal port {bind_address}, so the datasets it writes take no rows staged elsewhere: {unnamed}. Set `--node-advertise-address` to a host the certificate names, or issue the certificate for that host with `spice cluster tls add`."
    )
}

/// For end-to-end tests: when set to `enabled`, this instance serves
/// [`TEST_HOOK_PATH`], which stages rows as a batch here and sends it to the
/// dataset's publisher. Not a setting.
const TEST_HOOK_ENV: &str = "SPICE_TEST_STAGED_INGEST_HOOK";

/// The path of the staged-ingest test hook ([`test_hook`]).
pub const TEST_HOOK_PATH: &str = "/v1/test/staged_batches";

/// Whether this instance serves [`TEST_HOOK_PATH`].
#[must_use]
pub fn test_hook_enabled() -> bool {
    std::env::var(TEST_HOOK_ENV).is_ok_and(|value| value == "enabled")
}

#[derive(serde::Deserialize)]
struct TestHookRequest {
    dataset: String,
    slice: String,
    number: u64,
    /// SQL whose rows are the batch; its columns are the dataset's.
    sql: String,
    /// The form to stage each batch in: `rows` (the batch carries its rows;
    /// staging fails, and the request with it, for a batch that cannot;
    /// see [`test_hook_stage`] for how its rows are dated) or `files` (its
    /// rows are written as data files). Absent, the engine picks, as it does
    /// for the batches of an ingest path.
    #[serde(default)]
    form: Option<TestHookForm>,
    /// How many times to send the one staged batch.
    #[serde(default = "one")]
    sends: usize,
    /// After the `sends`, while the last outcome is `not_sent` or
    /// `outcome_unknown`, send the same batch again every half second for up
    /// to this many seconds, as a stager that must land the batch does; the
    /// last outcome is answered as `final`.
    #[serde(default)]
    resend_until_definite_secs: u64,
    /// With `senders` above 0, a load instead: `senders` slices,
    /// `<slice>-1` through `<slice>-<senders>`, each staging `batches`
    /// batches of the SQL's rows first, then sending them from a task of its
    /// own, each batch once its predecessor is answered definitely (resent
    /// while not sent or of unknown outcome). Answers each send's latency.
    /// `{sender}` and `{batch}` in the SQL are replaced by the slice's index
    /// and the batch's number, so each batch can hold rows of its own.
    #[serde(default)]
    senders: usize,
    #[serde(default)]
    batches: u64,
}

fn one() -> usize {
    1
}

/// [`TestHookRequest::form`].
#[derive(Clone, Copy, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
enum TestHookForm {
    Rows,
    Files,
}

impl TestHookRequest {
    fn stage_as(&self) -> StageBatchAs {
        match self.form {
            None => StageBatchAs::EngineChoice,
            Some(TestHookForm::Rows) => StageBatchAs::Rows,
            Some(TestHookForm::Files) => StageBatchAs::Files,
        }
    }
}

/// Stage the rows a request's SQL returns as batch `number` of `slice` of
/// `dataset` on this instance, in the form the request's `form` names (the
/// engine's choice when it names none), then send that one batch `sends`
/// times to the dataset's publisher, answering with the `form` the batch was
/// staged in (`rows` or `files`) and each send's outcome in order:
/// `committed` (`rows`), `already_committed` (`position`), `refused`
/// (`reason`), `out_of_order` (`position`, `reason`), `not_sent` or
/// `outcome_unknown` (`cause`). With
/// `resend_until_definite_secs`, it then sends the same batch again until an
/// answer is definite, and answers the last as `final`, with the number of
/// `resends`.
pub async fn test_hook(body: axum::body::Bytes) -> axum::response::Response {
    use axum::response::IntoResponse;
    let bad_request = |error: String| {
        (
            axum::http::StatusCode::BAD_REQUEST,
            axum::Json(serde_json::json!({ "error": error })),
        )
            .into_response()
    };
    let request: TestHookRequest = match serde_json::from_slice(&body) {
        Ok(request) => request,
        Err(error) => return bad_request(error.to_string()),
    };
    let context = RequestContext::current(AsyncMarker::new().await);
    let df = get_current_datafusion(&context);
    if request.senders > 0 {
        return match test_hook_load(&df, &request).await {
            Ok(answer) => axum::Json(answer).into_response(),
            Err(error) => bad_request(error),
        };
    }
    let staged =
        match test_hook_stage(&df, &request, &request.sql, &request.slice, request.number).await {
            Ok(staged) => staged,
            Err(error) => return bad_request(error),
        };
    let form = staged.form.name();
    let batch = staged.bytes;
    let mut outcomes = Vec::with_capacity(request.sends);
    for _ in 0..request.sends {
        outcomes.push(test_hook_send(&df, &request.dataset, &batch).await);
    }
    if request.resend_until_definite_secs == 0 {
        return axum::Json(serde_json::json!({ "form": form, "outcomes": outcomes }))
            .into_response();
    }
    let deadline =
        tokio::time::Instant::now() + Duration::from_secs(request.resend_until_definite_secs);
    let mut last = outcomes.last().cloned().unwrap_or(serde_json::Value::Null);
    let mut resends = 0_u64;
    while matches!(
        last.get("outcome").and_then(serde_json::Value::as_str),
        Some("not_sent" | "outcome_unknown")
    ) && tokio::time::Instant::now() < deadline
    {
        tokio::time::sleep(Duration::from_millis(500)).await;
        last = test_hook_send(&df, &request.dataset, &batch).await;
        resends += 1;
    }
    axum::Json(serde_json::json!({
        "form": form,
        "outcomes": outcomes,
        "final": last,
        "resends": resends,
    }))
    .into_response()
}

/// Stage the rows of `sql` as batch `number` of `slice`, in the form the
/// request names. The engine dates a batch that carries its rows by a time of
/// the store this instance read moments ago, which the ingest path's earlier
/// batches give it and a test's first batch has not. So when a batch asked
/// for as `rows` is not staged, the same rows are staged once as data files,
/// in a batch that is never sent, which reads that time, and the batch is
/// staged again; what then keeps it from carrying its rows is the error.
async fn test_hook_stage(
    df: &DataFusion,
    request: &TestHookRequest,
    sql: &str,
    slice: &str,
    number: u64,
) -> std::result::Result<StagedBatch, String> {
    let stage = |form: StageBatchAs| async move {
        let data = df
            .ctx
            .sql(sql)
            .await
            .map_err(|error| error.to_string())?
            .execute_stream()
            .await
            .map_err(|error| error.to_string())?;
        stage_as(df, &request.dataset, data, slice, number, form, None, None).await
    };
    let form = request.stage_as();
    let staged = stage(form).await;
    if staged.is_ok() || form != StageBatchAs::Rows {
        return staged;
    }
    stage(StageBatchAs::Files).await?;
    stage(form).await
}

/// The test hook's load ([`TestHookRequest::senders`]): stage every batch,
/// then send each slice's batches in order from a task per slice, all slices
/// at once. Answers the count of batches staged in each form (`forms`), the
/// count of each final outcome, the time from the first send to the last
/// answer, and every send's latency in milliseconds, in order of answer.
async fn test_hook_load(
    df: &Arc<DataFusion>,
    request: &TestHookRequest,
) -> std::result::Result<serde_json::Value, String> {
    let mut slices = Vec::with_capacity(request.senders);
    let mut forms = std::collections::BTreeMap::<&'static str, u64>::new();
    for sender in 1..=request.senders {
        let slice = format!("{}-{sender}", request.slice);
        let mut batches = Vec::new();
        for number in 1..=request.batches {
            let sql = request
                .sql
                .replace("{sender}", &sender.to_string())
                .replace("{batch}", &number.to_string());
            let staged = test_hook_stage(df, request, &sql, &slice, number).await?;
            *forms.entry(staged.form.name()).or_default() += 1;
            batches.push(staged.bytes);
        }
        slices.push(batches);
    }
    let started = tokio::time::Instant::now();
    let tasks: Vec<_> = slices
        .into_iter()
        .map(|batches| {
            let df = Arc::clone(df);
            let dataset = request.dataset.clone();
            tokio::spawn(async move {
                let mut sends = Vec::new();
                for batch in batches {
                    loop {
                        let sent = tokio::time::Instant::now();
                        let answer = test_hook_send(&df, &dataset, &batch).await;
                        let outcome = answer
                            .get("outcome")
                            .and_then(serde_json::Value::as_str)
                            .unwrap_or_default()
                            .to_string();
                        sends.push((sent.elapsed().as_secs_f64() * 1000.0, outcome.clone()));
                        if !matches!(outcome.as_str(), "not_sent" | "outcome_unknown") {
                            break;
                        }
                        tokio::time::sleep(Duration::from_millis(50)).await;
                    }
                }
                sends
            })
        })
        .collect();
    let mut latencies = Vec::new();
    let mut outcomes = std::collections::BTreeMap::<String, u64>::new();
    for task in tasks {
        for (latency, outcome) in task.await.map_err(|error| error.to_string())? {
            latencies.push(latency);
            *outcomes.entry(outcome).or_default() += 1;
        }
    }
    let elapsed_ms = started.elapsed().as_secs_f64() * 1000.0;
    let answer = serde_json::json!({
        "senders": request.senders,
        "batches": request.batches,
        "forms": forms,
        "elapsed_ms": elapsed_ms,
        "outcomes": outcomes,
        "latencies_ms": latencies,
    });
    // Logged too, for a load run whose answer its driver cannot keep.
    tracing::warn!(
        "Sent a load of staged batches of dataset '{}' for a test ({TEST_HOOK_ENV}): {answer}",
        request.dataset
    );
    Ok(answer)
}

/// One send of the test hook's batch, as the hook answers it.
async fn test_hook_send(df: &DataFusion, dataset: &str, batch: &[u8]) -> serde_json::Value {
    match send(df, dataset, batch, None)
        .await
        .map(|answer| answer.sent)
    {
        Ok(Sent::Committed { rows }) => {
            serde_json::json!({ "outcome": "committed", "rows": rows })
        }
        Ok(Sent::AlreadyCommitted { position }) => {
            serde_json::json!({ "outcome": "already_committed", "position": position })
        }
        Ok(Sent::Refused { reason }) => {
            serde_json::json!({ "outcome": "refused", "reason": reason })
        }
        Ok(Sent::OutOfOrder { position, reason }) => {
            serde_json::json!({ "outcome": "out_of_order", "position": position, "reason": reason })
        }
        Ok(Sent::Conflict { reason }) => {
            serde_json::json!({ "outcome": "conflict", "reason": reason })
        }
        Err(Error::NotSent { cause, .. }) => {
            serde_json::json!({ "outcome": "not_sent", "cause": cause })
        }
        Err(Error::OutcomeUnknown { cause, .. } | Error::WriterChanged { cause, .. }) => {
            serde_json::json!({ "outcome": "outcome_unknown", "cause": cause })
        }
        Err(error @ Error::ClusterChannelRequired { .. }) => {
            serde_json::json!({ "outcome": "cluster_channel_required", "error": error.to_string() })
        }
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;

    /// The test hook stages a batch in the form its request names, and in
    /// the engine's choice when it names none; a form it does not know is
    /// refused rather than read as one it does.
    #[test]
    fn the_test_hook_reads_the_form_to_stage_a_batch_in() {
        let request = |form: &str| {
            serde_json::from_str::<TestHookRequest>(&format!(
                r#"{{"dataset": "d", "slice": "s", "number": 1, "sql": "SELECT 1"{form}}}"#
            ))
            .map(|request| request.stage_as())
            .map_err(|error| error.to_string())
        };
        assert_eq!(request(""), Ok(StageBatchAs::EngineChoice));
        assert_eq!(request(r#", "form": "rows""#), Ok(StageBatchAs::Rows));
        assert_eq!(request(r#", "form": "files""#), Ok(StageBatchAs::Files));
        let refused = request(r#", "form": "auto""#).expect_err("an unknown form is refused");
        assert!(
            refused.contains("unknown variant `auto`, expected `rows` or `files`"),
            "got: {refused}"
        );
    }

    fn reply(outcome: Option<ReplyOutcome>) -> PublishReply {
        PublishReply {
            format: FORMAT,
            outcome,
            takes_no_rows: false,
        }
    }

    /// A dataset's writer is found under every name of its table, before the table loads (from
    /// the writers kept under the table's names) and after (through the table, which records the
    /// name the dataset loaded with); never under a name of a table in another catalog or schema.
    #[tokio::test]
    async fn a_writer_is_known_under_every_name_of_its_table() {
        let df = instance(&["--allow-insecure-connections"], "w", "http://127.0.0.1:1").await;
        let keep = |name: TableReference, writer: &str| {
            let (_, watch) = tokio::sync::watch::channel(Some(Arc::<str>::from(writer)));
            df.runtime_status().set_dataset_writer(&name, watch);
        };
        // Datasets named `public.ev2` and `other.t`, whose tables are not loaded.
        keep(TableReference::partial("public", "ev2"), "w2");
        keep(TableReference::partial("other", "t"), "x");
        for (name, writer) in [
            ("public.ev2", "w2"),
            ("ev2", "w2"),
            ("spice.public.ev2", "w2"),
            ("other.t", "x"),
            ("spice.other.t", "x"),
        ] {
            assert_eq!(known_writer(&df, name).as_deref(), Some(writer), "{name}");
        }
        for name in [
            "foo.public.ev2",
            "foo.other.t",
            "t",
            "public.t",
            "spice.public.t",
        ] {
            assert_eq!(known_writer(&df, name), None, "{name}");
        }
        // Before a table loads, spellings of the table that keep different writers name none,
        // whichever spelling is asked: a stale entry never wins.
        keep(TableReference::bare("ev3"), "w3");
        keep(TableReference::full("spice", "public", "ev3"), "stale");
        for name in ["ev3", "public.ev3", "spice.public.ev3"] {
            assert_eq!(known_writer(&df, name), None, "{name}");
        }
        // A writer kept only under the full name is found under the shorter ones.
        keep(TableReference::full("spice", "public", "ev4"), "w4");
        for name in ["ev4", "public.ev4"] {
            assert_eq!(known_writer(&df, name).as_deref(), Some("w4"), "{name}");
        }
        // A spelling whose writer is not elected yet disagrees with one that names a writer.
        keep(TableReference::bare("ev5"), "w5");
        let (_, unelected) = tokio::sync::watch::channel(None::<Arc<str>>);
        df.runtime_status()
            .set_dataset_writer(&TableReference::partial("public", "ev5"), unelected);
        for name in ["ev5", "public.ev5", "spice.public.ev5"] {
            assert_eq!(known_writer(&df, name), None, "{name}");
        }
        // `instance` keeps writer `w` for `ev`: found under every name of its table before the
        // table loads, and after, never under a name of `ev` in another schema.
        for name in ["other.ev", "spice.other.ev"] {
            assert_eq!(known_writer(&df, name), None, "{name}");
        }
        let ev_names = ["ev", "public.ev", "spice.public.ev"];
        for name in ev_names {
            assert_eq!(
                known_writer(&df, name).as_deref(),
                Some("w"),
                "{name} before the table loads"
            );
        }
        let schema = Arc::new(arrow::datatypes::Schema::new(vec![
            arrow::datatypes::Field::new("x", arrow::datatypes::DataType::Int64, true),
        ]));
        let mem = || -> Arc<dyn datafusion::datasource::TableProvider> {
            Arc::new(
                datafusion::datasource::MemTable::try_new(Arc::clone(&schema), vec![vec![]])
                    .expect("mem table should be created"),
            )
        };
        // `ev` loads: its table serves `spice.public.ev`. Stale writers kept under its other
        // spellings, one naming this instance, do not change whom every name of it finds.
        let mut builder = AcceleratedTable::builder(
            df.runtime_status(),
            TableReference::bare("ev"),
            Arc::new(crate::federated::FederatedTable::new_unchecked(mem())),
            "test".to_string(),
            mem(),
            crate::accelerated::refresh::Refresh::new(
                crate::component::dataset::acceleration::RefreshMode::Disabled,
            ),
            tokio::runtime::Handle::current(),
        );
        builder.initial_load_complete(true);
        let loaded =
            Arc::new(builder.build().await.expect("table should be built")).table_provider();
        df.ctx
            .register_table(
                TableReference::full("spice", "public", "ev"),
                Arc::clone(&loaded),
            )
            .expect("table should be registered");
        let here = util::instance_id::instance_id().to_string();
        keep(TableReference::partial("public", "ev"), "stale");
        keep(TableReference::full("spice", "public", "ev"), &here);
        for name in ev_names {
            assert_eq!(known_writer(&df, name).as_deref(), Some("w"), "{name}");
            // Staged batches and appends of every name of the table go to that writer.
            assert!(
                matches!(find_publisher(&df, name), Ok(Destination::At { ref id, .. }) if id == "w"),
                "{name}: a staged batch goes to the writer"
            );
            assert!(
                matches!(append_to(&df, name), AppendTo::Instance(ref id) if id == "w"),
                "{name}: an append goes to the writer"
            );
            // The stale entry naming this instance does not make it the publisher: an inline
            // append is not written here.
            assert!(
                matches!(
                    append_inline_rows(&df, name, &[], None).await,
                    Ok(PublishOutcome::NotPublisher)
                ),
                "{name}: an inline append to a table another instance writes is not written here"
            );
        }
        assert_eq!(known_writer(&df, "foo.public.ev"), None);
        // A name served through another dataset's table (as a `localpod:` dataset reads its
        // parent) finds no writer, and takes no inline append.
        df.ctx
            .register_table(TableReference::full("spice", "public", "child"), loaded)
            .expect("table should be registered");
        assert_eq!(known_writer(&df, "child"), None);
        assert!(matches!(
            append_inline_rows(&df, "child", &[], None).await,
            Ok(PublishOutcome::NotPublisher)
        ));
    }

    /// An inline append is written by the instance that writes the table, under every name of
    /// the table: each spelling's rows are stored, in order.
    #[tokio::test]
    async fn an_inline_append_is_written_under_every_name_of_its_table() {
        let df = instance(&["--allow-insecure-connections"], "w", "http://127.0.0.1:1").await;
        let here = util::instance_id::instance_id().to_string();
        let local = TableReference::bare("local");
        let (_, writer) = tokio::sync::watch::channel(Some(Arc::<str>::from(here.as_str())));
        df.runtime_status().set_dataset_writer(&local, writer);
        let schema = Arc::new(arrow::datatypes::Schema::new(vec![
            arrow::datatypes::Field::new("x", arrow::datatypes::DataType::Int64, true),
        ]));
        let mem = || -> Arc<dyn datafusion::datasource::TableProvider> {
            Arc::new(
                datafusion::datasource::MemTable::try_new(Arc::clone(&schema), vec![vec![]])
                    .expect("mem table should be created"),
            )
        };
        let mut builder = AcceleratedTable::builder(
            df.runtime_status(),
            local.clone(),
            Arc::new(crate::federated::FederatedTable::new_unchecked(mem())),
            "test".to_string(),
            mem(),
            crate::accelerated::refresh::Refresh::new(
                crate::component::dataset::acceleration::RefreshMode::Disabled,
            ),
            tokio::runtime::Handle::current(),
        );
        builder.write_to_accelerator_only();
        builder.initial_load_complete(true);
        let table = builder.build().await.expect("table should be built");
        df.ctx
            .register_table(
                TableReference::full("spice", "public", "local"),
                Arc::new(table).table_provider(),
            )
            .expect("table should be registered");
        df.mark_dataset_writable(&local)
            .expect("table should be marked writable");
        let stored = || async {
            df.ctx
                .sql("SELECT x FROM spice.public.local ORDER BY x")
                .await
                .expect("query should plan")
                .collect()
                .await
                .expect("query should run")
                .iter()
                .flat_map(|batch| {
                    batch
                        .column(0)
                        .as_any()
                        .downcast_ref::<arrow::array::Int64Array>()
                        .expect("x is Int64")
                        .values()
                        .to_vec()
                })
                .collect::<Vec<i64>>()
        };
        // Each append is stored when it is acknowledged, before the next is sent.
        let mut expected = Vec::new();
        for (value, name) in [
            (1_i64, "local"),
            (2, "public.local"),
            (3, "spice.public.local"),
        ] {
            let batch = RecordBatch::try_new(
                Arc::clone(&schema),
                vec![Arc::new(arrow::array::Int64Array::from(vec![value]))],
            )
            .expect("batch should be built");
            let encoded = encode_inline_rows(&batch, usize::MAX).expect("rows should encode");
            assert_eq!(encoded.len(), 1);
            assert!(
                matches!(
                    append_inline_rows(&df, name, &encoded[0], None).await,
                    Ok(PublishOutcome::Committed { rows: 1 })
                ),
                "{name}: the writer stores the append"
            );
            expected.push(value);
            assert_eq!(stored().await, expected, "{name}");
        }
    }

    /// A batch of a signal's records goes in format 2, which a publisher that reads only
    /// format 1 refuses before committing anything, rather than commit it unchecked; the
    /// publisher reads back the signal it was sent, and refuses a request whose format and
    /// signal disagree.
    #[test]
    fn a_batch_of_a_signal_is_sent_in_the_format_that_checks_it() {
        let change = || Change::InlineRows(vec![1, 2, 3]);
        let plain = publish_request("d", change(), None);
        assert_eq!((plain.format, plain.signal.as_str()), (1, ""));
        assert_eq!(
            request_signal(&plain).expect("a plain request is read"),
            None
        );
        for signal in OtlpSignal::ALL {
            let request = publish_request("d", change(), Some(signal));
            assert_eq!(
                (request.format, request.signal.as_str()),
                (2, signal.name())
            );
            assert_eq!(
                request_signal(&request).expect("a signal's request is read"),
                Some(signal)
            );
        }
        let unnamed = PublishRequest {
            signal: String::new(),
            ..publish_request("d", change(), Some(OtlpSignal::Traces))
        };
        let named_in_format_1 = PublishRequest {
            format: FORMAT,
            ..publish_request("d", change(), Some(OtlpSignal::Traces))
        };
        let unknown = PublishRequest {
            signal: "spans".to_string(),
            ..publish_request("d", change(), Some(OtlpSignal::Traces))
        };
        for request in [unnamed, named_in_format_1, unknown] {
            let status = request_signal(&request).expect_err("the request is refused");
            assert_eq!(status.code(), tonic::Code::InvalidArgument, "{status:?}");
        }
    }

    #[test]
    fn a_reply_is_definite_unless_it_says_nothing_was_committed_or_states_nothing() {
        assert_eq!(
            classify_reply(
                reply(Some(ReplyOutcome::Committed(PublishCommitted { rows: 3 }))),
                "t",
                "a"
            )
            .expect("committed"),
            Sent::Committed { rows: 3 }
        );
        assert_eq!(
            classify_reply(
                reply(Some(ReplyOutcome::AlreadyCommitted(
                    PublishAlreadyCommitted { position: 4 }
                ))),
                "t",
                "a"
            )
            .expect("already committed"),
            Sent::AlreadyCommitted { position: 4 }
        );
        assert_eq!(
            classify_reply(
                reply(Some(ReplyOutcome::Refused(PublishRefused {
                    reason: "incomplete".to_string()
                }))),
                "t",
                "a"
            )
            .expect("refused"),
            Sent::Refused {
                reason: "incomplete".to_string()
            }
        );
        assert_eq!(
            classify_reply(
                reply(Some(ReplyOutcome::OutOfOrder(PublishOutOfOrder {
                    position: 2,
                    reason: "batch 4 before batch 3".to_string()
                }))),
                "t",
                "a"
            )
            .expect("out of order"),
            Sent::OutOfOrder {
                position: 2,
                reason: "batch 4 before batch 3".to_string()
            }
        );
        assert!(matches!(
            classify_reply(
                reply(Some(ReplyOutcome::NotPublisher(PublishNotPublisher {
                    publisher: "b".to_string()
                }))),
                "t",
                "a"
            ),
            Err(Error::NotSent { cause, .. }) if cause.contains("names 'b'")
        ));
        assert!(matches!(
            classify_reply(
                reply(Some(ReplyOutcome::Conflict(PublishConflict {
                    reason: "schema changed".to_string()
                }))),
                "t",
                "a"
            ),
            Ok(Sent::Conflict { reason }) if reason == "schema changed"
        ));
        assert!(matches!(
            classify_reply(reply(None), "t", "a"),
            Err(Error::OutcomeUnknown { .. })
        ));
        assert!(matches!(
            classify_reply(
                PublishReply {
                    format: FORMAT + 1,
                    outcome: Some(ReplyOutcome::Committed(PublishCommitted { rows: 1 })),
                    takes_no_rows: false,
                },
                "t",
                "a"
            ),
            Err(Error::OutcomeUnknown { .. })
        ));
    }

    /// Only a refusal the publisher makes before it commits anything is
    /// definite; every other status, `UNAVAILABLE` included (a connection
    /// lost after the request left), may follow a commit.
    #[test]
    fn a_status_is_an_unknown_outcome_unless_it_refuses_the_request() {
        for code in [
            tonic::Code::InvalidArgument,
            tonic::Code::PermissionDenied,
            tonic::Code::Unauthenticated,
        ] {
            assert!(
                matches!(
                    classify_status(&Status::new(code, "no"), "t", "a"),
                    Ok(Sent::Refused { .. })
                ),
                "{code:?}"
            );
        }
        for code in [
            tonic::Code::Unavailable,
            tonic::Code::Internal,
            tonic::Code::Unknown,
            tonic::Code::DeadlineExceeded,
            tonic::Code::Cancelled,
            tonic::Code::NotFound,
            tonic::Code::Aborted,
        ] {
            assert!(
                matches!(
                    classify_status(&Status::new(code, "no"), "t", "a"),
                    Err(Error::OutcomeUnknown { .. })
                ),
                "{code:?}"
            );
        }
        // Only the writer's own mark says that rows may be stored twice.
        let error = crate::datafusion::Error::AppendGroupOutcomeUnknown {
            table_name: "t".to_string(),
        };
        let outcome = classify_status(&AppendAgain::keyed_status(&error), "t", "a");
        assert_eq!(
            ForwardOutcome::of(&outcome.map(Answer::of)),
            ForwardOutcome::Unknown
        );
        let marked = AppendAgain::keyed_status(&error);
        assert!(matches!(
            classify_status(&marked, "t", "a"),
            Err(Error::WriterChanged { dataset, .. }) if dataset == "t"
        ));
        let mut other_value = marked.clone();
        other_value.metadata_mut().insert(
            AppendAgain::KEYED,
            tonic::metadata::MetadataValue::from_static("false"),
        );
        let other_code =
            Status::with_metadata(tonic::Code::Internal, "failed", marked.metadata().clone());
        for status in [Status::aborted("aborted"), other_value, other_code] {
            assert!(
                matches!(
                    classify_status(&status, "t", "a"),
                    Err(Error::OutcomeUnknown { .. })
                ),
                "{status:?}"
            );
        }
    }

    fn cluster_config(args: &[&str]) -> ResolvedClusterConfig {
        use clap::Parser;
        let config = crate::config::ClusterConfig::try_parse_from(
            std::iter::once("spiced").chain(args.iter().copied()),
        )
        .expect("arguments should parse");
        ResolvedClusterConfig::try_new(config).expect("the node should start")
    }

    /// Only a server under the insecure opt-in, without cluster mTLS, serves
    /// `PublisherService`, so only it names an internal address in the leases
    /// it holds: its advertise address, else its internal bind address, at its
    /// internal port; never its public Flight port.
    #[test]
    fn only_an_insecure_server_names_its_internal_address() {
        let insecure_server = |extra: &[&str]| {
            let mut args = vec!["--allow-insecure-connections"];
            args.extend_from_slice(extra);
            cluster_config(&args)
        };
        let advertised = insecure_server(&[
            "--node-advertise-address",
            "10.0.0.7",
            "--node-bind-address",
            "0.0.0.0:50099",
        ]);
        assert!(serves_publisher(&advertised, true));
        assert_eq!(
            internal_endpoint(&advertised, true),
            Some("http://10.0.0.7:50099".to_string())
        );
        let explicit =
            insecure_server(&["--role", "server", "--node-bind-address", "127.0.0.1:50098"]);
        assert!(serves_publisher(&explicit, true));
        assert_eq!(
            internal_endpoint(&explicit, true),
            Some("http://127.0.0.1:50098".to_string())
        );
        // Without the opt-in, nothing is served or named.
        let plain = cluster_config(&["--node-advertise-address", "10.0.0.7"]);
        assert!(!serves_publisher(&plain, true));
        assert_eq!(internal_endpoint(&plain, true), None);
        // Other roles serve no `PublisherService`.
        for role in [
            vec!["--role", "sidecar", "--node-advertise-address", "10.0.0.7"],
            vec![
                "--role",
                "scheduler",
                "--node-advertise-address",
                "10.0.0.5",
            ],
            vec![
                "--role",
                "executor",
                "--scheduler-address",
                "http://10.0.0.5:50052",
                "--node-advertise-address",
                "10.0.0.6",
            ],
        ] {
            let config = insecure_server(&role);
            assert!(!serves_publisher(&config, true), "{role:?}");
            assert_eq!(internal_endpoint(&config, true), None, "{role:?}");
        }
    }

    /// A server with cluster mTLS serves `PublisherService` over it, and names
    /// an `https` address, even when the insecure opt-in is also given: the
    /// opt-in never downgrades an instance that has mTLS to plaintext.
    #[test]
    fn with_cluster_mtls_and_the_insecure_opt_in_the_publisher_is_served_over_mtls() {
        let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
        let dir = tempfile::tempdir().expect("temp dir should be created");
        let pki = test_framework::pki::init_pki(dir.path()).expect("cluster PKI should be created");
        let args = mtls_args(&pki, "publisher");
        let mut args: Vec<&str> = args.iter().map(String::as_str).collect();
        args.extend([
            "--allow-insecure-connections",
            "--node-advertise-address",
            "127.0.0.1",
        ]);
        let config = cluster_config(&args);
        assert!(config.tls_enabled());
        assert!(serves_publisher(&config, true));
        assert!(
            !serves_publisher(&config, false),
            "no shared state, no publisher"
        );
        let endpoint = internal_endpoint(&config, true).expect("a publisher names its address");
        assert!(endpoint.starts_with("https://127.0.0.1:"), "{endpoint}");
    }

    /// A `DataFusion` for an instance started with `args` that knows instance
    /// `writer` writes dataset `ev`, reached at `endpoint`, and has no
    /// dataset loaded.
    pub(crate) async fn instance(args: &[&str], writer: &str, endpoint: &str) -> DataFusion {
        instance_on(args, writer, endpoint, tokio::runtime::Handle::current()).await
    }

    /// [`instance`], with `io_runtime` as the runtime spiced was started on.
    async fn instance_on(
        args: &[&str],
        writer: &str,
        endpoint: &str,
        io_runtime: tokio::runtime::Handle,
    ) -> DataFusion {
        let status = runtime_status::RuntimeStatus::new();
        let (_, writer_watch) = tokio::sync::watch::channel(Some(Arc::<str>::from(writer)));
        status.set_dataset_writer(&TableReference::bare("ev"), writer_watch);
        util::instance_id::record_instance_endpoint(writer, endpoint);
        DataFusion::builder(
            status,
            crate::Runtime::builder()
                .build()
                .await
                .accelerator_engine_registry(),
            io_runtime,
        )
        .with_cluster_config(cluster_config(args))
        .max_concurrent_queries(None)
        .build()
    }

    /// The `--node-mtls-*` arguments of a node that trusts `pki`'s CA and
    /// presents a certificate it issues as `name`.
    fn mtls_args(pki: &test_framework::pki::PkiConfig, name: &str) -> Vec<String> {
        let path = |p: &std::path::Path| p.to_str().expect("utf-8 path").to_string();
        let cert = pki.create_client_cert(name).expect("node certificate");
        vec![
            "--node-mtls-ca-certificate-file".to_string(),
            path(&pki.ca_cert_path),
            "--node-mtls-certificate-file".to_string(),
            path(&cert.cert_path),
            "--node-mtls-key-file".to_string(),
            path(&cert.key_path),
        ]
    }

    pub(crate) async fn quiet_listener() -> tokio::net::TcpListener {
        tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("listener should bind")
    }

    async fn assert_no_connection(quiet: &tokio::net::TcpListener) {
        assert!(
            tokio::time::timeout(Duration::from_millis(500), quiet.accept())
                .await
                .is_err(),
            "a refused batch opens no connection"
        );
    }

    /// Serves `PublisherService` for `publisher` on a loopback port, as the
    /// internal port does, and returns its URL.
    /// Serves `publisher`'s `PublisherService` on a free local port, over
    /// cluster mTLS when its cluster configuration has it; returns its URL.
    async fn serve(publisher: DataFusion) -> (String, tokio_util::sync::CancellationToken) {
        let listener = quiet_listener().await;
        let scheme = if publisher.cluster_config.tls_enabled() {
            "https"
        } else {
            "http"
        };
        let url = format!(
            "{scheme}://{}",
            listener.local_addr().expect("listener address")
        );
        let shutdown = tokio_util::sync::CancellationToken::new();
        let token = shutdown.clone();
        tokio::spawn(async move {
            crate::cluster::serve_publisher(Arc::new(publisher), listener, token)
                .await
                .expect("the publisher service should run");
        });
        (url, shutdown)
    }

    /// Over cluster mTLS a stager's batch reaches a publisher that serves
    /// mTLS: the publisher, which has no dataset 'ev' loaded, answers
    /// `UNAVAILABLE` once the request has reached it through the handshake.
    /// A stager whose certificate another CA signed is turned away in the
    /// handshake, so nothing was sent, and neither end sends or accepts a
    /// batch across a mismatch: an mTLS stager never sends in plaintext, and
    /// a plaintext stager cannot reach an mTLS publisher.
    #[tokio::test]
    async fn over_cluster_mtls_a_staged_batch_reaches_only_a_publisher_of_the_same_cluster() {
        let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
        let dir = tempfile::tempdir().expect("temp dir should be created");
        let pki = test_framework::pki::init_pki(&dir.path().join("cluster"))
            .expect("cluster PKI should be created");
        let publisher_args = mtls_args(&pki, "publisher");
        let publisher_args: Vec<&str> = publisher_args.iter().map(String::as_str).collect();
        let (url, shutdown) =
            serve(instance(&publisher_args, "nobody", "https://unused").await).await;
        assert!(url.starts_with("https://"), "{url}");

        let stager_args = mtls_args(&pki, "stager");
        let stager_args: Vec<&str> = stager_args.iter().map(String::as_str).collect();
        let stager = instance(&stager_args, "publisher-mtls-a", &url).await;
        match send(&stager, "ev", b"declaration", None).await {
            Err(Error::OutcomeUnknown { dataset, cause }) => {
                assert_eq!(dataset, "ev");
                assert_eq!(
                    cause,
                    "its writer 'publisher-mtls-a' answered: code: 'The service is currently unavailable', message: \"Unable to get table: Error during planning: No table named 'ev'\""
                );
            }
            other => panic!("expected the publisher's answer over mTLS, got {other:?}"),
        }

        let other = test_framework::pki::init_pki(&dir.path().join("other"))
            .expect("another cluster's PKI should be created");
        let outsider_args = mtls_args(&other, "outsider");
        let outsider_args: Vec<&str> = outsider_args.iter().map(String::as_str).collect();
        let outsider = instance(&outsider_args, "publisher-mtls-b", &url).await;
        let outcome = send(&outsider, "ev", b"declaration", None).await;
        assert!(
            matches!(&outcome, Err(Error::NotSent { dataset, .. }) if dataset == "ev"),
            "another cluster's certificate is refused before anything is sent: {outcome:?}"
        );

        // A client that trusts this cluster's CA, so only the publisher can
        // refuse it, built as the cluster builds its own client config: with
        // this cluster's identity it is served, and with the other CA's it is
        // refused before the service reads anything.
        let client_tls = |identity: &test_framework::pki::PkiConfig, name: &str| {
            let cert = identity.create_client_cert(name).expect("node certificate");
            let read = |p: &std::path::Path| std::fs::read(p).expect("PEM file");
            tonic::transport::ClientTlsConfig::new()
                .ca_certificate(tonic::transport::Certificate::from_pem(read(
                    &pki.ca_cert_path,
                )))
                .identity(tonic::transport::Identity::from_pem(
                    read(&cert.cert_path),
                    read(&cert.key_path),
                ))
        };
        match send_to(
            "ev",
            "publisher",
            &url,
            Some(client_tls(&pki, "member")),
            b"declaration",
            None,
        )
        .await
        {
            Err(Error::OutcomeUnknown { cause, .. }) => assert!(
                cause.contains("No table named 'ev'"),
                "a member's raw client reaches the service: {cause}"
            ),
            other => panic!("expected the publisher's answer to a member, got {other:?}"),
        }
        let outcome = send_to(
            "ev",
            "publisher",
            &url,
            Some(client_tls(&other, "impostor")),
            b"declaration",
            None,
        )
        .await;
        // Under TLS 1.3 the client's certificate is checked after the client
        // considers the connection up, so the refusal reaches the sender as an
        // answer of unknown outcome; nothing reached the service.
        assert!(
            matches!(&outcome, Err(Error::OutcomeUnknown { cause, .. })
                if cause.contains("received fatal alert") && !cause.contains("No table named")),
            "the publisher refuses a certificate from another CA in the handshake: {outcome:?}"
        );

        let plaintext = instance(&["--allow-insecure-connections"], "publisher-mtls-c", &url).await;
        let outcome = send(&plaintext, "ev", b"declaration", None).await;
        assert!(
            matches!(&outcome, Err(Error::NotSent { cause, .. }) if cause.contains("accepts only cluster mTLS, which this instance does not have")),
            "{outcome:?}"
        );
        shutdown.cancel();

        let quiet = quiet_listener().await;
        let plain_writer = format!("http://{}", quiet.local_addr().expect("listener address"));
        let to_plaintext = instance(&stager_args, "publisher-mtls-d", &plain_writer).await;
        let outcome = send(&to_plaintext, "ev", b"declaration", None).await;
        assert!(
            matches!(&outcome, Err(Error::NotSent { cause, .. }) if cause.contains("sends them only over cluster mTLS")),
            "{outcome:?}"
        );
        assert_no_connection(&quiet).await;
    }

    /// Without the insecure opt-in, a batch for another instance is refused
    /// before anything connects; with it on both ends the batch reaches the
    /// publisher's `PublisherService` in plaintext, and an `UNAVAILABLE`
    /// answer after it was sent leaves its outcome unknown.
    #[tokio::test]
    async fn without_mtls_a_staged_batch_reaches_the_publisher_only_by_the_insecure_opt_in() {
        let quiet = quiet_listener().await;
        let quiet_endpoint = format!("http://{}", quiet.local_addr().expect("listener address"));
        match send(
            &instance(&[], "publisher-plain-a", &quiet_endpoint).await,
            "ev",
            b"declaration",
            None,
        )
        .await
        {
            Err(Error::ClusterChannelRequired { dataset, writer }) => {
                assert_eq!(
                    (dataset.as_str(), writer.as_str()),
                    ("ev", "publisher-plain-a")
                );
            }
            other => panic!("expected the insecure opt-in refusal, got {other:?}"),
        }
        assert_no_connection(&quiet).await;

        // The publisher has no dataset 'ev' loaded: it answers UNAVAILABLE
        // once the request has reached it.
        let (url, shutdown) =
            serve(instance(&["--allow-insecure-connections"], "nobody", "http://unused").await)
                .await;
        let insecure = instance(&["--allow-insecure-connections"], "publisher-plain-b", &url).await;
        match send(&insecure, "ev", b"declaration", None).await {
            Err(Error::OutcomeUnknown { dataset, cause }) => {
                assert_eq!(dataset, "ev");
                assert_eq!(
                    cause,
                    "its writer 'publisher-plain-b' answered: code: 'The service is currently unavailable', message: \"Unable to get table: Error during planning: No table named 'ev'\""
                );
            }
            other => panic!("expected the publisher's answer, got {other:?}"),
        }
        shutdown.cancel();
    }

    /// An instance that does not write the dataset answers an inline append
    /// as not its publisher and writes nothing, so the sender knows nothing
    /// was stored.
    #[tokio::test]
    async fn an_inline_append_to_an_instance_that_does_not_write_the_dataset_stores_nothing() {
        let (url, shutdown) =
            serve(instance(&["--allow-insecure-connections"], "nobody", "http://unused").await)
                .await;
        let sender = instance(&["--allow-insecure-connections"], "publisher-rows", &url).await;
        let batch = RecordBatch::try_from_iter([(
            "n",
            Arc::new(arrow::array::Int64Array::from(vec![1, 2, 3])) as arrow::array::ArrayRef,
        )])
        .expect("batch");
        let outcome = append_elsewhere(
            &sender,
            "ev",
            std::slice::from_ref(&batch),
            None,
            tokio::time::Instant::now(),
        )
        .await;
        assert_eq!(
            outcome,
            Err(
                "the rows were not sent: instance 'publisher-rows' does not write it; it names 'nobody' as its writer"
                    .to_string()
            )
        );
        shutdown.cancel();
    }

    /// While as many rows wait for a new writer as this instance holds, one
    /// more append fails at once; with room, it waits until its deadline.
    #[tokio::test]
    async fn an_append_waits_for_a_new_writer_only_while_there_is_room() {
        assert_eq!(waiting_mib(1), 1);
        assert_eq!(waiting_mib(3 * 1024 * 1024 + 1), 4);
        assert_eq!(waiting_mib(usize::MAX), MAX_WAITING_MIB);

        // A closed port: nothing is ever sent.
        let gone = quiet_listener().await;
        let endpoint = format!("http://{}", gone.local_addr().expect("listener address"));
        drop(gone);
        let sender = instance(
            &["--allow-insecure-connections"],
            "publisher-gone",
            &endpoint,
        )
        .await;
        let batch = RecordBatch::try_from_iter([(
            "n",
            Arc::new(arrow::array::Int64Array::from(vec![1])) as ArrayRef,
        )])
        .expect("batch");
        let append = async |wait: Duration| {
            let started = std::time::Instant::now();
            let cause = append_elsewhere(
                &sender,
                "ev",
                std::slice::from_ref(&batch),
                None,
                tokio::time::Instant::now() + wait,
            )
            .await
            .expect_err("no writer takes the rows");
            (cause, started.elapsed())
        };

        let wait = Duration::from_secs(1);
        let (cause, took) = append(wait).await;
        assert!(cause.starts_with("the rows were not sent: "), "{cause}");
        assert!(took >= wait, "{took:?}");

        let full = WAITING_MIB
            .acquire_many(MAX_WAITING_MIB)
            .await
            .expect("the semaphore is open");
        let (cause, took) = append(Duration::from_secs(20)).await;
        assert!(
            cause.contains("already holds 512 MiB of rows that wait"),
            "{cause}"
        );
        assert!(took < Duration::from_secs(10), "{took:?}");
        drop(full);
        assert_eq!(
            WAITING_MIB.available_permits(),
            MAX_WAITING_MIB as usize,
            "an append that ended gives its share back"
        );
    }

    /// An append holding a record no request can carry sends none of its
    /// records, so its retries do not store the others again.
    #[tokio::test]
    async fn an_append_with_a_record_too_large_to_send_sends_nothing() {
        let quiet = quiet_listener().await;
        let endpoint = format!("http://{}", quiet.local_addr().expect("listener address"));
        let sender = instance(
            &["--allow-insecure-connections"],
            "publisher-large",
            &endpoint,
        )
        .await;
        let large = "x".repeat(MAX_INLINE_RECORD_BYTES);
        let batch = RecordBatch::try_from_iter([(
            "s",
            Arc::new(arrow::array::StringArray::from(vec!["small", &large])) as ArrayRef,
        )])
        .expect("batch");
        let refused = append_elsewhere(
            &sender,
            "ev",
            std::slice::from_ref(&batch),
            None,
            tokio::time::Instant::now(),
        )
        .await
        .expect_err("the append is refused");
        assert!(
            refused.starts_with("nothing was sent: one record takes "),
            "{refused}"
        );
        assert_no_connection(&quiet).await;
    }

    /// Requests split from a batch of view columns carry only their own rows'
    /// text, not the whole batch's.
    #[test]
    fn inline_rows_of_view_columns_split_into_bounded_requests() {
        let values: Vec<String> = (0..64).map(|i| format!("{i:0>10000}")).collect();
        let bytes: Vec<&[u8]> = values.iter().map(String::as_bytes).collect();
        let batch = RecordBatch::try_from_iter([
            (
                "s",
                Arc::new(arrow::array::StringViewArray::from_iter_values(&values)) as ArrayRef,
            ),
            (
                "b",
                Arc::new(arrow::array::BinaryViewArray::from_iter_values(bytes)) as ArrayRef,
            ),
        ])
        .expect("batch");
        let max = encode_inline_rows(&batch, usize::MAX).expect("encode")[0].len() / 4 + 4096;
        let requests = encode_inline_rows(&batch, max).expect("encode");
        assert_eq!(requests.len(), 4);
        let mut read = Vec::new();
        for request in &requests {
            assert!(request.len() <= max, "{} > {max}", request.len());
            read.extend(decode_inline_rows(request).expect("decode").1);
        }
        assert_eq!(
            arrow::compute::concat_batches(batch.schema_ref(), &read).expect("concat"),
            batch
        );
    }

    /// Text that many rows of a view column share is sent once, as the
    /// profiles store builds it, not once for each row.
    #[test]
    fn inline_rows_that_share_text_send_it_once() {
        let shared = "x".repeat(64 * 1024);
        let mut builder = arrow::array::StringViewBuilder::new().with_deduplicate_strings();
        for _ in 0..2048 {
            builder.append_value(&shared);
        }
        let batch = RecordBatch::try_from_iter([("s", Arc::new(builder.finish()) as ArrayRef)])
            .expect("batch");
        let requests = encode_inline_rows(&batch, MAX_INLINE_ROWS_BYTES).expect("encode");
        assert_eq!(requests.len(), 1);
        assert!(requests[0].len() < 1024 * 1024, "{}", requests[0].len());
        let (_, rows) = decode_inline_rows(&requests[0]).expect("decode");
        assert!(rows == [batch], "the rows read back differ");
    }

    /// Texts that neighbouring rows share, as profiles share stacks, take
    /// their bytes once in each request they are split into.
    #[test]
    fn inline_rows_that_share_texts_split_without_a_copy_for_each_row() {
        let texts: Vec<String> = (0..64).map(|i| format!("{i:0>16384}")).collect();
        let distinct: usize = texts.iter().map(String::len).sum();
        let mut builder = arrow::array::StringViewBuilder::new().with_deduplicate_strings();
        for text in &texts {
            for _ in 0..16 {
                builder.append_value(text);
            }
        }
        builder.append_null();
        let batch = RecordBatch::try_from_iter_with_nullable([(
            "s",
            Arc::new(builder.finish()) as _,
            true,
        )])
        .expect("batch");
        let max = 256 * 1024;
        let requests = encode_inline_rows(&batch, max).expect("encode");
        assert!(requests.len() > 1);
        assert!(requests.iter().all(|request| request.len() <= max));
        let sent: usize = requests.iter().map(Vec::len).sum();
        assert!(sent < 2 * distinct, "{sent} bytes sent for {distinct}");
        let read: Vec<RecordBatch> = requests
            .iter()
            .flat_map(|request| decode_inline_rows(request).expect("decode").1)
            .collect();
        let read = arrow::compute::concat_batches(batch.schema_ref(), &read).expect("concat");
        assert!(read == batch, "the rows read back differ");
    }

    /// Every kind of value reads back as it was after its batch, itself a
    /// slice, is split down to single rows: NULLs, empty and inline texts,
    /// shared and distinct ones, and parts that hold NULLs alone.
    #[test]
    fn inline_rows_of_every_kind_read_back_from_split_view_columns() {
        let long = "y".repeat(500);
        let texts = [
            Some("before the slice, and long"),
            Some(""),
            None,
            Some("twelve bytes"),
            Some("thirteen byte"),
            Some(long.as_str()),
            Some(long.as_str()),
            None,
            Some("thirteen byte"),
            None,
            None,
            None,
            None,
        ];
        let mut text = arrow::array::StringViewBuilder::new().with_deduplicate_strings();
        let mut bytes = arrow::array::BinaryViewBuilder::new();
        for value in texts {
            text.append_option(value);
            bytes.append_option(value.map(str::as_bytes));
        }
        let batch = RecordBatch::try_from_iter_with_nullable([
            ("s", Arc::new(text.finish()) as ArrayRef, true),
            ("b", Arc::new(bytes.finish()) as ArrayRef, true),
        ])
        .expect("batch")
        .slice(1, texts.len() - 1);
        for (max, one_per_row) in [(1, true), (1500, false), (usize::MAX, false)] {
            let requests = encode_inline_rows(&batch, max).expect("encode");
            assert_eq!(requests.len() == batch.num_rows(), one_per_row);
            let read: Vec<RecordBatch> = requests
                .iter()
                .flat_map(|request| decode_inline_rows(request).expect("decode").1)
                .collect();
            let read = arrow::compute::concat_batches(batch.schema_ref(), &read).expect("concat");
            assert_eq!(read, batch, "requests of at most {max} bytes");
        }
    }

    /// A NULL row of a compacted column points at no text, whatever the rows
    /// around it hold.
    #[test]
    fn null_rows_of_a_compacted_view_column_point_at_no_text() {
        let one = arrow::array::StringViewArray::from(vec!["z".repeat(4096)]);
        // `take` leaves its NULL rows pointing at the first text.
        let rows = UInt32Array::from(vec![Some(0), None, None]);
        let column = arrow::compute::take(&one, &rows, None).expect("take");
        assert_ne!(column.as_string_view().views()[1], 0);
        let batch = RecordBatch::try_from_iter_with_nullable([("s", column, true)]).expect("batch");
        for part in [false, true] {
            let compacted = compact_views(&batch, part).expect("compact");
            assert_eq!(compacted, batch);
            let views = compacted.column(0).as_string_view().views().to_vec();
            assert_ne!(views[0], 0);
            assert_eq!(views[1..], [0, 0], "part: {part}");
        }
    }

    /// A text shared by many rows is read once for each split, however many
    /// rows share it: 8,192 rows of one 16 MiB text are 128 GiB of values.
    #[test]
    fn splitting_rows_that_share_a_large_text_does_not_read_it_for_each_row() {
        let shared = "x".repeat(16 * 1024 * 1024);
        let mut texts = arrow::array::StringViewBuilder::new();
        let block = texts.append_block(Buffer::from(shared.into_bytes()));
        texts
            .try_append_view(block, 0, 16 * 1024 * 1024)
            .expect("the shared text");
        let one = texts.finish();
        let rows = UInt32Array::from(vec![0; 8192]);
        let texts = arrow::compute::take(&one, &rows, None).expect("take");
        let own: ArrayRef = Arc::new(arrow::array::StringArray::from_iter_values(
            (0..8192).map(|i| format!("{i:0>2560}")),
        ));
        let batch = RecordBatch::try_from_iter([("s", texts), ("own", own)]).expect("batch");
        let started = std::time::Instant::now();
        let requests = encode_inline_rows(&batch, MAX_INLINE_ROWS_BYTES).expect("encode");
        assert_eq!(requests.len(), 2);
        assert!(
            started.elapsed() < Duration::from_secs(20),
            "{:?}",
            started.elapsed()
        );
    }

    /// Rows that would take more than one append sends are refused, not held.
    #[test]
    fn inline_rows_past_what_one_append_sends_are_refused() {
        // One 40 MiB text shared by 32 rows: over a request's bound together,
        // so each row would carry its own copy.
        let shared = "x".repeat(40 * 1024 * 1024);
        let mut builder = arrow::array::StringViewBuilder::new().with_deduplicate_strings();
        for _ in 0..32 {
            builder.append_value(&shared);
        }
        let batch = RecordBatch::try_from_iter([("s", Arc::new(builder.finish()) as ArrayRef)])
            .expect("batch");
        let error = encode_inline_rows(&batch, MAX_INLINE_ROWS_BYTES)
            .map(|requests| requests.len())
            .expect_err("32 copies of 40 MiB are refused");
        assert!(
            error.to_string().contains("they take more than 512 MiB"),
            "{error}"
        );
    }

    /// Rows too large for one inline append request are split into several,
    /// each within the bound unless it is a single row, and read back in
    /// their order.
    #[test]
    fn inline_rows_split_into_bounded_requests_in_row_order() {
        let values: Vec<String> = (0..100).map(|i| format!("{i:0>1000}")).collect();
        let batch = RecordBatch::try_from_iter([(
            "s",
            Arc::new(arrow::array::StringArray::from(values.clone())) as arrow::array::ArrayRef,
        )])
        .expect("batch");
        let whole = encode_inline_rows(&batch, usize::MAX).expect("encode");
        assert_eq!(whole.len(), 1);
        let max = whole[0].len() / 5;
        let requests = encode_inline_rows(&batch, max).expect("encode");
        assert!(requests.len() > 5, "{}", requests.len());
        let mut read = Vec::new();
        for request in &requests {
            let (schema, rows) = decode_inline_rows(request).expect("decode");
            assert_eq!(schema, batch.schema());
            let rows: usize = rows
                .iter()
                .map(|rows| {
                    let column = rows
                        .column(0)
                        .as_any()
                        .downcast_ref::<arrow::array::StringArray>()
                        .expect("strings");
                    read.extend(column.iter().map(|v| v.expect("value").to_string()));
                    rows.num_rows()
                })
                .sum();
            assert!(
                request.len() <= max || rows == 1,
                "{} bytes, {rows} rows",
                request.len()
            );
        }
        assert_eq!(read, values);
    }

    /// Without cluster mTLS the internal port admits a `PublisherService`
    /// request only under the insecure opt-in: without it every request is
    /// refused before the publisher reads it.
    #[tokio::test]
    async fn the_internal_port_refuses_a_batch_without_the_insecure_opt_in() {
        let (url, shutdown) = serve(instance(&[], "nobody", "http://unused").await).await;
        let mut client = PublisherServiceClient::new(
            tonic::transport::Endpoint::from_shared(url)
                .expect("url")
                .connect()
                .await
                .expect("the internal port should accept a connection"),
        );
        let status = client
            .publish(PublishRequest {
                format: FORMAT,
                dataset: "ev".to_string(),
                change: Some(Change::StagedFiles(b"declaration".to_vec())),
                signal: String::new(),
            })
            .await
            .expect_err("the gate refuses it");
        assert_eq!(
            (status.code(), status.message()),
            (
                tonic::Code::PermissionDenied,
                "Cluster RPCs require cluster mTLS"
            )
        );
        shutdown.cancel();
    }

    /// Without cluster mTLS or the insecure opt-in, a batch for another
    /// instance is refused here with the fix; with the opt-in it goes in
    /// plaintext, and with mTLS over it.
    #[test]
    fn another_instance_is_reached_only_over_mtls_or_by_the_insecure_opt_in() {
        let error = cluster_channel(&cluster_config(&[]), "ev", "writer-a")
            .expect_err("a server without the insecure opt-in sends no batch");
        assert!(
            matches!(&error, Error::ClusterChannelRequired { dataset, writer } if dataset == "ev" && writer == "writer-a"),
            "{error:?}"
        );
        assert_eq!(
            error.to_string(),
            "Failed to send a staged batch of dataset 'ev' to instance 'writer-a', which writes it, so it was not committed: this instance sends batches to other instances only over the cluster channel, which needs cluster mTLS (the `--node-mtls-*` flags, with certificates from `spice cluster tls init`) on every instance, or `--allow-insecure-connections` on every instance on a trusted network."
        );
        assert!(
            cluster_channel(
                &cluster_config(&["--allow-insecure-connections"]),
                "ev",
                "writer-a",
            )
            .expect("the insecure opt-in allows plaintext")
            .is_none()
        );
        let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
        let dir = tempfile::tempdir().expect("temp dir should be created");
        let pki = test_framework::pki::init_pki(dir.path()).expect("cluster PKI should be created");
        let args = mtls_args(&pki, "stager");
        let args: Vec<&str> = args.iter().map(String::as_str).collect();
        assert!(
            cluster_channel(&cluster_config(&args), "ev", "writer-a")
                .expect("cluster mTLS allows the channel")
                .is_some(),
            "with cluster mTLS the batch goes over it"
        );
    }

    /// The internal port is opened only by an instance that shares state
    /// through `runtime.state.location`: the insecure opt-in alone serves
    /// nothing and names no address.
    #[test]
    fn only_an_instance_sharing_state_serves_the_publisher() {
        let config = cluster_config(&[
            "--allow-insecure-connections",
            "--node-bind-address",
            "127.0.0.1:50097",
        ]);
        assert!(!serves_publisher(&config, false));
        assert_eq!(internal_endpoint(&config, false), None);
        assert!(serves_publisher(&config, true));
        assert_eq!(
            internal_endpoint(&config, true),
            Some("http://127.0.0.1:50097".to_string())
        );
        let without_channel = cluster_config(&["--node-bind-address", "127.0.0.1:50097"]);
        assert!(
            !serves_publisher(&without_channel, true),
            "without mTLS or the insecure opt-in no port opens"
        );

        let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
        let dir = tempfile::tempdir().expect("temp dir should be created");
        let pki = test_framework::pki::init_pki(dir.path()).expect("cluster PKI should be created");
        let mut args = mtls_args(&pki, "publisher");
        args.extend([
            "--node-bind-address".to_string(),
            "127.0.0.1:50097".to_string(),
        ]);
        let args: Vec<&str> = args.iter().map(String::as_str).collect();
        let mtls = cluster_config(&args);
        assert!(serves_publisher(&mtls, true));
        assert_eq!(
            internal_endpoint(&mtls, true),
            Some("https://127.0.0.1:50097".to_string()),
            "a writer serving mTLS is named by an https address"
        );
    }

    #[test]
    fn an_unnamed_publisher_message_says_what_to_set() {
        let fix = "Set `--node-advertise-address` to a host the certificate names, or issue the certificate for that host with `spice cluster tls add`.";
        assert_eq!(
            unnamed_publisher_message("0.0.0.0:50052".parse().expect("address"), None),
            format!(
                "Other instances cannot send staged batches to this instance's internal port 0.0.0.0:50052, so the datasets it writes take no rows staged elsewhere: its cluster certificate names neither this host's name nor an address that name resolves to, of the bind address's family and not a loopback address. {fix}"
            )
        );
        // An empty advertise address is no advertise address.
        assert_eq!(
            unnamed_publisher_message("10.0.0.7:50052".parse().expect("address"), Some("")),
            format!(
                "Other instances cannot send staged batches to this instance's internal port 10.0.0.7:50052, so the datasets it writes take no rows staged elsewhere: its cluster certificate names neither the bind address 10.0.0.7 nor a name of this host that resolves to it. {fix}"
            )
        );
        assert_eq!(
            unnamed_publisher_message(
                "127.0.0.1:50052".parse().expect("address"),
                Some("writer.example")
            ),
            format!(
                "Other instances cannot send staged batches to this instance's internal port 127.0.0.1:50052, so the datasets it writes take no rows staged elsewhere: its cluster certificate does not name `--node-advertise-address` 'writer.example'. {fix}"
            )
        );
    }

    /// Under mTLS a stager checks the writer's certificate against the host
    /// it dials, so a writer names only a host its certificate names: the
    /// advertise address, else the hostname, else the address it resolves to;
    /// none when the certificate names none of them.
    #[test]
    fn under_mtls_the_writer_is_named_only_by_a_host_its_certificate_names() {
        use std::net::{IpAddr, Ipv4Addr, SocketAddr};
        let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
        let dir = tempfile::tempdir().expect("temp dir should be created");
        let pki = test_framework::pki::init_pki(dir.path()).expect("cluster PKI should be created");
        let hostname = gethostname::gethostname().to_string_lossy().into_owned();
        let resolved = |port: u16| {
            vec![SocketAddr::new(
                IpAddr::V4(Ipv4Addr::new(10, 0, 0, 7)),
                port,
            )]
        };
        let config = |name: &str, hosts: &[&str], extra: &[&str]| {
            let path = |p: &std::path::Path| p.to_str().expect("utf-8 path").to_string();
            let cert = pki
                .create_client_cert_with_hosts(name, hosts)
                .expect("node certificate");
            let mut args = vec![
                "--node-mtls-ca-certificate-file".to_string(),
                path(&pki.ca_cert_path),
                "--node-mtls-certificate-file".to_string(),
                path(&cert.cert_path),
                "--node-mtls-key-file".to_string(),
                path(&cert.key_path),
            ];
            args.extend(extra.iter().map(ToString::to_string));
            let args: Vec<&str> = args.iter().map(String::as_str).collect();
            cluster_config(&args)
        };
        let wildcard = ["--node-bind-address", "0.0.0.0:50095"];

        let unnamed = config("unnamed", &[], &wildcard);
        assert_eq!(
            internal_endpoint_resolving(&unnamed, true, |_, port| resolved(port)),
            None,
            "a certificate naming neither the hostname nor its address names no endpoint"
        );
        let by_name = config("by-name", &[hostname.as_str()], &wildcard);
        assert_eq!(
            internal_endpoint_resolving(&by_name, true, |_, port| resolved(port)),
            Some(format!("https://{hostname}:50095")),
        );
        let by_address = config("by-address", &["10.0.0.7"], &wildcard);
        assert_eq!(
            internal_endpoint_resolving(&by_address, true, |_, port| resolved(port)),
            Some("https://10.0.0.7:50095".to_string()),
        );
        let advertised = config(
            "advertised",
            &[],
            &[
                "--node-bind-address",
                "127.0.0.1:50095",
                "--node-advertise-address",
                "writer.example",
            ],
        );
        assert_eq!(
            internal_endpoint_resolving(&advertised, true, |_, port| resolved(port)),
            None,
            "an advertise address the certificate does not name names no endpoint"
        );

        // A listener on one address the certificate does not name is named by
        // this host's name when that resolves to the address, and only then.
        let specific = ["--node-bind-address", "10.0.0.7:50095"];
        let by_name_on_one_address = config("by-name-specific", &[hostname.as_str()], &specific);
        assert_eq!(
            internal_endpoint_resolving(&by_name_on_one_address, true, |_, port| resolved(port)),
            Some(format!("https://{hostname}:50095")),
        );
        assert_eq!(
            internal_endpoint_resolving(&by_name_on_one_address, true, |_, port| {
                vec![SocketAddr::new(
                    IpAddr::V4(Ipv4Addr::new(10, 0, 0, 9)),
                    port,
                )]
            }),
            None,
            "this host's name resolving elsewhere does not reach a listener on one address"
        );

        // A wildcard listener is not named by a loopback address, even one
        // the certificate names and this host's name resolves to.
        let loopback = config("by-loopback", &["127.0.0.1"], &wildcard);
        assert_eq!(
            internal_endpoint_resolving(&loopback, true, |_, port| {
                vec![SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), port)]
            }),
            None,
        );

        // The certificate names this host's second address, not its first.
        let second = config("by-second-address", &["10.0.0.8"], &wildcard);
        assert_eq!(
            internal_endpoint_resolving(&second, true, |_, port| {
                vec![
                    SocketAddr::new(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 7)), port),
                    SocketAddr::new(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 8)), port),
                ]
            }),
            Some("https://10.0.0.8:50095".to_string()),
        );
    }

    /// A writer named by an IPv6 address is reached over cluster mTLS: the
    /// stager checks the writer's certificate against the address, without
    /// the brackets of its URL.
    #[tokio::test]
    async fn over_cluster_mtls_a_writer_named_by_an_ipv6_address_is_reached() {
        let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
        let listener = tokio::net::TcpListener::bind("[::1]:0")
            .await
            .expect("this host should listen on IPv6 loopback");
        let dir = tempfile::tempdir().expect("temp dir should be created");
        let pki = test_framework::pki::init_pki(&dir.path().join("cluster"))
            .expect("cluster PKI should be created");
        let args = |name: &str| {
            let path = |p: &std::path::Path| p.to_str().expect("utf-8 path").to_string();
            let cert = pki
                .create_client_cert_with_hosts(name, &["::1"])
                .expect("node certificate");
            vec![
                "--node-mtls-ca-certificate-file".to_string(),
                path(&pki.ca_cert_path),
                "--node-mtls-certificate-file".to_string(),
                path(&cert.cert_path),
                "--node-mtls-key-file".to_string(),
                path(&cert.key_path),
            ]
        };
        let publisher_args = args("publisher6");
        let publisher_args: Vec<&str> = publisher_args.iter().map(String::as_str).collect();
        let publisher = instance(&publisher_args, "nobody", "https://unused").await;
        let url = format!(
            "https://{}",
            listener.local_addr().expect("listener address")
        );
        assert!(url.starts_with("https://[::1]:"), "{url}");
        let shutdown = tokio_util::sync::CancellationToken::new();
        let token = shutdown.clone();
        tokio::spawn(async move {
            crate::cluster::serve_publisher(Arc::new(publisher), listener, token)
                .await
                .expect("the publisher service should run");
        });
        let stager_args = args("stager6");
        let stager_args: Vec<&str> = stager_args.iter().map(String::as_str).collect();
        let stager = instance(&stager_args, "publisher-mtls-6", &url).await;
        match send(&stager, "ev", b"declaration", None).await {
            Err(Error::OutcomeUnknown { dataset, cause }) => {
                assert_eq!(dataset, "ev");
                assert_eq!(
                    cause,
                    "its writer 'publisher-mtls-6' answered: code: 'The service is currently unavailable', message: \"Unable to get table: Error during planning: No table named 'ev'\""
                );
            }
            other => panic!("expected the publisher's answer over mTLS, got {other:?}"),
        }
        shutdown.cancel();
    }

    /// A listener on a wildcard address accepts only its own family, so the
    /// address named for it is one of this host's addresses of that family,
    /// whatever order the host's name resolves in; none when it has none.
    #[test]
    fn a_wildcard_listener_is_named_by_an_address_of_its_family() {
        use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
        let resolved = |port: u16| {
            vec![
                SocketAddr::new(IpAddr::V6(Ipv6Addr::LOCALHOST), port),
                SocketAddr::new(IpAddr::V6(Ipv6Addr::new(0xfd00, 0, 0, 0, 0, 0, 0, 7)), port),
                SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), port),
                SocketAddr::new(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 7)), port),
            ]
        };
        let v4 = cluster_config(&[
            "--allow-insecure-connections",
            "--node-bind-address",
            "0.0.0.0:50096",
        ]);
        assert_eq!(
            internal_endpoint_resolving(&v4, true, |_, port| resolved(port)),
            Some("http://10.0.0.7:50096".to_string())
        );
        let v6 = cluster_config(&[
            "--allow-insecure-connections",
            "--node-bind-address",
            "[::]:50095",
        ]);
        assert_eq!(
            internal_endpoint_resolving(&v6, true, |_, port| {
                let mut addresses = resolved(port);
                addresses.reverse();
                addresses
            }),
            Some("http://[fd00::7]:50095".to_string())
        );
        assert_eq!(
            internal_endpoint_resolving(&v4, true, |_, port| {
                resolved(port)
                    .into_iter()
                    .filter(SocketAddr::is_ipv6)
                    .collect()
            }),
            None
        );
    }

    /// Frees the runtime workers a test holds when dropped, also when
    /// an assertion fails, so the runtime can shut down.
    struct Release(Arc<std::sync::atomic::AtomicBool>);

    impl Drop for Release {
        fn drop(&mut self) {
            self.0.store(true, std::sync::atomic::Ordering::SeqCst);
        }
    }

    /// Hold every worker of `runtime` busy until the returned [`Release`]
    /// is dropped.
    async fn hold_workers(runtime: &tokio::runtime::Handle) -> Release {
        use std::sync::atomic::{AtomicUsize, Ordering};
        let workers = runtime.metrics().num_workers();
        let release = Release(Arc::new(std::sync::atomic::AtomicBool::new(false)));
        let held = Arc::new(AtomicUsize::new(0));
        for _ in 0..workers {
            let released = Arc::clone(&release.0);
            let held = Arc::clone(&held);
            runtime.spawn(async move {
                held.fetch_add(1, Ordering::SeqCst);
                while !released.load(Ordering::SeqCst) {
                    std::thread::sleep(Duration::from_millis(1));
                }
            });
        }
        let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        while held.load(Ordering::SeqCst) < workers {
            assert!(
                tokio::time::Instant::now() < deadline,
                "only {} of {workers} workers were held",
                held.load(Ordering::SeqCst)
            );
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        release
    }

    /// A request to commit a batch of dataset 'ev', which no test loads.
    fn commit_request() -> PublishRequest {
        PublishRequest {
            format: FORMAT,
            dataset: "ev".to_string(),
            change: Some(Change::StagedFiles(b"declaration".to_vec())),
            signal: String::new(),
        }
    }

    /// The answer a commit of dataset 'ev' gets once it runs: no such table.
    fn assert_not_loaded(status: &Status) {
        assert_eq!(
            (status.code(), status.message()),
            (
                tonic::Code::Unavailable,
                "Unable to get table: Error during planning: No table named 'ev'"
            )
        );
    }

    /// Merges that hold every place of theirs keep no batch waiting, nor the
    /// other way round.
    #[tokio::test]
    async fn returned_merges_and_batches_take_no_place_of_each_other() {
        let df =
            Arc::new(instance(&["--allow-insecure-connections"], "nobody", "http://unused").await);
        let publisher = Publisher::new(df);
        let all = u32::try_from(PUBLISHER_MAX_WAITING_COMMITS).expect("a small bound");
        let merge = || PublishRequest {
            change: Some(Change::ReplaceFiles(Vec::new())),
            ..commit_request()
        };
        let queued = u32::try_from(PUBLISHER_QUEUE_PERMITS).expect("a small bound");
        let batches = (&publisher.admission, &publisher.queue);
        let merges = (&publisher.merge_admission, &publisher.merge_queue);
        for (own, other, sent, waits) in [
            (batches, merges, commit_request(), false),
            (batches, merges, commit_request(), true),
            (merges, batches, merge(), false),
            (merges, batches, merge(), true),
        ] {
            let _places = Arc::clone(other.0)
                .acquire_many_owned(all)
                .await
                .expect("every place of the other kind");
            let _queue = other.1.try_acquire_many(queued).expect("the whole queue");
            let own_places = waits.then(|| {
                Arc::clone(own.0)
                    .try_acquire_many_owned(all)
                    .expect("every place of its own kind")
            });
            let frees_a_place = async {
                while waits && own.1.available_permits() == PUBLISHER_QUEUE_PERMITS {
                    tokio::time::sleep(Duration::from_millis(1)).await;
                }
                drop(own_places);
            };
            let (answer, ()) = tokio::time::timeout(Duration::from_secs(10), async {
                tokio::join!(publisher.publish(tonic::Request::new(sent)), frees_a_place)
            })
            .await
            .expect("answered without a place of the other kind");
            assert_eq!(
                answer.expect_err("no dataset is loaded").message(),
                "Unable to get table: Error during planning: No table named 'ev'"
            );
        }
    }

    /// A commit sent to `df` is queued on `runtime`, whose workers `release`
    /// holds, rather than answered on the calling runtime, and is answered
    /// once `release` is dropped.
    async fn assert_commits_on(
        df: &Arc<DataFusion>,
        runtime: &tokio::runtime::Handle,
        release: Release,
    ) {
        let admission = Arc::new(tokio::sync::Semaphore::new(PUBLISHER_MAX_WAITING_COMMITS));
        let alive_before = runtime.metrics().num_alive_tasks();
        let commit = {
            let df = Arc::clone(df);
            let queue = tokio::sync::Semaphore::new(PUBLISHER_QUEUE_PERMITS);
            tokio::spawn(
                async move { handle_commit(&df, &admission, &queue, commit_request()).await },
            )
        };
        let hop_deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        while runtime.metrics().num_alive_tasks() <= alive_before {
            assert!(
                !commit.is_finished(),
                "the commit was answered on the calling runtime while every worker of the runtime it belongs on was busy"
            );
            assert!(
                tokio::time::Instant::now() < hop_deadline,
                "the commit was never queued on the runtime it belongs on"
            );
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert!(
            !commit.is_finished(),
            "the commit waits for a worker of the runtime it belongs on"
        );
        drop(release);
        let status = tokio::time::timeout(Duration::from_secs(10), commit)
            .await
            .expect("the commit is answered once a worker is free")
            .expect("the commit's task")
            .expect_err("no dataset 'ev' is loaded");
        assert_not_loaded(&status);
    }

    #[tokio::test]
    async fn an_otlp_commit_progresses_while_every_query_worker_is_busy() {
        let df =
            Arc::new(instance(&["--allow-insecure-connections"], "nobody", "http://unused").await);
        let query = runtime_async::ManagedTokioRuntime::builder()
            .with_worker_threads(1)
            .build()
            .expect("the query runtime should start");
        let query_handle = query.handle().clone();
        df.set_cpu_runtime(query);
        let ingest = runtime_async::ManagedTokioRuntime::builder()
            .with_worker_threads(1)
            .build()
            .expect("the ingest runtime should start");
        let ingest_handle = ingest.handle().clone();
        df.set_ingest_runtime(ingest);
        let publisher = Publisher::new(Arc::clone(&df));
        let request = publish_request(
            "ev",
            Change::StagedFiles(b"declaration".to_vec()),
            Some(OtlpSignal::Logs),
        );

        let _held = hold_workers(&query_handle).await;
        let status = tokio::time::timeout(
            Duration::from_secs(10),
            handle_commit(&df, &publisher.admission, &publisher.queue, request),
        )
        .await
        .expect("OTLP commit must run while the query workers are busy")
        .expect_err("no dataset 'ev' is loaded");
        assert_not_loaded(&status);

        let release = hold_workers(&ingest_handle).await;
        assert_commits_on(&df, &ingest_handle, release).await;
    }

    /// Without an ingest pool a batch commits on the query runtime, not
    /// on the runtime that serves the internal port with `/health`: while
    /// every query runtime worker is busy, the commit waits there, and is
    /// answered once one is free.
    #[tokio::test]
    async fn a_sent_batch_commits_on_the_query_runtime() {
        let df =
            Arc::new(instance(&["--allow-insecure-connections"], "nobody", "http://unused").await);
        let query_runtime =
            runtime_async::ManagedTokioRuntime::try_new().expect("the query runtime should start");
        let query_handle = query_runtime.handle().clone();
        df.set_cpu_runtime(query_runtime);
        let release = hold_workers(&query_handle).await;
        assert_commits_on(&df, &query_handle, release).await;
    }

    /// With `runtime.params.dedicated_thread_pool: disabled`, spiced sets no
    /// query runtime, and queries run on the runtime it was started on (the
    /// I/O runtime). A sent batch then commits there too, in a task of its
    /// own, rather than inline on whichever runtime serves the request.
    #[tokio::test]
    async fn without_a_dedicated_query_runtime_a_sent_batch_commits_on_the_io_runtime() {
        let io_runtime =
            runtime_async::ManagedTokioRuntime::try_new().expect("the I/O runtime should start");
        let io_handle = io_runtime.handle().clone();
        let df = Arc::new(
            instance_on(
                &["--allow-insecure-connections"],
                "nobody",
                "http://unused",
                io_handle.clone(),
            )
            .await,
        );
        assert!(
            df.cpu_runtime().is_none(),
            "precondition: no query runtime, as with `dedicated_thread_pool: disabled`"
        );
        let release = hold_workers(&io_handle).await;
        assert_commits_on(&df, &io_handle, release).await;
        drop(io_runtime);
    }

    /// While every query runtime worker is busy, the commits a publisher
    /// keeps waiting there, their senders gone or not, are at most
    /// [`PUBLISHER_MAX_WAITING_COMMITS`]. A send beyond that waits for a
    /// place, starting nothing, so its sender that stops waiting leaves
    /// nothing behind; once the declarations waiting leave no room for its
    /// own ([`PUBLISHER_MAX_QUEUED_BYTES`]), a send is answered at once as
    /// unavailable, which its sender reads as an unknown
    /// outcome and may send again. Once the workers are free the kept commits
    /// run, and a waiting send takes the place one leaves.
    #[tokio::test]
    async fn commits_kept_for_a_busy_query_runtime_are_bounded() {
        let df =
            Arc::new(instance(&["--allow-insecure-connections"], "nobody", "http://unused").await);
        let query_runtime =
            runtime_async::ManagedTokioRuntime::try_new().expect("the query runtime should start");
        let query_handle = query_runtime.handle().clone();
        df.set_cpu_runtime(query_runtime);
        let admission = Arc::new(tokio::sync::Semaphore::new(PUBLISHER_MAX_WAITING_COMMITS));
        let queue = Arc::new(tokio::sync::Semaphore::new(PUBLISHER_QUEUE_PERMITS));
        let release = hold_workers(&query_handle).await;
        let alive_before = query_handle.metrics().num_alive_tasks();

        let sends = 2 * PUBLISHER_MAX_WAITING_COMMITS;
        let mut answered_at_once = Vec::new();
        for _ in 0..sends {
            // The sender stops waiting after 20 ms.
            if let Ok(answer) = tokio::time::timeout(
                Duration::from_millis(20),
                handle_commit(&df, &admission, &queue, commit_request()),
            )
            .await
            {
                answered_at_once.push(
                    answer
                        .map(|_| ())
                        .map_err(|status| (status.code(), status.message().to_string())),
                );
            }
        }
        let kept = query_handle.metrics().num_alive_tasks() - alive_before;
        eprintln!(
            "{sends} sends whose senders stopped waiting: {kept} kept on the query runtime, {} answered at once, {} still queued",
            answered_at_once.len(),
            PUBLISHER_QUEUE_PERMITS - queue.available_permits()
        );
        assert_eq!(
            (kept, answered_at_once, queue.available_permits()),
            (
                PUBLISHER_MAX_WAITING_COMMITS,
                Vec::new(),
                PUBLISHER_QUEUE_PERMITS
            ),
            "the commits kept for the busy query runtime are bounded, and a send beyond the bound waits, leaving nothing behind once its sender stops waiting"
        );

        // Declarations waiting leave less room than this send's declaration
        // (one KiB, as `commit_request` is smaller): it is answered at once.
        let all_queued = Arc::clone(&queue)
            .acquire_many_owned(u32::try_from(PUBLISHER_QUEUE_PERMITS).expect("a small bound"))
            .await
            .expect("the queue's permits");
        let status = tokio::time::timeout(
            Duration::from_millis(20),
            handle_commit(&df, &admission, &queue, commit_request()),
        )
        .await
        .expect("a send past the queued bound is answered at once")
        .expect_err("it is answered busy");
        assert_eq!(
            (status.code(), status.message()),
            (
                tonic::Code::Unavailable,
                "the batch of dataset 'ev' was not committed, as this instance already has 32 staged batches committing and more waiting; send it again"
            )
        );
        drop(all_queued);

        // A send waiting for a place takes one once the kept commits run.
        let waiting = {
            let (df, admission, queue) =
                (Arc::clone(&df), Arc::clone(&admission), Arc::clone(&queue));
            tokio::spawn(
                async move { handle_commit(&df, &admission, &queue, commit_request()).await },
            )
        };
        let queued_deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        while queue.available_permits() == PUBLISHER_QUEUE_PERMITS {
            assert!(
                tokio::time::Instant::now() < queued_deadline,
                "the send waits for a place"
            );
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        drop(release);
        let status = tokio::time::timeout(Duration::from_secs(10), waiting)
            .await
            .expect("the waiting send is answered once the kept commits ran")
            .expect("the send's task")
            .expect_err("no dataset 'ev' is loaded");
        assert_not_loaded(&status);
        let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        while admission.available_permits() < PUBLISHER_MAX_WAITING_COMMITS {
            assert!(
                tokio::time::Instant::now() < deadline,
                "the kept commits ran once the workers were free"
            );
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }

    /// This instance's own commits ([`commit_here`], a send to itself) and
    /// the commits other instances send share one bound on the commits kept
    /// for the query runtime: while the publisher keeps
    /// [`PUBLISHER_MAX_WAITING_COMMITS`] for its busy workers, an own commit
    /// waits for a permit, starting nothing, and its caller that stops waiting
    /// leaves nothing behind. Once the kept commits ran, an own commit runs.
    #[tokio::test]
    async fn own_commits_share_the_bound_of_commits_kept_for_the_query_runtime() {
        let df =
            Arc::new(instance(&["--allow-insecure-connections"], "nobody", "http://unused").await);
        let query_runtime =
            runtime_async::ManagedTokioRuntime::try_new().expect("the query runtime should start");
        let query_handle = query_runtime.handle().clone();
        df.set_cpu_runtime(query_runtime);
        let publisher = Publisher::new(Arc::clone(&df));
        let release = hold_workers(&query_handle).await;
        let alive_before = query_handle.metrics().num_alive_tasks();

        for _ in 0..PUBLISHER_MAX_WAITING_COMMITS {
            // The sender stops waiting after 20 ms.
            let answer = tokio::time::timeout(
                Duration::from_millis(20),
                handle_commit(
                    &df,
                    &publisher.admission,
                    &publisher.queue,
                    commit_request(),
                ),
            )
            .await;
            assert!(
                answer.is_err(),
                "a kept commit waits for a busy worker: {answer:?}"
            );
        }
        let mut answered_at_once = Vec::new();
        for _ in 0..PUBLISHER_MAX_WAITING_COMMITS {
            if let Ok(answer) = tokio::time::timeout(
                Duration::from_millis(20),
                commit_here(&df, "ev", b"declaration", None),
            )
            .await
            {
                answered_at_once.push(answer.map_err(|error| error.to_string()));
            }
        }
        let kept = query_handle.metrics().num_alive_tasks() - alive_before;
        eprintln!(
            "{PUBLISHER_MAX_WAITING_COMMITS} sent commits then {PUBLISHER_MAX_WAITING_COMMITS} own commits whose callers stopped waiting: {kept} kept on the query runtime, own answered at once: {answered_at_once:?}"
        );
        assert_eq!(
            (kept, answered_at_once),
            (PUBLISHER_MAX_WAITING_COMMITS, Vec::new()),
            "own commits wait for the bound the sent commits fill, and leave nothing behind when their callers stop waiting"
        );

        drop(release);
        let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        while publisher.admission.available_permits() < PUBLISHER_MAX_WAITING_COMMITS {
            assert!(
                tokio::time::Instant::now() < deadline,
                "the kept commits ran once the workers were free"
            );
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        let answer = tokio::time::timeout(
            Duration::from_secs(10),
            commit_here(&df, "ev", b"declaration", None),
        )
        .await
        .expect("an own commit is answered once the kept commits ran")
        .map_err(|error| error.to_string());
        assert_eq!(
            answer,
            Err("Failed to send a staged batch of dataset 'ev' to the instance that writes it, so it was not committed: Unable to get table: Error during planning: No table named 'ev'. Send it again".to_string())
        );
    }
}
