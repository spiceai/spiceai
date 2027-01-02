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

//! OTLP log and trace exports stored through staged batches
//! ([`crate::staged_ingest`]), so every instance takes exports the same way,
//! whether or not it writes the dataset.
//!
//! Every export to a logs or traces dataset whose acceleration takes staged
//! batches (a keyless, unpartitioned Cayenne file table in the object-native
//! location, with `runtime.params.cayenne_vnext: enabled`) is staged: an
//! instance that writes the dataset commits its own batches, and one that
//! does not sends them to the instance that does. Any other such dataset,
//! such as one without `cayenne_vnext`, is written directly.
//!
//! Each dataset has up to [`MAX_LANES`] lanes, and its exports wait in one
//! queue. A lane is a slice of its own (named for this process, so a
//! restarted instance never reuses one) whose batches it numbers from 1. It
//! takes every export waiting, up to [`FLUSH_ROWS`] rows and [`FLUSH_BYTES`]
//! bytes, and stages them as one batch, then sends that batch to the
//! dataset's writer from a task of its own.
//!
//! A small batch is staged carrying its rows, which takes no time to speak
//! of, and its writer commits the batches sent together in one record. So a
//! lane keeps one small batch in flight: while a batch of its slice is sent
//! and not yet answered, it takes its next one only when that batch cannot
//! carry its rows, because it is over what the dataset stages as rows
//! ([`staged_ingest::staged_rows_bound`]) or the dataset stages none
//! ([`starts_batch`]). Otherwise it waits for its batches to be answered,
//! then takes everything that waited meanwhile as one batch: the exports
//! that arrive during a commit share the next one, instead of each being
//! sent alone and committed behind its predecessor. A batch too large to
//! carry its rows is written as data files, which takes long enough for the
//! lane to stage it while earlier batches are sent and committed: it then
//! keeps up to [`DEPTH`] batches staging or sent and not yet answered, and
//! stages one at a time, in number order.
//!
//! A batch that carries its rows goes to whichever instance writes the
//! dataset. A writer can refuse one: its dataset no longer keeps the rows as
//! they were staged. The refusal is definite and nothing of the batch
//! committed, so the lane does not fail its exports: it stages them again,
//! with those of the slice's later batches, as data files in a new slice. A
//! writer on another instance also answers every batch it commits with
//! whether its table takes a batch that carries its rows: it takes none while
//! its write buffer is behind its flushes, or when it keeps no rows inline.
//! After a refusal, or an answer that says so, every lane of the dataset
//! stages data files: the lanes send to one writer, so what it says to one
//! of them is what all of them go by. They pick each batch's form again once
//! a batch started after that is committed and answered without it; the
//! answer to an older batch may be older than the refusal, and changes
//! nothing ([`RowsBackOff`]). A lane whose own instance writes the dataset
//! reads the table for each batch instead. A batch of files that is refused fails its exports, as
//! before, so no export is staged a third time.
//!
//! The first lane takes whatever is waiting whenever it has room. The others
//! open with the load: one takes a batch only when at least [`OPEN_ROWS`]
//! rows (or half a batch's bytes) wait, or when the oldest export waiting has
//! waited [`LATE_AFTER_STAGES`] times as long as the dataset's recent batches
//! took to stage (either way the lanes before it fall behind). A light load
//! is staged by one lane, in batches as large as it allows; a load the open
//! lanes do not keep up with opens another before that many rows build, so
//! its exports do not wait behind them.
//! Across its lanes a dataset keeps at most [`IN_FLIGHT`] batches staging or
//! sent and not yet answered. Exports that arrive while no lane may take
//! them wait for a later batch, so under load a batch holds what arrived
//! while the earlier ones were staged and committed.
//!
//! The writer commits a slice's batches in number order: a batch whose
//! predecessor has not committed is answered as out of order and commits
//! nothing, and its send waits until the lane learns that predecessor
//! committed (or [`RESEND_PAUSE`] passes), then sends it again.
//!
//! A lane whose slice has gone [`SLICE_IDLE_ROLL`] without a batch staged
//! and sent (a failed staging sends nothing) starts a new slice for its next batch, and a batch not staged within
//! [`STAGE_DEADLINE`] fails its exports as retryable: the writer drops the
//! position of a slice it has not committed for an hour, so a dataset keeps
//! one per slice active lately, however long the instance runs, and a lane
//! never sends a batch of a slice that may be dropped.
//!
//! An export is acknowledged only once the batch carrying it is committed
//! (committed now, or already committed by an earlier send of the same
//! batch), and the lane answers its batches in number order: a batch's
//! exports wait for every earlier batch of its slice to be answered, even
//! when its own commit is already known. A batch not sent, of unknown
//! outcome or out of order is sent again as it is until its outcome is
//! definite or [`RESEND_DEADLINE`] passes since its first send, a deadline
//! that bounds each send too, waits for a local commit included. Past it, or
//! when it is refused, its exports fail as retryable and so do those of
//! every later batch of its slice. If an outcome remains unknown, each affected
//! exporter is told that a fresh retry may duplicate rows. The lane stops
//! sending later batches and starts a new slice, in which the exports of a
//! batch it was staging then are staged again. Once a lane observes dataset
//! retirement, it starts no retry, stops waiting for uncertain sends already
//! underway, and refuses definitely uncommitted batches. A table
//! swapped for one that reopens the same committed state, as after a change of
//! writer, retires no lane: its batches wait for the writer. A batch that
//! cannot be staged fails its exports, and the lane's next batch takes its
//! number.
//!
//! Each stager is observed at every metrics collection, labelled by
//! `dataset` and `signal`: `otlp_staging_lanes_active` (lanes holding a
//! batch staging or sent and not yet answered, including retiring generations),
//! `otlp_staging_batches_in_flight` (of [`IN_FLIGHT`]), and the exports
//! waiting for a lane as `otlp_staging_queue_exports`,
//! `otlp_staging_queue_rows` and `otlp_staging_queue_bytes`. Lanes past the
//! first open only with the load, so the lanes active under a steady load
//! show how much of the dataset's staging it uses, and a queue that grows
//! while every turn is held shows that the dataset's [`IN_FLIGHT`] batches,
//! staging or committing, bound it.
//!
//! An export whose exporter stopped waiting while it was queued is dropped: the
//! exporter was never told it is stored, and may send it again.
//!
//! Limit: an export whose exporter stops waiting once a lane took it still
//! commits with its batch. A batch whose outcome was still unknown at the
//! deadline may commit too (a writer that received it may finish its commit
//! later), and so may the later batches of its slice already sent then. The
//! exporter's retry of an export they carried can then store those records
//! twice: OTLP has no idempotency key, and a direct write that fails
//! ambiguously has the same limit. The deadline is long (minutes) so that a
//! writer's failure and another instance's takeover resolve well within it.

use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicU64, Ordering};
use std::sync::{Arc, LazyLock, Weak};
use std::time::Duration;

use arrow::array::RecordBatch;
use arrow::datatypes::SchemaRef;
use datafusion::common::{ResolvedTableReference, TableReference};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use opentelemetry::KeyValue;
use opentelemetry::global;
use opentelemetry::metrics::ObservableGauge;
use tokio::sync::{Notify, OwnedSemaphorePermit, Semaphore, oneshot, watch};
use tokio::task::JoinHandle;
use tonic::Status;

use data_accelerator_api::{StageBatchAs, StagedBatchForm, StagedRowsBound};

use crate::datafusion::DataFusion;
use crate::otlp_datasets::OtlpSignal;
use crate::staged_ingest::{self, Sent};

/// The most lanes a logs dataset opens. Lanes past the first stage only
/// batches of at least [`OPEN_ROWS`] rows (or half a batch's bytes), or
/// exports the open lanes left waiting [`LATE_AFTER_STAGES`] batches' staging
/// time ([`may_take`]), so more lanes
/// stage more rows at once without making batches small. Lanes that each took
/// whatever was waiting would split a steady load into many small batches,
/// whose commit rounds at the writer store fewer rows per second.
const MAX_LANES: usize = 8;

/// How many of the dataset's average batch staging times an export waits
/// before a lane past the first takes it in a batch of fewer than
/// [`OPEN_ROWS`] rows. An
/// export that arrives while the first lane stages waits about one staging
/// time for that lane; waiting a second means the open lanes are falling
/// behind.
const LATE_AFTER_STAGES: u32 = 2;

/// The batches a logs dataset keeps staging or sent and not yet answered,
/// across its lanes. Each counts against the commits its writer keeps
/// waiting ([`staged_ingest::PUBLISHER_MAX_WAITING_COMMITS`], past which it
/// answers busy): three instances staging one dataset keep 24 of its 32.
const IN_FLIGHT: usize = 8;

const _: () = assert!(DEPTH <= IN_FLIGHT);
const _: () = assert!(3 * IN_FLIGHT <= staged_ingest::PUBLISHER_MAX_WAITING_COMMITS);

/// For tests: `<number>:<millis>` holds the first send of batch `<number>`
/// of every slice until a later batch of the lane has been answered out of
/// order, or for at most `<millis>` milliseconds, so a later batch reaches
/// the writer ahead of it. Once the lane has seen a batch out of order, the
/// batch is not held. Only a batch staged as data files is held: a lane
/// sends no later batch while one that carries its rows is unanswered, so
/// holding that one could only run out its time. Not a setting.
const HOLD_SEND_ENV: &str = "SPICE_TEST_OTLP_STAGING_HOLD_SEND";

/// For tests: `files` stages every batch of every lane as data files, so the
/// lanes keep several batches in flight whatever their size. Unset, each
/// batch is staged in the form the lanes pick. Not a setting.
const FORM_ENV: &str = "SPICE_TEST_OTLP_STAGING_FORM";

/// For tests: `<exports>:<millis>` keeps the exports waiting until
/// `<exports>` of them wait or the oldest has waited `<millis>` milliseconds,
/// until a lane takes a batch, so the first exports a stager takes stay in its
/// queue for a test to read, and the test ends the hold by sending one more.
/// Not a setting.
const HOLD_QUEUE_ENV: &str = "SPICE_TEST_OTLP_STAGING_HOLD_QUEUE";

/// Enough for a lane to stage its next batch while its earlier ones wait for
/// a writer whose commits are grouped: one in the group being recorded, one
/// queued for the next group, and one more that arrives at the writer before
/// its predecessor and is sent again behind it. The dataset's lanes together
/// keep at most [`IN_FLIGHT`].
const DEPTH: usize = 4;

/// A lane's batch holds at most this many rows, unless one export alone has
/// more. Under load the byte bound ([`FLUSH_BYTES`]) is usually reached first:
/// a larger batch is fewer files to stage, commit, and compact per row.
const FLUSH_ROWS: usize = 524_288;

/// The rows waiting at which a lane past the first takes a batch. A count of
/// its own and not a share of [`FLUSH_ROWS`]: clients that each wait for
/// their export's answer never have more rows waiting than they send at
/// once, and the first lane takes them all after each batch it stages, so
/// none is late either. A threshold that rose with the batch bound would
/// leave such a load to one lane, staging one batch at a time, once the bound
/// passed twice what its clients send.
const OPEN_ROWS: usize = 65_536;

// A batch that stops at the row bound opens a lane past the first.
const _: () = assert!(2 * OPEN_ROWS <= FLUSH_ROWS);

/// A lane's batch holds at most this many bytes of rows in memory, unless one
/// export alone has more.
const FLUSH_BYTES: usize = 128 * 1024 * 1024;

/// How long a lane waits before sending a batch again.
const RESEND_PAUSE: Duration = Duration::from_millis(500);

/// How long a lane keeps sending a batch whose outcome is not definite.
const RESEND_DEADLINE: Duration = Duration::from_secs(300);

/// How long a lane's slice may go without a batch staged before the lane
/// starts a new slice for its next batch. The writer retires a slice it has
/// not committed for an hour, by its own clock, after which the slice's
/// batches are not committed, so a lane never stages into a slice that may
/// be retired.
const SLICE_IDLE_ROLL: Duration = Duration::from_mins(30);

/// How long a lane stages a batch (writes its files) before it gives up on
/// it: its exports fail as retryable, and the lane's next batch takes its
/// number. Bounds, with [`SLICE_IDLE_ROLL`] and [`RESEND_DEADLINE`], how late
/// a slice's batch reaches its writer.
const STAGE_DEADLINE: Duration = Duration::from_mins(10);

// A slice's batch is staged at most SLICE_IDLE_ROLL after the slice's
// previous batch sent was, which was before that batch committed (a failed
// staging attempt sends nothing and does not count), and is answered
// or given up within STAGE_DEADLINE + RESEND_DEADLINE: 45 minutes in all,
// well within the writer's hour.
const _: () = assert!(
    SLICE_IDLE_ROLL.as_secs() + STAGE_DEADLINE.as_secs() + RESEND_DEADLINE.as_secs() <= 45 * 60
);

/// The exports a logs dataset's stager keeps, waiting or in a batch; past
/// it an export waits to be queued.
const KEPT_EXPORTS: usize = 2048;
const STAGER_STOPPED_BEFORE_COMMIT: &str = "its stager stopped before the batch committed";
const STAGER_STOPPED_BEFORE_SEND: &str = "its stager stopped before the export was sent";

fn parse_count_and_millis(value: &str) -> Option<(u64, Duration)> {
    let (number, millis) = value.split_once(':')?;
    Some((
        number.parse().ok()?,
        Duration::from_millis(millis.parse().ok()?),
    ))
}

fn parse_form(value: &str) -> Option<StageBatchAs> {
    (value == "files").then_some(StageBatchAs::Files)
}

/// [`FORM_ENV`]: the form the lanes stage their batches in; the engine's
/// choice when unset.
static FORM: LazyLock<StageBatchAs> = LazyLock::new(|| {
    let Ok(value) = std::env::var(FORM_ENV) else {
        return StageBatchAs::EngineChoice;
    };
    parse_form(&value).unwrap_or_else(|| {
        tracing::warn!(
            "Ignoring `{FORM_ENV}={value}`, so the lanes pick the form of each staged batch: it takes `files`, and is for tests only."
        );
        StageBatchAs::EngineChoice
    })
});

static HOLD_SEND: LazyLock<Option<(u64, Duration)>> = LazyLock::new(|| {
    let value = std::env::var(HOLD_SEND_ENV).ok()?;
    let hold = parse_count_and_millis(&value);
    if hold.is_none() {
        tracing::warn!(
            "Ignoring `{HOLD_SEND_ENV}={value}`, so no send is held: it takes `<batch number>:<milliseconds>`, and is for tests only."
        );
    }
    hold
});

mod ingest_log;
pub(crate) use ingest_log::logged;

/// How long a dataset's answer that it keeps no ingest log, or the failure to open its log,
/// stands before it is asked again.
pub(crate) const LOG_RECHECK: Duration = Duration::from_secs(5);

/// Whether a stager's dataset keeps an ingest log ([`ingest_log`]), as far as the stager knows.
enum LogState {
    Unknown,
    /// It keeps none, as it answered at `at`: its exports are answered at their commit.
    None {
        at: tokio::time::Instant,
    },
    /// Its exports are answered at its log.
    Attached(Arc<ingest_log::IngestLog>),
    /// Its log could not be opened at `at`: its exports are refused.
    Failed {
        cause: String,
        at: tokio::time::Instant,
    },
}

/// [`HOLD_QUEUE_ENV`]: the exports waiting that end the hold, and the
/// longest the oldest is held.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct QueueHold {
    until_exports: usize,
    longest: Duration,
}

fn parse_queue_hold(value: &str) -> Option<QueueHold> {
    let (exports, longest) = parse_count_and_millis(value)?;
    Some(QueueHold {
        until_exports: usize::try_from(exports).ok().filter(|&n| n > 0)?,
        longest,
    })
}

static HOLD_QUEUE: LazyLock<Option<QueueHold>> = LazyLock::new(|| {
    let value = std::env::var(HOLD_QUEUE_ENV).ok()?;
    let Some(hold) = parse_queue_hold(&value) else {
        tracing::warn!(
            "Ignoring `{HOLD_QUEUE_ENV}={value}`, so no export is held: it takes `<exports>:<milliseconds>`, and is for tests only."
        );
        return None;
    };
    tracing::info!(
        "Holding the OpenTelemetry exports each staged dataset takes before its first batch until {} wait or for {}ms, for a test ({HOLD_QUEUE_ENV})",
        hold.until_exports,
        hold.longest.as_millis()
    );
    Some(hold)
});

/// [`HOLD_QUEUE_ENV`]: while no lane of `stager` has taken a batch and fewer than
/// the hold's exports are `waiting`, when the oldest may be taken, if it was
/// still held at `looked`; `None` when it was not. A lane that looked while
/// it was held gets the time even once it has passed, so it looks again at
/// once. An export queued announces itself, so the one that ends the hold
/// wakes the lanes.
fn queue_held_until(
    hold: Option<QueueHold>,
    stager: &Stager,
    waiting: &Waiting,
    looked: tokio::time::Instant,
) -> Option<tokio::time::Instant> {
    let hold = hold?;
    if stager.took_batch.load(Ordering::Relaxed) || waiting.exports.len() >= hold.until_exports {
        return None;
    }
    let until = waiting.exports.front()?.arrived + hold.longest;
    (looked < until).then_some(until)
}

/// Lanes send through the runtime that started them. Within that runtime,
/// every spelling of the same table and signal must share one queue.
type Stagers = HashMap<(String, ResolvedTableReference, OtlpSignal), Arc<Stager>>;

static STAGERS: LazyLock<parking_lot::Mutex<Stagers>> =
    LazyLock::new(|| parking_lot::Mutex::new(HashMap::new()));

/// What [`Stager::observe`] reports, at each collection, of every stager of
/// this process. Kept for as long as the process runs.
static GAUGES: LazyLock<Vec<ObservableGauge<u64>>> = LazyLock::new(|| {
    let meter = global::meter("otlp");
    let gauge = |name: &'static str, description: String, read: fn(&Observed) -> u64| {
        meter
            .u64_observable_gauge(name)
            .with_description(description)
            .with_callback(move |observer| {
                let stagers: Vec<(OtlpSignal, Arc<Stager>)> = STAGERS
                    .lock()
                    .iter()
                    .map(|((_, _, signal), stager)| (*signal, Arc::clone(stager)))
                    .collect();
                for (signal, stager) in stagers {
                    observer.observe(
                        read(&stager.observe()),
                        &[
                            KeyValue::new("dataset", stager.name.to_string()),
                            KeyValue::new("signal", signal.name()),
                        ],
                    );
                }
            })
            .build()
    };
    vec![
        gauge(
            "otlp_staging_lanes_active",
            "Lanes of each staged OpenTelemetry dataset and signal holding a batch staging or sent and not yet answered, including retiring generations.".to_string(),
            |o| o.lanes_active,
        ),
        gauge(
            "otlp_staging_batches_in_flight",
            format!(
                "Batches of each staged OpenTelemetry dataset and signal staging or sent and not yet answered, across its lanes (at most {IN_FLIGHT})."
            ),
            |o| o.batches_in_flight,
        ),
        gauge(
            "otlp_staging_queue_exports",
            "OpenTelemetry exports waiting for a lane of each staged dataset and signal.".to_string(),
            |o| o.queue_exports,
        ),
        gauge(
            "otlp_staging_queue_rows",
            "Records in the OpenTelemetry exports waiting for a lane of each staged dataset and signal.".to_string(),
            |o| o.queue_rows,
        ),
        gauge(
            "otlp_staging_queue_bytes",
            "In-memory bytes of the OpenTelemetry exports waiting for a lane of each staged dataset and signal.".to_string(),
            |o| o.queue_bytes,
        ),
    ]
});

/// Reads the test settings now, so they are logged at startup.
pub(crate) fn check_settings() {
    LazyLock::force(&HOLD_SEND);
    LazyLock::force(&FORM);
    LazyLock::force(&HOLD_QUEUE);
}

/// Whether this instance stores `table`'s exports through staged batches:
/// whenever its acceleration commits them
/// ([`staged_ingest::commits_staged_batches`]).
pub(crate) async fn stages(df: &DataFusion, table: &TableReference) -> bool {
    staged_ingest::commits_staged_batches(df, &staged_name(table)).await
}

/// Opens the ingest log of `table`, when it is a dataset of OTLP exports that keeps one, and
/// replays it: queries then read the exports this instance acknowledged and had not committed
/// when it stopped. Called once the dataset's table is registered and before the dataset is
/// ready.
///
/// `writer_changed` says that the table reopens the committed state of the one before it, as
/// after a change of writer. A batch sent again is then still known by its slice and number, so
/// the dataset's lanes go on, and their exports wait for the writer, which may be this instance.
///
/// # Errors
///
/// Returns why the log could not be opened.
pub(crate) async fn replay_ingest_log(
    df: &Arc<DataFusion>,
    table: &TableReference,
    writer_changed: bool,
) -> Result<bool, String> {
    let provider = df
        .get_accelerated_table_provider(&staged_name(table))
        .await
        .map_err(|error| error.to_string())?;
    let Some(store) = crate::otlp_datasets::connector_store(&provider) else {
        df.fence_ingest_cache(table, false);
        return Ok(false);
    };
    if !stages(df, table).await {
        df.fence_ingest_cache(table, false);
        return Ok(false);
    }
    // The table is new: a log that an export opened while the table before it was going
    // away is closed, and opened for this one.
    if writer_changed {
        close_attached_logs(df, stagers_for_table(df, table)).await;
    } else {
        close_ingest_log(df, table).await;
    }
    let name = staged_name(table);
    let home = staged_ingest::ingest_log(df, &name, store.signal)
        .await?
        .map(|(_, home)| home);
    if let Some(home) = &home
        && let Some(after) = home.follow_after
    {
        let held = Arc::clone(&home.held);
        ingest_log::read_replica(home.clone(), after, name.clone()).await?;
        staged_ingest::forget_cached_reads(df, &name).await;
        held.finish_inspection(None);
        return Ok(false);
    }
    let stager = stager(df, table, store.signal);
    // A follower may have just refused an export. Its cached absence of
    // a writer log (or a failed open) says nothing about this generation.
    {
        let mut state = stager.log.write().await;
        if matches!(*state, LogState::None { .. } | LogState::Failed { .. }) {
            *state = LogState::Unknown;
        }
    }
    let attached = stager.ingest_log(df, store.signal).await?;
    if let Some(error) = attached.as_ref().and_then(|log| log.unreadable()) {
        return Err(error.to_string());
    }
    // Recheck the provider registration started with. A concurrent reopen
    // can attach the stager to another table of the same dataset.
    if let Some(home) = home {
        home.held.ensure_writes_allowed()?;
    }
    // A local OTLP sink has no source load to wait for. Its installed table
    // and acknowledged log are complete now; the registration guard publishes
    // Ready only after this function returns successfully.
    let ready = if df.runtime_status().dataset_read_replica(table).is_none() {
        let accelerated = spice_table::find_layer::<runtime_table::accelerated::AcceleratedTable>(
            provider.as_ref(),
            spice_table::LayerWalk::Read,
        )
        .ok_or_else(|| {
            format!("the acceleration of dataset '{table}' is unavailable after replay")
        })?;
        // A replica is ready once it and its search indexes have caught up with the writer.
        let writes = accelerated.takes_shared_writes() != Some(false);
        if writes {
            accelerated.refresher().set_initial_load_completed(true);
        }
        writes
    } else {
        false
    };
    df.fence_ingest_cache(table, false);
    Ok(ready)
}

/// The stagers this runtime has started for `table`, including signals without a log.
fn stagers_for_table(df: &DataFusion, table: &TableReference) -> Vec<Arc<Stager>> {
    let resolved = crate::datafusion::resolve_table_reference(table.clone());
    let session = df.ctx.session_id();
    STAGERS
        .lock()
        .iter()
        .filter(|((owner, name, _), _)| *owner == session && *name == resolved)
        .map(|(_, stager)| Arc::clone(stager))
        .collect()
}

async fn open_ingest_logs(
    df: &DataFusion,
    table: &TableReference,
) -> Vec<(Arc<Stager>, Arc<ingest_log::IngestLog>)> {
    let mut logs = Vec::new();
    for stager in stagers_for_table(df, table) {
        let log = match &*stager.log.read().await {
            LogState::Attached(log) if log.commits_to(df) => Arc::clone(log),
            _ => continue,
        };
        logs.push((stager, log));
    }
    logs
}

/// How long the removal of a dataset, or a change to its definition, waits for the exports
/// acknowledged at its ingest log to be committed.
const REMOVAL_COMMIT_WAIT: Duration = Duration::from_secs(30);

/// Waits until `table` has committed the exports acknowledged at its ingest log before this
/// call, for up to [`REMOVAL_COMMIT_WAIT`]: a change to the dataset's definition and its
/// removal come after the exports acknowledged before them. The ones that are not committed
/// then stay in the log, which the dataset replays when it is next loaded.
pub(crate) async fn commit_ingest_log_before_removal(df: &DataFusion, table: &TableReference) {
    let deadline = tokio::time::Instant::now() + REMOVAL_COMMIT_WAIT;
    for (stager, log) in open_ingest_logs(df, table).await {
        if !log.committed_by(deadline).await {
            tracing::debug!(
                "Dataset '{}' is removed with acknowledged exports in its ingest log that were not committed in {REMOVAL_COMMIT_WAIT:?}; they are replayed when the dataset is next loaded",
                stager.name
            );
        }
    }
}

/// Closes the ingest log that `df` has open for `table`, whose table is gone or replaced. The
/// exports it holds that are not committed stay in it.
pub(crate) async fn close_ingest_log(df: &DataFusion, table: &TableReference) {
    let stagers = stagers_for_table(df, table);
    // Retire every stager before looking at attachments. A repair that was
    // opening a log must finish before the attachment is inspected below.
    for stager in &stagers {
        stager.stopping.cancel();
        stager.changed.notify_waiters();
    }
    close_attached_logs(df, stagers).await;
}

/// Closes the ingest logs `stagers` have open for `df`, leaving their lanes as they are.
async fn close_attached_logs(df: &DataFusion, stagers: Vec<Arc<Stager>>) {
    for stager in stagers {
        let log = match &*stager.log.read().await {
            LogState::Attached(log) if log.commits_to(df) => Arc::clone(log),
            _ => continue,
        };
        log.close().await;
        stager.forget_log(log).await;
    }
}

/// Waits until every dataset of this runtime that keeps an ingest log has committed the
/// exports it acknowledged, or until `deadline`, then requests close for all logs and releases
/// those already committed.
/// Called at shutdown once no export arrives, so that a clean stop leaves every log empty and
/// its directory free. Returns the datasets whose logs still hold acknowledged exports then:
/// those are replayed at the next start.
pub(crate) async fn commit_ingest_logs(
    df: &DataFusion,
    deadline: tokio::time::Instant,
) -> Vec<String> {
    let session = df.ctx.session_id();
    let stagers: Vec<Arc<Stager>> = STAGERS
        .lock()
        .extract_if(|(owner, _, _), _| *owner == session)
        .map(|(_, stager)| stager)
        .collect();
    // Once this runtime no longer takes requests, retire its lanes and
    // fence repair tasks before looking up the last attachment.
    for stager in &stagers {
        stager.stopping.cancel();
    }
    let mut uncommitted = Vec::new();
    for stager in stagers {
        let log = match &*stager.log.read().await {
            LogState::Attached(log) if log.commits_to(df) => Arc::clone(log),
            _ => continue,
        };
        if log.committed_by(deadline).await {
            if log.close().await {
                log.release(&stager.name.get()).await;
            } else {
                uncommitted.push(stager.name.get());
            }
        } else {
            let stopped = log.start_close();
            let dataset = stager.name.get();
            uncommitted.push(dataset.clone());
            // The shutdown budget has elapsed. Observe the final sync without
            // delaying shutdown. An in-flight send can retain the directory
            // lock until its definite answer or deadline.
            tokio::spawn(async move {
                if let Err(error) = stopped.await.unwrap_or(Err(ingest_wal::Error::Closed)) {
                    tracing::debug!(
                        "The ingest log of dataset '{dataset}' could not record its last sync: {error}"
                    );
                }
            });
        }
        stager.forget_log(log).await;
    }
    uncommitted
}

/// `table` as the text staged ingest takes a dataset by. Staged ingest reads its name as
/// SQL, so the text is one that reads back as `table`: the name as it is displayed when
/// that does, and with what SQL would fold or split in quotes otherwise. `"Mixed"` stays
/// the table it is, and is never read as `mixed`, another table.
pub(crate) fn staged_name(table: &TableReference) -> String {
    let shown = table.to_string();
    if TableReference::parse_str(&shown) == *table {
        shown
    } else {
        table.to_quoted_string()
    }
}

/// One export waiting for a lane.
struct Export {
    batches: Vec<RecordBatch>,
    rows: usize,
    bytes: usize,
    /// Answered once the batch carrying the export is committed, or with why
    /// it was not stored (retryable).
    stored: oneshot::Sender<Result<(), ExportFailure>>,
    /// Its place among the exports a stager keeps, until it is answered.
    _place: OwnedSemaphorePermit,
    /// When it was queued.
    arrived: tokio::time::Instant,
}

#[derive(Clone, Debug, Eq, PartialEq)]
enum ExportFailure {
    NotStored(String),
    OutcomeUnknown(String),
}

impl Export {
    /// Whether its exporter stopped waiting for its answer.
    fn abandoned(&self) -> bool {
        self.stored.is_closed()
    }
}

/// A dataset's lanes, and the exports waiting for them: see the module
/// documentation.
struct Stager {
    /// Slice numbers restart at zero when a runtime starts, even when the
    /// previous runtime sharing the process has committed to the same table.
    id: uuid::Uuid,
    stopping: tokio_util::sync::CancellationToken,
    /// The name its lanes stage and send batches under.
    name: DatasetName,
    /// Exports waiting for a lane.
    waiting: parking_lot::Mutex<Waiting>,
    /// Wakes every lane waiting, when an export is queued or a batch's
    /// [`Turn`] ends.
    changed: Arc<Notify>,
    /// One permit per export the stager keeps, waiting or in a batch.
    places: Arc<Semaphore>,
    /// One permit per batch staging or sent and not yet answered
    /// ([`IN_FLIGHT`]).
    turns: Arc<Semaphore>,
    /// A moving average of how long the dataset's recent batches took to
    /// stage, in microseconds; 0 before the first.
    stage_micros: AtomicU64,
    /// The dataset's ingest log, when it keeps one.
    log: tokio::sync::RwLock<LogState>,
    /// Whether a lane has taken a batch, which ends [`HOLD_QUEUE_ENV`]'s hold
    /// for good, even when that batch fails to stage.
    took_batch: AtomicBool,
    /// Whether each lane holds a batch staging or sent and not yet answered,
    /// as the lane last saw itself: for the metrics alone.
    busy: [AtomicBool; MAX_LANES],
    /// Earlier generations whose sends still count in the active-lane gauge.
    prior_generations: Vec<Weak<Stager>>,
    /// Whether the dataset's lanes stage their batches as data files, as its
    /// writer takes none that carries its rows for now.
    rows_back_off: RowsBackOff,
}

/// A stager as the metrics see it.
#[derive(Debug, Default, PartialEq, Eq)]
struct Observed {
    lanes_active: u64,
    batches_in_flight: u64,
    queue_exports: u64,
    queue_rows: u64,
    queue_bytes: u64,
}

/// Whether a dataset's lanes stage their batches as data files because its
/// writer takes none that carries its rows for now: it refused such a batch,
/// or, from another instance, answered a commit saying that its table takes
/// none (its write buffer is behind its flushes, or it keeps no rows inline).
///
/// Every lane of the dataset sends to the same writer, each with batches
/// unanswered, so the writer's answers reach the lanes in no order of its
/// own. "Takes none" is kept whenever it is heard: data files are always
/// taken, so one that is out of date costs a round of them and no more.
/// "Takes rows" is kept only from the answer to a batch started after "takes
/// none" was last heard ([`Self::hears_rows_taken`]): the writer gave that
/// answer after every "takes none" heard so far, so it is its later word.
/// The answer to an older batch may have been given before one of them. A
/// writer that says nothing of it reads as "takes rows": one from before it
/// did, and this instance, where a lane reads the table itself for each
/// batch ([`Lane::carried_rows_bound`]).
#[derive(Default)]
struct RowsBackOff {
    /// Twice the number of times "takes none" was heard, plus one while the
    /// lanes stage data files.
    word: AtomicU64,
}

impl RowsBackOff {
    /// Whether the lanes stage data files, and how many times "takes none"
    /// has been heard: what a batch started now is answered against.
    fn read(&self) -> (bool, u64) {
        let word = self.word.load(Ordering::Relaxed);
        (word & 1 == 1, word >> 1)
    }

    /// The writer takes no batch that carries its rows. Whether the lanes
    /// picked each batch's form until now.
    fn hears_none_taken(&self) -> bool {
        let before = self
            .word
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |word| {
                Some((word | 1).wrapping_add(2))
            });
        before.is_ok_and(|word| word & 1 == 0)
    }

    /// The writer committed a batch, started when "takes none" had been
    /// heard `heard` times, without saying that it takes no rows. Whether
    /// the lanes staged data files until now and pick each batch's form
    /// again: not when "takes none" was heard since the batch started.
    fn hears_rows_taken(&self, heard: u64) -> bool {
        let stages_files = (heard << 1) | 1;
        self.word
            .compare_exchange(
                stages_files,
                heard << 1,
                Ordering::Relaxed,
                Ordering::Relaxed,
            )
            .is_ok()
    }
}

impl Stager {
    /// How long an export waits before it is late ([`LATE_AFTER_STAGES`]
    /// average staging times); `None` before the first batch is staged.
    fn late_after(&self) -> Option<Duration> {
        let stage = self.stage_micros.load(Ordering::Relaxed);
        (stage > 0).then(|| Duration::from_micros(stage) * LATE_AFTER_STAGES)
    }

    /// When the oldest export waiting grows late ([`Self::late_after`]), so
    /// the lanes open are falling behind; `None` while no export waits or no
    /// batch has been staged yet.
    fn late_at(&self) -> Option<tokio::time::Instant> {
        let after = self.late_after()?;
        let oldest = self.waiting.lock().exports.front()?.arrived;
        Some(oldest + after)
    }

    /// Records that a batch took `took` to stage, and wakes the lanes, so one
    /// waiting on a deadline from the old average (or on none, before the
    /// first batch) looks again.
    fn staged_in(&self, took: Duration) {
        let took = u64::try_from(took.as_micros()).unwrap_or(u64::MAX).max(1);
        let _ = self
            .stage_micros
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |average| {
                Some(if average == 0 {
                    took
                } else {
                    average.saturating_mul(7).saturating_add(took) / 8
                })
            });
        self.changed.notify_waiters();
    }
}

/// The name a stager stages and sends its dataset's batches under: the spelling the latest
/// export routed to it gave, which the instance that writes the dataset is known by. Every
/// spelling of one table shares a stager ([`STAGERS`]), so a spicepod that renames the dataset
/// to another spelling of the same table changes the name each later staging and send uses,
/// a send repeated until its outcome is known included.
#[derive(Clone)]
struct DatasetName(Arc<parking_lot::Mutex<Spellings>>);

/// A dataset's name as staged ingest takes it ([`staged_name`]) and as log lines and
/// answers show it.
#[derive(PartialEq, Eq)]
struct Spellings {
    staged: String,
    shown: String,
}

impl Spellings {
    fn of(table: &TableReference) -> Self {
        Self {
            staged: staged_name(table),
            shown: table.to_string(),
        }
    }
}

impl DatasetName {
    fn new(table: &TableReference) -> Self {
        Self(Arc::new(parking_lot::Mutex::new(Spellings::of(table))))
    }

    /// The name staged ingest takes the dataset by.
    fn get(&self) -> String {
        self.0.lock().staged.clone()
    }

    fn set(&self, table: &TableReference) {
        let spellings = Spellings::of(table);
        let mut current = self.0.lock();
        if *current != spellings {
            *current = spellings;
        }
    }
}

/// The name as log lines and answers show it.
impl std::fmt::Display for DatasetName {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0.lock().shown)
    }
}

/// One of a dataset's [`IN_FLIGHT`] batches, held from staging until the
/// batch is answered or given up. Its end wakes the lanes waiting for one.
struct Turn {
    permit: Option<OwnedSemaphorePermit>,
    stager: Arc<Stager>,
}

impl Drop for Turn {
    fn drop(&mut self) {
        // Returned before the lanes wake, so a lane woken finds it.
        drop(self.permit.take());
        self.stager.changed.notify_waiters();
    }
}

/// Stores `batches`, one export's rows of `signal` in `schema`, the columns
/// `table` keeps, through a staged batch, and returns once that batch is
/// committed.
///
/// # Errors
///
/// `UNAVAILABLE` when the export was not stored or its WAL append or batch
/// commit has an unknown outcome (see the module documentation).
pub(crate) async fn store_export(
    df: &Arc<DataFusion>,
    table: &TableReference,
    signal: OtlpSignal,
    schema: SchemaRef,
    batches: Vec<RecordBatch>,
) -> Result<(), Status> {
    let dataset = table.to_string();
    let name = signal.name();
    df.ensure_sink_dataset_storing(table.clone(), schema, Some(signal))
        .await
        .map_err(|error| {
            Status::unavailable(format!(
                "Failed to load the OpenTelemetry {name} dataset '{dataset}'; retry the export. Cause: {error}"
            ))
        })?;
    let stager = stager(df, table, signal);
    let stopped = || {
        Status::unavailable(format!(
            "The OpenTelemetry {name} export was not stored in dataset '{dataset}': its stager stopped; retry the export"
        ))
    };
    let place = stager.admit().await.ok_or_else(stopped)?;
    let not_stored = |cause: String| {
        Status::unavailable(format!(
            "The OpenTelemetry {name} export was not stored in dataset '{dataset}'; retry the export. Cause: {cause}"
        ))
    };
    let recovery_status = async || {
        // A former writer can retain a failed-open answer across a change of
        // ownership. The current table's inspection gives the specific error.
        if matches!(
            df.runtime_status().get_dataset_status(table),
            Some(crate::status::ComponentStatus::Error(_))
        ) && let Ok(Some((_, home))) =
            staged_ingest::ingest_log(df, &stager.name.get(), signal).await
            && let Some(cause) = home.held.inspection_error()
        {
            return not_stored(cause);
        }
        match &*stager.log.read().await {
            LogState::Attached(log) if let Some(error) = log.unreadable() => {
                return Status::unavailable(error);
            }
            // A failed lookup may have raced an unloaded table. The current
            // table's inspection, above, decides whether recovery has failed.
            LogState::Unknown
            | LogState::None { .. }
            | LogState::Failed { .. }
            | LogState::Attached(_) => {}
        }
        Status::unavailable(crate::otlp_datasets::recovery_pending_export_message(
            signal, table,
        ))
    };
    // Avoid starting a log lookup while registration still owes replay.
    // A lookup already in flight may attach after replay; its append checks
    // the installed table's write gate.
    if df.runtime_status().dataset_recovery_pending(table) {
        return Err(recovery_status().await);
    }
    let mut batches = batches;
    if let Some(log) = stager.ingest_log(df, signal).await.map_err(not_stored)? {
        if let Some(error) = log.unreadable() {
            return Err(Status::unavailable(error));
        }
        // A cluster may replay a previous standalone writer's log. New
        // exports still take the ordinary commit-and-wait path below.
        if df.cluster_config.effective_role().is_none() {
            // Cache invalidation parses its input as SQL, including quoted names.
            let Some(whole) = log
                .store(df, &stager.name.get(), batches)
                .await
                .map_err(|error| wal_store_error_status(name, &dataset, error))?
            else {
                return Ok(());
            };
            // Keep the admission permit until this whole export commits.
            batches = whole;
        }
    }
    // The log lookup can yield while a follower is promoted. Its
    // earlier decision to stage must not outlive that registration.
    if df.runtime_status().dataset_recovery_pending(table) {
        return Err(recovery_status().await);
    }
    let rows = batches.iter().map(RecordBatch::num_rows).sum();
    let bytes = batches.iter().map(RecordBatch::get_array_memory_size).sum();
    let (stored, answer) = oneshot::channel();
    stager.queue(Export {
        batches,
        rows,
        bytes,
        stored,
        _place: place,
        arrived: tokio::time::Instant::now(),
    });
    match export_answer(answer.await) {
        Ok(()) => Ok(()),
        Err(ExportFailure::NotStored(cause)) => {
            if (cause == STAGER_STOPPED_BEFORE_COMMIT || cause == STAGER_STOPPED_BEFORE_SEND)
                && df.runtime_status().dataset_recovery_pending(table)
            {
                Err(recovery_status().await)
            } else {
                Err(not_stored(cause))
            }
        }
        Err(ExportFailure::OutcomeUnknown(cause)) => {
            Err(unknown_export_status(name, &dataset, &cause))
        }
    }
}

fn export_answer(
    answer: Result<Result<(), ExportFailure>, oneshot::error::RecvError>,
) -> Result<(), ExportFailure> {
    answer.unwrap_or_else(|_| {
        Err(ExportFailure::OutcomeUnknown(
            "its stager stopped before answering the export".to_string(),
        ))
    })
}

fn unknown_export_status(name: &str, dataset: &str, cause: &str) -> Status {
    Status::unavailable(format!(
        "Failed to store OpenTelemetry {name} export in dataset '{dataset}' (cayenne): the outcome is unknown, so retrying may duplicate its rows. Cause: {cause}. Check `/v1/datasets?status=true` and the exported rows before retrying. See: https://spiceai.org/docs/components/data-accelerators/cayenne"
    ))
}

fn wal_store_error_status(name: &str, dataset: &str, error: ingest_log::StoreError) -> Status {
    match error {
        ingest_log::StoreError::NotStored(cause) => Status::unavailable(format!(
            "The OpenTelemetry {name} export was not stored in dataset '{dataset}'; retry the export. Cause: {cause}"
        )),
        ingest_log::StoreError::OutcomeUnknown(cause) => {
            unknown_export_status(name, dataset, &cause)
        }
    }
}

/// Exports waiting for a lane, first first, and their rows and bytes.
#[derive(Default)]
struct Waiting {
    exports: VecDeque<Export>,
    rows: usize,
    bytes: usize,
}

impl Waiting {
    fn pop_front(&mut self) -> Option<Export> {
        let export = self.exports.pop_front()?;
        self.rows -= export.rows;
        self.bytes -= export.bytes;
        Some(export)
    }

    fn drop_abandoned(&mut self) {
        self.exports.retain(|export| {
            let kept = !export.abandoned();
            if !kept {
                self.rows -= export.rows;
                self.bytes -= export.bytes;
            }
            kept
        });
    }
}

impl LogState {
    /// The log `df`'s dataset commits, or that it keeps none: `None` while that is not known.
    fn known(
        &self,
        df: &Arc<DataFusion>,
    ) -> Option<Result<Option<Arc<ingest_log::IngestLog>>, String>> {
        match self {
            Self::Attached(log) if log.commits_to(df) => Some(Ok(Some(Arc::clone(log)))),
            Self::None { at } if at.elapsed() < LOG_RECHECK => Some(Ok(None)),
            Self::Failed { cause, at } if at.elapsed() < LOG_RECHECK => Some(Err(cause.clone())),
            Self::Unknown | Self::Attached(_) | Self::None { .. } | Self::Failed { .. } => None,
        }
    }
}

impl Stager {
    /// The dataset's ingest log, opened and replayed at the first call that finds the dataset
    /// keeps one; `None` when it keeps none.
    ///
    /// # Errors
    ///
    /// Returns why the log could not be opened.
    async fn ingest_log(
        self: &Arc<Self>,
        df: &Arc<DataFusion>,
        signal: OtlpSignal,
    ) -> Result<Option<Arc<ingest_log::IngestLog>>, String> {
        if let Some(known) = self.log.read().await.known(df) {
            return known;
        }
        let mut state = self.log.write().await;
        // A repair can race shutdown between forgetting the damaged log
        // and acquiring this lock again. Never open a detached stager.
        if self.stopping.is_cancelled() {
            return Err(ingest_log::RELEASED.to_string());
        }
        if let Some(known) = state.known(df) {
            return known;
        }
        // Close any stale attachment before taking the directory lock again.
        if let LogState::Attached(log) = std::mem::replace(&mut *state, LogState::Unknown) {
            log.close().await;
        }
        let at = tokio::time::Instant::now();
        let attached = ingest_log::attach(df, self, signal).await;
        *state = match &attached {
            Ok(Some(log)) => LogState::Attached(Arc::clone(log)),
            Ok(None) => LogState::None { at },
            Err(cause) => LogState::Failed {
                cause: cause.clone(),
                at,
            },
        };
        attached
    }

    /// Lets go of `log`, which is to be opened again: the next call for the dataset's log
    /// opens it.
    async fn forget_log(&self, log: Arc<ingest_log::IngestLog>) {
        let mut state = self.log.write().await;
        if matches!(&*state, LogState::Attached(attached) if Arc::ptr_eq(attached, &log)) {
            *state = LogState::Unknown;
        }
        drop(log);
    }

    fn new(table: &TableReference) -> Self {
        Self {
            id: uuid::Uuid::new_v4(),
            stopping: tokio_util::sync::CancellationToken::new(),
            name: DatasetName::new(table),
            waiting: parking_lot::Mutex::new(Waiting::default()),
            changed: Arc::new(Notify::new()),
            places: Arc::new(Semaphore::new(KEPT_EXPORTS)),
            turns: Arc::new(Semaphore::new(IN_FLIGHT)),
            stage_micros: AtomicU64::new(0),
            took_batch: AtomicBool::new(false),
            busy: std::array::from_fn(|_| AtomicBool::new(false)),
            prior_generations: Vec::new(),
            log: tokio::sync::RwLock::new(LogState::Unknown),
            rows_back_off: RowsBackOff::default(),
        }
    }

    /// Old sends keep using the dataset's admission and in-flight budgets
    /// while a replacement gets new lanes and a new slice identity.
    fn replacing(table: &TableReference, old: &Arc<Self>) -> Self {
        let mut replacement = Self::new(table);
        replacement.changed = Arc::clone(&old.changed);
        replacement.places = Arc::clone(&old.places);
        replacement.turns = Arc::clone(&old.turns);
        replacement.prior_generations = old
            .prior_generations
            .iter()
            .filter(|generation| generation.strong_count() > 0)
            .cloned()
            .collect();
        replacement.prior_generations.push(Arc::downgrade(old));
        replacement
    }

    /// A retired generation releases callers still waiting for a place;
    /// replacement generations continue to use the same bounded semaphore.
    async fn admit(&self) -> Option<OwnedSemaphorePermit> {
        tokio::select! {
            biased;
            () = self.stopping.cancelled() => None,
            permit = Arc::clone(&self.places).acquire_owned() => permit.ok(),
        }
    }

    /// The stager now. The exports a lane took back from a slice it gave up
    /// are its own, not waiting here, and are not counted.
    fn observe(&self) -> Observed {
        let (queue_exports, queue_rows, queue_bytes) = {
            let waiting = self.waiting.lock();
            (waiting.exports.len(), waiting.rows, waiting.bytes)
        };
        let active = |stager: &Self| {
            stager
                .busy
                .iter()
                .filter(|busy| busy.load(Ordering::Relaxed))
                .count() as u64
        };
        let prior_active: u64 = self
            .prior_generations
            .iter()
            .filter_map(Weak::upgrade)
            .map(|generation| active(&generation))
            .sum();
        Observed {
            lanes_active: active(self) + prior_active,
            batches_in_flight: IN_FLIGHT.saturating_sub(self.turns.available_permits()) as u64,
            queue_exports: queue_exports as u64,
            queue_rows: queue_rows as u64,
            queue_bytes: queue_bytes as u64,
        }
    }

    fn queue(&self, export: Export) {
        {
            let mut waiting = self.waiting.lock();
            // Check under the same lock the last lane takes before
            // exiting. An export crossing retirement has not been sent.
            if self.stopping.is_cancelled() {
                drop(waiting);
                answer([export], &retired_unsent_refusal());
                return;
            }
            waiting.rows += export.rows;
            waiting.bytes += export.bytes;
            waiting.exports.push_back(export);
        }
        self.changed.notify_waiters();
    }
}

/// The stager of `dataset`'s `signal` exports, started on first use. Its lanes
/// run on the ingest runtime, as commits do: staging encodes the rows into data
/// files.
///
/// A dataset has one stager per signal, and its lanes stage and commit a
/// batch only while the dataset stores that signal, so an edit that changes
/// what the dataset stores refuses the exports of the old signal still
/// waiting, as retryable. The lanes name their slices by signal, so two
/// stagers of one dataset never share a slice.
fn stager(df: &Arc<DataFusion>, table: &TableReference, signal: OtlpSignal) -> Arc<Stager> {
    // Before `STAGERS` is held: registering a gauge waits for a collection
    // running the gauges' callbacks, which take `STAGERS`.
    LazyLock::force(&GAUGES);
    let key = (
        df.ctx.session_id(),
        crate::datafusion::resolve_table_reference(table.clone()),
        signal,
    );
    let mut stagers = STAGERS.lock();
    if let Some(stager) = stagers.get(&key)
        && !stager.stopping.is_cancelled()
    {
        stager.name.set(table);
        return Arc::clone(stager);
    }
    let runtime = df.ingest_runtime();
    let stager = Arc::new(match stagers.get(&key) {
        Some(retired) => Stager::replacing(table, retired),
        None => Stager::new(table),
    });
    for lane in 0..MAX_LANES {
        runtime.spawn(run_lane(
            Arc::clone(df),
            stager.name.clone(),
            signal,
            lane,
            Arc::clone(&stager),
        ));
    }
    stagers.insert(key, Arc::clone(&stager));
    stager
}

/// The name of a lane's slice: this stager's, never reused by another run
/// of the instance, whose batches would otherwise be taken for ones already
/// committed.
fn slice_name(id: uuid::Uuid, signal: OtlpSignal, lane: usize, generation: u64) -> String {
    format!(
        "otlp-{}-{}-{}-{lane}-{generation}",
        util::instance_id::instance_id(),
        id.simple(),
        signal.name()
    )
}

/// How a lane's batch ended once sent.
#[derive(Debug, PartialEq, Eq)]
enum Outcome {
    /// Committed: its exports are stored. `writer_takes_no_rows` is what its
    /// writer answered it with: whether its table takes no batch that carries
    /// its rows for now
    /// ([`staged_ingest::Answer::publisher_takes_no_rows`]).
    Committed { writer_takes_no_rows: bool },
    /// Its writer answered that it had committed before this send, as for a
    /// batch sent again after its first answer was lost.
    CommittedBefore {
        writer_takes_no_rows: bool,
        position: u64,
    },
    /// Definitely refused: its exports fail, as do later batches of its slice.
    Failed(String),
    /// A send may still commit after its exporter stops waiting.
    Unknown(String),
    /// Retirement stopped a definitely unsent ordinary retry. Log closure
    /// can also stop an uncertain retry whose record remains in the log.
    Stopped,
    /// It carried its rows, and its writer answered that it did not commit
    /// and never will as sent: its exports, and those of the later batches
    /// of its slice, are staged again as data files ([`not_committed`]).
    StageAgainAsFiles(String),
}

/// A batch a lane staged and sent, waiting for its outcome.
struct InFlight {
    number: u64,
    exports: Vec<Export>,
    /// How many times the dataset's writer had been heard to take no rows
    /// when the batch started ([`RowsBackOff`]).
    heard_none_taken: u64,
    /// Sends the batch until its outcome is definite or the deadline passes.
    sending: JoinHandle<Outcome>,
    /// Coordinates a send with retirement, so a definitely uncommitted
    /// successor is refused even while its task waits to retry.
    send_progress: Arc<AtomicU8>,
    _turn: Turn,
}

/// A send may start only after it moves `UNCOMMITTED` to `MAY_COMMIT`.
/// Retirement closes `UNCOMMITTED` atomically, preventing a retry from
/// starting after the lane decides that its exports were not committed.
const SEND_UNCOMMITTED: u8 = 0;
const SEND_MAY_COMMIT: u8 = 1;
const SEND_RETIRED_UNCOMMITTED: u8 = 2;

/// A batch a lane starts: its exports and its turn, with the form it is
/// staged in and the count the lane keeps for its answer, both picked as the
/// batch is taken ([`Lane::form_of_next_batch`]).
struct TakenBatch {
    exports: Vec<Export>,
    turn: Turn,
    stage_as: StageBatchAs,
    /// How many times the dataset's writer had been heard to take no rows
    /// when the batch's form was picked ([`RowsBackOff`]).
    heard_none_taken: u64,
}

/// The batch a lane is staging.
struct Staging {
    /// The slice's generation it is staged for.
    generation: u64,
    number: u64,
    /// When its staging started: the slice's last batch staged once it is
    /// sent.
    started: tokio::time::Instant,
    exports: Vec<Export>,
    /// How many times the dataset's writer had been heard to take no rows
    /// when the batch's form was picked ([`RowsBackOff`]).
    heard_none_taken: u64,
    task: JoinHandle<Result<data_accelerator_api::StagedBatch, String>>,
    turn: Turn,
}

/// One lane's state: see the module documentation.
struct Lane {
    df: Arc<DataFusion>,
    dataset: DatasetName,
    /// The signal whose exports the lane stages: its batches are staged and
    /// committed only while the dataset stores it.
    signal: OtlpSignal,
    /// The lane's index among its dataset's lanes.
    index: usize,
    stager: Arc<Stager>,
    /// The slice's generation: a new slice starts when a batch fails.
    generation: u64,
    /// The number the slice's next staged batch takes.
    next: u64,
    /// The number of the slice's last batch the lane learned committed, for
    /// the sends of its later batches answered as out of order.
    committed: watch::Sender<u64>,
    /// Exports of a slice given up, to stage again first, first first.
    waiting: VecDeque<Export>,
    staging: Option<Staging>,
    /// The slice's batches sent and not yet answered, in number order.
    in_flight: VecDeque<InFlight>,
    /// Whether the lane logged that it sends a batch while earlier ones of
    /// its slice wait.
    logged_overlap: bool,
    /// Whether a send of the lane logged that its batch was out of order.
    logged_out_of_order: Arc<AtomicBool>,
    /// When the slice's last batch sent was staged; `None` before its
    /// first. An attempt whose staging failed sends nothing, so it does not
    /// count: the writer sees no commit from it.
    last_staged: Option<tokio::time::Instant>,
}

/// Marks a lane not busy once its task ends, so a lane that stopped (a
/// panic) is not counted as holding a batch.
struct LaneExit {
    stager: Arc<Stager>,
    lane: usize,
}

impl Drop for LaneExit {
    fn drop(&mut self) {
        self.stager.busy[self.lane].store(false, Ordering::Relaxed);
    }
}

async fn run_lane(
    df: Arc<DataFusion>,
    dataset: DatasetName,
    signal: OtlpSignal,
    lane: usize,
    stager: Arc<Stager>,
) {
    let _exit = LaneExit {
        stager: Arc::clone(&stager),
        lane,
    };
    let mut state = Lane {
        df,
        dataset,
        signal,
        index: lane,
        stager,
        generation: 0,
        next: 1,
        committed: watch::Sender::new(0),
        waiting: VecDeque::new(),
        staging: None,
        in_flight: VecDeque::new(),
        logged_overlap: false,
        logged_out_of_order: Arc::new(AtomicBool::new(false)),
        last_staged: None,
    };
    loop {
        let retired = state.stager.stopping.is_cancelled();
        if retired {
            state.retire_unsent();
            if state.in_flight.is_empty() {
                return;
            }
        }
        // Every change to the lane's batches ends an iteration.
        state.stager.busy[state.index].store(
            state.staging.is_some() || !state.in_flight.is_empty(),
            Ordering::Relaxed,
        );
        // Listening before looking, so a change after the look still wakes
        // the lane.
        let stager = Arc::clone(&state.stager);
        let changed = stager.changed.notified();
        tokio::pin!(changed);
        changed.as_mut().enable();
        let room = state.has_room();
        let mut late_at = None;
        if room && !retired {
            let looked = tokio::time::Instant::now();
            // Only a lane with batches unanswered needs it: one with none
            // takes whatever waits.
            let carried = if state.in_flight.is_empty() {
                None
            } else {
                tokio::select! {
                    () = stager.stopping.cancelled() => continue,
                    bound = state.carried_rows_bound() => bound,
                }
            };
            if let Some(batch) = state.take_batch(carried) {
                state.start_staging(batch);
                continue;
            }
            late_at = state.late_wake(carried);
            if HOLD_QUEUE.is_some() {
                let held = queue_held_until(
                    *HOLD_QUEUE,
                    &state.stager,
                    &state.stager.waiting.lock(),
                    looked,
                );
                late_at = late_at.into_iter().chain(held).min();
            }
        }
        tokio::select! {
            biased;
            () = stager.stopping.cancelled(), if !retired => {},
            outcome = front_outcome(&mut state.in_flight) => state.answer_front(outcome).await,
            batch = staged_batch(&mut state.staging) => state.sent_staged(batch),
            () = changed.as_mut(), if room && !retired => {}
            () = sleep_until_late(late_at), if late_at.is_some() => {}
        }
    }
}

/// When lane `lane`, with room for a batch, looks again without a change
/// announced: once the exports waiting grow late ([`may_take`]), for a lane
/// past the first. Only while a turn is free: with every turn held a late
/// lane could take nothing, and a turn's end announces itself.
fn late_wake(stager: &Stager, lane: usize) -> Option<tokio::time::Instant> {
    if lane == 0 || stager.turns.available_permits() == 0 {
        return None;
    }
    stager.late_at()
}

/// Sleeps until `late_at`; never, without one.
async fn sleep_until_late(late_at: Option<tokio::time::Instant>) {
    match late_at {
        Some(at) => tokio::time::sleep_until(at).await,
        None => std::future::pending().await,
    }
}

/// The exports a batch takes from `exports` (a lane's own, then those
/// waiting), in order, up to [`FLUSH_ROWS`] rows and [`FLUSH_BYTES`] bytes:
/// how many, and their rows and bytes. An export is never split, and one
/// alone past the bounds is taken whole.
fn batch_of<'a>(exports: impl Iterator<Item = &'a Export>) -> (usize, usize, usize) {
    let (mut count, mut rows, mut bytes) = (0, 0, 0);
    for export in exports {
        if count > 0 && (rows + export.rows > FLUSH_ROWS || bytes + export.bytes > FLUSH_BYTES) {
            break;
        }
        count += 1;
        rows += export.rows;
        bytes += export.bytes;
    }
    (count, rows, bytes)
}

/// Whether lane `lane` takes a batch of `rows` rows and `bytes` bytes now:
/// one with its `own` exports (of a slice given up) always; otherwise the
/// first lane any, and the others one of at least [`OPEN_ROWS`] rows or half
/// a batch's bytes, or one whose oldest export is `overdue`: it has waited
/// [`LATE_AFTER_STAGES`] batches' staging time, so the lanes open are not
/// keeping up and a lane more opens with the load before that many rows
/// build. While exports are at most half a batch each, a batch that stops at
/// a bound holds more than half of it, so a lane past the first takes it.
fn may_take(lane: usize, own: bool, overdue: bool, rows: usize, bytes: usize) -> bool {
    own || lane == 0 || overdue || rows >= OPEN_ROWS || 2 * bytes >= FLUSH_BYTES
}

/// Whether a lane with `unanswered` batches sent and not yet answered starts
/// staging a batch of `rows` rows and `bytes` bytes now. With none unanswered
/// it does. With some, only a batch that cannot carry its rows, whose
/// staging writes data files: one past `carried`, the largest batch the
/// dataset stages as rows, or any batch when it stages none (`None`), and
/// while fewer than [`DEPTH`] are unanswered. A batch that can carry its
/// rows waits for the lane's batches to be answered, and by then holds
/// everything that waited with it.
fn starts_batch(
    unanswered: usize,
    rows: usize,
    bytes: usize,
    carried: Option<StagedRowsBound>,
) -> bool {
    let carries_rows =
        carried.is_some_and(|bound| rows <= bound.max_rows && bytes <= bound.max_bytes);
    unanswered == 0 || (unanswered < DEPTH && !carries_rows)
}

/// Lane `lane`'s next batch, with its [`Turn`]: its `own` exports (of a slice
/// given up) first, then those waiting in `stager`, in order, as
/// [`batch_of`] takes them; those queued whose exporter stopped waiting are
/// dropped. `None` when no export waits, the lane does not take the batch
/// ([`may_take`]), `starts` does not accept its rows and bytes
/// ([`starts_batch`]), or every turn is held. Judged under the queue's lock,
/// with the batch the lane would take.
fn take_if(
    stager: &Arc<Stager>,
    lane: usize,
    own: &mut VecDeque<Export>,
    starts: impl FnOnce(usize, usize) -> bool,
) -> Option<(Vec<Export>, Turn)> {
    let late_after = stager.late_after();
    let mut waiting = stager.waiting.lock();
    // Their exporters may send them again, and storing these copies too would
    // store their rows twice.
    waiting.drop_abandoned();
    if queue_held_until(*HOLD_QUEUE, stager, &waiting, tokio::time::Instant::now()).is_some() {
        return None;
    }
    let overdue = late_after.is_some_and(|after| {
        waiting
            .exports
            .front()
            .is_some_and(|oldest| oldest.arrived.elapsed() >= after)
    });
    let (count, rows, bytes) = batch_of(own.iter().chain(waiting.exports.iter()));
    if count == 0 || !may_take(lane, !own.is_empty(), overdue, rows, bytes) || !starts(rows, bytes)
    {
        return None;
    }
    // Under the lock, so the batch it is taken for is not taken by another
    // lane.
    let permit = Arc::clone(&stager.turns).try_acquire_owned().ok()?;
    let turn = Turn {
        permit: Some(permit),
        stager: Arc::clone(stager),
    };
    let exports: Vec<Export> = (0..count)
        .filter_map(|_| own.pop_front().or_else(|| waiting.pop_front()))
        .collect();
    stager.took_batch.store(true, Ordering::Relaxed);
    // The waiting queue's lock is released before the turn could end.
    drop(waiting);
    Some((exports, turn))
}

/// Whether a lane whose slice's last batch sent was staged at `last_staged`
/// (`None` before its first) starts a new slice for a batch staged at `now`:
/// when the slice has gone [`SLICE_IDLE_ROLL`] without a batch staged and
/// `answered`, none of its batches waits for an answer.
fn rolls_idle_slice(
    last_staged: Option<tokio::time::Instant>,
    answered: bool,
    now: tokio::time::Instant,
) -> bool {
    answered && last_staged.is_some_and(|staged| now.duration_since(staged) >= SLICE_IDLE_ROLL)
}

/// The outcome of the first batch of `in_flight`; never, while none is sent.
async fn front_outcome(in_flight: &mut VecDeque<InFlight>) -> Outcome {
    match in_flight.front_mut() {
        Some(batch) => (&mut batch.sending)
            .await
            .unwrap_or_else(|error| Outcome::Unknown(format!("its send stopped: {error}"))),
        None => std::future::pending().await,
    }
}

/// The staged batch, once `staging` ends; never, while none is staging.
async fn staged_batch(
    staging: &mut Option<Staging>,
) -> Result<data_accelerator_api::StagedBatch, String> {
    match staging.as_mut() {
        Some(batch) => (&mut batch.task)
            .await
            .unwrap_or_else(|error| Err(format!("its staging stopped: {error}"))),
        None => std::future::pending().await,
    }
}

impl Lane {
    fn retire_unsent(&mut self) {
        // A staged file was not published, and queued exports were not sent.
        let refusal = retired_unsent_refusal();
        if let Some(staging) = self.staging.take() {
            staging.task.abort();
            answer(staging.exports, &refusal);
        }
        answer(self.waiting.drain(..), &refusal);
        let queued = std::mem::take(&mut *self.stager.waiting.lock());
        answer(queued.exports, &refusal);
    }

    /// Whether the lane may stage another batch: one at a time, and at most
    /// [`DEPTH`] staging or sent and not yet answered. Which batch it then
    /// takes also depends on the batch ([`starts_batch`]).
    fn has_room(&self) -> bool {
        self.staging.is_none() && self.in_flight.len() < DEPTH
    }

    /// The form the lane stages its next batch in: data files while a test
    /// says so ([`FORM`]) or the dataset's writer takes no batch that carries
    /// its rows ([`Stager::rows_back_off`]); the engine's choice otherwise.
    fn stage_as(&self) -> StageBatchAs {
        self.form_now().0
    }

    /// [`Self::stage_as`], with how many times the dataset's writer has been
    /// heard to take no rows: what a batch started now keeps, to tell
    /// whether its answer is later than the last of them.
    fn form_now(&self) -> (StageBatchAs, u64) {
        let (stages_files, heard_none_taken) = self.stager.rows_back_off.read();
        let form = if stages_files {
            StageBatchAs::Files
        } else {
            *FORM
        };
        (form, heard_none_taken)
    }

    /// The form of the batch the lane starts now, with the count it keeps
    /// ([`Self::form_now`]). A lane starts a batch behind unanswered batches
    /// only when it cannot carry its rows ([`starts_batch`]), so that batch
    /// is staged as data files whatever the dataset stages by now. What made
    /// it start (the largest batch the dataset carried, or that it carried
    /// none) was read before this, and an answer to another lane or a flush
    /// may have changed it since: picked again, the form could be rows, and
    /// a refusal of that batch would stage every batch behind it again.
    fn form_of_next_batch(&self) -> (StageBatchAs, u64) {
        let (form, heard_none_taken) = self.form_now();
        if self.in_flight.is_empty() {
            (form, heard_none_taken)
        } else {
            (StageBatchAs::Files, heard_none_taken)
        }
    }

    /// The largest batch the lane's dataset stages carrying its rows, as the
    /// lane stages its next batch ([`Self::stage_as`]): none while that is
    /// as data files.
    async fn carried_rows_bound(&self) -> Option<StagedRowsBound> {
        if self.stage_as() == StageBatchAs::Files {
            return None;
        }
        staged_ingest::staged_rows_bound(&self.df, &self.dataset.get(), Some(self.signal)).await
    }

    /// The lane's next batch, when it starts one now: `carried` is the
    /// largest batch its dataset stages as rows ([`starts_batch`]). The
    /// batch's form is picked here, once, with the unanswered batches that
    /// let it start ([`Self::form_of_next_batch`]).
    fn take_batch(&mut self, carried: Option<StagedRowsBound>) -> Option<TakenBatch> {
        let unanswered = self.in_flight.len();
        let (exports, turn) = take_if(
            &self.stager,
            self.index,
            &mut self.waiting,
            |rows, bytes| starts_batch(unanswered, rows, bytes, carried),
        )?;
        let (stage_as, heard_none_taken) = self.form_of_next_batch();
        Some(TakenBatch {
            exports,
            turn,
            stage_as,
            heard_none_taken,
        })
    }

    /// When the lane, with room for a batch it did not take, looks again
    /// without a change announced ([`late_wake`]). Never while it would not
    /// start the batch that waits ([`starts_batch`]): the exports growing late
    /// does not change that, so the lane would look again at once, without
    /// end. The answer to one of its batches wakes it then.
    fn late_wake(&self, carried: Option<StagedRowsBound>) -> Option<tokio::time::Instant> {
        let starts = {
            let waiting = self.stager.waiting.lock();
            let (count, rows, bytes) = batch_of(self.waiting.iter().chain(waiting.exports.iter()));
            count > 0 && starts_batch(self.in_flight.len(), rows, bytes, carried)
        };
        if starts {
            late_wake(&self.stager, self.index)
        } else {
            None
        }
    }

    fn slice(&self) -> String {
        slice_name(self.stager.id, self.signal, self.index, self.generation)
    }

    /// Start a new slice when the current one has gone [`SLICE_IDLE_ROLL`]
    /// without a batch staged and none of its batches waits for an answer,
    /// so the writer may retire it.
    fn roll_idle_slice(&mut self, now: tokio::time::Instant) {
        if rolls_idle_slice(self.last_staged, self.in_flight.is_empty(), now) {
            self.new_slice();
        }
    }

    /// Start a new slice: the lane's next batch is its first.
    fn new_slice(&mut self) {
        self.generation += 1;
        self.next = 1;
        self.committed = watch::Sender::new(0);
        self.last_staged = None;
    }

    /// Stage `batch` as the slice's next batch, in a task of its own, in the
    /// form picked when it was taken.
    fn start_staging(&mut self, batch: TakenBatch) {
        let TakenBatch {
            exports,
            turn,
            stage_as,
            heard_none_taken,
        } = batch;
        let now = tokio::time::Instant::now();
        self.roll_idle_slice(now);
        let slice = self.slice();
        let number = self.next;
        if number == 1 {
            tracing::debug!(
                "Staging OpenTelemetry {} of dataset '{}' as slice '{slice}'",
                exports_noun(self.signal),
                self.dataset
            );
        }
        let batches: Vec<RecordBatch> = exports
            .iter()
            .flat_map(|export| export.batches.iter().cloned())
            .collect();
        // Every export of a dataset is built in the columns it keeps, so its batches share
        // one schema; a lane takes only exports that hold rows. Exports queued on both sides
        // of a reload that changed the dataset's `columns:` do not, and staging them as one
        // stream would write some rows under another export's columns: the batch is refused
        // instead, and each export is retried in the columns the dataset keeps now.
        let schema = batches.first().map(RecordBatch::schema);
        let mixed = schema.as_ref().is_some_and(|schema| {
            batches
                .iter()
                .any(|batch| !Arc::ptr_eq(&batch.schema(), schema) && batch.schema() != *schema)
        });
        let df = Arc::clone(&self.df);
        let dataset = self.dataset.get();
        let signal = self.signal;
        let stager = Arc::clone(&self.stager);
        let task = tokio::spawn(async move {
            let started = tokio::time::Instant::now();
            let Some(schema) = schema else {
                return Err("the batch held no rows".to_string());
            };
            if mixed {
                return Err(
                    "its exports hold different columns, as the dataset's `columns:` changed while they waited"
                        .to_string(),
                );
            }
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
                    None,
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
        self.staging = Some(Staging {
            generation: self.generation,
            number,
            started: now,
            exports,
            heard_none_taken,
            task,
            turn,
        });
    }

    /// The batch being staged has been: send it, unless its slice was given
    /// up meanwhile.
    fn sent_staged(&mut self, staged: Result<data_accelerator_api::StagedBatch, String>) {
        let Some(Staging {
            generation,
            number,
            started,
            exports,
            heard_none_taken,
            turn,
            ..
        }) = self.staging.take()
        else {
            return;
        };
        if generation != self.generation {
            // Its slice was given up while it was staged, and nothing of it
            // was sent: its exports go into the new slice's next batch.
            for export in exports.into_iter().rev() {
                self.waiting.push_front(export);
            }
            return;
        }
        let staged = match staged {
            Ok(staged) => staged,
            Err(cause) => {
                // Nothing of it was sent, and no later batch is staged: the
                // next batch takes its number.
                answer(
                    exports,
                    &Err(ExportFailure::NotStored(format!(
                        "staging its rows failed: {cause}"
                    ))),
                );
                return;
            }
        };
        self.next = number + 1;
        self.last_staged = Some(started);
        let slice = self.slice();
        let form = staged.form;
        let staged = staged.bytes;
        let rows = exports.iter().map(|export| export.rows as u64).sum();
        tracing::debug!(
            "Staged batch {number} of staged slice '{slice}' of dataset '{}' {}",
            self.dataset,
            match form {
                StagedBatchForm::Rows => "carrying its rows",
                StagedBatchForm::Files => "as data files",
            }
        );
        if !self.in_flight.is_empty() && !self.logged_overlap {
            self.logged_overlap = true;
            tracing::debug!(
                "Sending batch {number} of staged slice '{slice}' of dataset '{}' while {} earlier batch(es) of it wait for their commit",
                self.dataset,
                self.in_flight.len()
            );
        }
        let out_of_order = Arc::clone(&self.logged_out_of_order);
        let held = HOLD_SEND.filter(|(held, _)| *held == number && form == StagedBatchForm::Files);
        let df = Arc::clone(&self.df);
        let dataset = self.dataset.clone();
        let signal = self.signal;
        let committed = self.committed.subscribe();
        let closed = self.stager.stopping.clone();
        let send_progress = Arc::new(AtomicU8::new(SEND_UNCOMMITTED));
        let sending_progress = Arc::clone(&send_progress);
        let sending = tokio::spawn(async move {
            if let Some((_, hold)) = held {
                tracing::warn!(
                    "Holding the first send of batch {number} of staged slice '{slice}' of dataset '{dataset}' until a later batch of it reaches its writer, for at most {}ms, for a test ({HOLD_SEND_ENV})",
                    hold.as_millis()
                );
                // Until a later batch was answered out of order, so the test
                // sees one overtake this batch however long staging it takes.
                let deadline = tokio::time::Instant::now() + hold;
                while !out_of_order.load(Ordering::Relaxed)
                    && tokio::time::Instant::now() < deadline
                {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            }
            send_until_definite(
                df,
                dataset,
                signal,
                StagedBatch {
                    slice,
                    number,
                    encoded: staged,
                    form,
                    rows,
                },
                SendControl {
                    deadline: RESEND_DEADLINE,
                    closed: Some(closed),
                    preserve_unknown: true,
                    send_progress: Some(sending_progress),
                    #[cfg(test)]
                    retry_observed: None,
                },
                committed,
                &out_of_order,
            )
            .await
        });
        self.in_flight.push_back(InFlight {
            number,
            exports,
            heard_none_taken,
            sending,
            send_progress,
            _turn: turn,
        });
    }

    /// The first batch sent and not yet answered has ended with `outcome`:
    /// answer its exports. A definite refusal fails later batches, which
    /// cannot commit after it. An uncertain outcome marks them uncertain too.
    /// The lane then starts a new slice.
    /// When its writer took none of the rows it carried, its exports and
    /// those of the slice's later batches are answered by neither: they
    /// wait, first, to be staged again as data files in a new slice.
    async fn answer_front(&mut self, outcome: Outcome) {
        let Some(InFlight {
            number,
            exports,
            heard_none_taken,
            ..
        }) = self.in_flight.pop_front()
        else {
            return;
        };
        if self.stager.stopping.is_cancelled() {
            let definite_failure = match &outcome {
                Outcome::Committed { .. }
                | Outcome::CommittedBefore { .. }
                | Outcome::Unknown(_) => None,
                Outcome::Failed(cause) | Outcome::StageAgainAsFiles(cause) => Some(cause.clone()),
                Outcome::Stopped => Some(STAGER_STOPPED_BEFORE_COMMIT.to_string()),
            };
            if let Some(cause) = definite_failure {
                answer(exports, &Err(ExportFailure::NotStored(cause)));
                // The writer cannot commit a later batch of this slice past
                // its definitely uncommitted predecessor.
                let successor_failure = Err(ExportFailure::NotStored(
                    "an earlier batch of its staged slice was not committed".to_string(),
                ));
                for later in self.in_flight.drain(..) {
                    later.sending.abort();
                    answer(later.exports, &successor_failure);
                }
                return;
            }
        }
        let cause = match outcome {
            Outcome::Committed {
                writer_takes_no_rows,
            }
            | Outcome::CommittedBefore {
                writer_takes_no_rows,
                ..
            } => {
                self.committed.send_replace(number);
                if writer_takes_no_rows {
                    self.heard_no_rows_taken();
                } else {
                    self.heard_rows_taken(heard_none_taken);
                }
                answer(exports, &Ok(()));
                return;
            }
            Outcome::StageAgainAsFiles(cause) => {
                tracing::debug!(
                    "{}",
                    staged_again_as_files(
                        self.signal,
                        number,
                        &self.slice(),
                        &self.dataset,
                        &cause
                    )
                );
                // Nothing of the batch committed, and no later batch of the
                // slice commits after it: none of them is sent again.
                let mut again = exports;
                for later in self.in_flight.drain(..) {
                    later.sending.abort();
                    again.extend(later.exports);
                }
                for export in again.into_iter().rev() {
                    self.waiting.push_front(export);
                }
                self.heard_no_rows_taken();
                self.new_slice();
                return;
            }
            Outcome::Unknown(cause) => {
                // A committed later batch proves that every preceding batch
                // of this slice committed. Read completed sends to preserve
                // both that proof and any definite refusal; an unresolved
                // send remains uncertain when this slice ends.
                let mut completed = Vec::new();
                for later in &mut self.in_flight {
                    if later.sending.is_finished() {
                        let outcome = (&mut later.sending).await.unwrap_or_else(|error| {
                            Outcome::Unknown(format!("its send stopped: {error}"))
                        });
                        completed.push((later.number, outcome));
                    }
                }
                let committed_through = completed
                    .iter()
                    .filter_map(|(number, outcome)| match outcome {
                        Outcome::Committed { .. } => Some(*number),
                        Outcome::CommittedBefore { position, .. } => Some((*number).max(*position)),
                        _ => None,
                    })
                    .max();
                let mut first_failure = completed
                    .iter()
                    .filter(|(number, _)| committed_through.is_none_or(|through| *number > through))
                    .filter_map(|(number, outcome)| match outcome {
                        Outcome::Failed(cause) | Outcome::StageAgainAsFiles(cause) => {
                            Some((*number, cause.clone()))
                        }
                        Outcome::Stopped => {
                            Some((*number, STAGER_STOPPED_BEFORE_COMMIT.to_string()))
                        }
                        _ => None,
                    })
                    .min_by_key(|(number, _)| *number);
                let proved = |batch: u64| committed_through.is_some_and(|known| batch <= known);
                let committed = Ok(());
                let unknown_front = Err(ExportFailure::OutcomeUnknown(cause.clone()));
                answer(
                    exports,
                    if proved(number) {
                        &committed
                    } else {
                        &unknown_front
                    },
                );
                let unknown_successor = Err(ExportFailure::OutcomeUnknown(format!(
                    "an earlier batch of its staged slice may still commit. Cause: {cause}"
                )));
                for later in self.in_flight.drain(..) {
                    let definitely_unsent = !proved(later.number)
                        && self.stager.stopping.is_cancelled()
                        && later
                            .send_progress
                            .compare_exchange(
                                SEND_UNCOMMITTED,
                                SEND_RETIRED_UNCOMMITTED,
                                Ordering::SeqCst,
                                Ordering::SeqCst,
                            )
                            .is_ok();
                    later.sending.abort();
                    if definitely_unsent {
                        let refusal_cause = match &first_failure {
                            Some((failed, cause)) if *failed == later.number => cause.clone(),
                            Some((failed, _)) if *failed < later.number => {
                                "an earlier batch of its staged slice was not committed".to_string()
                            }
                            _ => STAGER_STOPPED_BEFORE_COMMIT.to_string(),
                        };
                        if first_failure
                            .as_ref()
                            .is_none_or(|(failed, _)| later.number < *failed)
                        {
                            first_failure = Some((later.number, refusal_cause.clone()));
                        }
                        answer(later.exports, &Err(ExportFailure::NotStored(refusal_cause)));
                        continue;
                    }
                    let outcome = if proved(later.number) {
                        &committed
                    } else if let Some((failed, cause)) = &first_failure
                        && later.number >= *failed
                    {
                        let refusal = Err(ExportFailure::NotStored(if later.number == *failed {
                            cause.clone()
                        } else {
                            "an earlier batch of its staged slice was not committed".to_string()
                        }));
                        answer(later.exports, &refusal);
                        continue;
                    } else if let Some((_, Outcome::Unknown(cause))) =
                        completed.iter().find(|(number, _)| *number == later.number)
                    {
                        let own_unknown = Err(ExportFailure::OutcomeUnknown(cause.clone()));
                        answer(later.exports, &own_unknown);
                        continue;
                    } else {
                        &unknown_successor
                    };
                    answer(later.exports, outcome);
                }
                self.new_slice();
                return;
            }
            Outcome::Failed(cause) => cause,
            Outcome::Stopped => STAGER_STOPPED_BEFORE_COMMIT.to_string(),
        };
        answer(exports, &Err(ExportFailure::NotStored(cause.clone())));
        let slice = self.slice();
        for later in self.in_flight.drain(..) {
            later.sending.abort();
            answer(
                later.exports,
                &Err(ExportFailure::NotStored(format!(
                    "batch {number} of its staged slice '{slice}', before batch {} that carried it, was not committed, so neither was this one. Cause: {cause}",
                    later.number
                ))),
            );
        }
        self.new_slice();
    }
}

impl Lane {
    /// The dataset's writer takes no batch that carries its rows for now: it
    /// answered a committed batch saying so, or refused such a batch. A lane
    /// sees that table only where its instance writes the dataset, so every
    /// lane of the dataset stages its next batches by it.
    fn heard_no_rows_taken(&self) {
        if self.stager.rows_back_off.hears_none_taken() {
            tracing::debug!(
                "The writer of dataset '{}' takes no batch that carries its rows for now, so this instance stages its OpenTelemetry {} of it as data files until it does",
                self.dataset,
                exports_noun(self.signal)
            );
        }
    }

    /// The dataset's writer committed a batch of this lane, started when it
    /// had been heard to take no rows `heard_none_taken` times, without
    /// saying that it takes none ([`RowsBackOff::hears_rows_taken`]).
    fn heard_rows_taken(&self, heard_none_taken: u64) {
        if self.stager.rows_back_off.hears_rows_taken(heard_none_taken) {
            tracing::debug!(
                "The writer of dataset '{}' takes batches that carry their rows again, so this instance picks the form of each batch of its OpenTelemetry {} again",
                self.dataset,
                exports_noun(self.signal)
            );
        }
    }
}

/// A queued or staged export that retirement proved was never sent.
fn retired_unsent_refusal() -> Result<(), ExportFailure> {
    Err(ExportFailure::NotStored(
        STAGER_STOPPED_BEFORE_SEND.to_string(),
    ))
}

/// Answer every export of a batch. An exporter that stopped waiting is told
/// nothing.
fn answer(exports: impl IntoIterator<Item = Export>, answer: &Result<(), ExportFailure>) {
    for export in exports {
        let _ = export.stored.send(answer.clone());
    }
}

/// How the lanes' log lines name a signal's exports: `log exports`,
/// `metric exports`, `trace exports` or `profile exports`.
const fn exports_noun(signal: OtlpSignal) -> &'static str {
    match signal {
        OtlpSignal::Logs => "log exports",
        OtlpSignal::Metrics => "metric exports",
        OtlpSignal::Traces => "trace exports",
        OtlpSignal::Profiles => "profile exports",
    }
}

/// The line for a batch of `signal`'s exports whose writer did not take the rows it carried:
/// what is staged again, and why.
fn staged_again_as_files(
    signal: OtlpSignal,
    number: u64,
    slice: &str,
    dataset: &DatasetName,
    cause: &str,
) -> String {
    format!(
        "Staging the OpenTelemetry {} of batch {number} of staged slice '{slice}' of dataset '{dataset}' again as data files, with those of its later batches: its writer did not take the rows it carried. Cause: {cause}",
        exports_noun(signal)
    )
}

/// A staged batch: batch `number` of `slice`, encoded for its writer, in the
/// form it was staged in.
struct StagedBatch {
    slice: String,
    number: u64,
    encoded: Vec<u8>,
    form: StagedBatchForm,
    rows: u64,
}

struct SendControl {
    deadline: Duration,
    closed: Option<tokio_util::sync::CancellationToken>,
    /// Ordinary lanes report an ambiguous send as unknown on retirement.
    /// A closing log keeps its uncertain batch for replay instead.
    preserve_unknown: bool,
    /// Present for a lane whose retirement must fence a definitely unsent retry.
    send_progress: Option<Arc<AtomicU8>>,
    #[cfg(test)]
    retry_observed: Option<Arc<tokio::sync::Notify>>,
}

impl SendControl {
    /// A retryable no-commit reply makes this batch safe to fail on retirement,
    /// unless an earlier send of it may still commit.
    fn mark_uncommitted(&self) {
        if let Some(progress) = &self.send_progress {
            progress.store(SEND_UNCOMMITTED, Ordering::SeqCst);
        }
    }
}

/// How a batch staged in `form` ends when its writer answers, for `cause`,
/// that it did not commit and never will as sent. A batch that carried its
/// rows is staged again as data files, which every writer commits and which
/// are dated and judged apart from the rows; a batch of files fails.
fn not_committed(form: StagedBatchForm, cause: String) -> Outcome {
    match form {
        StagedBatchForm::Rows => Outcome::StageAgainAsFiles(cause),
        StagedBatchForm::Files => Outcome::Failed(cause),
    }
}

fn unresolved_send_impact(preserve_unknown: bool, unknown: bool) -> &'static str {
    if !preserve_unknown {
        "remain in the ingest log for automatic recovery; do not resend these acknowledged exports"
    } else if unknown {
        "were not acknowledged; a commit may still finish, and retrying their exports may duplicate rows"
    } else {
        "were not stored; retry their exports"
    }
}

/// Sends the staged `batch` until its outcome is definite
/// or `deadline` passes after the first send, a deadline that bounds each
/// send too; out of order, it is sent again once `committed` reaches its
/// predecessor, or after [`RESEND_PAUSE`]. Closing an ingest log stops retry
/// pauses, but does not interrupt a logged send underway. An ordinary stager
/// stops waiting for an unresolved send on retirement, reporting it as unknown
/// without sending it to a replacement dataset.
async fn send_until_definite(
    df: Arc<DataFusion>,
    dataset: DatasetName,
    signal: OtlpSignal,
    batch: StagedBatch,
    control: SendControl,
    mut committed: watch::Receiver<u64>,
    logged_out_of_order: &AtomicBool,
) -> Outcome {
    let close_outcome = |unknown: Option<&String>| {
        if control.preserve_unknown
            && let Some(cause) = unknown
        {
            Outcome::Unknown(cause.clone())
        } else {
            Outcome::Stopped
        }
    };
    let stopping = async {
        if let Some(closed) = &control.closed {
            closed.cancelled().await;
        } else {
            std::future::pending::<()>().await;
        }
    };
    tokio::pin!(stopping);
    let StagedBatch {
        slice,
        number,
        encoded: staged,
        form,
        rows,
    } = batch;
    let started = tokio::time::Instant::now();
    let deadline = started + control.deadline;
    let give_up = |cause: String, unknown: bool| {
        let impact = unresolved_send_impact(control.preserve_unknown, unknown);
        tracing::warn!(
            "Failed to resolve batch {number} of staged slice '{slice}' of dataset '{dataset}' after {}s, so its OpenTelemetry {}, and those of the slice's later batches, {impact}. Cause: {cause}",
            started.elapsed().as_secs(),
            exports_noun(signal)
        );
        if unknown {
            Outcome::Unknown(cause)
        } else {
            Outcome::Failed(cause)
        }
    };
    let mut resent = false;
    let mut outcome_unknown: Option<String> = None;
    loop {
        if control
            .closed
            .as_ref()
            .is_some_and(tokio_util::sync::CancellationToken::is_cancelled)
        {
            return close_outcome(outcome_unknown.as_ref());
        }
        // A send may wait on its own (for a local commit's turn, or for a
        // writer's answer): the deadline bounds it, and once the batch may
        // have been sent its outcome is unknown, as a commit already started
        // may still finish.
        if let Some(progress) = &control.send_progress
            && progress
                .compare_exchange(
                    SEND_UNCOMMITTED,
                    SEND_MAY_COMMIT,
                    Ordering::SeqCst,
                    Ordering::SeqCst,
                )
                .is_err_and(|state| state == SEND_RETIRED_UNCOMMITTED)
        {
            return close_outcome(outcome_unknown.as_ref());
        }
        let dataset_name = dataset.get();
        let sent = tokio::select! {
            biased;
            () = &mut stopping, if control.preserve_unknown => {
                let cause = outcome_unknown.get_or_insert_with(|| {
                    "its stager stopped while its send was unresolved; a commit may still finish"
                        .to_string()
                });
                return close_outcome(Some(cause));
            }
            sent = tokio::time::timeout_at(
                deadline,
                staged_ingest::send(&df, &dataset_name, &staged, Some(signal)),
            ) => sent,
        };
        let Ok(sent) = sent else {
            return give_up(
                "its send was not answered by the deadline, and a commit it started may still finish"
                    .to_string(),
                true,
            );
        };
        let writer_takes_no_rows = sent
            .as_ref()
            .is_ok_and(|answer| answer.publisher_takes_no_rows);
        let forwarded = sent.as_ref().is_ok_and(|answer| answer.forwarded);
        let cause = match sent.map(|answer| answer.sent) {
            Ok(Sent::Committed { .. }) => {
                if forwarded {
                    staged_ingest::count_forwarded(&dataset.get(), signal, rows);
                }
                return Outcome::Committed {
                    writer_takes_no_rows,
                };
            }
            Ok(Sent::AlreadyCommitted { position }) => {
                if forwarded {
                    staged_ingest::count_forwarded(&dataset.get(), signal, rows);
                }
                return Outcome::CommittedBefore {
                    writer_takes_no_rows,
                    position,
                };
            }
            Ok(Sent::Refused { reason }) => {
                if let Some(earlier) = outcome_unknown {
                    return Outcome::Unknown(format!(
                        "an earlier send may still commit. Cause: {earlier}; a later send was refused: {reason}"
                    ));
                }
                return not_committed(form, format!("its writer refused it: {reason}"));
            }
            // Nothing committed: the exports of a batch of files are refused
            // as retryable, and their retry stages the rows again against
            // the dataset as it is.
            Ok(Sent::Conflict { reason }) => {
                if let Some(earlier) = outcome_unknown {
                    return Outcome::Unknown(format!(
                        "an earlier send may still commit. Cause: {earlier}; a later send conflicted: {reason}"
                    ));
                }
                return not_committed(
                    form,
                    format!(
                        "it conflicts with a change its dataset committed after it was staged: {reason}"
                    ),
                );
            }
            Ok(Sent::OutOfOrder { position, reason }) => {
                // An earlier batch of the slice has not committed yet: sent
                // again once the lane learns it has, or after a pause.
                if outcome_unknown.is_none() {
                    control.mark_uncommitted();
                }
                if !logged_out_of_order.swap(true, Ordering::Relaxed) {
                    tracing::debug!(
                        "Batch {number} of staged slice '{slice}' of dataset '{dataset}' reached its writer before batch {} of the slice committed, so it is sent again behind it; logged once per lane",
                        position + 1
                    );
                }
                let pause = tokio::time::sleep_until(
                    deadline.min(tokio::time::Instant::now() + RESEND_PAUSE),
                );
                if *committed.borrow() + 1 >= number {
                    tokio::select! {
                        () = pause => {}
                        () = &mut stopping => return close_outcome(outcome_unknown.as_ref()),
                    }
                } else {
                    let predecessor = async {
                        if committed
                            .wait_for(|position| position + 1 >= number)
                            .await
                            .is_err()
                        {
                            std::future::pending::<()>().await;
                        }
                    };
                    tokio::select! {
                        () = pause => {}
                        () = predecessor => {}
                        () = &mut stopping => return close_outcome(outcome_unknown.as_ref()),
                    }
                }
                if tokio::time::Instant::now() >= deadline {
                    return give_up(
                        outcome_unknown.clone().unwrap_or(reason),
                        outcome_unknown.is_some(),
                    );
                }
                continue;
            }
            Err(error @ staged_ingest::Error::NotSent { .. }) => {
                if outcome_unknown.is_none() {
                    control.mark_uncommitted();
                }
                error.to_string()
            }
            Err(staged_ingest::Error::OutcomeUnknown { cause, .. }) => {
                let cause = format!("its staged batch outcome is unknown: {cause}");
                outcome_unknown.get_or_insert_with(|| cause.clone());
                cause
            }
            Err(error @ staged_ingest::Error::ClusterChannelRequired { .. }) => {
                return if let Some(earlier) = outcome_unknown {
                    Outcome::Unknown(format!(
                        "an earlier send may still commit. Cause: {earlier}; a later send failed: {error}"
                    ))
                } else {
                    Outcome::Failed(error.to_string())
                };
            }
        };
        if tokio::time::Instant::now() >= deadline {
            return give_up(
                outcome_unknown.clone().unwrap_or(cause),
                outcome_unknown.is_some(),
            );
        }
        if control
            .closed
            .as_ref()
            .is_some_and(tokio_util::sync::CancellationToken::is_cancelled)
        {
            return close_outcome(outcome_unknown.as_ref());
        }
        if !resent {
            resent = true;
            tracing::warn!(
                "Sending batch {number} of staged slice '{slice}' of dataset '{dataset}' again until its outcome is known; its OpenTelemetry {} wait. Cause: {cause}",
                exports_noun(signal)
            );
            #[cfg(test)]
            if let Some(observed) = &control.retry_observed {
                observed.notify_one();
            }
        }
        tokio::select! {
            () = tokio::time::sleep_until(deadline.min(tokio::time::Instant::now() + RESEND_PAUSE)) => {}
            () = &mut stopping => return close_outcome(outcome_unknown.as_ref()),
        }
        if tokio::time::Instant::now() >= deadline {
            return give_up(
                outcome_unknown.clone().unwrap_or(cause),
                outcome_unknown.is_some(),
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::staged_ingest::PUBLISHER_MAX_WAITING_COMMITS;
    use crate::staged_ingest::tests::{instance, quiet_listener};
    use futures::FutureExt;

    #[test]
    fn an_acknowledged_ingest_log_batch_does_not_advise_exporter_retry() {
        let wal_impact = "remain in the ingest log for automatic recovery; do not resend these acknowledged exports";
        assert_eq!(unresolved_send_impact(false, false), wal_impact);
        assert_eq!(unresolved_send_impact(false, true), wal_impact);
        assert_eq!(
            unresolved_send_impact(true, false),
            "were not stored; retry their exports"
        );
        assert_eq!(
            unresolved_send_impact(true, true),
            "were not acknowledged; a commit may still finish, and retrying their exports may duplicate rows"
        );
    }

    #[test]
    fn a_failed_wal_write_reports_an_unknown_outcome_instead_of_a_definite_refusal() {
        let unknown = wal_store_error_status(
            "log",
            "otel_logs",
            ingest_log::StoreError::OutcomeUnknown("segment write failed".into()),
        );
        assert_eq!(unknown.code(), tonic::Code::Unavailable);
        assert_eq!(
            unknown.message(),
            "Failed to store OpenTelemetry log export in dataset 'otel_logs' (cayenne): the outcome is unknown, so retrying may duplicate its rows. Cause: segment write failed. Check `/v1/datasets?status=true` and the exported rows before retrying. See: https://spiceai.org/docs/components/data-accelerators/cayenne"
        );
        let refused = wal_store_error_status(
            "log",
            "otel_logs",
            ingest_log::StoreError::NotStored("admission closed".into()),
        );
        assert_eq!(refused.code(), tonic::Code::Unavailable);
        assert_eq!(
            refused.message(),
            "The OpenTelemetry log export was not stored in dataset 'otel_logs'; retry the export. Cause: admission closed"
        );
    }

    #[tokio::test]
    async fn a_dropped_export_answer_does_not_claim_that_the_send_was_refused() {
        let (sender, receiver) = oneshot::channel::<Result<(), ExportFailure>>();
        drop(sender);
        let outcome = export_answer(receiver.await);
        assert!(
            matches!(outcome, Err(ExportFailure::OutcomeUnknown(_))),
            "a sender may stop after its writer commits"
        );
    }

    /// A stager for [`take`] alone: no lanes.
    fn empty_stager() -> Arc<Stager> {
        Arc::new(Stager::new(&TableReference::bare("ev")))
    }

    /// What the first lane takes: the rows of each export, or none.
    fn take_first(stager: &Arc<Stager>, own: &mut VecDeque<Export>) -> Option<Vec<usize>> {
        take(stager, 0, own).map(|(exports, _turn)| taken(&exports))
    }

    /// An export of `rows` rows (and as many bytes), whose exporter waits for
    /// its answer for good.
    fn export(stager: &Stager, rows: usize) -> Export {
        let (export, answer) = awaited_export(stager, rows);
        Box::leak(Box::new(answer));
        export
    }

    /// An export of `rows` rows (and as many bytes), and its exporter's end.
    fn awaited_export(
        stager: &Stager,
        rows: usize,
    ) -> (Export, oneshot::Receiver<Result<(), ExportFailure>>) {
        let (stored, answer) = oneshot::channel();
        let export = Export {
            batches: Vec::new(),
            rows,
            bytes: rows,
            stored,
            _place: Arc::clone(&stager.places)
                .try_acquire_owned()
                .expect("a place"),
            arrived: tokio::time::Instant::now(),
        };
        (export, answer)
    }

    /// A queued export whose exporter stopped waiting is dropped and frees its
    /// place: the exporter may send it again, and both copies would be stored. One a
    /// lane staged before is staged again, whether or not it is awaited.
    #[tokio::test]
    async fn only_a_queued_export_its_exporter_gave_up_on_is_dropped() {
        let stager = empty_stager();
        let (staged_before, gave_up_staged) = awaited_export(&stager, 1);
        let (queued, gave_up_queued) = awaited_export(&stager, 2);
        let mut own = VecDeque::from([staged_before]);
        stager.queue(queued);
        stager.queue(export(&stager, 3));
        drop((gave_up_staged, gave_up_queued));
        let (batch, _turn) = take(&stager, 0, &mut own).expect("the exports left");
        assert_eq!(taken(&batch), vec![1, 3]);
        assert_eq!(stager.places.available_permits(), KEPT_EXPORTS - 2);
        let waiting = stager.waiting.lock();
        assert_eq!((waiting.rows, waiting.bytes), (0, 0));
    }

    /// Lane `lane`'s next batch ([`take_if`]), whatever its rows and bytes.
    fn take(
        stager: &Arc<Stager>,
        lane: usize,
        own: &mut VecDeque<Export>,
    ) -> Option<(Vec<Export>, Turn)> {
        take_if(stager, lane, own, |_, _| true)
    }

    /// The rows of each export a take answered.
    fn taken(exports: &[Export]) -> Vec<usize> {
        exports.iter().map(|export| export.rows).collect()
    }

    /// A batch staged again as data files is logged as its own signal's exports.
    #[test]
    fn a_batch_staged_again_as_files_is_logged_as_its_signals_exports() {
        let dataset = DatasetName::new(&TableReference::bare("p"));
        for (signal, exports) in [
            (OtlpSignal::Logs, "log exports"),
            (OtlpSignal::Traces, "trace exports"),
            (OtlpSignal::Profiles, "profile exports"),
        ] {
            assert_eq!(
                staged_again_as_files(signal, 3, "otlp-0-1", &dataset, "no"),
                format!(
                    "Staging the OpenTelemetry {exports} of batch 3 of staged slice 'otlp-0-1' of dataset 'p' again as data files, with those of its later batches: its writer did not take the rows it carried. Cause: no"
                )
            );
        }
    }

    /// Staged ingest reads the name it is given as SQL. The name a table is given by
    /// reads back as that table, also when SQL would fold it or split it, and is the name
    /// as it is displayed whenever that reads back as the table.
    #[test]
    fn the_name_given_to_staged_ingest_reads_back_as_the_table() {
        for table in [
            TableReference::bare("p"),
            TableReference::bare("Mixed"),
            TableReference::bare("a.b"),
            TableReference::bare("with space"),
            TableReference::bare("a\"b"),
            TableReference::bare("valid@identifier"),
            TableReference::partial("audit", "p"),
            TableReference::partial("Audit", "p"),
            TableReference::full("spice", "public", "Mixed Case"),
        ] {
            let staged = staged_name(&table);
            assert_eq!(TableReference::parse_str(&staged), table, "{staged}");
            if TableReference::parse_str(&table.to_string()) == table {
                assert_eq!(staged, table.to_string());
            }
        }
        // A name SQL reads as it is written is given as it is displayed.
        assert_eq!(staged_name(&TableReference::bare("p")), "p");
        assert_eq!(
            staged_name(&TableReference::partial("audit", "p")),
            "audit.p"
        );
        // As it is displayed, `Mixed` reads back as `mixed`, another table, and `a.b` as
        // the table `b` of the schema `a`: each is given in quotes.
        assert_eq!(staged_name(&TableReference::bare("Mixed")), "\"Mixed\"");
        assert_eq!(staged_name(&TableReference::bare("a.b")), "\"a.b\"");
        // Log lines and answers show the name as it is displayed, whatever it is staged by.
        let name = DatasetName::new(&TableReference::bare("Mixed"));
        assert_eq!(
            (name.get().as_str(), name.to_string().as_str()),
            ("\"Mixed\"", "Mixed")
        );
        name.set(&TableReference::bare("p"));
        assert_eq!((name.get().as_str(), name.to_string().as_str()), ("p", "p"));
    }

    /// A lane keeps its slice until it has gone `SLICE_IDLE_ROLL` without a
    /// batch staged, and never leaves one with a batch waiting for an answer,
    /// whose later batches must follow it in the same slice.
    #[test]
    fn a_lane_starts_a_new_slice_only_after_its_slice_is_idle_for_the_roll() {
        let staged = tokio::time::Instant::now();
        let just_before = staged + SLICE_IDLE_ROLL - Duration::from_millis(1);
        let at = staged + SLICE_IDLE_ROLL;
        assert!(!rolls_idle_slice(None, true, at), "no batch staged yet");
        assert!(!rolls_idle_slice(Some(staged), true, just_before));
        assert!(rolls_idle_slice(Some(staged), true, at));
        assert!(
            !rolls_idle_slice(Some(staged), false, at + SLICE_IDLE_ROLL),
            "a batch of the slice still waits for its answer"
        );
    }

    /// A staging attempt that fails sends nothing, so it does not count as
    /// the slice's last batch staged: a lane whose attempts keep failing
    /// still rolls its slice [`SLICE_IDLE_ROLL`] after its last batch sent,
    /// before the writer retires that slice.
    #[tokio::test]
    async fn a_failed_staging_does_not_keep_an_idle_slice() {
        let df = Arc::new(
            instance(
                &["--allow-insecure-connections"],
                util::instance_id::instance_id(),
                "http://unused",
            )
            .await,
        );
        let stager = empty_stager();
        let mut lane = Lane {
            df,
            dataset: DatasetName::new(&TableReference::bare("no_such_dataset")),
            signal: OtlpSignal::Logs,
            index: 0,
            stager: Arc::clone(&stager),
            generation: 0,
            next: 2,
            committed: watch::Sender::new(1),
            waiting: VecDeque::new(),
            staging: None,
            in_flight: VecDeque::new(),
            logged_overlap: false,
            logged_out_of_order: Arc::new(AtomicBool::new(false)),
            last_staged: None,
        };
        // The slice's batch 1 was staged and sent at `sent`, and answered.
        let sent = tokio::time::Instant::now();
        lane.last_staged = Some(sent);
        stager.queue(export(&stager, 1));
        let batch = lane.take_batch(None).expect("a batch");
        lane.start_staging(batch);
        let attempt = staged_batch(&mut lane.staging).await;
        assert!(
            attempt.is_err(),
            "staging into a dataset that does not exist fails"
        );
        lane.sent_staged(attempt);
        assert_eq!(
            (lane.generation, lane.next, lane.last_staged),
            (0, 2, Some(sent)),
            "the failed attempt takes no number and does not count as staged"
        );
        lane.roll_idle_slice(sent + SLICE_IDLE_ROLL);
        assert_eq!(
            (lane.generation, lane.next, lane.last_staged),
            (1, 1, None),
            "the slice rolls once its last batch sent is SLICE_IDLE_ROLL old"
        );
    }

    /// Every export waiting is taken at once, together and in order, and
    /// nothing is left.
    #[test]
    fn exports_waiting_go_together_at_once() {
        let stager = empty_stager();
        let mut own = VecDeque::new();
        assert_eq!(take_first(&stager, &mut own), None);
        stager.queue(export(&stager, 10));
        stager.queue(export(&stager, 20));
        assert_eq!(take_first(&stager, &mut own), Some(vec![10, 20]));
        assert_eq!(take_first(&stager, &mut own), None);
        let left = {
            let waiting = stager.waiting.lock();
            (waiting.rows, waiting.bytes)
        };
        assert_eq!(left, (0, 0));
    }

    /// A batch holds exports up to the bound and never splits one: the
    /// export past it waits, first, for the next batch, and one export alone
    /// past the bound is still taken whole.
    #[test]
    fn a_batch_stops_at_the_bound_and_the_export_past_it_waits_first() {
        let stager = empty_stager();
        let mut own = VecDeque::new();
        stager.queue(export(&stager, FLUSH_ROWS - 1));
        stager.queue(export(&stager, 2));
        stager.queue(export(&stager, 3));
        assert_eq!(take_first(&stager, &mut own), Some(vec![FLUSH_ROWS - 1]));
        let left = stager.waiting.lock().rows;
        assert_eq!(left, 5);
        assert_eq!(take_first(&stager, &mut own), Some(vec![2, 3]));
        let alone = empty_stager();
        alone.queue(export(&alone, FLUSH_ROWS + 1));
        assert_eq!(
            take_first(&alone, &mut VecDeque::new()),
            Some(vec![FLUSH_ROWS + 1])
        );
    }

    /// The exports of a slice given up are taken first, ahead of those
    /// waiting, which join them up to the bound; one that does not fit goes
    /// back where it came from, first.
    #[test]
    fn exports_of_a_slice_given_up_go_first() {
        let stager = empty_stager();
        stager.queue(export(&stager, 5));
        stager.queue(export(&stager, FLUSH_ROWS));
        let mut own = VecDeque::from([export(&stager, 1), export(&stager, 2)]);
        assert_eq!(take_first(&stager, &mut own), Some(vec![1, 2, 5]));
        let left = stager.waiting.lock().rows;
        assert_eq!((own.len(), left), (0, FLUSH_ROWS));
        let mut own = VecDeque::from([export(&stager, FLUSH_ROWS), export(&stager, 7)]);
        assert_eq!(take_first(&stager, &mut own), Some(vec![FLUSH_ROWS]));
        assert_eq!(
            own.iter().map(|export| export.rows).collect::<Vec<_>>(),
            vec![7]
        );
    }

    /// A lane past the first takes only a batch of at least [`OPEN_ROWS`]
    /// rows or half a batch's bytes, judged by the exports the batch would
    /// take, not by all that wait: a small export ahead of one too large to
    /// join it is left to the first lane. Its own exports (of a slice given
    /// up) it always takes.
    #[test]
    fn a_lane_past_the_first_takes_only_a_batch_large_enough_to_open_it() {
        let stager = empty_stager();
        let mut own = VecDeque::new();
        let take_second = |own: &mut VecDeque<Export>| {
            take(&stager, 1, own).map(|(exports, _turn)| taken(&exports))
        };
        stager.queue(export(&stager, OPEN_ROWS - 1));
        assert_eq!(take_second(&mut own), None);
        assert_eq!(take_first(&stager, &mut own), Some(vec![OPEN_ROWS - 1]));
        stager.queue(export(&stager, OPEN_ROWS));
        assert_eq!(take_second(&mut own), Some(vec![OPEN_ROWS]));

        // More than a batch waits, but the batch would hold one row.
        stager.queue(export(&stager, 1));
        stager.queue(export(&stager, FLUSH_ROWS));
        assert_eq!(take_second(&mut own), None);
        assert_eq!(take_first(&stager, &mut own), Some(vec![1]));
        assert_eq!(take_second(&mut own), Some(vec![FLUSH_ROWS]));

        // Half a batch's bytes, short of the rows; and the byte analogue of a
        // small export ahead of one too large to join it.
        let sized = |rows, bytes| Export {
            bytes,
            ..export(&stager, rows)
        };
        stager.queue(sized(1, FLUSH_BYTES / 2));
        assert_eq!(take_second(&mut own), Some(vec![1]));
        stager.queue(sized(2, 1));
        stager.queue(sized(3, FLUSH_BYTES));
        assert_eq!(take_second(&mut own), None);
        assert_eq!(take_first(&stager, &mut own), Some(vec![2]));
        assert_eq!(take_second(&mut own), Some(vec![3]));

        let mut own = VecDeque::from([export(&stager, 3)]);
        assert_eq!(take_second(&mut own), Some(vec![3]));
        assert!(own.is_empty());
    }

    /// Clients that each wait for their export's answer never have more rows
    /// waiting than they send at once: 32 of them with 5,000-row exports send
    /// under a third of a batch, and the first lane leaves none of it waiting
    /// long enough to be late. A lane past the first takes it all the same, so
    /// it is staged beside the batch the first lane is staging.
    #[test]
    fn a_lane_past_the_first_opens_for_a_load_far_short_of_a_batch() {
        const CLIENTS: usize = 32;
        const ROWS: usize = 5_000;
        const _: () = assert!(2 * CLIENTS * ROWS < FLUSH_ROWS);
        let stager = empty_stager();
        let mut own = VecDeque::new();
        for _ in 0..CLIENTS {
            stager.queue(export(&stager, ROWS));
        }
        assert_eq!(
            take(&stager, 1, &mut own).map(|(exports, _turn)| taken(&exports)),
            Some(vec![ROWS; CLIENTS])
        );
    }

    /// A lane past the first also takes a batch of fewer than [`OPEN_ROWS`]
    /// rows once its oldest export has waited [`LATE_AFTER_STAGES`] average
    /// staging times, and never before a batch has staged (no average yet).
    #[tokio::test(start_paused = true)]
    async fn a_lane_past_the_first_takes_a_small_batch_once_its_oldest_export_is_late() {
        let stager = empty_stager();
        let mut own = VecDeque::new();
        let take_second = |own: &mut VecDeque<Export>| {
            take(&stager, 1, own).map(|(exports, _turn)| taken(&exports))
        };
        stager.queue(export(&stager, 1));
        tokio::time::advance(Duration::from_secs(60)).await;
        assert_eq!(stager.late_at(), None, "no batch staged yet");
        assert_eq!(take_second(&mut own), None);

        stager.staged_in(Duration::from_millis(100));
        assert_eq!(stager.stage_micros.load(Ordering::Relaxed), 100_000);
        stager.staged_in(Duration::from_millis(900));
        // (7 * 100 ms + 900 ms) / 8
        assert_eq!(stager.stage_micros.load(Ordering::Relaxed), 200_000);
        assert_eq!(take_second(&mut own), Some(vec![1]), "waited 60 s");

        stager.queue(export(&stager, 2));
        let arrived = tokio::time::Instant::now();
        assert_eq!(stager.late_at(), Some(arrived + Duration::from_millis(400)));
        // One average staging time is the wait behind a busy first lane.
        tokio::time::advance(Duration::from_millis(399)).await;
        assert_eq!(take_second(&mut own), None);
        tokio::time::advance(Duration::from_millis(1)).await;
        assert_eq!(take_second(&mut own), Some(vec![2]));
    }

    /// A lane past the first wakes for late exports only while a turn is
    /// free; the first takes any batch, so never waits for one to grow late.
    #[tokio::test(start_paused = true)]
    async fn a_lane_wakes_for_late_exports_only_while_a_turn_is_free() {
        let stager = empty_stager();
        stager.staged_in(Duration::from_millis(10));
        assert_eq!(late_wake(&stager, 1), None, "no export waits");
        stager.queue(export(&stager, 1));
        let late = tokio::time::Instant::now() + Duration::from_millis(20);
        assert_eq!(late_wake(&stager, 0), None);
        assert_eq!(late_wake(&stager, 1), Some(late));

        let held = Arc::clone(&stager.turns)
            .try_acquire_many_owned(u32::try_from(IN_FLIGHT).expect("IN_FLIGHT fits u32"))
            .expect("every turn");
        tokio::time::advance(Duration::from_secs(1)).await;
        assert_eq!(late_wake(&stager, 1), None, "every turn held");
        drop(held);
        assert_eq!(late_wake(&stager, 1), Some(late));
    }

    /// A lane that would not start the batch waiting for it (one that carries
    /// its rows, behind a batch of the lane not yet answered) does not wake
    /// for late exports, which it would do again at once and without end. It
    /// wakes for them when it would start the batch: one written as data
    /// files, or any once its batches are answered.
    #[tokio::test(start_paused = true)]
    async fn a_lane_that_would_not_start_its_batch_does_not_wake_for_late_exports() {
        let stager = empty_stager();
        stager.staged_in(Duration::from_millis(10));
        let mut lane = idle_lane(&stager).await;
        lane.index = 1;
        unanswered(&mut lane, &stager);
        stager.queue(export(&stager, 10));
        let overdue_at = tokio::time::Instant::now() + Duration::from_millis(20);
        tokio::time::advance(Duration::from_secs(1)).await;
        assert_eq!(
            lane.take_batch(Some(CARRIED))
                .map(|batch| taken(&batch.exports)),
            None,
            "premise: the late batch waits for the lane's batch to be answered"
        );
        assert_eq!(
            late_wake(&stager, 1),
            Some(overdue_at),
            "premise: already late"
        );
        assert_eq!(lane.late_wake(Some(CARRIED)), None);
        assert_eq!(
            lane.late_wake(None),
            Some(overdue_at),
            "a batch of data files"
        );
        lane.in_flight.clear();
        assert_eq!(lane.late_wake(Some(CARRIED)), Some(overdue_at));
    }

    /// Recording a staging time wakes the lanes waiting, so one sleeping on a
    /// deadline from the old average looks again.
    #[tokio::test]
    async fn recording_a_staging_time_wakes_the_lanes() {
        let stager = empty_stager();
        let woken = stager.changed.notified();
        tokio::pin!(woken);
        assert!(woken.as_mut().now_or_never().is_none());
        stager.staged_in(Duration::from_millis(5));
        assert!(woken.now_or_never().is_some());
    }

    /// A dataset's lanes keep at most [`IN_FLIGHT`] batches: past it no lane
    /// takes one, even with exports waiting, until a batch's turn ends, which
    /// wakes the lanes waiting and lets one take it.
    #[test]
    fn no_batch_is_taken_past_the_datasets_in_flight_bound() {
        let stager = empty_stager();
        let mut own = VecDeque::new();
        let mut turns = Vec::new();
        for _ in 0..IN_FLIGHT {
            stager.queue(export(&stager, 1));
            let (exports, turn) = take(&stager, 0, &mut own).expect("a turn is free");
            assert_eq!(taken(&exports), vec![1]);
            turns.push(turn);
        }
        stager.queue(export(&stager, FLUSH_ROWS));
        assert_eq!(take_first(&stager, &mut own), None);
        assert!(take(&stager, 1, &mut own).is_none());

        let changed = stager.changed.notified();
        tokio::pin!(changed);
        changed.as_mut().enable();
        assert!(changed.as_mut().now_or_never().is_none());
        drop(turns.pop());
        assert!(
            changed.as_mut().now_or_never().is_some(),
            "the end of a turn wakes the lanes waiting"
        );
        assert_eq!(
            take(&stager, 1, &mut own).map(|(exports, _turn)| taken(&exports)),
            Some(vec![FLUSH_ROWS])
        );
    }

    /// The largest batch the tests' dataset stages carrying its rows.
    const CARRIED: StagedRowsBound = StagedRowsBound {
        max_rows: 1_000,
        max_bytes: 10_000,
    };

    /// With no batch unanswered a lane starts any batch. With one unanswered
    /// it starts only a batch that cannot carry its rows: one past the bound
    /// by rows or by bytes, or any batch of a dataset that stages none as
    /// rows. A batch at the bound still carries its rows, so it waits. With
    /// [`DEPTH`] unanswered it starts none.
    #[test]
    fn a_lane_starts_a_batch_that_carries_its_rows_only_with_none_unanswered() {
        let small = (1, 1);
        let at_the_bound = (CARRIED.max_rows, CARRIED.max_bytes);
        let past_the_rows = (CARRIED.max_rows + 1, 1);
        let past_the_bytes = (1, CARRIED.max_bytes + 1);
        let started = |unanswered: usize, carried: Option<StagedRowsBound>| {
            [small, at_the_bound, past_the_rows, past_the_bytes]
                .map(|(rows, bytes)| starts_batch(unanswered, rows, bytes, carried))
        };
        assert_eq!(started(0, Some(CARRIED)), [true, true, true, true]);
        assert_eq!(started(0, None), [true, true, true, true]);
        for unanswered in 1..DEPTH {
            assert_eq!(
                started(unanswered, Some(CARRIED)),
                [false, false, true, true],
                "with {unanswered} batch(es) unanswered"
            );
            assert_eq!(
                started(unanswered, None),
                [true, true, true, true],
                "a dataset that stages no rows, with {unanswered} batch(es) unanswered"
            );
        }
        assert_eq!(started(DEPTH, Some(CARRIED)), [false, false, false, false]);
        assert_eq!(started(DEPTH, None), [false, false, false, false]);
    }

    /// A lane on `stager` whose dataset does not exist: for what it takes.
    async fn idle_lane(stager: &Arc<Stager>) -> Lane {
        let df = Arc::new(
            instance(
                &["--allow-insecure-connections"],
                util::instance_id::instance_id(),
                "http://unused",
            )
            .await,
        );
        Lane {
            df,
            dataset: DatasetName::new(&TableReference::bare("no_such_dataset")),
            signal: OtlpSignal::Logs,
            index: 0,
            stager: Arc::clone(stager),
            generation: 0,
            next: 1,
            committed: watch::Sender::new(0),
            waiting: VecDeque::new(),
            staging: None,
            in_flight: VecDeque::new(),
            logged_overlap: false,
            logged_out_of_order: Arc::new(AtomicBool::new(false)),
            last_staged: None,
        }
    }

    #[tokio::test]
    async fn shutdown_retires_only_the_lanes_of_its_own_session() {
        let left = idle_lane(&empty_stager()).await.df;
        let right = idle_lane(&empty_stager()).await.df;
        let name = TableReference::bare("same_name");
        let signal = OtlpSignal::Logs;
        let left_queue = stager(&left, &name, signal);
        let right_queue = stager(&right, &name, signal);
        assert_ne!(
            slice_name(left_queue.id, signal, 0, 0),
            slice_name(right_queue.id, signal, 0, 0)
        );
        let retired = Arc::downgrade(&left_queue);
        drop(left_queue);
        let stopped = commit_ingest_logs(&left, tokio::time::Instant::now()).await;
        assert!(stopped.is_empty(), "{stopped:?}");
        tokio::time::timeout(Duration::from_secs(5), async {
            while retired.upgrade().is_some() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("all the first session's lanes must drop their queue");
        assert!(Arc::ptr_eq(&right_queue, &stager(&right, &name, signal)));
        assert!(!right_queue.stopping.is_cancelled());
        let stopped = commit_ingest_logs(&right, tokio::time::Instant::now()).await;
        assert!(stopped.is_empty(), "{stopped:?}");
        assert!(right_queue.stopping.is_cancelled());
        let (late, answer) = awaited_export(&right_queue, 1);
        right_queue.queue(late);
        assert_eq!(right_queue.observe().queue_exports, 0);
        assert_eq!(
            answer
                .await
                .expect("a stopped queue refuses the late export"),
            Err(ExportFailure::NotStored(
                "its stager stopped before the export was sent".to_string()
            ))
        );
    }

    /// A batch of `lane` sent and never answered.
    fn unanswered(lane: &mut Lane, stager: &Arc<Stager>) {
        unanswered_with(lane, stager, vec![export(stager, 1)]);
    }

    /// A batch of `lane` holding `exports`, sent and not yet answered.
    fn unanswered_with(lane: &mut Lane, stager: &Arc<Stager>, exports: Vec<Export>) {
        for export in exports {
            stager.queue(export);
        }
        let (exports, turn) = take(stager, 0, &mut VecDeque::new()).expect("a turn is free");
        let number = lane.next;
        lane.next += 1;
        lane.in_flight.push_back(InFlight {
            number,
            exports,
            heard_none_taken: stager.rows_back_off.read().1,
            sending: tokio::spawn(std::future::pending()),
            send_progress: Arc::new(AtomicU8::new(SEND_MAY_COMMIT)),
            _turn: turn,
        });
    }

    #[tokio::test]
    async fn a_send_task_that_stops_without_an_answer_has_an_unknown_outcome() {
        let stager = empty_stager();
        let mut lane = idle_lane(&stager).await;
        unanswered_with(&mut lane, &stager, vec![export(&stager, 1)]);
        let front = lane.in_flight.front_mut().expect("a batch is sending");
        front.sending.abort();
        front.sending = tokio::spawn(async { panic!("injected send task failure") });
        assert!(
            matches!(
                front_outcome(&mut lane.in_flight).await,
                Outcome::Unknown(_)
            ),
            "a stopped send may have reached its writer"
        );
    }

    /// While a batch of its slice is unanswered, a lane leaves the exports
    /// that can ride as rows waiting, however many arrive, and takes all of
    /// them as one batch once its batches are answered. A batch too large to
    /// carry its rows it takes at once, up to [`DEPTH`] unanswered; and every
    /// batch, when its dataset stages none as rows.
    #[tokio::test]
    async fn a_lane_keeps_one_small_batch_in_flight_and_then_takes_all_that_waited() {
        let stager = empty_stager();
        let mut lane = idle_lane(&stager).await;
        let took =
            |lane: &mut Lane, carried| lane.take_batch(carried).map(|batch| taken(&batch.exports));

        unanswered(&mut lane, &stager);
        stager.queue(export(&stager, 10));
        assert_eq!(took(&mut lane, Some(CARRIED)), None);
        stager.queue(export(&stager, 20));
        stager.queue(export(&stager, 30));
        assert_eq!(
            took(&mut lane, Some(CARRIED)),
            None,
            "exports that arrive while a batch is unanswered wait with the first"
        );
        assert_eq!(stager.waiting.lock().rows, 60, "nothing was taken");
        lane.in_flight.clear();
        assert_eq!(
            took(&mut lane, Some(CARRIED)),
            Some(vec![10, 20, 30]),
            "once its batches are answered the lane takes all that waited, as one batch"
        );

        // A batch past what the dataset stages as rows is written as data
        // files: the lane stages it while earlier batches are unanswered.
        unanswered(&mut lane, &stager);
        stager.queue(export(&stager, CARRIED.max_rows + 1));
        assert_eq!(
            took(&mut lane, Some(CARRIED)),
            Some(vec![CARRIED.max_rows + 1])
        );
        // A dataset that stages no batch as rows: every batch is files.
        stager.queue(export(&stager, 1));
        assert_eq!(took(&mut lane, None), Some(vec![1]));
        while lane.in_flight.len() < DEPTH {
            unanswered(&mut lane, &stager);
        }
        stager.queue(export(&stager, CARRIED.max_rows + 1));
        assert_eq!(
            took(&mut lane, Some(CARRIED)),
            None,
            "no batch is taken with DEPTH unanswered"
        );
        assert_eq!(took(&mut lane, None), None);
    }

    /// The lanes' form for a test: `files`, nothing else.
    #[test]
    fn the_lanes_form_for_a_test_is_files() {
        assert_eq!(parse_form("files"), Some(StageBatchAs::Files));
        assert_eq!(parse_form("rows"), None);
        assert_eq!(parse_form(""), None);
    }

    /// An export of `rows` rows, with where its answer arrives.
    fn answered_export(
        stager: &Stager,
        rows: usize,
    ) -> (Export, oneshot::Receiver<Result<(), ExportFailure>>) {
        let (stored, answer) = oneshot::channel();
        (
            Export {
                stored,
                ..export(stager, rows)
            },
            answer,
        )
    }

    /// A lane starts a batch behind unanswered batches only when the batch
    /// cannot carry its rows, so that batch is staged as data files even when
    /// the dataset's writer takes rows by the time the batch is taken. The
    /// form is the one the lane's loop stages the batch in
    /// ([`Lane::take_batch`]).
    #[tokio::test]
    async fn a_batch_started_behind_unanswered_batches_is_staged_as_data_files() {
        let stager = empty_stager();
        let mut lane = idle_lane(&stager).await;
        stager.queue(export(&stager, 10));
        let first = lane
            .take_batch(Some(CARRIED))
            .expect("a lane with no batch unanswered starts one");
        assert_eq!(
            first.stage_as,
            StageBatchAs::EngineChoice,
            "with no batch unanswered the lane picks the form"
        );
        drop(first);

        // The dataset carried no rows when the lane last looked (`None`), so
        // a batch small enough to carry its rows starts behind the unanswered
        // one. By now its writer takes rows again.
        unanswered(&mut lane, &stager);
        stager.queue(export(&stager, 10));
        assert_eq!(
            lane.stage_as(),
            StageBatchAs::EngineChoice,
            "precondition: the dataset's writer takes rows"
        );
        let behind = lane
            .take_batch(None)
            .expect("a batch starts behind an unanswered one while the dataset carries no rows");
        assert_eq!(taken(&behind.exports), vec![10]);
        assert_eq!(
            behind.stage_as,
            StageBatchAs::Files,
            "behind an unanswered batch"
        );
        drop(behind);

        lane.in_flight.clear();
        stager.queue(export(&stager, 10));
        let after = lane
            .take_batch(Some(CARRIED))
            .expect("a lane whose batches are answered starts one");
        assert_eq!(
            after.stage_as,
            StageBatchAs::EngineChoice,
            "once its batches are answered"
        );
    }

    /// The lanes of a dataset are answered in no order of its writer's, so an
    /// answer that says it takes rows returns them to rows only when it
    /// answers a batch started after the writer was last heard to take none.
    /// The answer to an older batch may be the writer's older word: it stores
    /// the batch's exports and changes nothing else.
    #[tokio::test]
    async fn an_older_answer_does_not_return_the_lanes_to_rows_the_writer_takes_none_of() {
        for refused in [false, true] {
            let how = if refused { "a refusal" } else { "an answer" };
            let stager = empty_stager();
            let mut early = idle_lane(&stager).await;
            let mut late = idle_lane(&stager).await;
            // Both batches start while the writer takes rows. It commits
            // `early`'s and answers that it takes rows, then says of `late`'s
            // that it takes none: the second answer arrives first.
            let (export, mut early_answer) = answered_export(&stager, 5);
            unanswered_with(&mut early, &stager, vec![export]);
            let (export, _late_answer) = answered_export(&stager, 7);
            unanswered_with(&mut late, &stager, vec![export]);
            late.answer_front(if refused {
                not_committed(StagedBatchForm::Rows, "why".to_string())
            } else {
                Outcome::Committed {
                    writer_takes_no_rows: true,
                }
            })
            .await;
            assert_eq!(early.stage_as(), StageBatchAs::Files, "after {how}");
            early
                .answer_front(Outcome::Committed {
                    writer_takes_no_rows: false,
                })
                .await;
            assert_eq!(
                early_answer.try_recv(),
                Ok(Ok(())),
                "the older batch's export is stored all the same"
            );
            for lane in [&early, &late] {
                assert_eq!(
                    lane.stage_as(),
                    StageBatchAs::Files,
                    "the answer to a batch started before {how} does not undo it"
                );
            }
            // A batch started since is answered after it.
            let (export, _since_answer) = answered_export(&stager, 9);
            unanswered_with(&mut early, &stager, vec![export]);
            // And one more "takes none" heard after that batch started keeps
            // the lanes on data files past its answer too.
            let (export, _between_answer) = answered_export(&stager, 11);
            unanswered_with(&mut late, &stager, vec![export]);
            let (export, _again_answer) = answered_export(&stager, 13);
            unanswered_with(&mut late, &stager, vec![export]);
            late.answer_front(Outcome::Committed {
                writer_takes_no_rows: true,
            })
            .await;
            early
                .answer_front(Outcome::Committed {
                    writer_takes_no_rows: false,
                })
                .await;
            assert_eq!(
                early.stage_as(),
                StageBatchAs::Files,
                "a second \"takes none\" was heard since that batch started, after {how}"
            );
            // `late`'s last batch started before that second one too.
            late.answer_front(Outcome::Committed {
                writer_takes_no_rows: false,
            })
            .await;
            assert_eq!(late.stage_as(), StageBatchAs::Files, "after {how}");
            let (export, _last_answer) = answered_export(&stager, 15);
            unanswered_with(&mut late, &stager, vec![export]);
            late.answer_front(Outcome::Committed {
                writer_takes_no_rows: false,
            })
            .await;
            for lane in [&early, &late] {
                assert_eq!(
                    lane.stage_as(),
                    StageBatchAs::EngineChoice,
                    "the answer to a batch started after the last \"takes none\" returns the lanes to rows, after {how}"
                );
            }
        }
    }

    /// A writer's definite refusal of a batch that carried its rows fails no
    /// export: the batch's exports, and those of the slice's later batch,
    /// wait first, in order, unanswered, for a new slice, and every lane of
    /// the dataset stages its batches as data files until a batch started
    /// since commits, answered by a writer that does not say its table takes
    /// no rows: the lanes send to one writer, so one answer serves them all.
    /// The next batch takes
    /// them with what waited meanwhile, and its commit answers every export,
    /// once. A refused batch of files fails its exports.
    #[tokio::test]
    async fn the_exports_of_a_refused_batch_of_rows_are_staged_again_as_data_files() {
        assert_eq!(
            not_committed(StagedBatchForm::Rows, "why".to_string()),
            Outcome::StageAgainAsFiles("why".to_string())
        );
        assert_eq!(
            not_committed(StagedBatchForm::Files, "why".to_string()),
            Outcome::Failed("why".to_string())
        );

        let stager = empty_stager();
        let mut lane = idle_lane(&stager).await;
        lane.next = 3;
        lane.committed = watch::Sender::new(2);
        assert_eq!(
            lane.stage_as(),
            StageBatchAs::EngineChoice,
            "precondition: the lane picks each batch's form"
        );
        let (first, mut first_answer) = answered_export(&stager, 10);
        let (second, mut second_answer) = answered_export(&stager, 20);
        let (later, mut later_answer) = answered_export(&stager, 30);
        let (waited, mut waited_answer) = answered_export(&stager, 40);
        // Batch 3 carried its rows; batch 4 was sent behind it.
        unanswered_with(&mut lane, &stager, vec![first, second]);
        unanswered_with(&mut lane, &stager, vec![later]);
        stager.queue(waited);

        lane.answer_front(not_committed(
            StagedBatchForm::Rows,
            "its writer refused it: it declares 30 row(s) in no file".to_string(),
        ))
        .await;
        assert!(lane.in_flight.is_empty(), "no batch of the slice is left");
        assert_eq!(
            lane.waiting
                .iter()
                .map(|export| export.rows)
                .collect::<Vec<_>>(),
            vec![10, 20, 30],
            "the batch's exports and the later batch's wait first, in order"
        );
        assert_eq!((lane.generation, lane.next), (1, 1), "for a new slice");
        assert_eq!(lane.stage_as(), StageBatchAs::Files);
        // Another lane of the dataset, which sent the writer nothing.
        let other = idle_lane(&stager).await;
        assert_eq!(
            other.stage_as(),
            StageBatchAs::Files,
            "a lane of the dataset whose own batch was not the one refused"
        );
        assert_eq!(lane.carried_rows_bound().await, None);
        for answer in [
            &mut first_answer,
            &mut second_answer,
            &mut later_answer,
            &mut waited_answer,
        ] {
            assert_eq!(
                answer.try_recv(),
                Err(oneshot::error::TryRecvError::Empty),
                "the refusal answers no export"
            );
        }

        let TakenBatch { exports, turn, .. } =
            lane.take_batch(None).expect("the lane's next batch");
        assert_eq!(taken(&exports), vec![10, 20, 30, 40]);
        let number = lane.next;
        lane.next += 1;
        lane.in_flight.push_back(InFlight {
            number,
            exports,
            heard_none_taken: stager.rows_back_off.read().1,
            sending: tokio::spawn(std::future::pending()),
            send_progress: Arc::new(AtomicU8::new(SEND_MAY_COMMIT)),
            _turn: turn,
        });
        lane.answer_front(Outcome::Committed {
            writer_takes_no_rows: false,
        })
        .await;
        for answer in [
            &mut first_answer,
            &mut second_answer,
            &mut later_answer,
            &mut waited_answer,
        ] {
            assert_eq!(answer.try_recv(), Ok(Ok(())), "each export is stored");
            assert_eq!(
                answer.try_recv(),
                Err(oneshot::error::TryRecvError::Closed),
                "and answered once"
            );
        }
        assert_eq!(
            lane.stage_as(),
            StageBatchAs::EngineChoice,
            "once a batch commits the lane picks the form again"
        );

        // The same refusal from a writer that answers each commit with
        // whether its table takes rows: the commits that say it takes none
        // keep the lane on data files, so it does not stage a batch of rows
        // for every batch of files that commits.
        let (again, mut again_answer) = answered_export(&stager, 6);
        unanswered_with(&mut lane, &stager, vec![again]);
        lane.answer_front(not_committed(
            StagedBatchForm::Rows,
            "its writer refused it: the dataset's write buffer is behind its flushes".to_string(),
        ))
        .await;
        assert_eq!(lane.stage_as(), StageBatchAs::Files);
        for (commit, writer_takes_no_rows, form) in [
            (1, true, StageBatchAs::Files),
            (2, true, StageBatchAs::Files),
            (3, false, StageBatchAs::EngineChoice),
        ] {
            let TakenBatch { exports, turn, .. } = lane
                .take_batch(None)
                .or_else(|| {
                    let (export, _answer) = answered_export(&stager, 1);
                    stager.queue(export);
                    lane.take_batch(None)
                })
                .expect("the lane's next batch");
            let number = lane.next;
            lane.next += 1;
            lane.in_flight.push_back(InFlight {
                number,
                exports,
                heard_none_taken: stager.rows_back_off.read().1,
                sending: tokio::spawn(std::future::pending()),
                send_progress: Arc::new(AtomicU8::new(SEND_MAY_COMMIT)),
                _turn: turn,
            });
            lane.answer_front(Outcome::Committed {
                writer_takes_no_rows,
            })
            .await;
            assert_eq!(
                other.stage_as(),
                form,
                "another lane of the dataset, after commit {commit} of this one, answered with writer_takes_no_rows = {writer_takes_no_rows}"
            );
            assert_eq!(
                lane.stage_as(),
                form,
                "after commit {commit}, answered with writer_takes_no_rows = {writer_takes_no_rows}"
            );
        }
        assert_eq!(
            again_answer.try_recv(),
            Ok(Ok(())),
            "the refused export is stored"
        );

        let (refused, mut refused_answer) = answered_export(&stager, 5);
        unanswered_with(&mut lane, &stager, vec![refused]);
        lane.answer_front(not_committed(
            StagedBatchForm::Files,
            "its writer refused it: no".to_string(),
        ))
        .await;
        assert_eq!(
            refused_answer.try_recv(),
            Ok(Err(ExportFailure::NotStored(
                "its writer refused it: no".to_string()
            ))),
            "a refused batch of files fails its exports"
        );
        assert!(lane.waiting.is_empty());
    }

    /// The metrics read the exports waiting, the batches holding a turn and
    /// the lanes that last saw themselves busy, and nothing a lane took.
    #[test]
    fn the_metrics_count_the_queue_the_turns_and_the_busy_lanes() {
        let stager = empty_stager();
        assert_eq!(stager.observe(), Observed::default());

        // Bytes unlike rows, so a gauge reading the other is seen, and far
        // below a batch's bytes, so the first lane takes both at once.
        let sized = |rows, bytes| Export {
            bytes,
            ..export(&stager, rows)
        };
        stager.queue(sized(3, 300));
        stager.queue(sized(5, 500));
        assert_eq!(
            stager.observe(),
            Observed {
                queue_exports: 2,
                queue_rows: 8,
                queue_bytes: 800,
                ..Observed::default()
            }
        );

        let mut own = VecDeque::new();
        let (exports, turn) = take(&stager, 0, &mut own).expect("the first lane takes any");
        assert_eq!(taken(&exports), vec![3, 5]);
        stager.busy[0].store(true, Ordering::Relaxed);
        stager.busy[2].store(true, Ordering::Relaxed);
        stager.queue(sized(7, 700));
        assert_eq!(
            stager.observe(),
            Observed {
                lanes_active: 2,
                batches_in_flight: 1,
                queue_exports: 1,
                queue_rows: 7,
                queue_bytes: 700,
            }
        );

        drop(turn);
        assert_eq!(stager.observe().batches_in_flight, 0);
    }

    /// A lane that looked while the test hold kept the queue waits until the
    /// hold ends, and is given that time even once it has passed, so it
    /// looks again; one that looked after, once the hold's exports wait, or
    /// once a lane took a batch, is not.
    #[tokio::test(start_paused = true)]
    async fn a_lane_that_looked_while_the_queue_was_held_wakes_when_the_hold_ends() {
        let stager = empty_stager();
        let hold = Some(QueueHold {
            until_exports: 3,
            longest: Duration::from_millis(100),
        });
        let held_until = |looked| queue_held_until(hold, &stager, &stager.waiting.lock(), looked);
        assert_eq!(
            held_until(tokio::time::Instant::now()),
            None,
            "nothing waits"
        );

        stager.queue(export(&stager, 1));
        let ends = stager
            .waiting
            .lock()
            .exports
            .front()
            .expect("an export waits")
            .arrived
            + Duration::from_millis(100);
        tokio::time::advance(Duration::from_millis(50)).await;
        let looked = tokio::time::Instant::now();
        assert_eq!(held_until(looked), Some(ends));

        // The hold ends between the lane's look and its asking when to wake.
        tokio::time::advance(Duration::from_millis(100)).await;
        assert_eq!(held_until(looked), Some(ends));
        assert_eq!(held_until(tokio::time::Instant::now()), None);
        assert_eq!(
            queue_held_until(None, &stager, &stager.waiting.lock(), looked),
            None,
            "unset, nothing is held"
        );

        stager.took_batch.store(true, Ordering::Relaxed);
        assert_eq!(held_until(looked), None, "a lane took a batch");
    }

    /// The test hold ends once its exports wait, however recently the oldest
    /// arrived, and not before.
    #[tokio::test(start_paused = true)]
    async fn the_queue_hold_ends_once_its_exports_wait() {
        let stager = empty_stager();
        let hold = Some(QueueHold {
            until_exports: 3,
            longest: Duration::from_secs(600),
        });
        let held_until = || {
            queue_held_until(
                hold,
                &stager,
                &stager.waiting.lock(),
                tokio::time::Instant::now(),
            )
        };
        stager.queue(export(&stager, 1));
        stager.queue(export(&stager, 1));
        assert!(held_until().is_some(), "2 of 3 wait");
        stager.queue(export(&stager, 1));
        assert_eq!(held_until(), None, "3 of 3 wait");

        // Once a lane takes them, the hold does not come back, even if that
        // batch fails and its exports are sent again one at a time.
        let mut own = VecDeque::new();
        let (exports, turn) = take(&stager, 0, &mut own).expect("the first lane takes any");
        assert_eq!(exports.len(), 3);
        drop(turn);
        stager.queue(export(&stager, 1));
        assert_eq!(held_until(), None, "a lane took a batch");
    }

    #[test]
    fn the_queue_hold_takes_exports_and_millis() {
        assert_eq!(
            parse_queue_hold("5:120000"),
            Some(QueueHold {
                until_exports: 5,
                longest: Duration::from_mins(2),
            })
        );
        assert_eq!(parse_queue_hold("15000"), None);
        assert_eq!(parse_queue_hold("0:1000"), None, "a hold no export ends");
        assert_eq!(parse_queue_hold("x:1"), None);
    }

    /// The deadline the tests give a batch, far below [`RESEND_DEADLINE`].
    const SHORT_DEADLINE: Duration = Duration::from_secs(1);

    /// Past this, a send held past its deadline is taken as never giving up.
    const NEVER: Duration = Duration::from_secs(30);

    /// Sends a batch of `ev` with [`SHORT_DEADLINE`], and answers its outcome
    /// and how long it took, or `None` when it took [`NEVER`].
    async fn send_with_short_deadline(df: Arc<DataFusion>) -> Option<(Outcome, Duration)> {
        let started = tokio::time::Instant::now();
        let (_committed, watching) = watch::channel(0);
        tokio::time::timeout(
            NEVER,
            send_until_definite(
                df,
                DatasetName::new(&TableReference::bare("ev")),
                OtlpSignal::Logs,
                StagedBatch {
                    slice: "s".to_string(),
                    number: 1,
                    encoded: b"declaration".to_vec(),
                    form: StagedBatchForm::Files,
                    rows: 1,
                },
                SendControl {
                    deadline: SHORT_DEADLINE,
                    closed: None,
                    preserve_unknown: true,
                    send_progress: None,
                    retry_observed: None,
                },
                watching,
                &AtomicBool::new(false),
            ),
        )
        .await
        .ok()
        .map(|outcome| (outcome, started.elapsed()))
    }

    fn assert_gave_up_at_the_deadline(sent: Option<(Outcome, Duration)>) {
        let Some((outcome, took)) = sent else {
            panic!(
                "the send was still waiting after {NEVER:?}, past its {SHORT_DEADLINE:?} deadline"
            );
        };
        assert_eq!(
            outcome,
            Outcome::Unknown(
                "its send was not answered by the deadline, and a commit it started may still finish"
                    .to_string()
            )
        );
        assert!(
            took >= SHORT_DEADLINE && took < SHORT_DEADLINE + Duration::from_secs(5),
            "gave up {took:?} after the first send, for a deadline of {SHORT_DEADLINE:?}"
        );
    }

    /// A batch this instance commits itself waits for a commit's turn (the
    /// bound on commits kept for the ingest runtime): while every turn is
    /// held, its send gives up at the batch's deadline, so its exports get
    /// their retryable failure.
    #[tokio::test]
    async fn a_send_waiting_for_a_local_commit_gives_up_at_its_deadline() {
        let df = Arc::new(
            instance(
                &["--allow-insecure-connections"],
                util::instance_id::instance_id(),
                "http://unused",
            )
            .await,
        );
        let turns = u32::try_from(PUBLISHER_MAX_WAITING_COMMITS).expect("a small bound");
        let _held = Arc::clone(&df.staged_commit_admission)
            .acquire_many_owned(turns)
            .await
            .expect("the commit turns should be held");
        assert_gave_up_at_the_deadline(send_with_short_deadline(df).await);
    }

    /// A batch sent to a writer that never answers gives up at the batch's
    /// deadline, not one answer timeout later.
    #[tokio::test]
    async fn a_send_to_a_writer_that_never_answers_gives_up_at_its_deadline() {
        let quiet = quiet_listener().await;
        let url = format!("http://{}", quiet.local_addr().expect("listener address"));
        let df = Arc::new(instance(&["--allow-insecure-connections"], "silent", &url).await);
        assert_gave_up_at_the_deadline(send_with_short_deadline(df).await);
    }

    #[tokio::test]
    async fn retiring_a_send_waiting_for_its_writer_releases_the_exporter() {
        let quiet = quiet_listener().await;
        let url = format!("http://{}", quiet.local_addr().expect("listener address"));
        let df =
            Arc::new(instance(&["--allow-insecure-connections"], "silent-retirement", &url).await);
        let closed = tokio_util::sync::CancellationToken::new();
        let sending_closed = closed.clone();
        let (_committed, watching) = watch::channel(0);
        let sending = tokio::spawn(async move {
            send_until_definite(
                df,
                DatasetName::new(&TableReference::bare("ev")),
                OtlpSignal::Logs,
                StagedBatch {
                    slice: "s".to_string(),
                    number: 1,
                    encoded: b"declaration".to_vec(),
                    form: StagedBatchForm::Files,
                    rows: 1,
                },
                SendControl {
                    deadline: Duration::from_secs(10),
                    closed: Some(sending_closed),
                    preserve_unknown: true,
                    send_progress: None,
                    retry_observed: None,
                },
                watching,
                &AtomicBool::new(false),
            )
            .await
        });
        let (_connection, _) = tokio::time::timeout(Duration::from_secs(2), quiet.accept())
            .await
            .expect("the send reaches its writer")
            .expect("the writer accepts the connection");
        closed.cancel();
        let outcome = tokio::time::timeout(Duration::from_millis(100), sending)
            .await
            .expect("retirement stops waiting for the writer")
            .expect("the sending task finishes");
        assert!(
            matches!(outcome, Outcome::Unknown(_)),
            "the writer may still commit after the send stops waiting"
        );
    }

    #[tokio::test]
    async fn an_export_to_an_unloaded_dataset_names_that_cause() {
        let df = Arc::new(
            instance(
                &["--allow-insecure-connections"],
                util::instance_id::instance_id(),
                "http://unused",
            )
            .await,
        );
        let refused = store_export(
            &df,
            &TableReference::bare("otel_logs"),
            OtlpSignal::Logs,
            Arc::new(arrow::datatypes::Schema::empty()),
            Vec::new(),
        )
        .await
        .expect_err("the dataset is not loaded");
        assert_eq!(refused.code(), tonic::Code::Unavailable);
        assert_eq!(
            refused.message(),
            "The OpenTelemetry logs export was not stored in dataset 'otel_logs'; retry the export. Cause: the dataset is not loaded"
        );
    }

    /// An export that reaches a stager as its dataset is removed meets the log that closed.
    #[tokio::test]
    async fn a_retired_stager_answers_that_its_log_is_closed() {
        let df = Arc::new(
            instance(
                &["--allow-insecure-connections"],
                util::instance_id::instance_id(),
                "http://unused",
            )
            .await,
        );
        let stager = Arc::new(Stager::new(&TableReference::bare("otel_logs")));
        stager.stopping.cancel();
        let refused = stager.ingest_log(&df, OtlpSignal::Logs).await;
        assert_eq!(refused.err().as_deref(), Some("its ingest log is closed"));
    }

    #[tokio::test]
    async fn closing_an_ingest_log_stops_retries_for_a_removed_dataset() {
        let df = Arc::new(
            instance(
                &["--allow-insecure-connections"],
                util::instance_id::instance_id(),
                "http://unused",
            )
            .await,
        );
        let dataset = DatasetName::new(&TableReference::bare("TelemetryEvents"));
        let (_committed, watching) = watch::channel(0);
        let closed = tokio_util::sync::CancellationToken::new();
        let retry_observed = Arc::new(tokio::sync::Notify::new());
        let sending_closed = closed.clone();
        let sending_observed = Arc::clone(&retry_observed);
        let sending = tokio::spawn(async move {
            send_until_definite(
                df,
                dataset,
                OtlpSignal::Logs,
                StagedBatch {
                    slice: "s".to_string(),
                    number: 1,
                    encoded: b"declaration".to_vec(),
                    form: StagedBatchForm::Files,
                    rows: 1,
                },
                SendControl {
                    deadline: Duration::from_secs(10),
                    closed: Some(sending_closed),
                    preserve_unknown: false,
                    send_progress: None,
                    retry_observed: Some(sending_observed),
                },
                watching,
                &AtomicBool::new(false),
            )
            .await
        });
        tokio::time::timeout(Duration::from_secs(2), retry_observed.notified())
            .await
            .expect("a removed dataset makes the send enter its retry pause");
        closed.cancel();
        let outcome = tokio::time::timeout(Duration::from_millis(100), sending)
            .await
            .expect("closing stops the retry pause")
            .expect("the sending task finishes");
        assert_eq!(outcome, Outcome::Stopped);
    }

    #[tokio::test]
    async fn retiring_a_lane_refuses_a_batch_before_its_first_send() {
        let stager = empty_stager();
        let mut lane = idle_lane(&stager).await;
        let (export, answer) = awaited_export(&stager, 1);
        stager.queue(export);
        let (exports, turn) = take(&stager, 0, &mut VecDeque::new()).expect("queued export");
        let declaration = data_accelerator_api::StagedBatch {
            bytes: b"declaration".to_vec(),
            form: StagedBatchForm::Files,
        };
        let finished = declaration.clone();
        lane.staging = Some(Staging {
            generation: 0,
            number: 1,
            started: tokio::time::Instant::now(),
            exports,
            heard_none_taken: 0,
            task: tokio::spawn(async move { Ok(finished) }),
            turn,
        });
        lane.sent_staged(Ok(declaration));
        stager.stopping.cancel();
        let outcome = tokio::time::timeout(
            Duration::from_millis(100),
            front_outcome(&mut lane.in_flight),
        )
        .await
        .expect("a retired lane stops its retry before the 500ms pause");
        lane.answer_front(outcome).await;
        assert_eq!(
            answer.await.expect("the retired stager refuses the export"),
            Err(ExportFailure::NotStored(
                "its stager stopped before the batch committed".to_string()
            ))
        );
    }

    #[tokio::test]
    async fn retiring_an_ordinary_lane_preserves_an_unknown_send() {
        let publisher = instance(
            &["--allow-insecure-connections"],
            "publisher",
            "http://unused",
        )
        .await;
        let listener = quiet_listener().await;
        let url = format!(
            "http://{}",
            listener.local_addr().expect("publisher address")
        );
        let shutdown = tokio_util::sync::CancellationToken::new();
        let serving = tokio::spawn(crate::cluster::serve_publisher(
            Arc::new(publisher),
            listener,
            shutdown.clone(),
        ));
        let df = Arc::new(instance(&["--allow-insecure-connections"], "publisher", &url).await);
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                match staged_ingest::send(&df, "ev", b"declaration", Some(OtlpSignal::Logs)).await {
                    Err(staged_ingest::Error::OutcomeUnknown { .. }) => break,
                    Err(staged_ingest::Error::NotSent { .. }) => tokio::task::yield_now().await,
                    other => panic!("expected the publisher's unknown reply, got {other:?}"),
                }
            }
        })
        .await
        .expect("publisher reaches the client");

        let (_committed, watching) = watch::channel(0);
        let closed = tokio_util::sync::CancellationToken::new();
        let observed = Arc::new(tokio::sync::Notify::new());
        let sending_closed = closed.clone();
        let sending_observed = Arc::clone(&observed);
        let sending = tokio::spawn(async move {
            send_until_definite(
                df,
                DatasetName::new(&TableReference::bare("ev")),
                OtlpSignal::Logs,
                StagedBatch {
                    slice: "s".to_string(),
                    number: 1,
                    encoded: b"declaration".to_vec(),
                    form: StagedBatchForm::Files,
                    rows: 1,
                },
                SendControl {
                    deadline: Duration::from_secs(1),
                    closed: Some(sending_closed),
                    preserve_unknown: true,
                    send_progress: None,
                    retry_observed: Some(sending_observed),
                },
                watching,
                &AtomicBool::new(false),
            )
            .await
        });
        tokio::time::timeout(Duration::from_secs(5), observed.notified())
            .await
            .expect("the first send has an unknown outcome");
        closed.cancel();
        let outcome = tokio::time::timeout(Duration::from_millis(100), sending)
            .await
            .expect("retirement ends the retry pause")
            .expect("the sending task finishes");
        assert!(matches!(outcome, Outcome::Unknown(_)), "{outcome:?}");
        shutdown.cancel();
        serving
            .await
            .expect("publisher service exits")
            .expect("publisher serves");
    }

    #[tokio::test]
    async fn a_committed_successor_proves_an_uncertain_retired_batch() {
        let stager = empty_stager();
        let mut lane = idle_lane(&stager).await;
        let (first, first_answer) = awaited_export(&stager, 1);
        let (second, second_answer) = awaited_export(&stager, 1);
        unanswered_with(&mut lane, &stager, vec![first]);
        unanswered_with(&mut lane, &stager, vec![second]);
        let successor = lane.in_flight.get_mut(1).expect("a successor is sending");
        successor.sending.abort();
        successor.sending = tokio::spawn(async {
            Outcome::Committed {
                writer_takes_no_rows: false,
            }
        });
        tokio::time::timeout(Duration::from_secs(2), async {
            while !successor.sending.is_finished() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("the successor committed");
        stager.stopping.cancel();
        lane.answer_front(Outcome::Unknown("its writer may still commit".to_string()))
            .await;
        assert_eq!(first_answer.await.expect("front batch is proved"), Ok(()));
        assert_eq!(second_answer.await.expect("later batch committed"), Ok(()));
        assert!(lane.in_flight.is_empty());
    }

    #[tokio::test]
    async fn a_pending_successor_does_not_prove_an_uncertain_retired_batch() {
        let stager = empty_stager();
        let mut lane = idle_lane(&stager).await;
        let (first, first_answer) = awaited_export(&stager, 1);
        let (second, second_answer) = awaited_export(&stager, 1);
        unanswered_with(&mut lane, &stager, vec![first]);
        unanswered_with(&mut lane, &stager, vec![second]);
        stager.stopping.cancel();
        lane.answer_front(Outcome::Unknown("the first reply was lost".to_string()))
            .await;
        assert_eq!(
            first_answer.await.expect("first export receives an answer"),
            Err(ExportFailure::OutcomeUnknown(
                "the first reply was lost".to_string()
            ))
        );
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(1), second_answer)
                .await
                .expect("the pending successor is answered")
                .expect("the pending successor has an outcome"),
            Err(ExportFailure::OutcomeUnknown(
                "an earlier batch of its staged slice may still commit. Cause: the first reply was lost"
                    .to_string()
            ))
        );
    }

    #[tokio::test]
    async fn a_retired_lane_refuses_a_successor_whose_send_never_started() {
        let stager = empty_stager();
        let mut lane = idle_lane(&stager).await;
        let (first, first_answer) = awaited_export(&stager, 1);
        let (second, second_answer) = awaited_export(&stager, 1);
        unanswered_with(&mut lane, &stager, vec![first]);
        unanswered_with(&mut lane, &stager, vec![second]);
        let successor = lane.in_flight.back_mut().expect("the successor was staged");
        successor.sending.abort();
        let send_progress = Arc::new(AtomicU8::new(SEND_UNCOMMITTED));
        successor.send_progress = Arc::clone(&send_progress);
        successor.sending = tokio::spawn(async move {
            if send_progress
                .compare_exchange(
                    SEND_UNCOMMITTED,
                    SEND_MAY_COMMIT,
                    Ordering::SeqCst,
                    Ordering::SeqCst,
                )
                .is_err()
            {
                Outcome::Stopped
            } else {
                std::future::pending().await
            }
        });
        stager.stopping.cancel();
        lane.answer_front(Outcome::Unknown("the first reply was lost".to_string()))
            .await;
        assert!(matches!(
            first_answer.await.expect("front export receives an answer"),
            Err(ExportFailure::OutcomeUnknown(_))
        ));
        assert_eq!(
            second_answer
                .await
                .expect("unsent export receives a refusal"),
            Err(ExportFailure::NotStored(
                "its stager stopped before the batch committed".to_string()
            ))
        );
    }

    #[tokio::test]
    async fn a_retired_lane_refuses_a_successor_after_a_definite_not_sent_reply() {
        let stager = empty_stager();
        let mut lane = idle_lane(&stager).await;
        let (first, first_answer) = awaited_export(&stager, 1);
        let (second, second_answer) = awaited_export(&stager, 1);
        unanswered_with(&mut lane, &stager, vec![first]);
        unanswered_with(&mut lane, &stager, vec![second]);
        let successor = lane.in_flight.back_mut().expect("the successor was staged");
        successor.sending.abort();
        let send_progress = Arc::new(AtomicU8::new(SEND_UNCOMMITTED));
        successor.send_progress = Arc::clone(&send_progress);
        let sending_progress = Arc::clone(&send_progress);
        let df = Arc::new(
            instance(
                &["--allow-insecure-connections"],
                util::instance_id::instance_id(),
                "http://unused",
            )
            .await,
        );
        let retry_observed = Arc::new(tokio::sync::Notify::new());
        let sending_observed = Arc::clone(&retry_observed);
        let closed = stager.stopping.clone();
        let (_committed, watching) = watch::channel(0);
        successor.sending = tokio::spawn(async move {
            send_until_definite(
                df,
                DatasetName::new(&TableReference::bare("TelemetryEvents")),
                OtlpSignal::Logs,
                StagedBatch {
                    slice: "unsent-successor".to_string(),
                    number: 2,
                    encoded: b"declaration".to_vec(),
                    form: StagedBatchForm::Files,
                    rows: 1,
                },
                SendControl {
                    deadline: Duration::from_secs(10),
                    closed: Some(closed),
                    preserve_unknown: true,
                    send_progress: Some(sending_progress),
                    retry_observed: Some(sending_observed),
                },
                watching,
                &AtomicBool::new(false),
            )
            .await
        });
        tokio::time::timeout(Duration::from_secs(2), retry_observed.notified())
            .await
            .expect("the real send returns a definite NotSent response");
        assert_eq!(send_progress.load(Ordering::SeqCst), SEND_UNCOMMITTED);
        stager.stopping.cancel();
        lane.answer_front(Outcome::Unknown("the first reply was lost".to_string()))
            .await;
        assert!(matches!(
            first_answer.await.expect("front export receives an answer"),
            Err(ExportFailure::OutcomeUnknown(_))
        ));
        assert_eq!(
            second_answer
                .await
                .expect("unsent export receives a refusal"),
            Err(ExportFailure::NotStored(
                "its stager stopped before the batch committed".to_string()
            ))
        );
    }

    #[tokio::test]
    async fn a_fenced_unsent_successor_refuses_later_batches_of_its_slice() {
        let stager = empty_stager();
        let mut lane = idle_lane(&stager).await;
        let (first, first_answer) = awaited_export(&stager, 1);
        let (second, second_answer) = awaited_export(&stager, 1);
        let (third, third_answer) = awaited_export(&stager, 1);
        unanswered_with(&mut lane, &stager, vec![first]);
        unanswered_with(&mut lane, &stager, vec![second]);
        unanswered_with(&mut lane, &stager, vec![third]);
        lane.in_flight
            .get_mut(1)
            .expect("the second batch is in flight")
            .send_progress
            .store(SEND_UNCOMMITTED, Ordering::SeqCst);
        stager.stopping.cancel();
        lane.answer_front(Outcome::Unknown("the first reply was lost".to_string()))
            .await;
        assert!(matches!(
            first_answer.await.expect("front export receives an answer"),
            Err(ExportFailure::OutcomeUnknown(_))
        ));
        assert!(matches!(
            second_answer
                .await
                .expect("unsent export receives an answer"),
            Err(ExportFailure::NotStored(_))
        ));
        assert_eq!(
            third_answer.await.expect("later export receives a refusal"),
            Err(ExportFailure::NotStored(
                "an earlier batch of its staged slice was not committed".to_string()
            ))
        );
    }

    #[tokio::test]
    async fn a_live_lane_reports_an_unknown_front_and_successor() {
        let stager = empty_stager();
        let mut lane = idle_lane(&stager).await;
        let (first, first_answer) = awaited_export(&stager, 1);
        let (second, second_answer) = awaited_export(&stager, 1);
        unanswered_with(&mut lane, &stager, vec![first]);
        unanswered_with(&mut lane, &stager, vec![second]);
        lane.answer_front(Outcome::Unknown("the first send may commit".to_string()))
            .await;
        assert_eq!(
            first_answer.await.expect("front export receives an answer"),
            Err(ExportFailure::OutcomeUnknown(
                "the first send may commit".to_string()
            ))
        );
        assert_eq!(
            second_answer.await.expect("successor receives an answer"),
            Err(ExportFailure::OutcomeUnknown(
                "an earlier batch of its staged slice may still commit. Cause: the first send may commit".to_string()
            ))
        );
        assert!(lane.in_flight.is_empty());
        assert_eq!(lane.generation, 1, "the next batch uses a new slice");
    }

    #[tokio::test]
    async fn a_completed_successor_proves_an_uncertain_front_committed() {
        let stager = empty_stager();
        let mut lane = idle_lane(&stager).await;
        let (first, first_answer) = awaited_export(&stager, 1);
        let (second, second_answer) = awaited_export(&stager, 1);
        let (third, third_answer) = awaited_export(&stager, 1);
        unanswered_with(&mut lane, &stager, vec![first]);
        unanswered_with(&mut lane, &stager, vec![second]);
        unanswered_with(&mut lane, &stager, vec![third]);
        let successor = lane.in_flight.get_mut(2).expect("a successor is sending");
        successor.sending.abort();
        successor.sending = tokio::spawn(async {
            Outcome::Committed {
                writer_takes_no_rows: false,
            }
        });
        tokio::time::timeout(Duration::from_secs(2), async {
            while !successor.sending.is_finished() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("the successor committed");
        lane.answer_front(Outcome::Unknown("the first reply was lost".to_string()))
            .await;
        assert_eq!(
            first_answer.await.expect("front export is answered"),
            Ok(())
        );
        assert_eq!(
            second_answer.await.expect("predecessor is answered"),
            Ok(())
        );
        assert_eq!(third_answer.await.expect("successor is answered"), Ok(()));
        assert_eq!(stager.turns.available_permits(), IN_FLIGHT);
    }

    #[tokio::test]
    async fn a_completed_unknown_successor_keeps_its_own_cause_after_a_commit_proof() {
        let stager = empty_stager();
        let mut lane = idle_lane(&stager).await;
        let (first, first_answer) = awaited_export(&stager, 1);
        let (second, second_answer) = awaited_export(&stager, 1);
        let (third, third_answer) = awaited_export(&stager, 1);
        unanswered_with(&mut lane, &stager, vec![first]);
        unanswered_with(&mut lane, &stager, vec![second]);
        unanswered_with(&mut lane, &stager, vec![third]);
        let committed = lane
            .in_flight
            .get_mut(1)
            .expect("the second batch is sending");
        committed.sending.abort();
        committed.sending = tokio::spawn(async {
            Outcome::CommittedBefore {
                writer_takes_no_rows: false,
                position: 2,
            }
        });
        let unknown = lane
            .in_flight
            .get_mut(2)
            .expect("the third batch is sending");
        unknown.sending.abort();
        unknown.sending =
            tokio::spawn(async { Outcome::Unknown("third send timed out".to_string()) });
        tokio::time::timeout(Duration::from_secs(2), async {
            while lane
                .in_flight
                .iter()
                .skip(1)
                .any(|batch| !batch.sending.is_finished())
            {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("both later outcomes are ready");
        stager.stopping.cancel();
        lane.answer_front(Outcome::Unknown("the first reply was lost".to_string()))
            .await;
        assert_eq!(first_answer.await.expect("front batch was proved"), Ok(()));
        assert_eq!(second_answer.await.expect("second batch committed"), Ok(()));
        assert_eq!(
            third_answer.await.expect("third batch keeps its own cause"),
            Err(ExportFailure::OutcomeUnknown(
                "third send timed out".to_string()
            ))
        );
    }

    #[tokio::test]
    async fn a_definite_successor_refusal_stays_definite_behind_an_unknown_front() {
        let stager = empty_stager();
        let mut lane = idle_lane(&stager).await;
        let (first, first_answer) = awaited_export(&stager, 1);
        let (second, second_answer) = awaited_export(&stager, 1);
        let (third, third_answer) = awaited_export(&stager, 1);
        unanswered_with(&mut lane, &stager, vec![first]);
        unanswered_with(&mut lane, &stager, vec![second]);
        unanswered_with(&mut lane, &stager, vec![third]);
        let successor = lane.in_flight.get_mut(1).expect("a successor is sending");
        successor.sending.abort();
        successor.sending = tokio::spawn(async { Outcome::Failed("writer refused".to_string()) });
        tokio::time::timeout(Duration::from_secs(2), async {
            while !successor.sending.is_finished() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("the refusal is ready");
        lane.answer_front(Outcome::Unknown("the first reply was lost".to_string()))
            .await;
        assert_eq!(
            first_answer.await.expect("first export receives an answer"),
            Err(ExportFailure::OutcomeUnknown(
                "the first reply was lost".to_string()
            ))
        );
        assert_eq!(
            second_answer
                .await
                .expect("refused export receives an answer"),
            Err(ExportFailure::NotStored("writer refused".to_string()))
        );
        assert_eq!(
            third_answer.await.expect("later export receives an answer"),
            Err(ExportFailure::NotStored(
                "an earlier batch of its staged slice was not committed".to_string()
            ))
        );
    }

    #[tokio::test]
    async fn a_completed_unsent_successor_keeps_its_failure_cause_on_retirement() {
        let stager = empty_stager();
        let mut lane = idle_lane(&stager).await;
        let (first, first_answer) = awaited_export(&stager, 1);
        let (second, second_answer) = awaited_export(&stager, 1);
        let (third, third_answer) = awaited_export(&stager, 1);
        unanswered_with(&mut lane, &stager, vec![first]);
        unanswered_with(&mut lane, &stager, vec![second]);
        unanswered_with(&mut lane, &stager, vec![third]);
        let successor = lane.in_flight.get_mut(1).expect("a successor is sending");
        successor.sending.abort();
        successor.sending =
            tokio::spawn(async { Outcome::Failed("writer unavailable before send".to_string()) });
        tokio::time::timeout(Duration::from_secs(2), async {
            while !successor.sending.is_finished() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("the definite failure is ready");
        successor
            .send_progress
            .store(SEND_UNCOMMITTED, Ordering::SeqCst);
        stager.stopping.cancel();
        lane.answer_front(Outcome::Unknown("the first reply was lost".to_string()))
            .await;
        assert!(matches!(
            first_answer.await.expect("front export receives an answer"),
            Err(ExportFailure::OutcomeUnknown(_))
        ));
        assert_eq!(
            second_answer
                .await
                .expect("failed export receives an answer"),
            Err(ExportFailure::NotStored(
                "writer unavailable before send".to_string()
            ))
        );
        assert_eq!(
            third_answer.await.expect("later export receives an answer"),
            Err(ExportFailure::NotStored(
                "an earlier batch of its staged slice was not committed".to_string()
            ))
        );
    }

    #[tokio::test]
    async fn a_live_stopped_send_refuses_its_export_and_rolls_its_slice() {
        let stager = empty_stager();
        let mut lane = idle_lane(&stager).await;
        let (export, answer) = awaited_export(&stager, 1);
        unanswered_with(&mut lane, &stager, vec![export]);
        lane.answer_front(Outcome::Stopped).await;
        assert_eq!(
            answer.await.expect("a stopped send receives a refusal"),
            Err(ExportFailure::NotStored(
                "its stager stopped before the batch committed".to_string()
            ))
        );
        assert!(lane.in_flight.is_empty());
        assert_eq!(lane.generation, 1);
    }

    #[tokio::test]
    async fn a_definitely_uncommitted_retired_batch_refuses_its_successors() {
        for (outcome, first_cause) in [
            (
                Outcome::Stopped,
                "its stager stopped before the batch committed",
            ),
            (
                Outcome::Failed("writer refused".to_string()),
                "writer refused",
            ),
            (
                Outcome::StageAgainAsFiles("writer took no rows".to_string()),
                "writer took no rows",
            ),
        ] {
            let stager = empty_stager();
            let mut lane = idle_lane(&stager).await;
            let (first, first_answer) = awaited_export(&stager, 1);
            let (second, second_answer) = awaited_export(&stager, 1);
            unanswered_with(&mut lane, &stager, vec![first]);
            unanswered_with(&mut lane, &stager, vec![second]);
            assert_eq!(lane.in_flight.len(), 2);
            assert_eq!(stager.turns.available_permits(), IN_FLIGHT - 2);
            stager.stopping.cancel();
            lane.answer_front(outcome).await;
            assert_eq!(lane.in_flight.len(), 0);
            assert_eq!(stager.turns.available_permits(), IN_FLIGHT);
            assert_eq!(
                first_answer
                    .await
                    .expect("first exporter receives a refusal"),
                Err(ExportFailure::NotStored(first_cause.to_string()))
            );
            assert_eq!(
                second_answer.await.expect("successor receives a refusal"),
                Err(ExportFailure::NotStored(
                    "an earlier batch of its staged slice was not committed".to_string()
                ))
            );
        }
    }

    #[tokio::test]
    async fn removing_a_dataset_releases_exports_waiting_for_an_ordinary_lane() {
        let stager = empty_stager();
        let lane = idle_lane(&stager).await;
        let (export, answer) = awaited_export(&stager, 1);
        stager.queue(export);
        stager.stopping.cancel();
        tokio::time::timeout(
            Duration::from_secs(1),
            run_lane(
                Arc::clone(&lane.df),
                lane.dataset,
                OtlpSignal::Logs,
                0,
                Arc::clone(&stager),
            ),
        )
        .await
        .expect("the retired lane exits without taking queued exports");
        assert_eq!(stager.observe().queue_exports, 0);
        assert!(
            !stager.took_batch.load(Ordering::Relaxed),
            "queued exports must not be staged after removal"
        );
        assert_eq!(
            answer
                .await
                .expect("the retired stager refuses the queued export"),
            Err(ExportFailure::NotStored(
                "its stager stopped before the export was sent".to_string()
            ))
        );
    }

    #[tokio::test]
    async fn retirement_refuses_staging_and_waiting_exports_that_were_not_sent() {
        let stager = empty_stager();
        let mut lane = idle_lane(&stager).await;
        let (staging_export, staging_answer) = awaited_export(&stager, 1);
        stager.queue(staging_export);
        let (exports, turn) =
            take(&stager, 0, &mut VecDeque::new()).expect("staging takes an export");
        lane.staging = Some(Staging {
            generation: 0,
            number: 1,
            started: tokio::time::Instant::now(),
            exports,
            heard_none_taken: 0,
            task: tokio::spawn(std::future::pending()),
            turn,
        });
        let (owned_export, owned_answer) = awaited_export(&stager, 1);
        lane.waiting.push_back(owned_export);
        let (queued_export, queued_answer) = awaited_export(&stager, 1);
        stager.queue(queued_export);
        stager.stopping.cancel();
        lane.retire_unsent();
        let refusal = Err(ExportFailure::NotStored(
            "its stager stopped before the export was sent".to_string(),
        ));
        for answer in [staging_answer, owned_answer, queued_answer] {
            assert_eq!(
                answer.await.expect("an unsent export gets a refusal"),
                refusal
            );
        }
    }

    #[tokio::test]
    async fn queueing_across_retirement_refuses_an_unsent_export() {
        let stager = empty_stager();
        let (export, answer) = awaited_export(&stager, 1);
        stager.stopping.cancel();
        stager.queue(export);
        assert_eq!(
            answer.await.expect("the stager refuses the export"),
            Err(ExportFailure::NotStored(
                "its stager stopped before the export was sent".to_string()
            ))
        );
    }

    #[tokio::test]
    async fn removing_a_dataset_retires_its_stagers_before_a_repair_can_reopen() {
        let id = uuid::Uuid::new_v4().to_string();
        let df = Arc::new(instance(&["--allow-insecure-connections"], &id, "http://unused").await);
        let table = TableReference::bare("TelemetryEvents");
        let other = TableReference::bare("OtherEvents");
        let logs = stager(&df, &table, OtlpSignal::Logs);
        let traces = stager(&df, &table, OtlpSignal::Traces);
        let unrelated = stager(&df, &other, OtlpSignal::Logs);

        close_ingest_log(&df, &table).await;
        assert!(logs.stopping.is_cancelled(), "logs repair is fenced");
        assert!(traces.stopping.is_cancelled(), "traces repair is fenced");
        assert!(
            !unrelated.stopping.is_cancelled(),
            "another dataset keeps its lanes"
        );

        let new_logs = stager(&df, &table, OtlpSignal::Logs);
        let new_traces = stager(&df, &table, OtlpSignal::Traces);
        assert!(!Arc::ptr_eq(&logs, &new_logs), "logs get a new generation");
        assert!(
            !Arc::ptr_eq(&traces, &new_traces),
            "traces get a new generation"
        );
        assert!(
            Arc::ptr_eq(&unrelated, &stager(&df, &other, OtlpSignal::Logs)),
            "the unrelated dataset keeps its generation"
        );
        new_logs.stopping.cancel();
        new_traces.stopping.cancel();
        unrelated.stopping.cancel();
    }

    #[tokio::test]
    async fn a_change_of_writer_keeps_the_lanes_of_a_dataset() {
        let directory = tempfile::tempdir().expect("state location");
        let mut dataset = spicepod::component::dataset::Dataset::new("otlp:logs", "events");
        dataset.access = spicepod::component::access::AccessMode::ReadWrite;
        dataset.acceleration = Some(spicepod::acceleration::Acceleration {
            enabled: true,
            engine: Some("cayenne".into()),
            mode: Some(spicepod::acceleration::Mode::File),
            ..spicepod::acceleration::Acceleration::default()
        });
        let mut app = app::AppBuilder::new("writer_change")
            .with_dataset(dataset)
            .build();
        app.runtime
            .params
            .insert("cayenne_vnext".into(), "enabled".into());
        app.runtime.state = Some(spicepod::component::runtime::RuntimeState {
            location: url::Url::from_directory_path(directory.path())
                .expect("state URL")
                .to_string(),
            params: None,
        });
        let runtime = Arc::new(crate::Runtime::builder().with_app(app).build().await);
        Arc::clone(&runtime).set_components_initializing().await;
        Arc::clone(&runtime).load_datasets().await;
        let df = runtime.datafusion();
        let table = TableReference::bare("events");
        assert!(stages(&df, &table).await, "premise: its exports are staged");
        let lanes = stager(&df, &table, OtlpSignal::Logs);
        let traces = stager(&df, &table, OtlpSignal::Traces);

        let before = df.capture_table_instance(&table).await;
        let (changes, requests) = tokio::sync::mpsc::unbounded_channel();
        tokio::spawn(crate::Runtime::reload_on_writer_changes(
            Arc::downgrade(&runtime),
            requests,
        ));
        changes
            .send(crate::datafusion::WriterRoleChange::Dataset(table.clone()))
            .expect("the reload loop runs");
        let ready = Some(crate::status::ComponentStatus::Ready);
        let reopened = test_framework::utils::wait_until_true(Duration::from_secs(60), || async {
            !df.table_instance_is_current(&before).await
                && df.runtime_status().get_dataset_status(&table) == ready
        })
        .await;
        assert!(reopened, "premise: the change of writer reopens the table");
        for (kept, signal) in [(&lanes, OtlpSignal::Logs), (&traces, OtlpSignal::Traces)] {
            assert!(
                !kept.stopping.is_cancelled(),
                "the lanes still send the batches that wait for the new writer"
            );
            assert!(Arc::ptr_eq(kept, &stager(&df, &table, signal)));
        }

        replay_ingest_log(&df, &table, false)
            .await
            .expect("a new table opens its log");
        assert!(
            lanes.stopping.is_cancelled() && traces.stopping.is_cancelled(),
            "a table of another definition retires the lanes"
        );
        runtime.status.mark_shutdown();
    }

    #[tokio::test]
    async fn replacement_stager_shares_admission_limits_with_retiring_sends() {
        let id = uuid::Uuid::new_v4().to_string();
        let df = Arc::new(instance(&["--allow-insecure-connections"], &id, "http://unused").await);
        let table = TableReference::bare("TelemetryEvents");
        let old = stager(&df, &table, OtlpSignal::Logs);
        let held_places = Arc::clone(&old.places)
            .try_acquire_many_owned(u32::try_from(KEPT_EXPORTS).expect("bounded places"))
            .expect("all old admission places are free");
        let held_turn = Turn {
            permit: Some(
                Arc::clone(&old.turns)
                    .try_acquire_many_owned(u32::try_from(IN_FLIGHT).expect("bounded turns"))
                    .expect("all old batch turns are free"),
            ),
            stager: Arc::clone(&old),
        };

        close_ingest_log(&df, &table).await;
        let replacement = stager(&df, &table, OtlpSignal::Logs);
        assert_eq!(
            replacement.places.available_permits(),
            0,
            "old exports keep the shared admission budget"
        );
        assert_eq!(
            replacement.turns.available_permits(),
            0,
            "old sends keep the shared in-flight budget"
        );

        let woken = replacement.changed.notified();
        tokio::pin!(woken);
        woken.as_mut().enable();
        drop(held_turn);
        tokio::time::timeout(Duration::from_secs(1), woken)
            .await
            .expect("a retiring send wakes the replacement's lanes");
        drop(held_places);
        assert_eq!(replacement.places.available_permits(), KEPT_EXPORTS);
        assert_eq!(replacement.turns.available_permits(), IN_FLIGHT);
        replacement.stopping.cancel();
    }

    #[tokio::test]
    async fn retired_generation_releases_admission_waiters_without_closing_shared_places() {
        let table = TableReference::bare("TelemetryEvents");
        let old = Arc::new(Stager::new(&table));
        let held = Arc::clone(&old.places)
            .try_acquire_many_owned(u32::try_from(KEPT_EXPORTS).expect("bounded places"))
            .expect("all places are free");
        let replacement = Stager::replacing(&table, &old);
        let mut old_waiter = tokio::spawn({
            let old = Arc::clone(&old);
            async move { old.admit().await }
        });
        let mut new_waiter = tokio::spawn(async move { replacement.admit().await });
        assert!(
            tokio::time::timeout(Duration::from_millis(100), &mut old_waiter)
                .await
                .is_err(),
            "old generation initially waits for a place"
        );
        old.stopping.cancel();
        let old_admission = tokio::time::timeout(Duration::from_secs(1), old_waiter)
            .await
            .expect("retirement releases its waiter")
            .expect("admission task finishes");
        assert!(old_admission.is_none(), "retired request took a place");
        assert_eq!(old.places.available_permits(), 0);
        assert!(
            tokio::time::timeout(Duration::from_millis(100), &mut new_waiter)
                .await
                .is_err(),
            "replacement waits while the old batch holds all places"
        );
        drop(held);
        let new_admission = tokio::time::timeout(Duration::from_secs(1), new_waiter)
            .await
            .expect("a place becomes available")
            .expect("replacement admission finishes")
            .expect("replacement takes a place");
        assert_eq!(new_admission.num_permits(), 1);
    }

    #[test]
    fn retired_generation_stays_in_the_active_lanes_gauge_until_its_send_finishes() {
        let table = TableReference::bare("TelemetryEvents");
        let old = Arc::new(Stager::new(&table));
        old.busy[0].store(true, Ordering::Relaxed);
        let replacement = Stager::replacing(&table, &old);
        assert_eq!(replacement.observe().lanes_active, 1);
        old.busy[0].store(false, Ordering::Relaxed);
        assert_eq!(replacement.observe().lanes_active, 0);
    }
}
