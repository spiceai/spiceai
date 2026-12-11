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

//! OTLP log exports stored through staged batches ([`crate::staged_ingest`])
//! instead of a direct write, so an instance that does not write the logs
//! dataset can still take exports.
//!
//! On with `runtime.params.cayenne_vnext: enabled`, for an instance that
//! takes part in staged ingest ([`Runtime::serves_publisher`](crate::Runtime)):
//! an instance that does not write a logs dataset stages that dataset's
//! exports and sends them to the instance that does, which writes its own
//! directly. Otherwise the direct write is as it is. For tests only,
//! [`MODE_ENV`] overrides that: `always` stages the writer's own exports too,
//! and `off` stages none.
//!
//! Each dataset has [`LANES`] lanes, and its exports wait in one queue for
//! whichever lane has room. A lane is a slice of its own (named for this
//! process, so a restarted instance never reuses one) whose batches it
//! numbers from 1. It takes every export waiting, up to [`FLUSH_ROWS`] rows
//! and [`FLUSH_BYTES`] bytes, and stages them as one batch, then sends that
//! batch to the dataset's writer from a task of its own. While earlier
//! batches are sent and committed, a lane stages its next one: it keeps up
//! to [`DEPTH`] batches staging or sent and not yet answered, and stages one
//! at a time, in number order. Exports that arrive while no lane has room
//! wait for a later batch, so under load a batch holds what arrived while
//! the earlier ones were staged and committed.
//!
//! The writer commits a slice's batches in number order: a batch whose
//! predecessor has not committed is answered as out of order and commits
//! nothing, and its send waits until the lane learns that predecessor
//! committed (or [`RESEND_PAUSE`] passes), then sends it again.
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
//! every later batch of its slice, which cannot commit after it: the lane
//! stops sending them and starts a new slice, in which the exports of a batch
//! it was staging then are staged again. A batch that cannot be staged fails
//! its exports, and the lane's next batch takes its number.
//!
//! Limit: a batch whose outcome was still unknown at the deadline may yet
//! commit (a writer that received it may finish its commit later), and so
//! may the later batches of its slice already sent then, so the exporter's
//! retry of an export they carried can store those records twice. OTLP has
//! no idempotency key; a direct write that fails ambiguously has the same
//! limit. The deadline is long (minutes) so that a writer's failure and
//! another instance's takeover resolve well within it.

use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, LazyLock};
use std::time::Duration;

use arrow::array::RecordBatch;
use datafusion::common::TableReference;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use tokio::sync::{Notify, OwnedSemaphorePermit, Semaphore, oneshot, watch};
use tokio::task::JoinHandle;
use tonic::Status;

use crate::datafusion::DataFusion;
use crate::opentelemetry_logs::LOGS_STORE_SCHEMA;
use crate::staged_ingest::{self, Sent};

/// For tests only: `always` (the writer stages its own exports too) or `off`
/// (no export is staged), overriding what `runtime.params.cayenne_vnext`
/// decides. Not a setting.
const MODE_ENV: &str = "SPICE_TEST_OTLP_STAGING";

/// The lanes per logs dataset. Measured with 128 OTLP writers, two lanes
/// took more rows per second than one at a lower export P99, both on one
/// instance and with three instances staging to one writer; eight lanes on
/// each of three instances made batches so small that the writer's commit
/// rounds took half the rows per second.
const LANES: usize = 2;

/// For tests: `<number>:<millis>` holds the first send of batch `<number>`
/// of every slice until a later batch of the lane has been answered out of
/// order, or for at most `<millis>` milliseconds, so a later batch reaches
/// the writer ahead of it. Once the lane has seen a batch out of order, the
/// batch is not held. Not a setting.
const HOLD_SEND_ENV: &str = "SPICE_TEST_OTLP_STAGING_HOLD_SEND";

/// Enough for a lane to stage its next batch while its earlier ones wait for
/// a writer whose commits are grouped: one in the group being recorded, one
/// queued for the next group, and one more that arrives at the writer before
/// its predecessor and is sent again behind it. Kept small, as each lane's
/// batches count against the commits a writer keeps waiting
/// ([`staged_ingest::PUBLISHER_MAX_WAITING_COMMITS`], past which it answers
/// busy): the [`LANES`] lanes of each of three instances keep 24 of its 32.
const DEPTH: usize = 4;

/// A lane's batch holds at most this many rows, unless one export alone has
/// more.
const FLUSH_ROWS: usize = 131_072;

/// A lane's batch holds at most this many bytes of rows in memory, unless one
/// export alone has more.
const FLUSH_BYTES: usize = 128 * 1024 * 1024;

/// How long a lane waits before sending a batch again.
const RESEND_PAUSE: Duration = Duration::from_millis(500);

/// How long a lane keeps sending a batch whose outcome is not definite.
const RESEND_DEADLINE: Duration = Duration::from_secs(300);

/// Exports waiting for a lane, per lane; past it an export waits to be
/// queued.
const LANE_QUEUE: usize = 1024;

/// Where exports go: see the module documentation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Mode {
    Off,
    NonPublisher,
    Always,
}

fn parse_mode(value: &str) -> Option<Mode> {
    match value {
        "off" => Some(Mode::Off),
        "non_publisher" => Some(Mode::NonPublisher),
        "always" => Some(Mode::Always),
        _ => None,
    }
}

fn parse_hold_send(value: &str) -> Option<(u64, Duration)> {
    let (number, millis) = value.split_once(':')?;
    Some((
        number.parse().ok()?,
        Duration::from_millis(millis.parse().ok()?),
    ))
}

/// The test override of the mode ([`MODE_ENV`]), when one is set.
static MODE_OVERRIDE: LazyLock<Option<Mode>> = LazyLock::new(|| {
    let value = std::env::var(MODE_ENV).ok()?;
    let Some(mode) = parse_mode(&value) else {
        tracing::warn!(
            "Ignoring `{MODE_ENV}={value}`: it takes `off`, `non_publisher` or `always`, and is for tests only."
        );
        return None;
    };
    tracing::warn!(
        "OTLP log exports are staged as `{MODE_ENV}={value}` says, for a test; this is not a setting."
    );
    Some(mode)
});

static HOLD_SEND: LazyLock<Option<(u64, Duration)>> = LazyLock::new(|| {
    let value = std::env::var(HOLD_SEND_ENV).ok()?;
    let hold = parse_hold_send(&value);
    if hold.is_none() {
        tracing::warn!(
            "Ignoring `{HOLD_SEND_ENV}={value}`, so no send is held: it takes `<batch number>:<milliseconds>`, and is for tests only."
        );
    }
    hold
});

/// The stagers of this process, by dataset. Each lives as long as the
/// process.
static STAGERS: LazyLock<parking_lot::Mutex<HashMap<String, Arc<Stager>>>> =
    LazyLock::new(|| parking_lot::Mutex::new(HashMap::new()));

/// Reads the test settings now, so they are logged at startup.
pub(crate) fn check_settings() {
    LazyLock::force(&MODE_OVERRIDE);
    LazyLock::force(&HOLD_SEND);
}

/// Where this instance's exports go: `takes_part` is whether it takes part
/// in staged ingest ([`Runtime::serves_publisher`](crate::Runtime)), unless
/// the test override says otherwise.
pub(crate) fn mode(takes_part: bool) -> Mode {
    MODE_OVERRIDE.unwrap_or(if takes_part {
        Mode::NonPublisher
    } else {
        Mode::Off
    })
}

/// Whether this instance, in `mode`, stores `table`'s exports through
/// staged batches.
pub(crate) fn stages(mode: Mode, df: &DataFusion, table: &TableReference) -> bool {
    match mode {
        Mode::Off => false,
        Mode::Always => true,
        Mode::NonPublisher => !staged_ingest::writes_here(df, &table.to_string()),
    }
}

/// One export waiting for a lane.
struct Export {
    batches: Vec<RecordBatch>,
    rows: usize,
    bytes: usize,
    /// Answered once the batch carrying the export is committed, or with why
    /// it was not stored (retryable).
    stored: oneshot::Sender<Result<(), String>>,
    /// Its place among the exports a stager keeps, until it is answered.
    _place: OwnedSemaphorePermit,
}

/// A dataset's lanes, and the exports waiting for them: whichever lane has
/// room takes every export waiting, so a batch holds what arrived while the
/// dataset's earlier batches were staged and committed.
struct Stager {
    /// Exports waiting for a lane.
    waiting: parking_lot::Mutex<Waiting>,
    /// Woken when an export is queued.
    queued: Notify,
    /// One permit per export the stager keeps, waiting or in a batch.
    places: Arc<Semaphore>,
}

/// Stores `batches`, one export's rows, in `table` through a staged batch,
/// and returns once that batch is committed.
///
/// # Errors
///
/// `UNAVAILABLE` when the export was not stored, or may have been stored
/// only by a batch whose outcome stayed unknown (see the module
/// documentation); the exporter retries it.
pub(crate) async fn store_export(
    df: &Arc<DataFusion>,
    table: &TableReference,
    batches: Vec<RecordBatch>,
) -> Result<(), Status> {
    let dataset = table.to_string();
    df.ensure_sink_dataset(table.clone(), Arc::clone(&LOGS_STORE_SCHEMA))
        .await
        .map_err(|error| {
            Status::unavailable(format!(
                "Failed to load the OpenTelemetry logs dataset '{dataset}'; retry the export. Cause: {error}"
            ))
        })?;
    let rows = batches.iter().map(RecordBatch::num_rows).sum();
    let bytes = batches.iter().map(RecordBatch::get_array_memory_size).sum();
    let (stored, answer) = oneshot::channel();
    let stager = stager(df, &dataset);
    let place = Arc::clone(&stager.places)
        .acquire_owned()
        .await
        .map_err(|_| {
            Status::unavailable(format!(
                "The OpenTelemetry logs export was not stored in dataset '{dataset}': its stager stopped; retry the export"
            ))
        })?;
    stager.queue(Export {
        batches,
        rows,
        bytes,
        stored,
        _place: place,
    });
    match answer.await {
        Ok(Ok(())) => Ok(()),
        Ok(Err(cause)) => Err(Status::unavailable(format!(
            "The OpenTelemetry logs export was not stored in dataset '{dataset}'; retry the export. Cause: {cause}"
        ))),
        Err(_) => Err(Status::unavailable(format!(
            "The OpenTelemetry logs export was not stored in dataset '{dataset}': its stager stopped; retry the export"
        ))),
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

    fn push_front(&mut self, export: Export) {
        self.rows += export.rows;
        self.bytes += export.bytes;
        self.exports.push_front(export);
    }
}

impl Stager {
    fn queue(&self, export: Export) {
        {
            let mut waiting = self.waiting.lock();
            waiting.rows += export.rows;
            waiting.bytes += export.bytes;
            waiting.exports.push_back(export);
        }
        self.queued.notify_one();
    }
}

/// `dataset`'s stager, started on first use. Its lanes run on the query
/// runtime, as commits do: staging encodes the rows into data files.
fn stager(df: &Arc<DataFusion>, dataset: &str) -> Arc<Stager> {
    let mut stagers = STAGERS.lock();
    if let Some(stager) = stagers.get(dataset) {
        return Arc::clone(stager);
    }
    let runtime = df.cpu_runtime().unwrap_or(&df.io_runtime);
    let stager = Arc::new(Stager {
        waiting: parking_lot::Mutex::new(Waiting::default()),
        queued: Notify::new(),
        places: Arc::new(Semaphore::new(LANE_QUEUE * LANES)),
    });
    for lane in 0..LANES {
        runtime.spawn(run_lane(
            Arc::clone(df),
            dataset.to_string(),
            lane,
            Arc::clone(&stager),
        ));
    }
    stagers.insert(dataset.to_string(), Arc::clone(&stager));
    stager
}

/// The name of a lane's slice: this process's, never reused by another run
/// of the instance, whose batches would otherwise be taken for ones already
/// committed.
fn slice_name(lane: usize, generation: u64) -> String {
    format!(
        "otlp-{}-{}-{lane}-{generation}",
        util::instance_id::instance_id(),
        util::instance_id::process_id().simple()
    )
}

/// How a lane's batch ended once sent.
#[derive(Debug, PartialEq, Eq)]
enum Outcome {
    /// Committed: its exports are stored.
    Committed,
    /// Refused, or of an outcome never learned by the deadline: its exports
    /// fail, and so do those of the later batches of its slice.
    Failed(String),
}

/// A batch a lane staged and sent, waiting for its outcome.
struct InFlight {
    number: u64,
    exports: Vec<Export>,
    /// Sends the batch until its outcome is definite or the deadline passes.
    sending: JoinHandle<Outcome>,
}

/// The batch a lane is staging.
struct Staging {
    /// The slice's generation it is staged for.
    generation: u64,
    number: u64,
    exports: Vec<Export>,
    task: JoinHandle<Result<Vec<u8>, String>>,
}

/// One lane's state: see the module documentation.
struct Lane {
    df: Arc<DataFusion>,
    dataset: String,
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
}

async fn run_lane(df: Arc<DataFusion>, dataset: String, lane: usize, stager: Arc<Stager>) {
    let mut state = Lane {
        df,
        dataset,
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
    };
    loop {
        if state.has_room() {
            let exports = state.take_batch();
            if !exports.is_empty() {
                // Exports past this batch's bounds still wait: another lane
                // with room takes them rather than waiting for this one (the
                // wakeups of exports queued together count once).
                if !state.stager.waiting.lock().exports.is_empty() {
                    state.stager.queued.notify_one();
                }
                state.start_staging(exports);
                continue;
            }
        }
        let room = state.has_room();
        let queue = Arc::clone(&state.stager);
        tokio::select! {
            biased;
            outcome = front_outcome(&mut state.in_flight) => state.answer_front(outcome),
            batch = staged_batch(&mut state.staging) => state.sent_staged(batch),
            () = queue.queued.notified(), if room => {}
        }
    }
}

/// A lane's next batch: its `own` exports (of a slice given up) first, then
/// every export waiting in `stager`, in order, up to the bounds (an export is
/// never split, and one alone past them is taken whole). Empty when no export
/// waits.
fn take(stager: &Stager, own: &mut VecDeque<Export>) -> Vec<Export> {
    let mut waiting = stager.waiting.lock();
    let mut exports: Vec<Export> = Vec::new();
    let (mut rows, mut bytes) = (0, 0);
    loop {
        let (export, is_own) = if let Some(export) = own.pop_front() {
            (export, true)
        } else if let Some(export) = waiting.pop_front() {
            (export, false)
        } else {
            break;
        };
        if !exports.is_empty()
            && (rows + export.rows > FLUSH_ROWS || bytes + export.bytes > FLUSH_BYTES)
        {
            // Back where it came from, first.
            if is_own {
                own.push_front(export);
            } else {
                waiting.push_front(export);
            }
            break;
        }
        rows += export.rows;
        bytes += export.bytes;
        exports.push(export);
    }
    exports
}

/// The outcome of the first batch of `in_flight`; never, while none is sent.
async fn front_outcome(in_flight: &mut VecDeque<InFlight>) -> Outcome {
    match in_flight.front_mut() {
        Some(batch) => (&mut batch.sending)
            .await
            .unwrap_or_else(|error| Outcome::Failed(format!("its send stopped: {error}"))),
        None => std::future::pending().await,
    }
}

/// The staged batch, once `staging` ends; never, while none is staging.
async fn staged_batch(staging: &mut Option<Staging>) -> Result<Vec<u8>, String> {
    match staging.as_mut() {
        Some(batch) => (&mut batch.task)
            .await
            .unwrap_or_else(|error| Err(format!("its staging stopped: {error}"))),
        None => std::future::pending().await,
    }
}

impl Lane {
    /// Whether the lane may stage another batch: one at a time, and at most
    /// [`DEPTH`] staging or sent and not yet answered.
    fn has_room(&self) -> bool {
        self.staging.is_none() && self.in_flight.len() < DEPTH
    }

    fn take_batch(&mut self) -> Vec<Export> {
        take(&self.stager, &mut self.waiting)
    }

    fn slice(&self) -> String {
        slice_name(self.index, self.generation)
    }

    /// Stage `exports` as the slice's next batch, in a task of its own.
    fn start_staging(&mut self, exports: Vec<Export>) {
        let slice = self.slice();
        let number = self.next;
        if number == 1 {
            tracing::debug!(
                "Staging OpenTelemetry log exports of dataset '{}' as slice '{slice}'",
                self.dataset
            );
        }
        let batches: Vec<RecordBatch> = exports
            .iter()
            .flat_map(|export| export.batches.iter().cloned())
            .collect();
        let df = Arc::clone(&self.df);
        let dataset = self.dataset.clone();
        let task = tokio::spawn(async move {
            let data: datafusion::execution::SendableRecordBatchStream =
                Box::pin(RecordBatchStreamAdapter::new(
                    Arc::clone(&LOGS_STORE_SCHEMA),
                    futures::stream::iter(
                        batches
                            .into_iter()
                            .map(Ok::<_, datafusion::error::DataFusionError>),
                    ),
                ));
            staged_ingest::stage(&df, &dataset, data, &slice, number).await
        });
        self.staging = Some(Staging {
            generation: self.generation,
            number,
            exports,
            task,
        });
    }

    /// The batch being staged has been: send it, unless its slice was given
    /// up meanwhile.
    fn sent_staged(&mut self, staged: Result<Vec<u8>, String>) {
        let Some(Staging {
            generation,
            number,
            exports,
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
                answer(exports, &Err(format!("staging its rows failed: {cause}")));
                return;
            }
        };
        self.next = number + 1;
        let slice = self.slice();
        if !self.in_flight.is_empty() && !self.logged_overlap {
            self.logged_overlap = true;
            tracing::debug!(
                "Sending batch {number} of staged slice '{slice}' of dataset '{}' while {} earlier batch(es) of it wait for their commit",
                self.dataset,
                self.in_flight.len()
            );
        }
        let out_of_order = Arc::clone(&self.logged_out_of_order);
        let held = HOLD_SEND.filter(|(held, _)| *held == number);
        let df = Arc::clone(&self.df);
        let dataset = self.dataset.clone();
        let committed = self.committed.subscribe();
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
                StagedBatch {
                    slice,
                    number,
                    encoded: staged,
                },
                RESEND_DEADLINE,
                committed,
                &out_of_order,
            )
            .await
        });
        self.in_flight.push_back(InFlight {
            number,
            exports,
            sending,
        });
    }

    /// The first batch sent and not yet answered has ended with `outcome`:
    /// answer its exports. When it failed, so do the later batches of its
    /// slice, which cannot commit after it, and the lane starts a new slice.
    fn answer_front(&mut self, outcome: Outcome) {
        let Some(InFlight {
            number, exports, ..
        }) = self.in_flight.pop_front()
        else {
            return;
        };
        let cause = match outcome {
            Outcome::Committed => {
                self.committed.send_replace(number);
                answer(exports, &Ok(()));
                return;
            }
            Outcome::Failed(cause) => cause,
        };
        answer(exports, &Err(cause.clone()));
        let slice = self.slice();
        for later in self.in_flight.drain(..) {
            later.sending.abort();
            answer(
                later.exports,
                &Err(format!(
                    "batch {number} of its staged slice '{slice}', before batch {} that carried it, was not committed, so neither was this one. Cause: {cause}",
                    later.number
                )),
            );
        }
        self.generation += 1;
        self.next = 1;
        self.committed = watch::Sender::new(0);
    }
}

/// Answer every export of a batch. An exporter that stopped waiting is told
/// nothing.
fn answer(exports: Vec<Export>, answer: &Result<(), String>) {
    for export in exports {
        let _ = export.stored.send(answer.clone());
    }
}

/// A staged batch: batch `number` of `slice`, encoded for its writer.
struct StagedBatch {
    slice: String,
    number: u64,
    encoded: Vec<u8>,
}

/// Sends the staged `batch` until its outcome is definite
/// or `deadline` passes after the first send, a deadline that bounds each
/// send too; out of order, it is sent again once `committed` reaches its
/// predecessor, or after [`RESEND_PAUSE`].
async fn send_until_definite(
    df: Arc<DataFusion>,
    dataset: String,
    batch: StagedBatch,
    deadline: Duration,
    mut committed: watch::Receiver<u64>,
    logged_out_of_order: &AtomicBool,
) -> Outcome {
    let StagedBatch {
        slice,
        number,
        encoded: staged,
    } = batch;
    let started = tokio::time::Instant::now();
    let deadline = started + deadline;
    let give_up = |cause: String| {
        tracing::warn!(
            "Gave up sending batch {number} of staged slice '{slice}' of dataset '{dataset}' after {}s, so its OpenTelemetry log exports, and those of the slice's later batches, were refused as retryable; the batch may still commit, and a retried export may then be stored twice. Cause: {cause}",
            started.elapsed().as_secs()
        );
        Outcome::Failed(cause)
    };
    let mut resent = false;
    loop {
        // A send may wait on its own (for a local commit's turn, or for a
        // writer's answer): the deadline bounds it, and once the batch may
        // have been sent its outcome is unknown, as a commit already started
        // may still finish.
        let Ok(sent) =
            tokio::time::timeout_at(deadline, staged_ingest::send(&df, &dataset, &staged)).await
        else {
            return give_up(
                "its send was not answered by the deadline, and a commit it started may still finish"
                    .to_string(),
            );
        };
        let cause = match sent {
            Ok(Sent::Committed { .. } | Sent::AlreadyCommitted { .. }) => {
                return Outcome::Committed;
            }
            Ok(Sent::Refused { reason }) => {
                return Outcome::Failed(format!("its writer refused it: {reason}"));
            }
            // Nothing committed: the exports are refused as retryable, and
            // their retry stages the rows again against the dataset as it is.
            Ok(Sent::Conflict { reason }) => {
                return Outcome::Failed(format!(
                    "it conflicts with a change its dataset committed after it was staged: {reason}"
                ));
            }
            Ok(Sent::OutOfOrder { position, reason }) => {
                // An earlier batch of the slice has not committed yet: sent
                // again once the lane learns it has, or after a pause.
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
                    pause.await;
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
                    }
                }
                if tokio::time::Instant::now() >= deadline {
                    return give_up(reason);
                }
                continue;
            }
            Err(
                error @ (staged_ingest::Error::NotSent { .. }
                | staged_ingest::Error::OutcomeUnknown { .. }),
            ) => error.to_string(),
            Err(error) => return Outcome::Failed(error.to_string()),
        };
        if tokio::time::Instant::now() >= deadline {
            return give_up(cause);
        }
        if !resent {
            resent = true;
            tracing::warn!(
                "Sending batch {number} of staged slice '{slice}' of dataset '{dataset}' again until its outcome is known; its OpenTelemetry log exports wait. Cause: {cause}"
            );
        }
        tokio::time::sleep_until(deadline.min(tokio::time::Instant::now() + RESEND_PAUSE)).await;
        if tokio::time::Instant::now() >= deadline {
            return give_up(cause);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::staged_ingest::PUBLISHER_MAX_WAITING_COMMITS;
    use crate::staged_ingest::tests::{instance, quiet_listener};

    /// A stager for [`take`] alone: no lanes.
    fn empty_stager() -> Stager {
        Stager {
            waiting: parking_lot::Mutex::new(Waiting::default()),
            queued: Notify::new(),
            places: Arc::new(Semaphore::new(LANE_QUEUE)),
        }
    }

    /// An export of `rows` rows (and as many bytes), whose answer is dropped.
    fn export(stager: &Stager, rows: usize) -> Export {
        Export {
            batches: Vec::new(),
            rows,
            bytes: rows,
            stored: oneshot::channel().0,
            _place: Arc::clone(&stager.places)
                .try_acquire_owned()
                .expect("a place"),
        }
    }

    /// The rows of each export a take answered.
    fn taken(exports: &[Export]) -> Vec<usize> {
        exports.iter().map(|export| export.rows).collect()
    }

    /// Every export waiting is taken at once, together and in order, and
    /// nothing is left.
    #[test]
    fn exports_waiting_go_together_at_once() {
        let stager = empty_stager();
        let mut own = VecDeque::new();
        assert!(take(&stager, &mut own).is_empty());
        stager.queue(export(&stager, 10));
        stager.queue(export(&stager, 20));
        assert_eq!(taken(&take(&stager, &mut own)), vec![10, 20]);
        assert!(take(&stager, &mut own).is_empty());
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
        assert_eq!(taken(&take(&stager, &mut own)), vec![FLUSH_ROWS - 1]);
        let left = stager.waiting.lock().rows;
        assert_eq!(left, 5);
        assert_eq!(taken(&take(&stager, &mut own)), vec![2, 3]);
        let alone = empty_stager();
        alone.queue(export(&alone, FLUSH_ROWS + 1));
        assert_eq!(
            taken(&take(&alone, &mut VecDeque::new())),
            vec![FLUSH_ROWS + 1]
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
        assert_eq!(taken(&take(&stager, &mut own)), vec![1, 2, 5]);
        let left = stager.waiting.lock().rows;
        assert_eq!((own.len(), left), (0, FLUSH_ROWS));
        let mut own = VecDeque::from([export(&stager, FLUSH_ROWS), export(&stager, 7)]);
        assert_eq!(taken(&take(&stager, &mut own)), vec![FLUSH_ROWS]);
        assert_eq!(
            own.iter().map(|export| export.rows).collect::<Vec<_>>(),
            vec![7]
        );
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
                "ev".to_string(),
                StagedBatch {
                    slice: "s".to_string(),
                    number: 1,
                    encoded: b"declaration".to_vec(),
                },
                SHORT_DEADLINE,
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
            Outcome::Failed(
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
    /// bound on commits kept for the query runtime): while every turn is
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
}
