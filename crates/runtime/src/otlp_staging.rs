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

//! OTLP log exports stored through staged batches ([`crate::staged_ingest`]),
//! so every instance takes exports the same way, whether or not it writes
//! the logs dataset.
//!
//! Every export to a logs dataset whose acceleration takes staged batches (a
//! keyless, unpartitioned Cayenne file table in the object-native location,
//! with `runtime.params.cayenne_vnext: enabled`) is staged: an instance that
//! writes the dataset commits its own batches, and one that does not sends
//! them to the instance that does. Any other logs dataset, such as one
//! without `cayenne_vnext`, is written directly.
//!
//! Each dataset has up to [`MAX_LANES`] lanes, and its exports wait in one
//! queue. A lane is a slice of its own (named for this process, so a
//! restarted instance never reuses one) whose batches it numbers from 1. It
//! takes every export waiting, up to [`FLUSH_ROWS`] rows and [`FLUSH_BYTES`]
//! bytes, and stages them as one batch, then sends that batch to the
//! dataset's writer from a task of its own. While earlier batches are sent
//! and committed, a lane stages its next one: it keeps up to [`DEPTH`]
//! batches staging or sent and not yet answered, and stages one at a time,
//! in number order.
//!
//! A lane with room takes a batch once it is at least half full, once it
//! cannot grow (the next export waiting does not fit in it), or once its
//! oldest export has waited the lane's linger ([`linger_for`]): [`LINGER`] for
//! the first lane, a quarter of it longer for each lane after. Under load
//! batches fill before a linger ends, and more lanes open as the earlier ones
//! fall behind. A light load is staged by the first lane, in batches of what
//! arrived within its linger, so an export waits at most that long for a lane
//! and its batch is not one export; a later lane takes such a batch only while
//! the lanes before it are busy.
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

/// The most lanes a logs dataset opens. A lane stages a batch under half full
/// only once it has waited the lane's linger, so more lanes stage more rows at
/// once without making batches small. Lanes that each take whatever is waiting
/// make batches so small that a writer's commit rounds take fewer rows per
/// second: with eight such lanes on each of three instances staging to one
/// writer, half as many.
const MAX_LANES: usize = 4;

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
/// batch is not held. Not a setting.
const HOLD_SEND_ENV: &str = "SPICE_TEST_OTLP_STAGING_HOLD_SEND";

/// Enough for a lane to stage its next batch while its earlier ones wait for
/// a writer whose commits are grouped: one in the group being recorded, one
/// queued for the next group, and one more that arrives at the writer before
/// its predecessor and is sent again behind it. The dataset's lanes together
/// keep at most [`IN_FLIGHT`].
const DEPTH: usize = 4;

/// A lane's batch holds at most this many rows, unless one export alone has
/// more.
const FLUSH_ROWS: usize = 131_072;

/// A lane's batch holds at most this many bytes of rows in memory, unless one
/// export alone has more.
const FLUSH_BYTES: usize = 128 * 1024 * 1024;

/// How long an export waits for a batch under half full before the first lane
/// takes it anyway ([`linger_for`]). Each staged batch is a file for
/// compaction to merge, so a lane does not stage whatever single export
/// arrived; an export is answered only once its batch commits, so this adds
/// at most this much to its latency while the first lane has room.
const LINGER: Duration = Duration::from_millis(250);

/// Lane `lane`'s linger: [`LINGER`], and a quarter of it more for each lane
/// before it, so a batch under half full goes to the first lane with room and
/// a light load stays on one slice, and the lanes do not all wake at once.
fn linger_for(lane: usize) -> Duration {
    let quarters = u32::try_from(lane).unwrap_or(u32::MAX);
    LINGER.saturating_add((LINGER / 4).saturating_mul(quarters))
}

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

fn parse_hold_send(value: &str) -> Option<(u64, Duration)> {
    let (number, millis) = value.split_once(':')?;
    Some((
        number.parse().ok()?,
        Duration::from_millis(millis.parse().ok()?),
    ))
}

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
    LazyLock::force(&HOLD_SEND);
}

/// Whether this instance stores `table`'s exports through staged batches:
/// whenever its acceleration commits them
/// ([`staged_ingest::commits_staged_batches`]).
pub(crate) async fn stages(df: &DataFusion, table: &TableReference) -> bool {
    staged_ingest::commits_staged_batches(df, &table.to_string()).await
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
    /// When it was queued: once it has waited a lane's linger ([`linger_for`]),
    /// that lane takes it in a batch however small.
    queued: tokio::time::Instant,
}

/// A dataset's lanes, and the exports waiting for them: see the module
/// documentation.
struct Stager {
    /// Exports waiting for a lane.
    waiting: parking_lot::Mutex<Waiting>,
    /// Wakes every lane waiting, when an export is queued or a batch's
    /// [`Turn`] ends.
    changed: Notify,
    /// One permit per export the stager keeps, waiting or in a batch.
    places: Arc<Semaphore>,
    /// One permit per batch staging or sent and not yet answered
    /// ([`IN_FLIGHT`]).
    turns: Arc<Semaphore>,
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
        queued: tokio::time::Instant::now(),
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
    /// When the oldest export waiting will have waited lane `lane`'s linger.
    fn linger_ends(&self, lane: usize) -> Option<tokio::time::Instant> {
        self.exports
            .front()
            .map(|export| export.queued + linger_for(lane))
    }

    fn pop_front(&mut self) -> Option<Export> {
        let export = self.exports.pop_front()?;
        self.rows -= export.rows;
        self.bytes -= export.bytes;
        Some(export)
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
        self.changed.notify_waiters();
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
        changed: Notify::new(),
        places: Arc::new(Semaphore::new(KEPT_EXPORTS)),
        turns: Arc::new(Semaphore::new(IN_FLIGHT)),
    });
    for lane in 0..MAX_LANES {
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
    _turn: Turn,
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
    task: JoinHandle<Result<Vec<u8>, String>>,
    turn: Turn,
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
    /// When the slice's last batch sent was staged; `None` before its
    /// first. An attempt whose staging failed sends nothing, so it does not
    /// count: the writer sees no commit from it.
    last_staged: Option<tokio::time::Instant>,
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
        last_staged: None,
    };
    loop {
        // Listening before looking, so a change after the look still wakes
        // the lane.
        let stager = Arc::clone(&state.stager);
        let changed = stager.changed.notified();
        tokio::pin!(changed);
        changed.as_mut().enable();
        let room = state.has_room();
        if room && let Some((exports, turn)) = state.take_batch() {
            state.start_staging(exports, turn);
            continue;
        }
        let linger_ends = lane_wakes_at(
            room,
            state.stager.turns.available_permits() > 0,
            state.stager.waiting.lock().linger_ends(state.index),
        );
        tokio::select! {
            biased;
            outcome = front_outcome(&mut state.in_flight) => state.answer_front(outcome),
            batch = staged_batch(&mut state.staging) => state.sent_staged(batch),
            () = changed.as_mut(), if room => {}
            () = sleep_until_some(linger_ends) => {}
        }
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

/// Whether lane `lane` takes a batch of `rows` rows and `bytes` bytes, whose
/// oldest export was queued at `oldest`, now: one with its `own` exports (of a
/// slice given up) always; otherwise one at least half full, by rows or by
/// bytes, one that cannot grow (`closed`: the next export waiting does not fit
/// in it, so waiting would only delay it), or one whose oldest export has
/// waited the lane's linger ([`linger_for`]). No lane stages a small batch
/// while a larger one could still fill.
fn may_take(
    lane: usize,
    own: bool,
    closed: bool,
    rows: usize,
    bytes: usize,
    oldest: tokio::time::Instant,
) -> bool {
    own || closed
        || 2 * rows >= FLUSH_ROWS
        || 2 * bytes >= FLUSH_BYTES
        || oldest.elapsed() >= linger_for(lane)
}

/// When a lane that took no batch wakes on its own, if it has `room`, a turn
/// is free (`turn_free`), and the oldest export waiting ends its linger at
/// `linger_ends`: a batch under half full waits for more exports or for the
/// linger to end, whichever comes first, so no export arriving must not leave
/// it waiting.
///
/// The deadline is kept even once it has passed: the linger may have ended
/// between the lane's look and now, and with a turn free nothing else would
/// wake it. Only without a free turn is there no deadline: the batch then
/// waits for a turn, whose end wakes the lane (`changed`), and a deadline
/// already past would wake it at once, again and again.
fn lane_wakes_at(
    room: bool,
    turn_free: bool,
    linger_ends: Option<tokio::time::Instant>,
) -> Option<tokio::time::Instant> {
    if room && turn_free { linger_ends } else { None }
}

/// Sleeps until `deadline`; never, without one.
async fn sleep_until_some(deadline: Option<tokio::time::Instant>) {
    match deadline {
        Some(deadline) => tokio::time::sleep_until(deadline).await,
        None => std::future::pending().await,
    }
}

/// Lane `lane`'s next batch, with its [`Turn`]: its `own` exports (of a slice
/// given up) first, then those waiting in `stager`, in order, as
/// [`batch_of`] takes them. `None` when no export waits, the lane does not
/// take the batch ([`may_take`]), or every turn is held.
fn take(
    stager: &Arc<Stager>,
    lane: usize,
    own: &mut VecDeque<Export>,
) -> Option<(Vec<Export>, Turn)> {
    let mut waiting = stager.waiting.lock();
    let (count, rows, bytes) = batch_of(own.iter().chain(waiting.exports.iter()));
    let oldest = own
        .front()
        .or_else(|| waiting.exports.front())
        .map(|export| export.queued)?;
    let closed = count < own.len() + waiting.exports.len();
    if count == 0 || !may_take(lane, !own.is_empty(), closed, rows, bytes, oldest) {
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

    fn take_batch(&mut self) -> Option<(Vec<Export>, Turn)> {
        take(&self.stager, self.index, &mut self.waiting)
    }

    fn slice(&self) -> String {
        slice_name(self.index, self.generation)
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

    /// Stage `exports` as the slice's next batch, in a task of its own.
    fn start_staging(&mut self, exports: Vec<Export>, turn: Turn) {
        let now = tokio::time::Instant::now();
        self.roll_idle_slice(now);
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
            tokio::time::timeout(
                STAGE_DEADLINE,
                staged_ingest::stage(&df, &dataset, data, &slice, number),
            )
            .await
            .unwrap_or_else(|_| {
                Err(format!(
                    "staging took longer than {}s",
                    STAGE_DEADLINE.as_secs()
                ))
            })
        });
        self.staging = Some(Staging {
            generation: self.generation,
            number,
            started: now,
            exports,
            task,
            turn,
        });
    }

    /// The batch being staged has been: send it, unless its slice was given
    /// up meanwhile.
    fn sent_staged(&mut self, staged: Result<Vec<u8>, String>) {
        let Some(Staging {
            generation,
            number,
            started,
            exports,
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
                answer(exports, &Err(format!("staging its rows failed: {cause}")));
                return;
            }
        };
        self.next = number + 1;
        self.last_staged = Some(started);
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
            _turn: turn,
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
        self.new_slice();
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
    use futures::FutureExt;

    /// A stager for [`take`] alone: no lanes.
    fn empty_stager() -> Arc<Stager> {
        Arc::new(Stager {
            waiting: parking_lot::Mutex::new(Waiting::default()),
            changed: Notify::new(),
            places: Arc::new(Semaphore::new(KEPT_EXPORTS)),
            turns: Arc::new(Semaphore::new(IN_FLIGHT)),
        })
    }

    /// What a lane takes now: the rows of each export, or none.
    fn take_now(stager: &Arc<Stager>, own: &mut VecDeque<Export>) -> Option<Vec<usize>> {
        take_by(stager, 0, own)
    }

    /// What lane `lane` takes now: the rows of each export, or none.
    fn take_by(
        stager: &Arc<Stager>,
        lane: usize,
        own: &mut VecDeque<Export>,
    ) -> Option<Vec<usize>> {
        take(stager, lane, own).map(|(exports, _turn)| taken(&exports))
    }

    /// An export of `rows` rows (and as many bytes), whose answer is dropped,
    /// queued just now.
    fn fresh_export(stager: &Stager, rows: usize) -> Export {
        Export {
            batches: Vec::new(),
            rows,
            bytes: rows,
            stored: oneshot::channel().0,
            _place: Arc::clone(&stager.places)
                .try_acquire_owned()
                .expect("a place"),
            queued: tokio::time::Instant::now(),
        }
    }

    /// [`fresh_export`], but queued [`LINGER`] ago: a lane takes it in a batch
    /// however small.
    fn export(stager: &Stager, rows: usize) -> Export {
        Export {
            queued: tokio::time::Instant::now()
                .checked_sub(LINGER)
                .expect("the clock is past the linger"),
            ..fresh_export(stager, rows)
        }
    }

    /// The rows of each export a take answered.
    fn taken(exports: &[Export]) -> Vec<usize> {
        exports.iter().map(|export| export.rows).collect()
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
            dataset: "no_such_dataset".to_string(),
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
        let (exports, turn) = lane.take_batch().expect("a batch");
        lane.start_staging(exports, turn);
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
        assert_eq!(take_now(&stager, &mut own), None);
        stager.queue(export(&stager, 10));
        stager.queue(export(&stager, 20));
        assert_eq!(take_now(&stager, &mut own), Some(vec![10, 20]));
        assert_eq!(take_now(&stager, &mut own), None);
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
        assert_eq!(take_now(&stager, &mut own), Some(vec![FLUSH_ROWS - 1]));
        let left = stager.waiting.lock().rows;
        assert_eq!(left, 5);
        assert_eq!(take_now(&stager, &mut own), Some(vec![2, 3]));
        let alone = empty_stager();
        alone.queue(export(&alone, FLUSH_ROWS + 1));
        assert_eq!(
            take_now(&alone, &mut VecDeque::new()),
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
        assert_eq!(take_now(&stager, &mut own), Some(vec![1, 2, 5]));
        let left = stager.waiting.lock().rows;
        assert_eq!((own.len(), left), (0, FLUSH_ROWS));
        let mut own = VecDeque::from([export(&stager, FLUSH_ROWS), export(&stager, 7)]);
        assert_eq!(take_now(&stager, &mut own), Some(vec![FLUSH_ROWS]));
        assert_eq!(
            own.iter().map(|export| export.rows).collect::<Vec<_>>(),
            vec![7]
        );
    }

    /// A lane takes a batch under half full only once its oldest export has
    /// waited the lane's linger; it takes one at least half full, by rows or by
    /// bytes, at once, and one that cannot grow because the next export
    /// waiting does not fit in it. Its own exports (of a slice given up) it
    /// always takes.
    #[test]
    fn a_lane_takes_a_batch_under_half_full_only_once_it_has_waited_the_linger() {
        let half = FLUSH_ROWS / 2;
        let stager = empty_stager();
        let mut own = VecDeque::new();
        stager.queue(fresh_export(&stager, half - 1));
        assert_eq!(take_now(&stager, &mut own), None);
        let stager = empty_stager();
        stager.queue(export(&stager, half - 1));
        assert_eq!(take_now(&stager, &mut own), Some(vec![half - 1]));
        stager.queue(fresh_export(&stager, half));
        assert_eq!(take_now(&stager, &mut own), Some(vec![half]));

        // A one-row batch the next export cannot join: waiting cannot grow it.
        stager.queue(fresh_export(&stager, 1));
        stager.queue(fresh_export(&stager, FLUSH_ROWS));
        assert_eq!(take_now(&stager, &mut own), Some(vec![1]));
        assert_eq!(take_now(&stager, &mut own), Some(vec![FLUSH_ROWS]));

        // Half full by bytes, short of the rows; and the byte analogue of a
        // small batch the next export cannot join.
        let stager = empty_stager();
        let sized = |rows, bytes| Export {
            bytes,
            ..fresh_export(&stager, rows)
        };
        stager.queue(sized(1, FLUSH_BYTES / 2));
        assert_eq!(take_now(&stager, &mut own), Some(vec![1]));
        stager.queue(sized(2, 1));
        stager.queue(sized(3, FLUSH_BYTES));
        assert_eq!(take_now(&stager, &mut own), Some(vec![2]));
        assert_eq!(take_now(&stager, &mut own), Some(vec![3]));

        let stager = empty_stager();
        let mut own = VecDeque::from([fresh_export(&stager, 3)]);
        assert_eq!(take_now(&stager, &mut own), Some(vec![3]));
        assert!(own.is_empty());
    }

    /// Each lane past the first lingers a quarter of [`LINGER`] longer than the
    /// one before it, so a batch under half full goes to the first lane with
    /// room: once the first lane's linger is over, a later lane leaves the
    /// batch to it.
    #[test]
    fn a_later_lane_lingers_longer() {
        assert_eq!(linger_for(0), LINGER);
        assert_eq!(linger_for(1), LINGER + LINGER / 4);
        assert_eq!(linger_for(3), LINGER + 3 * (LINGER / 4));
        let stager = empty_stager();
        let mut own = VecDeque::new();
        stager.queue(export(&stager, 1));
        assert_eq!(take_by(&stager, 1, &mut own), None);
        assert_eq!(take_by(&stager, 0, &mut own), Some(vec![1]));
        let waited = |by: Duration| Export {
            queued: tokio::time::Instant::now()
                .checked_sub(by)
                .expect("the clock is past the linger"),
            ..fresh_export(&stager, 1)
        };
        stager.queue(waited(linger_for(1)));
        assert_eq!(take_by(&stager, 1, &mut own), Some(vec![1]));
    }

    /// A lane waiting with room stages a batch under half full once its linger
    /// is over, with no other export arriving: a light load is not left waiting
    /// for a batch to fill. Drives a real lane, whose staging into a dataset
    /// that does not exist fails and so answers the export.
    #[tokio::test]
    async fn an_idle_lane_stages_a_lone_export_once_its_linger_is_over() {
        let df = Arc::new(
            instance(
                &["--allow-insecure-connections"],
                util::instance_id::instance_id(),
                "http://unused",
            )
            .await,
        );
        tokio::time::pause();
        let stager = empty_stager();
        let lane = tokio::spawn(run_lane(
            df,
            "no_such_dataset".to_string(),
            0,
            Arc::clone(&stager),
        ));
        let (stored, mut answer) = oneshot::channel();
        stager.queue(Export {
            stored,
            ..fresh_export(&stager, 1)
        });
        tokio::time::advance(
            LINGER
                .checked_sub(Duration::from_millis(10))
                .expect("the linger is longer than 10 ms"),
        )
        .await;
        for _ in 0..100 {
            tokio::task::yield_now().await;
        }
        assert!(
            matches!(answer.try_recv(), Err(oneshot::error::TryRecvError::Empty)),
            "the lane waits out its linger before it stages a batch under half full"
        );
        let answered = tokio::time::timeout(NEVER, answer)
            .await
            .expect("the end of the linger wakes the lane, which stages the export")
            .expect("the lane answers the export");
        assert!(
            answered.is_err(),
            "staging into a dataset that does not exist fails: {answered:?}"
        );
        lane.abort();
    }

    /// A lane whose look found the linger not yet over keeps the deadline
    /// even once it has passed, while a turn is free: the linger may end
    /// between the look and the wait, and nothing else wakes an idle lane. A
    /// past deadline it does not keep would leave the last exports waiting for
    /// another to arrive. Without a free turn, or without room, it has none: a
    /// turn's end wakes it, and a past deadline would wake it again and again.
    #[test]
    fn a_lane_keeps_a_passed_linger_deadline_while_a_turn_is_free() {
        let now = tokio::time::Instant::now();
        let passed = now
            .checked_sub(LINGER)
            .expect("the clock is past the linger");
        let ahead = now + LINGER;
        assert_eq!(lane_wakes_at(true, true, Some(passed)), Some(passed));
        assert_eq!(lane_wakes_at(true, true, Some(ahead)), Some(ahead));
        assert_eq!(lane_wakes_at(true, false, Some(passed)), None);
        assert_eq!(lane_wakes_at(true, false, Some(ahead)), None);
        assert_eq!(lane_wakes_at(false, true, Some(passed)), None);
        assert_eq!(lane_wakes_at(true, true, None), None);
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
        assert_eq!(take_now(&stager, &mut own), None);

        let changed = stager.changed.notified();
        tokio::pin!(changed);
        changed.as_mut().enable();
        assert!(changed.as_mut().now_or_never().is_none());
        drop(turns.pop());
        assert!(
            changed.as_mut().now_or_never().is_some(),
            "the end of a turn wakes the lanes waiting"
        );
        assert_eq!(take_now(&stager, &mut own), Some(vec![FLUSH_ROWS]));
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
