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
//! dataset's writer from a task of its own. While earlier batches are sent
//! and committed, a lane stages its next one: it keeps up to [`DEPTH`]
//! batches staging or sent and not yet answered, and stages one at a time,
//! in number order.
//!
//! The first lane takes whatever is waiting whenever it has room. The others
//! open with the load: one takes a batch only when what is waiting fills at
//! least half a batch, or when the oldest export waiting has waited
//! [`LATE_AFTER_STAGES`] times as long as the dataset's recent batches took
//! to stage (either way the lanes before it fall behind). A light load is staged by one lane, in batches as large
//! as it allows; a load the open lanes do not keep up with opens another
//! before a half-full batch builds, so its exports do not wait behind them.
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
//!
//! # Prototype: acknowledge once on local disk
//!
//! Not for production; it exists to measure how far acknowledging an export
//! early opens the exporter's loop. With `SPICE_PROBE_DISK_ACK=1` an export is
//! acknowledged once its rows are appended to a local file and fsynced, not
//! once the batch carrying it commits; staging and committing continue in the
//! background. That acknowledgement comes **before the rows are durable in the
//! table**: the file is never read back (there is no recovery from it), so a
//! crash or restart loses every export acknowledged and not yet committed, and
//! an export whose background commit fails is lost too (logged as a warning).
//! The counts of OpenTelemetry records and spans written then count exports
//! acknowledged, not committed: measure committed throughput from the table.
//! Every setting is off unless its environment variable is set; with none
//! set, the staged path behaves as it does without the prototype (it only
//! reads the settings). See [`disk_ack`].

use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, LazyLock};
use std::time::Duration;

use arrow::array::RecordBatch;
use arrow::datatypes::SchemaRef;
use datafusion::common::{ResolvedTableReference, TableReference};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use tokio::sync::{Notify, OwnedSemaphorePermit, Semaphore, oneshot, watch};
use tokio::task::JoinHandle;
use tonic::Status;

use crate::datafusion::DataFusion;
use crate::otlp_datasets::OtlpSignal;
use crate::staged_ingest::{self, Sent};

/// The most lanes a logs dataset opens. Lanes past the first stage only
/// batches at least half full, or exports the open lanes left waiting
/// [`LATE_AFTER_STAGES`] batches' staging time ([`may_take`]), so more lanes
/// stage more rows at once without making batches small. Lanes that each took
/// whatever was waiting would split a steady load into many small batches,
/// whose commit rounds at the writer store fewer rows per second.
const MAX_LANES: usize = 8;

/// How many of the dataset's average batch staging times an export waits
/// before a lane past the first takes it in a batch less than half full. An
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
/// batch is not held. Not a setting.
const HOLD_SEND_ENV: &str = "SPICE_TEST_OTLP_STAGING_HOLD_SEND";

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

/// Stagers by the table they stage for and signal.
type Stagers = HashMap<(ResolvedTableReference, OtlpSignal), Arc<Stager>>;

/// The stagers of this process, by the table they stage for and signal. Each
/// lives as long as the process.
///
/// Keyed by the resolved table, not by how a Spicepod spells it: the slice
/// names of two stagers of one table and signal would repeat each other's,
/// and the publisher would take a new batch for one it already committed.
static STAGERS: LazyLock<parking_lot::Mutex<Stagers>> =
    LazyLock::new(|| parking_lot::Mutex::new(HashMap::new()));

/// Reads the test settings now, so they are logged at startup.
pub(crate) fn check_settings() {
    LazyLock::force(&HOLD_SEND);
    LazyLock::force(&disk_ack::SETTINGS);
    disk_ack::start();
}

/// The prototype that acknowledges an export once it is on local disk (see the
/// module documentation), and the batching settings measured with it. Not for
/// production: an acknowledged export is not yet durable in the table, the
/// file is never read back, and a crash loses every export acknowledged and
/// not yet committed. Each setting is an environment variable read once at
/// startup; with none set, the staged path behaves as it does without them:
///
/// - `SPICE_PROBE_DISK_ACK`: `1` acknowledges an export once its rows are
///   appended to a local file and fsynced, then stages and commits it in the
///   background. Default unset (off): an export is acknowledged once
///   committed.
/// - `SPICE_PROBE_DISK_ACK_DIR`: the directory of the files
///   (`spice-disk-ack-<process id>-<n>.wal`). Default the system temporary
///   directory.
/// - `SPICE_PROBE_DISK_ACK_FILES`: how many files, each with its own writer
///   thread; exports go to them in turn, so their fsyncs overlap. Default 1.
/// - `SPICE_PROBE_DISK_ACK_ROTATE_MB`: a file is truncated to empty once this
///   many MiB have been written to it since it last was. Default 4096.
/// - `SPICE_PROBE_KEPT_EXPORTS`: the exports a stager keeps, waiting or in a
///   batch ([`KEPT_EXPORTS`]); with disk acknowledgement, this bounds the
///   exports acknowledged and not yet committed. Default 2048.
/// - `SPICE_PROBE_MIN_BATCH_ROWS`: a lane takes a batch (of exports waiting,
///   not of its own) only once it holds this many rows (at most
///   [`FLUSH_ROWS`]) or half [`FLUSH_BYTES`], or its oldest export has waited
///   `SPICE_PROBE_LINGER_MS`. Default 0 (no minimum).
/// - `SPICE_PROBE_LINGER_MS`: see `SPICE_PROBE_MIN_BATCH_ROWS`. Default 1000.
mod disk_ack {
    use std::io::Write;
    use std::path::{Path, PathBuf};
    use std::sync::LazyLock;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::mpsc;
    use std::time::Duration;

    use arrow::array::RecordBatch;
    use tokio::sync::{OwnedSemaphorePermit, oneshot};

    pub(super) struct Settings {
        /// `SPICE_PROBE_DISK_ACK=1`.
        pub(super) disk_ack: bool,
        /// `SPICE_PROBE_KEPT_EXPORTS`, when set.
        pub(super) kept_exports: Option<usize>,
        /// `SPICE_PROBE_MIN_BATCH_ROWS`, at most [`super::FLUSH_ROWS`]; 0 when unset.
        pub(super) min_batch_rows: usize,
        /// `SPICE_PROBE_LINGER_MS`.
        pub(super) linger: Duration,
    }

    /// Reads `SPICE_PROBE_<name>` as a count; `None` when unset, and when set
    /// to something else, with a warning.
    fn count(name: &str) -> Option<usize> {
        let var = format!("SPICE_PROBE_{name}");
        let value = std::env::var(&var).ok()?;
        let parsed = value.parse::<usize>().ok();
        if parsed.is_none() {
            tracing::warn!("Ignoring `{var}={value}`: it takes a whole number.");
        }
        parsed
    }

    pub(super) static SETTINGS: LazyLock<Settings> = LazyLock::new(|| {
        let settings = Settings {
            disk_ack: count("DISK_ACK") == Some(1),
            kept_exports: count("KEPT_EXPORTS").filter(|kept| *kept > 0),
            min_batch_rows: count("MIN_BATCH_ROWS").map_or(0, |rows| rows.min(super::FLUSH_ROWS)),
            linger: Duration::from_millis(
                count("LINGER_MS").map_or(1000, |ms| u64::try_from(ms).unwrap_or(u64::MAX)),
            ),
        };
        if settings.disk_ack {
            tracing::warn!(
                "`SPICE_PROBE_DISK_ACK=1`: OpenTelemetry exports to staged datasets are acknowledged once on local disk, before they are committed. A crash loses every export acknowledged and not yet committed. For measurement only; never use it in production."
            );
        }
        if let Some(kept) = settings.kept_exports {
            tracing::warn!("`SPICE_PROBE_KEPT_EXPORTS={kept}`: for measurement only.");
        }
        if settings.min_batch_rows > 0 {
            tracing::warn!(
                "`SPICE_PROBE_MIN_BATCH_ROWS={}` with a linger of {} ms: for measurement only.",
                settings.min_batch_rows,
                settings.linger.as_millis()
            );
        }
        settings
    });

    pub(super) fn enabled() -> bool {
        SETTINGS.disk_ack
    }

    /// An export's rows, its place among the exports its stager keeps (held
    /// until the writer is done with the rows, even if the export is
    /// cancelled meanwhile, so the rows waiting for the writer stay within
    /// that bound), and where to answer with the place once fsynced.
    type Job = (
        Vec<RecordBatch>,
        OwnedSemaphorePermit,
        oneshot::Sender<Result<OwnedSemaphorePermit, String>>,
    );

    /// Starts the writers when `SPICE_PROBE_DISK_ACK=1`, so they start (and
    /// their files open) at startup, not on the first export.
    pub(super) fn start() {
        if enabled() {
            LazyLock::force(&WRITERS);
        }
    }

    /// One writer thread and file per `SPICE_PROBE_DISK_ACK_FILES`.
    static WRITERS: LazyLock<Vec<mpsc::Sender<Job>>> = LazyLock::new(|| {
        let dir = std::env::var("SPICE_PROBE_DISK_ACK_DIR")
            .map_or_else(|_| std::env::temp_dir(), PathBuf::from);
        let rotate = u64::try_from(count("DISK_ACK_ROTATE_MB").unwrap_or(4096))
            .unwrap_or(u64::MAX)
            .saturating_mul(1024 * 1024);
        let files = count("DISK_ACK_FILES").unwrap_or(1).max(1);
        (0..files)
            .map(|index| {
                let (tx, rx) = mpsc::channel::<Job>();
                // Named for this process, so instances sharing the directory
                // never share a file.
                let path = dir.join(format!(
                    "spice-disk-ack-{}-{index}.wal",
                    util::instance_id::process_id().simple()
                ));
                // A writer that does not start drops `rx`, so every export
                // sent to it fails as retryable.
                let spawned = std::thread::Builder::new()
                    .name(format!("disk-ack-{index}"))
                    .spawn(move || run(&rx, &path, rotate));
                if let Err(error) = spawned {
                    tracing::error!("Failed to start disk acknowledgement writer {index}, so exports sent to it fail. Cause: {error}");
                }
                tx
            })
            .collect()
    });
    static NEXT: AtomicUsize = AtomicUsize::new(0);

    /// Appends every job waiting (up to 1024) to the file, fsyncs it, then
    /// answers them; repeats until every sender is gone. A file that has
    /// reached `rotate` bytes is truncated before the next group is written,
    /// so a group's rows are on disk when it is answered.
    fn run(rx: &mpsc::Receiver<Job>, path: &Path, rotate: u64) {
        let opened = std::fs::OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(true)
            .open(path);
        let mut file = match opened {
            Ok(file) => file,
            Err(error) => {
                tracing::error!(
                    "Failed to open disk acknowledgement file '{}', so exports sent to it fail. Cause: {error}",
                    path.display()
                );
                return;
            }
        };
        tracing::info!("Disk acknowledgement writing to '{}'.", path.display());
        let mut written: u64 = 0;
        let mut buffer: Vec<u8> = Vec::new();
        while let Ok(first) = rx.recv() {
            let mut group = vec![first];
            while group.len() < 1024 {
                match rx.try_recv() {
                    Ok(next) => group.push(next),
                    Err(_) => break,
                }
            }
            buffer.clear();
            let mut failed: Option<String> = None;
            if written >= rotate {
                if let Err(error) = file
                    .set_len(0)
                    .and_then(|()| std::io::Seek::rewind(&mut file))
                {
                    failed = Some(format!("failed to truncate the local file: {error}"));
                }
                written = 0;
            }
            for (batches, _, _) in &group {
                if failed.is_some() {
                    break;
                }
                let Some(first) = batches.first() else {
                    continue;
                };
                let encoded =
                    arrow_ipc::writer::StreamWriter::try_new(&mut buffer, &first.schema())
                        .and_then(|mut writer| {
                            for batch in batches {
                                writer.write(batch)?;
                            }
                            writer.finish()
                        });
                if let Err(error) = encoded {
                    failed = Some(format!(
                        "failed to encode its rows for the local file: {error}"
                    ));
                    break;
                }
            }
            if failed.is_none()
                && let Err(error) = file.write_all(&buffer).and_then(|()| file.sync_data())
            {
                failed = Some(format!("failed to write the local file: {error}"));
            }
            written = written.saturating_add(u64::try_from(buffer.len()).unwrap_or(u64::MAX));
            for (_, place, reply) in group {
                // A failed export's place is released here; so is one whose
                // export was cancelled (its answer is not received).
                let _ = reply.send(failed.clone().map_or(Ok(place), Err));
            }
        }
    }

    /// Appends `batches` to a file and waits for the fsync that covers them;
    /// returns `place` once it has.
    pub(super) async fn append(
        batches: Vec<RecordBatch>,
        place: OwnedSemaphorePermit,
    ) -> Result<OwnedSemaphorePermit, String> {
        let stopped = || "its local disk writer stopped".to_string();
        let writers = &*WRITERS;
        let index = NEXT.fetch_add(1, Ordering::Relaxed) % writers.len().max(1);
        let (reply, answer) = oneshot::channel();
        writers
            .get(index)
            .ok_or_else(stopped)?
            .send((batches, place, reply))
            .map_err(|_| stopped())?;
        answer.await.map_err(|_| stopped())?
    }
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
    /// When it was queued.
    arrived: tokio::time::Instant,
}

/// A dataset's lanes, and the exports waiting for them: see the module
/// documentation.
struct Stager {
    /// The name its lanes stage and send batches under.
    name: DatasetName,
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
    /// A moving average of how long the dataset's recent batches took to
    /// stage, in microseconds; 0 before the first.
    stage_micros: AtomicU64,
    /// Whether a wake is pending for the oldest export waiting to linger
    /// (`SPICE_PROBE_MIN_BATCH_ROWS`, [`disk_ack`]).
    linger_wake: AtomicBool,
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
struct DatasetName(Arc<parking_lot::Mutex<String>>);

impl DatasetName {
    fn new(name: &str) -> Self {
        Self(Arc::new(parking_lot::Mutex::new(name.to_string())))
    }

    fn get(&self) -> String {
        self.0.lock().clone()
    }

    fn set(&self, name: &str) {
        let mut current = self.0.lock();
        if *current != name {
            *current = name.to_string();
        }
    }
}

impl std::fmt::Display for DatasetName {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0.lock())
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
/// committed (with `SPICE_PROBE_DISK_ACK=1`, once it is fsynced to a local
/// file: see the module documentation).
///
/// # Errors
///
/// `UNAVAILABLE` when the export was not stored, or may have been stored
/// only by a batch whose outcome stayed unknown (see the module
/// documentation); the exporter retries it.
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
    let rows = batches.iter().map(RecordBatch::num_rows).sum();
    let bytes = batches.iter().map(RecordBatch::get_array_memory_size).sum();
    let (stored, answer) = oneshot::channel();
    let stager = stager(df, &dataset, signal);
    let place = Arc::clone(&stager.places)
        .acquire_owned()
        .await
        .map_err(|_| {
            Status::unavailable(format!(
                "The OpenTelemetry {name} export was not stored in dataset '{dataset}': its stager stopped; retry the export"
            ))
        })?;
    if disk_ack::enabled() {
        // Prototype (see the module documentation): acknowledge once the
        // export is on local disk, and commit it in the background.
        let place = disk_ack::append(batches.clone(), place).await.map_err(|cause| {
            Status::unavailable(format!(
                "The OpenTelemetry {name} export was not stored in dataset '{dataset}'; retry the export. Cause: {cause}"
            ))
        })?;
        stager.queue(Export {
            batches,
            rows,
            bytes,
            stored,
            _place: place,
            arrived: tokio::time::Instant::now(),
        });
        tokio::spawn(async move {
            let cause = match answer.await {
                Ok(Ok(())) => return,
                Ok(Err(cause)) => cause,
                Err(_) => "its stager stopped".to_string(),
            };
            tracing::warn!(
                "An OpenTelemetry {name} export of {rows} rows acknowledged from local disk was not committed to dataset '{dataset}', so its rows are lost (`SPICE_PROBE_DISK_ACK=1`). Cause: {cause}"
            );
        });
        return Ok(());
    }
    stager.queue(Export {
        batches,
        rows,
        bytes,
        stored,
        _place: place,
        arrived: tokio::time::Instant::now(),
    });
    match answer.await {
        Ok(Ok(())) => Ok(()),
        Ok(Err(cause)) => Err(Status::unavailable(format!(
            "The OpenTelemetry {name} export was not stored in dataset '{dataset}'; retry the export. Cause: {cause}"
        ))),
        Err(_) => Err(Status::unavailable(format!(
            "The OpenTelemetry {name} export was not stored in dataset '{dataset}': its stager stopped; retry the export"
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
}

impl Stager {
    /// When [`take`] stops holding back a batch of the exports waiting for
    /// `SPICE_PROBE_MIN_BATCH_ROWS` ([`disk_ack`]); `None` when it does not
    /// hold one back.
    fn linger_until(&self) -> Option<tokio::time::Instant> {
        let min_rows = disk_ack::SETTINGS.min_batch_rows;
        if min_rows == 0 {
            return None;
        }
        let waiting = self.waiting.lock();
        let (_, rows, bytes) = batch_of(waiting.exports.iter());
        if rows >= min_rows || 2 * bytes >= FLUSH_BYTES {
            return None;
        }
        waiting
            .exports
            .front()
            .map(|oldest| oldest.arrived + disk_ack::SETTINGS.linger)
    }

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

/// The stager of `dataset`'s `signal` exports, started on first use. Its lanes
/// run on the ingest runtime, as commits do: staging encodes the rows into data
/// files.
///
/// A dataset has one stager per signal, and its lanes stage and commit a
/// batch only while the dataset stores that signal, so an edit that changes
/// what the dataset stores refuses the exports of the old signal still
/// waiting, as retryable. The lanes name their slices by signal, so two
/// stagers of one dataset never share a slice.
fn stager(df: &Arc<DataFusion>, dataset: &str, signal: OtlpSignal) -> Arc<Stager> {
    let key = (
        crate::datafusion::resolve_table_reference(TableReference::from(dataset)),
        signal,
    );
    let mut stagers = STAGERS.lock();
    if let Some(stager) = stagers.get(&key) {
        stager.name.set(dataset);
        return Arc::clone(stager);
    }
    let runtime = df.ingest_runtime();
    let stager = Arc::new(Stager {
        name: DatasetName::new(dataset),
        waiting: parking_lot::Mutex::new(Waiting::default()),
        changed: Notify::new(),
        places: Arc::new(Semaphore::new(
            disk_ack::SETTINGS.kept_exports.unwrap_or(KEPT_EXPORTS),
        )),
        turns: Arc::new(Semaphore::new(IN_FLIGHT)),
        stage_micros: AtomicU64::new(0),
        linger_wake: AtomicBool::new(false),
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

/// The name of a lane's slice: this process's, never reused by another run
/// of the instance, whose batches would otherwise be taken for ones already
/// committed.
fn slice_name(signal: OtlpSignal, lane: usize, generation: u64) -> String {
    format!(
        "otlp-{}-{}-{}-{lane}-{generation}",
        util::instance_id::instance_id(),
        util::instance_id::process_id().simple(),
        signal.name()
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

async fn run_lane(
    df: Arc<DataFusion>,
    dataset: DatasetName,
    signal: OtlpSignal,
    lane: usize,
    stager: Arc<Stager>,
) {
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
        let late_at = if room {
            late_wake(&state.stager, state.index)
        } else {
            None
        };
        tokio::select! {
            biased;
            outcome = front_outcome(&mut state.in_flight) => state.answer_front(outcome),
            batch = staged_batch(&mut state.staging) => state.sent_staged(batch),
            () = changed.as_mut(), if room => {}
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
    let late_at = stager.late_at()?;
    // A lane that [`take`] holds back for `SPICE_PROBE_MIN_BATCH_ROWS` looks
    // again once the oldest export has lingered, not at once.
    Some(
        stager
            .linger_until()
            .map_or(late_at, |until| late_at.max(until)),
    )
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
/// first lane any, and the others one at least half full, by rows or by
/// bytes, or one whose oldest export is `overdue`: it has waited
/// [`LATE_AFTER_STAGES`] batches' staging time, so the lanes open are not
/// keeping up and a lane
/// more opens with the load before a half-full batch builds. While exports
/// are at most half a batch each, a batch that stops at a bound is more than
/// half full.
fn may_take(lane: usize, own: bool, overdue: bool, rows: usize, bytes: usize) -> bool {
    own || lane == 0 || overdue || 2 * rows >= FLUSH_ROWS || 2 * bytes >= FLUSH_BYTES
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
    let late_after = stager.late_after();
    let mut waiting = stager.waiting.lock();
    let overdue = late_after.is_some_and(|after| {
        waiting
            .exports
            .front()
            .is_some_and(|oldest| oldest.arrived.elapsed() >= after)
    });
    let (count, rows, bytes) = batch_of(own.iter().chain(waiting.exports.iter()));
    if count == 0 || !may_take(lane, !own.is_empty(), overdue, rows, bytes) {
        return None;
    }
    let min_rows = disk_ack::SETTINGS.min_batch_rows;
    if min_rows > 0 && own.is_empty() && rows < min_rows && 2 * bytes < FLUSH_BYTES {
        // Prototype (`SPICE_PROBE_MIN_BATCH_ROWS`): wait for more rows until
        // the oldest export waiting has lingered.
        let linger = disk_ack::SETTINGS.linger;
        let lingers_until = waiting
            .exports
            .front()
            .map(|oldest| oldest.arrived + linger);
        if let Some(until) = lingers_until
            && tokio::time::Instant::now() < until
        {
            // Wake the lanes once it has, so a last partial batch is taken
            // even if nothing else arrives. One wake pending at a time: the
            // oldest export waiting is only ever replaced by a younger one,
            // so a pending wake is never later than the next one needed.
            if !stager.linger_wake.swap(true, Ordering::AcqRel) {
                let stager = Arc::clone(stager);
                tokio::spawn(async move {
                    tokio::time::sleep_until(until).await;
                    stager.linger_wake.store(false, Ordering::Release);
                    stager.changed.notify_waiters();
                });
            }
            return None;
        }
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
        slice_name(self.signal, self.index, self.generation)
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
                staged_ingest::stage(&df, &dataset, data, &slice, number, Some(signal)),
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
        let signal = self.signal;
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
                signal,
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

/// How the lanes' log lines name a signal's exports: `log exports`,
/// `metric exports` or `trace exports`.
const fn exports_noun(signal: OtlpSignal) -> &'static str {
    match signal {
        OtlpSignal::Logs => "log exports",
        OtlpSignal::Metrics => "metric exports",
        OtlpSignal::Traces => "trace exports",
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
    dataset: DatasetName,
    signal: OtlpSignal,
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
            "Gave up sending batch {number} of staged slice '{slice}' of dataset '{dataset}' after {}s, so its OpenTelemetry {}, and those of the slice's later batches, were refused as retryable; the batch may still commit, and a retried export may then be stored twice. Cause: {cause}",
            started.elapsed().as_secs(),
            exports_noun(signal)
        );
        Outcome::Failed(cause)
    };
    let mut resent = false;
    loop {
        // A send may wait on its own (for a local commit's turn, or for a
        // writer's answer): the deadline bounds it, and once the batch may
        // have been sent its outcome is unknown, as a commit already started
        // may still finish.
        let Ok(sent) = tokio::time::timeout_at(
            deadline,
            staged_ingest::send(&df, &dataset.get(), &staged, Some(signal)),
        )
        .await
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
                "Sending batch {number} of staged slice '{slice}' of dataset '{dataset}' again until its outcome is known; its OpenTelemetry {} wait. Cause: {cause}",
                exports_noun(signal)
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
            name: DatasetName::new("ev"),
            waiting: parking_lot::Mutex::new(Waiting::default()),
            changed: Notify::new(),
            places: Arc::new(Semaphore::new(KEPT_EXPORTS)),
            turns: Arc::new(Semaphore::new(IN_FLIGHT)),
            stage_micros: AtomicU64::new(0),
            linger_wake: AtomicBool::new(false),
        })
    }

    /// What the first lane takes: the rows of each export, or none.
    fn take_first(stager: &Arc<Stager>, own: &mut VecDeque<Export>) -> Option<Vec<usize>> {
        take(stager, 0, own).map(|(exports, _turn)| taken(&exports))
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
            arrived: tokio::time::Instant::now(),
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
            dataset: DatasetName::new("no_such_dataset"),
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

    /// A lane past the first takes only a batch at least half full, by rows
    /// or by bytes, judged by the exports the batch would take, not by all
    /// that wait: a small export ahead of one too large to join it is left
    /// to the first lane. Its own exports (of a slice given up) it always
    /// takes.
    #[test]
    fn a_lane_past_the_first_takes_only_a_batch_at_least_half_full() {
        let stager = empty_stager();
        let mut own = VecDeque::new();
        let take_second = |own: &mut VecDeque<Export>| {
            take(&stager, 1, own).map(|(exports, _turn)| taken(&exports))
        };
        let half = FLUSH_ROWS / 2;
        stager.queue(export(&stager, half - 1));
        assert_eq!(take_second(&mut own), None);
        assert_eq!(take_first(&stager, &mut own), Some(vec![half - 1]));
        stager.queue(export(&stager, half));
        assert_eq!(take_second(&mut own), Some(vec![half]));

        // More than a batch waits, but the batch would hold one row.
        stager.queue(export(&stager, 1));
        stager.queue(export(&stager, FLUSH_ROWS));
        assert_eq!(take_second(&mut own), None);
        assert_eq!(take_first(&stager, &mut own), Some(vec![1]));
        assert_eq!(take_second(&mut own), Some(vec![FLUSH_ROWS]));

        // Half full by bytes, short of the rows; and the byte analogue of a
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

    /// A lane past the first also takes a batch less than half full once its
    /// oldest export has waited [`LATE_AFTER_STAGES`] average staging times,
    /// and never before a batch has staged (no average yet).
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
                DatasetName::new("ev"),
                OtlpSignal::Logs,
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
}
