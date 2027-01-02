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

//! Tiered merge-tree compaction picker and background scheduler.
//!
//! Steady streaming ingestion produces many small Vortex files in the current
//! snapshot directory: each inline-memtable checkpoint emits one ~8 MB file,
//! and each non-inline write emits at least one Vortex file. Read fan-out and
//! object-store listing cost both grow linearly with file count.
//!
//! The picker buckets files by size into tiers — small, mid, large — and emits
//! a [`CompactionCandidate`] when a tier has enough files whose combined size is
//! worth a rewrite: Small first, unless Mid holds more files. The warm-tier runner (in
//! [`crate::provider::table`]) rewrites **only** `candidate.paths` for
//! key-delete / append-only tables with no protected snapshots, and carries
//! unpicked settled files into the new snapshot via hardlink (local FS) or copy
//! (S3 / cross-device) — warm subset compaction. Position-delete tables, tables
//! with configured `sort_columns`, and tables carrying protected snapshots (which
//! the rewrite has to fold) still full-rewrite the current snapshot. The rewrite
//! goes through
//! `write_to_snapshot`, which honors `target_partitions` and the configured
//! target file size, so a pass typically produces one or a small number of
//! consolidated Vortex files for the picked tier.
//!
//! The module also owns [`BackgroundCompactor`], a per-table tokio task that
//! periodically invokes the runner. The task is `Semaphore`-gated so a fleet of
//! tables can't overwhelm the writer pool.

use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, LazyLock, Weak};
use std::time::{Duration, Instant};

use datafusion_execution::runtime_env::RuntimeEnv;
use parking_lot::{Mutex, RwLock};
use tokio::runtime::Handle;
use tokio::sync::{Notify, Semaphore};
use tokio::task::JoinHandle;

/// Process-wide handle to the dedicated compaction runtime, injected once at
/// startup by the binary (see `spiced`'s runtime setup). All Cayenne tables in
/// the process share it.
///
/// Compaction — both the size-tiered protected-snapshot merge and the full
/// snapshot rewrite — is CPU-heavy and runs in the background. Isolating it on
/// its own runtime keeps it off the query (compute) and CDC (refresh) runtimes
/// so a rewrite can't steal worker threads from latency-sensitive work. The
/// runtime is created with low thread priority, so compaction soaks up spare
/// cores without starving queries or ingest.
///
/// Replaceable so test binaries that create and drop multiple runtimes in one
/// process do not keep spawning onto a handle from an already-dropped runtime.
/// When unset — unit tests, embedders that don't wire it up, or
/// `dedicated_thread_pool=disabled` — compaction falls back to [`tokio::spawn`]
/// on the ambient runtime, preserving prior behavior.
static COMPACTION_RUNTIME: LazyLock<RwLock<Option<Handle>>> = LazyLock::new(|| RwLock::new(None));

/// Process-wide budget bounding how many Cayenne interval background
/// compactions run at once. Every table in the process draws on it, however it
/// was created.
///
/// Two engines open Cayenne tables — the accelerator, and `CREATE TABLE …
/// PARTITIONED BY` — and a catalog-level table has no narrower owner to charge
/// than the process itself. One budget for both is what holds total compaction
/// concurrency at the CPU budget regardless of the mix: a budget per engine
/// would let a process running both oversubscribe the writer pool by a factor
/// of two, and a budget per table would fan out without any ceiling at all.
///
/// Sized like the other Cayenne maintenance budgets, from
/// [`compaction_budget_permits`]. Post-write compaction
/// (`schedule_post_write_compaction`) is scheduled independently and does not
/// draw on this.
static COMPACTION_BUDGET: LazyLock<Arc<Semaphore>> =
    LazyLock::new(|| Arc::new(Semaphore::new(compaction_budget_permits())));

/// Process-wide budget bounding how many `deletion_mode: auto` tables rewrite
/// themselves whole at once to reclaim deletes
/// (`CpuBudget::cayenne_whole_table_reclaim_permits`). Each table paces its own
/// reclaims, but tables written alike reach their triggers together, and with
/// nothing bounding them across tables 20 rewrote at once on eight cores and
/// stalled queries. Separate from [`COMPACTION_BUDGET`], which a background pass
/// already holds when it reaches a reclaim, and from the encode budget, which
/// writers draw on.
static WHOLE_TABLE_RECLAIM_BUDGET: LazyLock<Arc<Semaphore>> = LazyLock::new(|| {
    Arc::new(Semaphore::new(
        cpu_budget::cpu_budget().cayenne_whole_table_reclaim_permits(),
    ))
});

/// One seq-prefix bake at a time in the process.
///
/// A bake re-encodes a table's settled protected prefix — hundreds of megabytes
/// and tens of seconds on a large table — and tables written alike reach their
/// bake triggers together: two overlapping bakes measured 30 and 52 s while
/// ingest halved and query P99 rose five-fold. The next table's bake runs on a
/// later compaction tick instead. Separate from [`COMPACTION_BUDGET`], which a
/// background pass already holds when it reaches the bake.
static BAKE_BUDGET: LazyLock<Arc<Semaphore>> = LazyLock::new(|| Arc::new(Semaphore::new(1)));

/// The process-wide budget a seq-prefix bake draws on. See [`BAKE_BUDGET`].
#[must_use]
pub(crate) fn bake_budget() -> Arc<Semaphore> {
    Arc::clone(&BAKE_BUDGET)
}

/// The process-wide budget an `auto` table's whole-table reclaim draws on. See
/// [`WHOLE_TABLE_RECLAIM_BUDGET`].
#[must_use]
pub(crate) fn whole_table_reclaim_budget() -> Arc<Semaphore> {
    Arc::clone(&WHOLE_TABLE_RECLAIM_BUDGET)
}

tokio::task_local! {
    /// Set while a background compaction pass holds a permit from its compaction
    /// budget ([`BackgroundCompactor`]). A whole-table reclaim in such a pass that
    /// finds no reclaim permit free declines rather than wait: waiting, it would hold
    /// a compaction permit that other tables' background compaction needs.
    static BACKGROUND_PASS_HOLDS_COMPACTION_PERMIT: ();
}

/// Run `pass` as a background compaction pass that holds a compaction permit
/// (see [`BACKGROUND_PASS_HOLDS_COMPACTION_PERMIT`]).
pub(crate) async fn run_holding_compaction_permit<F: Future>(pass: F) -> F::Output {
    BACKGROUND_PASS_HOLDS_COMPACTION_PERMIT
        .scope((), pass)
        .await
}

tokio::task_local! {
    /// Set inside [`run_noting_declines_for_a_writer`] by a protected-snapshot
    /// subset pass that declined because a writer held `write_lock`
    /// ([`note_declined_for_a_writer`]). Scoped to one trigger run, so a decline
    /// by another pass of the same table (the periodic compactor's) is not read
    /// as this run's.
    static DECLINED_FOR_A_WRITER: std::cell::Cell<bool>;
}

/// Run `pass`, returning its output and whether a protected-snapshot subset pass
/// inside it declined because a writer held `write_lock`.
pub(crate) async fn run_noting_declines_for_a_writer<F: Future>(pass: F) -> (F::Output, bool) {
    DECLINED_FOR_A_WRITER
        .scope(std::cell::Cell::new(false), async move {
            let output = pass.await;
            (output, DECLINED_FOR_A_WRITER.with(std::cell::Cell::get))
        })
        .await
}

/// Record, for an enclosing [`run_noting_declines_for_a_writer`], that a
/// protected-snapshot subset pass declined because a writer held `write_lock`.
/// Outside one it records nothing.
pub(crate) fn note_declined_for_a_writer() {
    let _ = DECLINED_FOR_A_WRITER.try_with(|declined| declined.set(true));
}

/// Whether the running pass is a background compaction pass holding a compaction
/// permit (see [`BACKGROUND_PASS_HOLDS_COMPACTION_PERMIT`]).
pub(crate) fn holds_compaction_permit() -> bool {
    BACKGROUND_PASS_HOLDS_COMPACTION_PERMIT
        .try_with(|()| ())
        .is_ok()
}

static COMPACTION_SHUTTING_DOWN: AtomicBool = AtomicBool::new(false);
static IN_FLIGHT_COMPACTION_PASSES: LazyLock<CompactionPassTracker> =
    LazyLock::new(CompactionPassTracker::default);

#[derive(Default)]
struct CompactionPassTracker {
    count: AtomicUsize,
    notify: Notify,
}

impl CompactionPassTracker {
    fn start(&self) -> CompactionPassGuard<'_> {
        self.count.fetch_add(1, Ordering::AcqRel);
        CompactionPassGuard { tracker: self }
    }

    fn finish(&self) {
        if self.count.fetch_sub(1, Ordering::AcqRel) == 1 {
            self.notify.notify_waiters();
        }
    }

    fn in_flight(&self) -> usize {
        self.count.load(Ordering::Acquire)
    }

    async fn drain(&self, timeout: Duration) -> bool {
        let deadline = Instant::now() + timeout;
        loop {
            if self.in_flight() == 0 {
                return true;
            }

            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return self.in_flight() == 0;
            }

            let notified = self.notify.notified();
            tokio::pin!(notified);
            // Register before the second count check so a pass that finishes
            // after the first check cannot notify between `in_flight()` and the
            // await setup, which would otherwise sleep until the timeout.
            notified.as_mut().enable();
            if self.in_flight() == 0 {
                return true;
            }

            if tokio::time::timeout(remaining, notified).await.is_err() {
                return self.in_flight() == 0;
            }
        }
    }
}

/// RAII marker for one active Cayenne maintenance pass that may be inside a
/// Vortex read/write pipeline on the compaction runtime.
pub(crate) struct CompactionPassGuard<'a> {
    tracker: &'a CompactionPassTracker,
}

impl Drop for CompactionPassGuard<'_> {
    fn drop(&mut self) {
        self.tracker.finish();
    }
}

/// Mark a Vortex-producing Cayenne maintenance pass as active unless compaction
/// shutdown has already begun.
///
/// The background schedulers themselves are long-lived sleep loops; tracking
/// those tasks would make shutdown wait forever. Track only the bounded pass
/// bodies (subset/full compaction, mem-tier checkpoint, cold promotion) so
/// runtime shutdown can avoid dropping Vortex CPU tasks while they are still
/// being awaited.
pub(crate) fn try_track_compaction_pass() -> Option<CompactionPassGuard<'static>> {
    let guard = IN_FLIGHT_COMPACTION_PASSES.start();
    if COMPACTION_SHUTTING_DOWN.load(Ordering::Acquire) {
        drop(guard);
        None
    } else {
        Some(guard)
    }
}

/// The process-wide compaction budget every Cayenne table's interval
/// background compactor draws on. See [`COMPACTION_BUDGET`].
#[must_use]
pub fn compaction_budget() -> Arc<Semaphore> {
    Arc::clone(&COMPACTION_BUDGET)
}

/// Permits in the process-wide compaction budget — its ceiling, which the
/// semaphore itself cannot report (it only exposes *available* permits).
#[must_use]
pub fn compaction_budget_permits() -> usize {
    cpu_budget::cpu_budget().cayenne_compaction_permits()
}

/// Prevent new Cayenne compaction-runtime maintenance passes from starting.
/// Existing pass guards remain counted and can be drained via
/// [`drain_compaction_tasks`].
pub fn begin_compaction_shutdown() {
    COMPACTION_SHUTTING_DOWN.store(true, Ordering::Release);
}

/// Allow Cayenne compaction-runtime maintenance passes to start again.
///
/// Runtime construction calls this so tests or embedded runtimes that create a
/// fresh runtime after shutting down a prior one do not inherit stale global
/// shutdown state. Normal `spiced` startup also resets via
/// [`set_compaction_runtime_handle`].
pub fn reset_compaction_shutdown() {
    COMPACTION_SHUTTING_DOWN.store(false, Ordering::Release);
}

/// Inject the dedicated compaction runtime handle. Called once at process
/// startup. Later calls replace the previous handle so tests that create a new
/// runtime after dropping an old one do not retain stale global state.
pub fn set_compaction_runtime_handle(handle: Handle) {
    reset_compaction_shutdown();
    let mut guard = COMPACTION_RUNTIME.write();
    if guard.is_some() {
        tracing::debug!(
            target: "cayenne::compaction",
            "Replacing compaction runtime handle"
        );
    }
    *guard = Some(handle);
}

/// Spawn a compaction task onto the dedicated compaction runtime if one has
/// been injected, otherwise onto the ambient runtime via [`tokio::spawn`].
///
/// Returns the [`JoinHandle`] so callers can abort the task (e.g. the
/// background compactor aborts on drop). [`JoinHandle::abort`] works across
/// runtimes, so storing and aborting the handle is valid regardless of which
/// runtime the task landed on.
pub(crate) fn spawn_compaction<F>(future: F) -> JoinHandle<F::Output>
where
    F: Future + Send + 'static,
    F::Output: Send + 'static,
{
    let handle = COMPACTION_RUNTIME.read().clone();
    spawn_on(handle.as_ref(), future)
}

/// [`spawn_compaction`] for a pass that may be asked for outside any runtime, as
/// from a destructor: with no dedicated compaction runtime and no current
/// runtime it spawns on `fallback`, and with none of them it drops `future`
/// unrun and returns `None` rather than panicking.
///
/// Only a multi-thread `fallback` is used. Its workers run the pass with no
/// thread driving the runtime, whereas a current-thread runtime runs a task only
/// while a thread is inside its `block_on`. The runtime a table was opened on may
/// be idle, its `block_on` returned and nothing driving it, so a pass spawned
/// there would wait unpolled, keeping the write-driven task claimed and every
/// drain of the table waiting for it.
pub(crate) fn try_spawn_compaction<F>(
    fallback: Option<&Handle>,
    future: F,
) -> Option<JoinHandle<F::Output>>
where
    F: Future + Send + 'static,
    F::Output: Send + 'static,
{
    Some(compaction_spawn_runtime(fallback)?.spawn(future))
}

/// The runtime [`try_spawn_compaction`] spawns on with this `fallback`, or
/// `None` when it would skip the pass.
pub(crate) fn compaction_spawn_runtime(fallback: Option<&Handle>) -> Option<Handle> {
    COMPACTION_RUNTIME
        .read()
        .clone()
        .or_else(|| Handle::try_current().ok())
        .or_else(|| {
            fallback
                .filter(|runtime| {
                    matches!(
                        runtime.runtime_flavor(),
                        tokio::runtime::RuntimeFlavor::MultiThread
                    )
                })
                .cloned()
        })
}

/// Wait for active Vortex-producing Cayenne maintenance passes to finish.
///
/// Runtime shutdown uses this before the dedicated compaction Tokio runtime is
/// dropped. That gives in-flight Vortex writes a bounded chance to drain
/// naturally; otherwise Tokio can drop the runtime underneath pending Vortex
/// `Task`s, which can panic in `vortex-io`.
pub async fn drain_compaction_tasks(timeout: Duration) -> bool {
    IN_FLIGHT_COMPACTION_PASSES.drain(timeout).await
}

/// Number of Vortex-producing Cayenne maintenance passes currently in flight.
#[must_use]
pub fn in_flight_compaction_tasks() -> usize {
    IN_FLIGHT_COMPACTION_PASSES.in_flight()
}

/// Spawn `future` on `handle` if provided, otherwise on the ambient runtime via
/// [`tokio::spawn`]. Extracted from [`spawn_compaction`] so the routing decision
/// is unit-testable with a local handle, without setting the process-global
/// [`COMPACTION_RUNTIME`] (which would pollute sibling tests in the binary).
fn spawn_on<F>(handle: Option<&Handle>, future: F) -> JoinHandle<F::Output>
where
    F: Future + Send + 'static,
    F::Output: Send + 'static,
{
    match handle {
        Some(handle) => handle.spawn(future),
        None => tokio::spawn(future),
    }
}

/// Process-wide dedicated compaction memory environment, injected once at
/// startup by the binary when Cayenne acceleration is configured (and dedicated
/// thread pools are enabled).
///
/// Carries a [`RuntimeEnv`] whose memory pool is a separate budget carved from
/// `runtime.query.memory_limit` (sized in the runtime's `DataFusion` builder)
/// while sharing the query environment's object-store registry — so compaction
/// reads and writes the same stores but accounts its working memory against an
/// isolated, bounded pool that cannot starve queries.
///
/// Replaceable for the same reason as [`COMPACTION_RUNTIME`]: integration tests
/// can create multiple runtime environments in one process.
///
/// When unset (no Cayenne, dedicated pools disabled, unit tests, other
/// embedders) compaction falls back to the shared query environment via
/// [`super::context::CayenneContext::runtime_env`], preserving prior behavior.
static COMPACTION_RUNTIME_ENV: LazyLock<RwLock<Option<Arc<RuntimeEnv>>>> =
    LazyLock::new(|| RwLock::new(None));

/// Inject the dedicated compaction memory environment. Called once at process
/// startup. Later calls replace the previous environment so tests do not retain
/// stale global state.
pub fn set_compaction_runtime_env(env: Arc<RuntimeEnv>) {
    let mut guard = COMPACTION_RUNTIME_ENV.write();
    if guard.is_some() {
        tracing::debug!(
            target: "cayenne::compaction",
            "Replacing compaction runtime env"
        );
    }
    *guard = Some(env);
}

/// The dedicated compaction memory environment, if one was injected.
pub(crate) fn compaction_runtime_env() -> Option<Arc<RuntimeEnv>> {
    COMPACTION_RUNTIME_ENV.read().clone()
}

static WIDE_LAST_MERGE: LazyLock<bool> = LazyLock::new(|| {
    !cfg!(test) && std::env::var("SPICED_TEST_WIDE_LAST_MERGE").as_deref() != Ok("0")
});

/// Tier thresholds derived from `target_vortex_file_size_mb`.
///
/// `small_max_bytes` = `target_vortex_file_size_bytes` / 4 — anything below
///   counts as "small" and is eligible for L0 → L1 compaction.
/// `mid_max_bytes` = `target_vortex_file_size_bytes` / 2 — anything below counts
///   as "mid" and is eligible for L1 → L2 compaction.
/// `target_file_size` = `target_vortex_file_size_bytes` — the bytes the Mid tier
///   must hold before it merges.
///
/// Files at or above `mid_max_bytes` are settled. The writer closes a file near
/// the target, most often below it, so a full file is usually at least half the
/// target and a merge of such files would only rewrite them into as many files
/// again.
///
/// With wide last merges, the Mid tier waits for four targets per partition
/// and settles files at three quarters of the target to narrow their key ranges.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct CompactionTiers {
    pub small_max_bytes: u64,
    pub mid_max_bytes: u64,
    pub target_file_size: u64,
    pub wide_last_merge: bool,
}

impl CompactionTiers {
    #[must_use]
    pub(crate) fn from_target_file_size_bytes(target_file_size_bytes: u64) -> Self {
        Self::with_wide_last_merge(target_file_size_bytes, *WIDE_LAST_MERGE)
    }

    pub(crate) fn with_wide_last_merge(target_file_size_bytes: u64, wide_last_merge: bool) -> Self {
        let half = target_file_size_bytes / 2;
        Self {
            small_max_bytes: target_file_size_bytes / 4,
            mid_max_bytes: if wide_last_merge {
                target_file_size_bytes - target_file_size_bytes.div_ceil(4)
            } else {
                half
            },
            target_file_size: target_file_size_bytes,
            wide_last_merge,
        }
    }

    pub(crate) fn max_groups(self, tier: Tier, available: usize) -> usize {
        if self.wide_last_merge && tier == Tier::Mid {
            1
        } else {
            available
        }
    }

    fn mid_threshold(self) -> u64 {
        if self.wide_last_merge {
            self.merge_bytes()
        } else {
            self.target_file_size
        }
    }

    // A pick limited by memory or the requesting instance may not fill every cut.
    pub(crate) fn last_merge_files(self, bytes: u64) -> u64 {
        let near_target = bytes.div_ceil(self.target_file_size.max(1));
        near_target.min(bytes / self.mid_max_bytes.max(1)).max(1)
    }

    /// Files below this size, a sixteenth of the Small tier's bound (4 MiB at
    /// the default 256 MiB target), cost little to rewrite: a Small-tier merge
    /// takes them whatever else it merges ([`mergeable_files_of_key`]).
    #[must_use]
    pub(crate) const fn tiny_max_bytes(&self) -> u64 {
        self.small_max_bytes / 16
    }

    /// The bytes one pass merges at most, in the Mid tier ([`mid_merge_len`])
    /// and past the picker's candidate on an append-only table
    /// ([`extend_candidate_to_bytes`]): four target files, 1 GiB at the default
    /// 256 MiB target file size.
    ///
    /// What a pass costs grows with the bytes it rewrites: the time it holds
    /// the table's one compaction pass, during which no other file of the
    /// table merges, and the memory of what it builds for its output (a
    /// secondary index holds an entry for every row it writes). A tier's file
    /// count does not bound either: a busy table whose Small tier qualifies
    /// again by the end of every pass reaches its Mid tier with many files in
    /// it. Four target files still let a pass take hundreds of small files, so
    /// a bulk load's backlog drains in few passes.
    #[must_use]
    pub(crate) const fn merge_bytes(&self) -> u64 {
        self.target_file_size.saturating_mul(4)
    }
}

/// Past [`CompactionTiers::tiny_max_bytes`], a file joins a Small-tier merge
/// only when it holds at most this many times the bytes of the other files
/// merged with it, or when the merge leaves the tier ([`small_merge_len`]).
const SMALL_MERGE_MAX_SIZE_RATIO: u64 = 2;

/// How many of `files`, Small-tier files sorted smallest first, one merge takes:
/// all of them, less the largest for as long as it is not tiny
/// ([`CompactionTiers::tiny_max_bytes`]), holds more than
/// [`SMALL_MERGE_MAX_SIZE_RATIO`] times the bytes of the files before it, and
/// would leave the merge's output in the tier.
///
/// A merge output stays in the Small tier until it reaches the tier's bound.
/// Merged again with every few new files, it would be rewritten each time for a
/// gain much smaller than itself. Under this rule a merge's output either leaves
/// the tier or holds at least half again the bytes of each file past the tiny
/// bound it takes, so each of those bytes is rewritten a bounded number of times
/// before it leaves the tier. Files below the tiny bound are rewritten as often
/// as the trigger merges them.
///
/// A key that takes no more writes, such as a closed hour, keeps the files this
/// leaves out: fewer than one Small file's worth of bytes, in files that each
/// hold more than twice the bytes of the smaller ones, so a few files per key.
///
/// A prefix can break the rule, so the picker checks it again after applying
/// the file and byte limits. A narrow pick can fall back to the smallest files
/// when no window passes the check (see [`small_merge_window`]).
fn small_merge_len<P>(files: &[FileEntry<P>], tiers: &CompactionTiers) -> usize {
    let mut before = files
        .iter()
        .fold(0_u64, |bytes, entry| bytes.saturating_add(entry.size_bytes));
    let mut len = files.len();
    while let Some(largest) = len.checked_sub(1).map(|last| files[last].size_bytes) {
        before = before.saturating_sub(largest);
        if largest < tiers.tiny_max_bytes()
            || largest <= before.saturating_mul(SMALL_MERGE_MAX_SIZE_RATIO)
            || before.saturating_add(largest) >= tiers.small_max_bytes
        {
            break;
        }
        len -= 1;
    }
    len
}

/// Keep, smallest first, the files of one key's `tier` that one merge takes:
/// every Mid file, or the Small files [`small_merge_len`] allows. Empty when
/// fewer than two remain.
fn key_merge_files<P>(files: &mut Vec<FileEntry<P>>, tier: Tier, tiers: &CompactionTiers) {
    files.sort_by_key(|entry| entry.size_bytes);
    if tier == Tier::Small {
        files.truncate(small_merge_len(files, tiers));
    }
    if files.len() < 2 {
        files.clear();
    }
}

/// The Small-tier files of `files` one pick merges: sorted by size, the first
/// window of at most `max_files` consecutive files, smallest first, whose files
/// one merge takes ([`small_merge_len`]) number two or more. A window starts
/// past the smallest file only when the files from it hold no such merge.
///
/// A window of five or more Small files always keeps two: the fifth of five
/// files that each hold more than twice the bytes of the smaller ones would be
/// past the Small bound. So only a pick of four files or fewer can find no
/// window, and then its smallest files merge as they are: a tier that
/// qualifies always merges. `None` when `files` holds fewer than two.
fn small_merge_window<'a, P>(
    files: &'a mut [FileEntry<P>],
    max_files: usize,
    tiers: &CompactionTiers,
) -> Option<&'a [FileEntry<P>]> {
    files.sort_unstable_by_key(|entry| entry.size_bytes);
    let window = (0..files.len().saturating_sub(1)).find_map(|start| {
        let end = start.saturating_add(max_files).min(files.len());
        let len = small_merge_len(&files[start..end], tiers);
        (len >= 2).then_some(start..start + len)
    });
    let window = window.unwrap_or(0..max_files.min(files.len()));
    (window.len() >= 2).then(|| &files[window])
}

/// How many of `files`, Mid-tier files sorted smallest first, one merge takes:
/// as many as hold at most [`CompactionTiers::merge_bytes`], and two at least,
/// so a tier that qualifies always merges.
///
/// The files a pick leaves stay in the tier, which the next pass picks from
/// again while it qualifies, so a backlog still drains: in passes of a bounded
/// size, between which the Small tier's files can merge.
fn mid_merge_len<P>(files: &[FileEntry<P>], tiers: &CompactionTiers) -> usize {
    let budget = tiers.merge_bytes();
    let mut total = 0_u64;
    let within = files
        .iter()
        .take_while(|entry| {
            total = total.saturating_add(entry.size_bytes);
            total <= budget
        })
        .count();
    within.max(2).min(files.len())
}

/// The files of one key a small-file pass can merge into fewer: in each tier,
/// those one merge takes ([`key_merge_files`]). A table with no partition key
/// is one key. A file of no tier, or alone in its tier, never merges, and a
/// pass qualifies only from the files that can merge: a key's lone file, or a
/// merge output much larger than the files beside it, would otherwise keep its
/// tier qualified while the pass merges nothing of it.
pub(crate) fn mergeable_files_of_key<P>(
    files: impl IntoIterator<Item = FileEntry<P>>,
    tiers: &CompactionTiers,
) -> Vec<FileEntry<P>> {
    let (mut small, mut mid) = (Vec::new(), Vec::new());
    for entry in files {
        match Tier::classify(entry.size_bytes, tiers) {
            Some(Tier::Small) => small.push(entry),
            Some(Tier::Mid) => mid.push(entry),
            None => {}
        }
    }
    key_merge_files(&mut small, Tier::Small, tiers);
    if tiers.wide_last_merge
        && !mid.is_empty()
        && mid.iter().map(|f| f.size_bytes).sum::<u64>() < tiers.merge_bytes()
    {
        telemetry::cayenne::track_last_merge(telemetry::cayenne::LastMergeOutcome::Waiting);
    }
    key_merge_files(&mut mid, Tier::Mid, tiers);
    small.append(&mut mid);
    small
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) enum Tier {
    Small,
    Mid,
}

impl Tier {
    pub(crate) fn classify(size_bytes: u64, tiers: &CompactionTiers) -> Option<Self> {
        if size_bytes < tiers.small_max_bytes {
            Some(Self::Small)
        } else if size_bytes < tiers.mid_max_bytes {
            Some(Self::Mid)
        } else {
            // Settled — not a compaction candidate.
            None
        }
    }

    #[must_use]
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Small => "small",
            Self::Mid => "mid",
        }
    }
}

#[derive(Debug, Clone)]
pub(crate) struct CompactionPickerConfig {
    /// Minimum number of files in a tier required to consider compaction.
    pub trigger_files: usize,
    /// Maximum number of file paths retained in the candidate for tracing and
    /// selection. When the candidate is a proper subset of the current snapshot
    /// (key-delete, no inferred sort columns, and no protected snapshots unless the
    /// table commits compactions in place) — or any candidate of an append-only
    /// table (no primary key, no position deletes) —
    /// `compact_current_snapshot_small_files` rewrites only those paths and
    /// hard-links the rest; otherwise the runner falls back to a full-snapshot
    /// rewrite.
    pub max_files_per_pick: usize,
    /// Most files one pass merges, whatever else would add files to it: the
    /// picker's window, a partitioned table's keys and an append-only table's
    /// extension each stop here. Unlike `max_files_per_pick` it never decides
    /// whether a tier qualifies, only how many of its files a pass takes, so
    /// lowering it never makes a pass run sooner. Unbounded unless a pass sets
    /// it (a table written in sorted runs, to keep its pass one merge); a
    /// value under two counts as two, so a pick still merges.
    pub max_merge_files: usize,
    /// Tier thresholds derived from `target_vortex_file_size_mb`.
    pub tiers: CompactionTiers,
}

impl CompactionPickerConfig {
    /// How many files a pick takes at most: `max_files_per_pick`, cut to
    /// `max_merge_files` (at least two).
    #[must_use]
    pub(crate) fn pick_files(&self) -> usize {
        self.max_files_per_pick.min(self.max_merge_files.max(2))
    }

    /// Convenience constructor matching the config fields surfaced on
    /// `VortexConfig`.
    #[must_use]
    pub(crate) fn new(
        trigger_files: usize,
        max_files_per_pick: usize,
        target_file_size_bytes: u64,
    ) -> Self {
        Self {
            trigger_files: trigger_files.max(2),
            max_files_per_pick: max_files_per_pick.max(2),
            max_merge_files: usize::MAX,
            tiers: CompactionTiers::from_target_file_size_bytes(target_file_size_bytes),
        }
    }
}

/// How many merge groups a pick of `files` files holding `total` bytes splits
/// into: at most `max_groups`, and few enough that each could hold two files and
/// `min_group_bytes`.
fn merge_group_count(files: usize, total: u128, max_groups: usize, min_group_bytes: u64) -> usize {
    let by_bytes = if min_group_bytes == 0 {
        usize::MAX
    } else {
        usize::try_from(total / u128::from(min_group_bytes)).unwrap_or(usize::MAX)
    };
    max_groups.min(files / 2).min(by_bytes).max(1)
}

/// Splits a pass's picked files, `sizes` in pick order, into the merge groups it
/// encodes side by side: contiguous ranges that together cover every index once.
///
/// At most `max_groups` groups, each at least two files (a group of one merges
/// nothing) and at least `min_group_bytes` (a smaller group's output would land
/// in the tier it merged and qualify again). Group boundaries fall where the
/// running total first reaches each equal share of the bytes, so groups hold
/// about the same bytes; a cut that would leave the groups after it fewer than
/// two files or `min_group_bytes` each is not made, so there may be fewer
/// groups. One range covering every file is the pass as a single merge.
#[must_use]
pub(crate) fn merge_group_ranges(
    sizes: &[u64],
    max_groups: usize,
    min_group_bytes: u64,
) -> Vec<std::ops::Range<usize>> {
    let total: u128 = sizes.iter().map(|size| u128::from(*size)).sum();
    let groups = merge_group_count(sizes.len(), total, max_groups, min_group_bytes);
    if groups == 1 {
        return std::iter::once(0..sizes.len()).collect();
    }
    let mut ranges = Vec::with_capacity(groups);
    let floor = u128::from(min_group_bytes);
    let mut start = 0;
    let mut running: u128 = 0;
    let mut group_bytes: u128 = 0;
    for (index, size) in sizes.iter().enumerate() {
        running += u128::from(*size);
        group_bytes += u128::from(*size);
        let cut = ranges.len() + 1;
        if cut == groups {
            break;
        }
        // The share of the bytes the groups so far should hold, and room for
        // two files and the floor's bytes in each group still to come.
        let share = total * cut as u128 / groups as u128;
        let files_left = sizes.len() - (index + 1);
        let groups_left = groups - cut;
        if index + 1 - start >= 2
            && group_bytes >= floor
            && running >= share
            && files_left >= 2 * groups_left
            && total - running >= floor * groups_left as u128
        {
            ranges.push(start..index + 1);
            start = index + 1;
            group_bytes = 0;
        }
    }
    ranges.push(start..sizes.len());
    ranges
}

/// Splits a partitioned table's picked files, `sizes` in pick order and `keys`
/// their partition keys, into the merge groups it encodes side by side: sets of
/// indices that together cover every index once, each in pick order. A file
/// whose key is `None` may hold rows of any key, so a pick that holds one is
/// one group.
///
/// Its write gives each key in a group its own file, so a key whose files fell
/// in two groups would keep a file from each. So a key goes to one group
/// whole, and the groups hold about the same bytes. Only a key that holds more
/// than one group's share of the bytes is cut, into about as many parts as it
/// has shares, each at least two files and `min_group_bytes`, as
/// [`merge_group_ranges`] cuts a pick, so the key ends with that many files
/// instead of the many it had. At most `max_groups` groups; one group covering
/// every file is the pass as a single merge. A group of whole keys may hold
/// less than `min_group_bytes`: each key's output is its own file, as large as
/// that key's input, however the keys are grouped.
#[must_use]
pub(crate) fn partitioned_merge_groups<K: Eq + std::hash::Hash>(
    keys: &[Option<K>],
    sizes: &[u64],
    max_groups: usize,
    min_group_bytes: u64,
) -> Vec<Vec<usize>> {
    debug_assert_eq!(keys.len(), sizes.len());
    let whole = || std::iter::once((0..sizes.len()).collect()).collect();
    let total: u128 = sizes.iter().map(|size| u128::from(*size)).sum();
    let groups = merge_group_count(sizes.len(), total, max_groups, min_group_bytes);
    if groups <= 1 || keys.len() != sizes.len() || keys.iter().any(Option::is_none) {
        return whole();
    }
    let share = total.div_ceil(groups as u128).max(1);
    // Each key's files, in pick order, keys in the order the pick first names them.
    let mut key_files: Vec<Vec<usize>> = Vec::new();
    let mut slot_of: std::collections::HashMap<&Option<K>, usize> =
        std::collections::HashMap::with_capacity(keys.len());
    for (index, key) in keys.iter().enumerate() {
        let slot = *slot_of.entry(key).or_insert_with(|| {
            key_files.push(Vec::new());
            key_files.len() - 1
        });
        key_files[slot].push(index);
    }
    let bytes_of =
        |files: &[usize]| -> u128 { files.iter().map(|index| u128::from(sizes[*index])).sum() };
    // The units the groups are packed from: whole keys, and the parts of a key
    // larger than a share.
    let mut units: Vec<(u128, Vec<usize>)> = Vec::with_capacity(key_files.len());
    for files in key_files {
        let bytes = bytes_of(&files);
        if bytes > share {
            let parts = usize::try_from(bytes.div_ceil(share)).unwrap_or(usize::MAX);
            let file_sizes: Vec<u64> = files.iter().map(|index| sizes[*index]).collect();
            for range in merge_group_ranges(&file_sizes, parts, min_group_bytes) {
                let part = files[range].to_vec();
                units.push((bytes_of(&part), part));
            }
        } else {
            units.push((bytes, files));
        }
    }
    // Largest unit first, each into the group holding the fewest bytes so far.
    // Ties keep pick order, so the split is the same for the same pick.
    units.sort_by(|(a_bytes, a), (b_bytes, b)| b_bytes.cmp(a_bytes).then(a[0].cmp(&b[0])));
    let mut packed: Vec<(u128, Vec<usize>)> = vec![(0, Vec::new()); groups];
    for (bytes, files) in units {
        if let Some((group_bytes, group)) = packed
            .iter_mut()
            .min_by(|(a, a_files), (b, b_files)| a.cmp(b).then(a_files.len().cmp(&b_files.len())))
        {
            *group_bytes += bytes;
            group.extend(files);
        }
    }
    let mut packed: Vec<Vec<usize>> = packed
        .into_iter()
        .map(|(_, mut group)| {
            group.sort_unstable();
            group
        })
        .filter(|group| !group.is_empty())
        .collect();
    packed.sort_unstable_by_key(|group| group[0]);
    if packed.len() <= 1 {
        return whole();
    }
    packed
}

/// The shortest pause [`CompactionBackoff`] holds a pass for after it runs out of
/// memory, before the spread.
pub(crate) const COMPACTION_FAILURE_BACKOFF_MIN: Duration = Duration::from_secs(1);
/// The longest pause [`CompactionBackoff`] holds a pass for.
pub(crate) const COMPACTION_FAILURE_BACKOFF_MAX: Duration = Duration::from_secs(600);

/// Pauses one of a table's compaction passes after it runs out of memory: its
/// small-file pass or its seq-prefix bake, each with a pause of its own (the caller
/// records only those failures and commits; any `Err` it is given pauses). A pass
/// that fails again each time it runs (a rewrite the memory pool cannot hold) would
/// otherwise run after every write. A paused small-file pass spends no file credit,
/// so the first trigger after the pause runs it. A pass that commits ends the pause
/// and the run of failures; one that declines (a write in flight, the compaction
/// lock held) keeps them.
///
/// The first failure in a row pauses the pass for as long as it ran, and at least
/// [`COMPACTION_FAILURE_BACKOFF_MIN`]: a failure the pass would not meet again a
/// moment later, such as a sort that lost memory to queries, retries soon. Each
/// failure in a row doubles the pause, up to [`COMPACTION_FAILURE_BACKOFF_MAX`], and
/// a pass is never paused for less than it ran, so a pass that holds writers off
/// while it fails leaves them as long to catch up. A failure in a pass that started
/// more than [`COMPACTION_FAILURE_BACKOFF_MAX`] after the last pause ended starts a
/// new run. Each pause is spread by up to a fifth either way
/// ([`failure_pause_spread_permille`]), so tables that fail together do not retry
/// together.
#[derive(Debug, Default)]
pub(crate) struct CompactionBackoff {
    pause: Mutex<Option<FailurePause>>,
}

#[derive(Debug, Clone, Copy)]
struct FailurePause {
    /// When the pause ends.
    until: Instant,
    /// How long it is, spread.
    length: Duration,
    /// How long it is before the spread, which the next failure in a row doubles.
    base: Duration,
}

/// A spread for one failure pause, in thousandths of the pause: from 800 to 1200.
/// Drawn from the standard library's per-process random hash keys, which each
/// new hasher state advances, so it needs no random number crate.
fn failure_pause_spread_permille() -> u32 {
    use std::hash::{BuildHasher, Hasher};
    let [low, high, ..] = std::collections::hash_map::RandomState::new()
        .build_hasher()
        .finish()
        .to_le_bytes();
    800 + u32::from(u16::from_le_bytes([low, high]) % 401)
}

impl CompactionBackoff {
    /// While paused: how long the pause lasts, and how much of it is left.
    pub(crate) fn current_pause(&self) -> Option<(Duration, Duration)> {
        let now = Instant::now();
        self.pause
            .lock()
            .and_then(|pause| (now < pause.until).then(|| (pause.length, pause.until - now)))
    }

    /// [`Self::current_pause`], if a failure recorded at or after `since`
    /// started it.
    pub(crate) fn pause_started_since(&self, since: Instant) -> Option<(Duration, Duration)> {
        let now = Instant::now();
        self.pause.lock().and_then(|pause| {
            let started = pause.until.checked_sub(pause.length)?;
            (now < pause.until && started >= since).then(|| (pause.length, pause.until - now))
        })
    }

    /// Record the outcome of a pass that ran from `started` until now: `Ok(true)`
    /// when it committed.
    pub(crate) fn record<E>(&self, outcome: &Result<bool, E>, started: Instant) {
        self.record_at(
            outcome,
            started,
            Instant::now(),
            failure_pause_spread_permille(),
        );
    }

    /// [`Self::record`] for a pass that ended at `now`, spreading a pause by
    /// `spread_permille` thousandths. Its quiet spell is measured from when it
    /// started, so a pass that ran past the longest pause still counts as the next
    /// failure in a row.
    fn record_at<E>(
        &self,
        outcome: &Result<bool, E>,
        started: Instant,
        now: Instant,
        spread_permille: u32,
    ) {
        let mut pause = self.pause.lock();
        match outcome {
            Ok(true) => *pause = None,
            Ok(false) => {}
            Err(_) => {
                let ran = now.saturating_duration_since(started);
                let base = match *pause {
                    Some(last) if started <= last.until + COMPACTION_FAILURE_BACKOFF_MAX => {
                        last.base.saturating_mul(2)
                    }
                    _ => COMPACTION_FAILURE_BACKOFF_MIN,
                }
                .max(ran)
                .min(COMPACTION_FAILURE_BACKOFF_MAX);
                let length = (base.saturating_mul(spread_permille) / 1000)
                    .max(ran)
                    .min(COMPACTION_FAILURE_BACKOFF_MAX);
                *pause = Some(FailurePause {
                    until: now + length,
                    length,
                    base,
                });
            }
        }
    }

    /// How long the current or last pause was before its spread.
    #[cfg(test)]
    pub(crate) fn last_pause(&self) -> Option<Duration> {
        self.pause.lock().map(|pause| pause.base)
    }

    /// End the current pause now, keeping its length for the next failure.
    #[cfg(test)]
    pub(crate) fn end_pause(&self) {
        if let Some(pause) = self.pause.lock().as_mut() {
            pause.until = Instant::now();
        }
    }

    /// Hold the current pause for an hour from now, so a test's later steps meet
    /// it however long they take.
    #[cfg(test)]
    pub(crate) fn hold_pause(&self) {
        if let Some(pause) = self.pause.lock().as_mut() {
            pause.until = Instant::now() + Duration::from_secs(3_600);
        }
    }
}

#[derive(Debug, Clone)]
pub(crate) struct FileEntry<P> {
    pub path: P,
    pub size_bytes: u64,
}

#[derive(Debug, Clone)]
pub(crate) struct CompactionCandidate<P> {
    pub tier: Tier,
    pub paths: Vec<P>,
    pub total_bytes: u64,
}

/// Pick a compaction candidate from a list of files and their sizes.
///
/// Pure function — no IO. Algorithm:
/// 1. Bucket files into `Small` and `Mid` tiers (anything at/above
///    `mid_max_bytes` is settled).
/// 2. A tier qualifies when `count >= trigger_files` AND its bytes reach that
///    tier's threshold; its candidate is its `max_files_per_pick` smallest files,
///    for Small the first such window one merge takes ([`small_merge_window`]).
/// 3. Small goes first, unless both tiers qualify and Mid holds more files.
///    Otherwise return `None`.
///
/// Picking the smallest files first keeps the candidate focused on the tier
/// with the most file-count pressure. Small merges are the cheapest, but under
/// sustained writes the Small tier can qualify again by the end of every pass;
/// Mid then goes first once its backlog outgrows Small's.
#[must_use]
pub(crate) fn pick_candidates<P: Clone>(
    files: impl IntoIterator<Item = FileEntry<P>>,
    cfg: &CompactionPickerConfig,
) -> Option<CompactionCandidate<P>> {
    let files = files.into_iter();
    // Reserve based on the iterator's size_hint so the buckets do not
    // re-allocate as they grow when the caller knows the total file count.
    let hint = files.size_hint().0;
    let mut small = Vec::with_capacity(hint);
    let mut mid = Vec::with_capacity(hint);

    for entry in files {
        match Tier::classify(entry.size_bytes, &cfg.tiers) {
            Some(Tier::Small) => small.push(entry),
            Some(Tier::Mid) => mid.push(entry),
            None => {}
        }
    }

    let small_files = small.len();
    let small_pick = pick_from_bucket(Tier::Small, &mut small, cfg);
    let mid_pick = pick_from_bucket(Tier::Mid, &mut mid, cfg);
    match (small_pick, mid_pick) {
        (Some(_), Some(mid_pick)) if mid.len() > small_files => Some(mid_pick),
        (small_pick, mid_pick) => small_pick.or(mid_pick),
    }
}

fn pick_from_bucket<P: Clone>(
    tier: Tier,
    bucket: &mut [FileEntry<P>],
    cfg: &CompactionPickerConfig,
) -> Option<CompactionCandidate<P>> {
    if bucket.len() < cfg.trigger_files {
        return None;
    }

    // Threshold check uses the WHOLE tier's bytes.
    //
    // For the Small tier the primary goal (as documented) is to relieve
    // *file-count* pressure (many tiny objects hurt LIST performance, scan
    // overhead, and S3 costs). We therefore trigger on count (`>= trigger_files`)
    // as long as the tier has accumulated at least one "full small file" worth
    // of data (`>= small_max_bytes`). This is much more responsive to file
    // count than requiring `small_max * trigger_files` total bytes.
    //
    // Mid can wait for a full merge to spread the sorted rows over several files.
    let tier_total_bytes: u64 = bucket.iter().map(|entry| entry.size_bytes).sum();
    let byte_threshold = match tier {
        Tier::Small => cfg.tiers.small_max_bytes,
        Tier::Mid => cfg.tiers.mid_threshold(),
    };
    if tier_total_bytes < byte_threshold {
        return None;
    }

    let picked: &[FileEntry<P>] = match tier {
        Tier::Small => small_merge_window(bucket, cfg.pick_files(), &cfg.tiers)?,
        Tier::Mid => {
            // We only need the K smallest entries — `select_nth_unstable_by_key`
            // runs in O(N) expected time vs O(N log N) for a full sort. See the
            // `compaction_picker` bench. Those K are then sorted, so the pick is
            // the smallest of them that one merge takes ([`mid_merge_len`]).
            let max_pick = cfg.pick_files().min(bucket.len());
            if max_pick < bucket.len() {
                let _ = bucket.select_nth_unstable_by_key(max_pick, |entry| entry.size_bytes);
            }
            let smallest = &mut bucket[..max_pick];
            smallest.sort_unstable_by_key(|entry| entry.size_bytes);
            let len = mid_merge_len(smallest, &cfg.tiers);
            &bucket[..len]
        }
    };
    let picked_bytes: u64 = picked.iter().map(|entry| entry.size_bytes).sum();
    let paths = picked.iter().map(|entry| entry.path.clone()).collect();
    Some(CompactionCandidate {
        tier,
        paths,
        total_bytes: picked_bytes,
    })
}

/// The files a small-file pass over a partitioned table merges, once its files
/// that can merge qualify `tier` as an unpartitioned table's would
/// ([`pick_candidates`]): each key's files of `tier` that one merge takes
/// ([`key_merge_files`]), from keys with at least two, so every key merged is
/// left with fewer files. Merged with a key's lone file, the rows would be split
/// back into a file of that key no larger than its input, and the next pass
/// would pick it again.
///
/// `groups` holds each key's files. Keys with the most files of `tier` go
/// first, each its smallest files first, taking at most `max_files` files and
/// at most `max_bytes` (the pass an unpartitioned table with these files would
/// run); a key's Small files so cut are cut again to what one merge takes
/// ([`small_merge_len`]). When that leaves fewer than two, the key's window
/// starts past its smallest file instead, as [`small_merge_window`]'s does, so
/// a cut that breaks the size rule does not skip a key that holds a merge.
/// If no key has such a window, the pass takes the first eligible key's
/// smallest files within the same budget.
///
/// The first [`CompactionPickerConfig::pick_files`] files are exempt from
/// the byte limit. This lets a key merge even when its files are larger than
/// the unpartitioned pick's. Additional files must fit within `max_bytes`.
/// A key that would add fewer than two files is skipped. `None` when no key has
/// two files of `tier`. Pure function — no IO.
#[must_use]
pub(crate) fn pick_keyed_candidates<P>(
    groups: impl IntoIterator<Item = Vec<FileEntry<P>>>,
    tier: Tier,
    max_files: usize,
    max_bytes: u64,
    cfg: &CompactionPickerConfig,
) -> Option<CompactionCandidate<P>> {
    let mut groups: Vec<(u64, Vec<FileEntry<P>>)> = groups
        .into_iter()
        .filter_map(|group| {
            let mut files: Vec<FileEntry<P>> = group
                .into_iter()
                .filter(|entry| Tier::classify(entry.size_bytes, &cfg.tiers) == Some(tier))
                .collect();
            key_merge_files(&mut files, tier, &cfg.tiers);
            (!files.is_empty()).then(|| {
                let bytes = files.iter().map(|entry| entry.size_bytes).sum();
                (bytes, files)
            })
        })
        .collect();
    groups.sort_by_key(|(bytes, files)| (std::cmp::Reverse(files.len()), *bytes));
    let max_files = max_files.max(2).min(cfg.max_merge_files.max(2));
    if tier == Tier::Mid && cfg.tiers.wide_last_merge {
        // The file trigger and priority are table-wide, but only one
        // partition's bytes can fill a sorted last merge.
        let (_, mut files) = groups
            .into_iter()
            .find(|(bytes, _)| *bytes >= cfg.tiers.merge_bytes())?;
        files.truncate(mid_merge_len(&files, &cfg.tiers).min(max_files));
        return Some(CompactionCandidate {
            tier,
            total_bytes: files.iter().map(|file| file.size_bytes).sum(),
            paths: files.into_iter().map(|file| file.path).collect(),
        });
    }
    // At least two files of the first eligible key fit regardless of their bytes.
    let unbounded_files = cfg.pick_files().min(max_files);
    let mut fallback = None;
    let mut paths = Vec::new();
    let mut total_bytes = 0_u64;
    for (_, mut files) in groups {
        if max_files.saturating_sub(paths.len()) < 2 {
            break;
        }
        // How many of `window`'s files, smallest first, fit the pass's file
        // and byte budget after the files already taken.
        let fits = |window: &[FileEntry<P>]| {
            let mut picked_bytes = 0_u64;
            let mut len = 0;
            for entry in window {
                let count = paths.len() + len;
                let bytes = total_bytes
                    .saturating_add(picked_bytes)
                    .saturating_add(entry.size_bytes);
                if count >= max_files || (count >= unbounded_files && bytes > max_bytes) {
                    break;
                }
                picked_bytes = picked_bytes.saturating_add(entry.size_bytes);
                len += 1;
            }
            len
        };
        let window = if tier == Tier::Small {
            (0..files.len().saturating_sub(1)).find_map(|start| {
                let len = small_merge_len(&files[start..start + fits(&files[start..])], &cfg.tiers);
                (len >= 2).then_some(start..start + len)
            })
        } else {
            Some(0..fits(&files))
        };
        // One file of a key merges with nothing: its rows come back unchanged.
        let Some(window) = window.filter(|window| window.len() >= 2) else {
            if paths.is_empty() && fallback.is_none() {
                let len = fits(&files);
                fallback = Some(files.into_iter().take(len));
            }
            continue;
        };
        for entry in files.drain(window) {
            total_bytes = total_bytes.saturating_add(entry.size_bytes);
            paths.push(entry.path);
        }
    }
    if paths.is_empty() {
        for entry in fallback? {
            total_bytes = total_bytes.saturating_add(entry.size_bytes);
            paths.push(entry.path);
        }
    }
    Some(CompactionCandidate {
        tier,
        paths,
        total_bytes,
    })
}

/// [`pick_candidates`] for a table with no primary key: when no tier qualifies, the Small tier
/// still does once it holds a full pick of files (`max_files_per_pick`), whatever their bytes.
/// Pure function — no IO.
///
/// The Small tier's byte threshold lets small files pile up until they hold a full small file
/// worth of data, so that a slow trickle of writes is not merged over and over. On a table whose
/// appends are tiny — an exporter sending a few hundred records at a time writes files of a few
/// KiB — that is thousands of files, and every scan pays for each of them. Merging a full pick of
/// them costs little, since they are small.
#[must_use]
pub(crate) fn pick_append_only_candidates<P: Clone>(
    files: &[FileEntry<P>],
    cfg: &CompactionPickerConfig,
) -> Option<CompactionCandidate<P>> {
    pick_candidates(files.iter().cloned(), cfg).or_else(|| {
        let mut small: Vec<FileEntry<P>> = files
            .iter()
            .filter(|entry| Tier::classify(entry.size_bytes, &cfg.tiers) == Some(Tier::Small))
            .cloned()
            .collect();
        // Qualifies at a full pick (the most files a pass takes, `pick_files`, so a pass
        // limited to one merge qualifies at that many), or at the trigger when that is
        // larger, and keeps at most a pick of paths, as `pick_from_bucket` does.
        if small.len() < cfg.pick_files().max(cfg.trigger_files) {
            return None;
        }
        let picked = small_merge_window(&mut small, cfg.pick_files(), &cfg.tiers)?;
        Some(CompactionCandidate {
            tier: Tier::Small,
            paths: picked.iter().map(|entry| entry.path.clone()).collect(),
            total_bytes: picked.iter().map(|entry| entry.size_bytes).sum(),
        })
    })
}

/// The Mid-tier files that merges wrote back with the rows and bytes they read.
///
/// The writer cuts a merge's rows, in their order, into files near the target
/// size. A file whose rows come before its neighbours' and fill one such cut
/// comes back as it was read, and where that cut is below the Mid tier's bound,
/// every Mid merge would take it again for nothing. So after the first such
/// merge the file sits out one pick, and after each further one in a row twice
/// as many as before. Then it is offered again, since it may merge with files
/// written meanwhile. The wait needs no upper limit: it is at most one pick longer
/// than all the file's waits before it together, and scans read the file as ever.
///
/// Held in memory only: a process that opens the table merges such a file once
/// more.
#[derive(Debug, Default)]
pub(crate) struct ReturnedFiles {
    /// By file name. A file whose wait is over stays, for the length of its next.
    files: HashMap<String, ReturnedFile>,
    /// The Mid files listed for the last pick that took Mid files or counted
    /// toward the waits.
    listed: HashSet<String>,
}

#[derive(Debug, Clone, Copy)]
struct ReturnedFile {
    /// How many merges in a row wrote the file back.
    merges: u32,
    /// How many picks it still sits out.
    picks_left: u64,
}

impl ReturnedFiles {
    /// Forget every file not in `mid`, the names of the snapshot's Mid files: one
    /// merged or removed, and one a change of the target size moved to another tier.
    pub(crate) fn retain(&mut self, mid: &HashSet<&str>) {
        self.files.retain(|name, _| mid.contains(name.as_str()));
    }

    /// Forget the file `name`, so the next pick is offered it. Returns whether it
    /// sat out picks.
    pub(crate) fn forget(&mut self, name: &str) -> bool {
        self.files
            .remove(name)
            .is_some_and(|file| file.picks_left > 0)
    }

    /// Whether the file sits out this pick.
    #[must_use]
    pub(crate) fn sits_out(&self, name: &str) -> bool {
        self.files.get(name).is_some_and(|file| file.picks_left > 0)
    }

    /// Whether any file sits out this pick.
    #[must_use]
    pub(crate) fn any_sits_out(&self) -> bool {
        self.files.values().any(|file| file.picks_left > 0)
    }

    /// Count a pick from a snapshot whose Mid files are `mid` toward the waits,
    /// when it took Mid files (`took_mid`) or found nothing to merge though a Mid
    /// file was written since the last pick that counted. Any other pick would
    /// find the same files again, and a table without writes would go on merging
    /// them. Returns whether a file's wait ended, so the next pick can differ.
    pub(crate) fn count_pick(&mut self, mid: &HashSet<&str>, took_mid: bool) -> bool {
        let written_since = || {
            mid.iter()
                .any(|name| !self.listed.contains(*name) && !self.files.contains_key(*name))
        };
        if !took_mid && (self.files.is_empty() || !written_since()) {
            return false;
        }
        self.listed = mid.iter().map(|name| (*name).to_string()).collect();
        let mut ended = false;
        for file in self.files.values_mut().filter(|file| file.picks_left > 0) {
            file.picks_left -= 1;
            ended |= file.picks_left == 0;
        }
        ended
    }

    /// Record a committed merge of Mid files, whose pick
    /// [`count_pick`](Self::count_pick) counted: each of `written`, the Mid files
    /// it wrote, with the rows and bytes of one of `read` is that file written
    /// back. Both are `(name, (rows, bytes))`.
    pub(crate) fn record_merge<'a>(
        &mut self,
        read: impl IntoIterator<Item = (&'a str, (u64, i64))>,
        written: impl IntoIterator<Item = (&'a str, (u64, i64))>,
    ) {
        let mut unmatched: HashMap<(u64, i64), Vec<u32>> = HashMap::new();
        for (name, shape) in read {
            let merges = self.files.remove(name).map_or(0, |file| file.merges);
            unmatched.entry(shape).or_default().push(merges);
        }
        for (name, shape) in written {
            if let Some(merges) = unmatched.get_mut(&shape).and_then(Vec::pop) {
                self.files.insert(
                    name.to_string(),
                    ReturnedFile {
                        merges: merges.saturating_add(1),
                        picks_left: 1 << merges.min(63),
                    },
                );
            }
        }
    }
}

/// How far [`extend_candidate_to_bytes`] extends a candidate.
#[derive(Debug, Clone, Copy)]
pub(crate) struct MergeBudget {
    /// The candidate's bytes stay within this.
    pub(crate) bytes: u64,
    /// Only files under this size join.
    pub(crate) file_below_bytes: u64,
    /// The candidate holds at most this many files, unless the picker's candidate already
    /// holds more.
    pub(crate) files: usize,
}

/// Extend `candidate` with the next-smallest files of its tier under `budget.file_below_bytes`,
/// while it holds at most `budget.files` files and its bytes stay within `budget.bytes`. Pure function — no
/// IO.
///
/// The picker keeps at most `max_files_per_pick` paths in a candidate. A table with no primary
/// key merges its candidate by the subset rewrite, which also links every file it does not merge
/// into the pass's new snapshot, so on a table whose files are tiny — an exporter that sends a
/// few hundred records at a time writes files of a few KiB — a pass of that many files costs
/// more in links than in encoding, and files arrive faster than passes take them. Merging the
/// tier's next-smallest files up to a budget keeps each pass's encode bounded while letting it
/// take as many small files as the budget holds. A file at `budget.file_below_bytes` or over is
/// usually a merge output already: it waits for its tier's next pass rather than being rewritten
/// with every batch of new files.
#[must_use]
pub(crate) fn extend_candidate_to_bytes<'a>(
    mut candidate: CompactionCandidate<&'a str>,
    files: &'a [(String, u64)],
    tiers: &CompactionTiers,
    budget: MergeBudget,
) -> CompactionCandidate<&'a str> {
    if candidate.total_bytes >= budget.bytes {
        return candidate;
    }
    let picked: std::collections::HashSet<&str> = candidate.paths.iter().copied().collect();
    let mut rest: Vec<(&str, u64)> = files
        .iter()
        .filter(|(path, size)| {
            !picked.contains(path.as_str())
                && *size < budget.file_below_bytes
                && Tier::classify(*size, tiers) == Some(candidate.tier)
        })
        .map(|(path, size)| (path.as_str(), *size))
        .collect();
    rest.sort_unstable_by(|a, b| a.1.cmp(&b.1).then_with(|| a.0.cmp(b.0)));
    let room = budget.files.saturating_sub(candidate.paths.len());
    for (path, size) in rest.into_iter().take(room) {
        let Some(total) = candidate
            .total_bytes
            .checked_add(size)
            .filter(|total| *total <= budget.bytes)
        else {
            break;
        };
        candidate.paths.push(path);
        candidate.total_bytes = total;
    }
    candidate
}

/// Trait the background compactor uses to invoke a per-table compaction pass.
///
/// Implemented by `CayenneTableProvider`. Decouples the scheduler from the
/// provider so we can unit-test the scheduler with a stub.
#[async_trait::async_trait]
pub(crate) trait CompactionRunner: Send + Sync {
    /// Run one compaction trigger. Returns `Ok(true)` if any compaction
    /// occurred. Errors are reported via the return value; the scheduler logs
    /// and continues on Err.
    async fn run_compaction_trigger(&self) -> Result<bool, String>;

    /// Identifier used in log messages.
    fn compaction_target_name(&self) -> &str;

    /// Called once per background wake, before draining the compaction backlog.
    /// A hook for per-tick maintenance — in particular the dynamic auto-tuning
    /// control step (sample the environment + ingest/query response, apply at
    /// most one bounded knob change) and its metric emission. Default no-op so
    /// other [`CompactionRunner`] impls (e.g. test stubs) need not implement it.
    fn on_background_tick(&self) {}

    /// Called once per background wake, alongside [`Self::on_background_tick`],
    /// for per-tick observability that has to await — the footprint sample,
    /// which reads the metastore's own file accounting.
    ///
    /// Separate from `on_background_tick` because that hook is synchronous and
    /// these gauges need a metastore round trip. Kept off every write path
    /// deliberately: this tick is the one place a table can afford aggregate
    /// queries over its manifest. Default no-op so scheduler stubs need not
    /// implement it.
    async fn sample_footprint_metrics(&self) {}

    /// Called once per background wake, after
    /// [`Self::sample_footprint_metrics`], so a table's statistics converge
    /// without a write or a reopen: the table publishes the distinct-value
    /// sketches it has carried past their age, and sketches the data files
    /// still recorded as in no published sketch. Default no-op so scheduler
    /// stubs need not implement it; a runner that wraps a table forwards it.
    async fn backfill_statistics(&self) {}

    /// The (possibly dynamically-tuned) background interval to use for the NEXT
    /// wake. `None` keeps the spawn-time interval. Lets the auto-tuner widen or
    /// tighten the compaction cadence at runtime. Default `None`.
    fn background_interval_hint(&self) -> Option<Duration> {
        None
    }

    /// Called once when the background compactor's task ends on its own while
    /// the runner still lives: its compaction semaphore closed, a pass
    /// panicked, or its runtime dropped the task, polled or not. The runner
    /// hands what only the compactor's ticks would have retried to its other
    /// schedulers. [`BackgroundCompactor::is_running`] already reads `false`
    /// when this is called. Not called when the compactor is dropped, which
    /// shuts it down, or once the runner is gone, which also stops it. Called
    /// from the task's drop, so it must not block or need a current runtime;
    /// as the compactor's runtime shuts down, a pass it spawns on that runtime
    /// is cancelled with it.
    fn periodic_compaction_stopped(&self);
}

/// Maximum protected-snapshot merge passes a single table runs per wake-up
/// before yielding back to the interval cadence. Each pass merges one size-tier,
/// so under backlog this drains up to `MAX_DRAIN_PASSES_PER_WAKE` tiers per tick
/// (vs. exactly one before), while still bounding how long one table can hold
/// the compaction runtime away from its peers. Passes stop early as soon as a
/// table is caught up (`run_compaction_trigger` returns `Ok(false)`).
const MAX_DRAIN_PASSES_PER_WAKE: usize = 64;

/// Per-table background compactor.
///
/// Owns a tokio task that wakes every `interval`, then drains its
/// protected-snapshot backlog by running up to [`MAX_DRAIN_PASSES_PER_WAKE`]
/// merge passes — each acquiring a permit from the shared semaphore and calling
/// `runner.run_compaction_trigger()` — until it is caught up. Cancellation
/// happens via [`Drop`]: dropping the `BackgroundCompactor` fires the shutdown
/// `Notify`, then moves bounded task draining to a detached OS thread so dropping
/// the provider never blocks a Tokio worker thread.
///
/// The runner is held via `Weak` so the task does not keep the
/// `CayenneTableProvider` alive past its caller's `Arc` lifetime.
pub(crate) struct BackgroundCompactor {
    handle: Option<tokio::task::JoinHandle<()>>,
    shutdown: Arc<Notify>,
    running: Arc<AtomicBool>,
    runner: Weak<dyn CompactionRunner>,
}

/// Marks a background compactor stopped when its task ends, however it ends:
/// its runner dropped, its semaphore closed, shut down, a pass panicked, or the
/// task aborted or dropped with its runtime. It is built before the task is
/// spawned and moved into the task's future, so a task dropped before its first
/// poll drops it too. It clears the running flag, and when the task ended on
/// its own, it then tells a runner that still lives
/// ([`CompactionRunner::periodic_compaction_stopped`]). A compactor that was
/// dropped cleared the flag first, so a shut-down task tells no one.
struct StopOnExit {
    running: Arc<AtomicBool>,
    runner: Weak<dyn CompactionRunner>,
    /// The runner the current wake upgraded, held until the task sleeps again,
    /// so a task that ends mid-wake tells its runner even when its own
    /// reference is the runner's last.
    current: Option<Arc<dyn CompactionRunner>>,
}

impl Drop for StopOnExit {
    fn drop(&mut self) {
        let current = self.current.take();
        if !self.running.swap(false, Ordering::SeqCst) {
            return;
        }
        if let Some(runner) = current.or_else(|| self.runner.upgrade()) {
            runner.periodic_compaction_stopped();
        }
    }
}

impl BackgroundCompactor {
    /// Spawn a background compaction task. Returns `None` if `interval` is
    /// zero, indicating the task is disabled.
    pub(crate) fn spawn(
        runner: Weak<dyn CompactionRunner>,
        interval: Duration,
        semaphore: Arc<Semaphore>,
    ) -> Option<Self> {
        if interval.is_zero() {
            return None;
        }

        let shutdown = Arc::new(Notify::new());
        let shutdown_task = Arc::clone(&shutdown);
        let running = Arc::new(AtomicBool::new(true));
        let stop_on_exit = StopOnExit {
            running: Arc::clone(&running),
            runner: Weak::clone(&runner),
            current: None,
        };
        let task_runner = Weak::clone(&runner);

        // Spawn onto the dedicated compaction runtime (low priority, isolated
        // from the query and refresh runtimes) when one has been injected;
        // otherwise fall back to the ambient runtime.
        let handle = spawn_compaction(async move {
            let mut stop_on_exit = stop_on_exit;
            // The interval is re-read from the runner each wake so the dynamic
            // auto-tuner can widen/tighten the compaction cadence at runtime
            // (defaults to the spawn-time interval when no hint is given).
            let mut current = interval;
            'wake: loop {
                // Let go of the last wake's runner before sleeping, so the task
                // never keeps its provider alive between wakes.
                stop_on_exit.current = None;
                tokio::select! {
                    () = tokio::time::sleep(current) => {}
                    () = shutdown_task.notified() => break,
                }

                let Some(runner) = task_runner.upgrade() else {
                    // Provider dropped — task exits naturally.
                    break;
                };
                stop_on_exit.current = Some(Arc::clone(&runner));

                // Per-wake hook: the dynamic auto-tuning control step (+metrics).
                // Runs before draining and before re-reading the interval so a
                // just-applied cadence change takes effect on the next sleep.
                runner.on_background_tick();
                runner.sample_footprint_metrics().await;
                runner.backfill_statistics().await;
                if let Some(next) = runner.background_interval_hint() {
                    current = next;
                }

                // Drain the protected-snapshot backlog instead of doing a single
                // tier-merge per tick. Each `run_compaction_trigger` merges only
                // the lowest size-tier, so one pass per `interval` tops out at
                // ~one tier every few seconds — far below the ingest rate at high
                // tpmC, letting the protected set run away (5k+ files at SF-1000)
                // and read-amp balloon. Keep running passes until one reports
                // nothing left to merge (`Ok(false)`) or we hit the per-wake cap,
                // re-acquiring the shared permit each pass so peer tables still
                // interleave fairly between merges.
                for _ in 0..MAX_DRAIN_PASSES_PER_WAKE {
                    // Acquire a permit, gating concurrent background compactions
                    // across all tables sharing the semaphore. Observe shutdown
                    // *during* acquisition so a drop fired mid-drain stops the loop
                    // promptly instead of running up to `MAX_DRAIN_PASSES_PER_WAKE`
                    // more passes (each a multi-second full-snapshot rewrite at
                    // scale) before the next outer tick notices. This only gates the
                    // gap *between* passes: an already in-flight
                    // `run_compaction_trigger` below is intentionally never
                    // interrupted, so a pass still drains to completion on drop (see
                    // `COMPACTOR_SHUTDOWN_DRAIN` and the drain-in-flight test).
                    let acquire_start = Instant::now();
                    let _permit = tokio::select! {
                        biased;
                        () = shutdown_task.notified() => break 'wake,
                        acquired = Arc::clone(&semaphore).acquire_owned() => {
                            // Semaphore closed — provider tree shutting down.
                            // The runner may outlive it: `StopOnExit` tells it.
                            let Ok(permit) = acquired else {
                                break 'wake;
                            };
                            permit
                        }
                    };
                    // Attribute the wait for a compaction slot: a high value means
                    // peer tables saturate the fleet-wide semaphore, starving this
                    // table's compaction (protected set / read-amp run away).
                    telemetry::cayenne::track_compaction_acquire_wait(
                        acquire_start.elapsed(),
                        &[telemetry::KeyValue::new(
                            "table",
                            runner.compaction_target_name().to_string(),
                        )],
                    );

                    match run_holding_compaction_permit(runner.run_compaction_trigger()).await {
                        Ok(true) => {
                            tracing::debug!(
                                target: "cayenne::compaction",
                                table = runner.compaction_target_name(),
                                "Background compaction pass completed"
                            );
                            // Made progress — keep draining. The permit is
                            // released at the end of this iteration so peers can
                            // interleave before the next pass re-acquires it.
                        }
                        // Caught up (no tier qualifies) — stop draining and wait
                        // for the next tick rather than spinning on empty passes.
                        Ok(false) => break,
                        Err(e) => {
                            tracing::warn!(
                                target: "cayenne::compaction",
                                table = runner.compaction_target_name(),
                                "Background compaction failed: {e}"
                            );
                            break;
                        }
                    }
                }
            }
        });

        Some(Self {
            handle: Some(handle),
            shutdown,
            running,
            runner,
        })
    }

    /// Whether the compactor's task still runs, and so will run its runner's
    /// trigger at a later tick. It stops when its runner is dropped, read as
    /// stopped at once, before the task's next wake finds it gone; when its
    /// compaction semaphore closes; when a pass panics; when it is shut down;
    /// or when its runtime drops the task.
    pub(crate) fn is_running(&self) -> bool {
        self.running.load(Ordering::SeqCst) && self.runner.strong_count() > 0
    }
}

/// How long the detached drain thread lets an in-flight compaction finish its
/// current Vortex write before force-aborting. Bounded so shutdown can never hang.
///
/// Sized to outlast the large seq-prefix/subset passes seen during SF100
/// CH-benCH: individual passes can legitimately run for 60-90s while the
/// benchmark is still applying CDC. Aborting those writes mid-flight can leave
/// Vortex layout tasks awaiting CPU jobs that Tokio has cancelled, which panics
/// in `vortex-io` ("Runtime dropped task without completing it").
///
/// This is still a mitigation: a pass that exceeds the window may be aborted.
/// The durable performance fix is to keep each pass shorter (incremental merge
/// width / bake sizing) so shutdown and provider replacement rarely need this
/// backstop.
const COMPACTOR_SHUTDOWN_DRAIN: Duration = Duration::from_mins(2);

fn drain_and_abort_compactor(handle: &JoinHandle<()>) {
    // Let an in-flight compaction finish its current write before the
    // surrounding runtime tears down. vortex-io panics ("Runtime dropped task
    // without completing it") if a task's runtime is dropped while the task is
    // still pending, and the sharded encode keeps several such IO tasks in
    // flight per compaction — so force-aborting mid-write races the runtime
    // shutdown and panics. Poll `is_finished()` with plain sleeps so this never
    // depends on the (possibly already-shutting-down) runtime timer and cannot
    // hang past the deadline.
    let deadline = Instant::now() + COMPACTOR_SHUTDOWN_DRAIN;
    while !handle.is_finished() && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(25));
    }
    // Whether it drained or hit the deadline, ensure the task is gone.
    handle.abort();
}

fn spawn_compactor_drain_thread(handle: JoinHandle<()>) {
    let handle = Arc::new(Mutex::new(Some(handle)));
    let handle_for_thread = Arc::clone(&handle);

    match std::thread::Builder::new()
        .name("cayenne-compactor-drain".to_string())
        .spawn(move || {
            let Some(handle) = handle_for_thread.lock().take() else {
                return;
            };
            drain_and_abort_compactor(&handle);
        }) {
        Ok(join_handle) => drop(join_handle),
        Err(error) => {
            if let Some(handle) = handle.lock().take() {
                handle.abort();
            }
            tracing::warn!(target: "cayenne::compaction", "Failed to spawn background compactor drain thread; aborted task immediately: {error}");
        }
    }
}

// Cleanup starts in `Drop`: the shutdown signal is fired, then the current pass
// is given a bounded window to drain on a detached thread before the
// `JoinHandle` is aborted. Callers don't need explicit `shutdown` / `join`
// methods — when the provider's last `Arc` drops, the
// `OnceLock<BackgroundCompactor>` inside drops too, which runs the impl below.

impl Drop for BackgroundCompactor {
    fn drop(&mut self) {
        // Read as stopped from now on, so the task's `StopOnExit` tells no one:
        // a compactor shut down by its owner has not stopped on its own.
        self.running.store(false, Ordering::SeqCst);
        // Signal the loop to stop after its current pass.
        self.shutdown.notify_one();
        let Some(handle) = self.handle.take() else {
            return;
        };
        spawn_compactor_drain_thread(handle);
    }
}

/// Trait the background mem-tier checkpointer uses to flush a memory-mode
/// table's RAM tier on a periodic tick.
///
/// Implemented by `CayenneTableProvider`. Decouples the scheduler from the
/// provider (parallel to [`CompactionRunner`]) so the scheduler is unit-testable
/// with a stub, and keeps the runtime's slot-advancer concern out of this module
/// — the provider's tick takes the per-table checkpoint lock and calls the
/// existing `checkpoint_mem_tier`, which fires the slot advancer post-fence.
#[async_trait::async_trait]
pub(crate) trait MemTierCheckpointRunner: Send + Sync {
    /// Run one periodic mem-tier checkpoint. A no-op when the table is not in
    /// memory mode, is unarmed, or its tier is empty. Errors are logged by the
    /// implementation (a failed checkpoint must NOT advance the slot — the
    /// deferred committers stay queued and the next tick retries).
    async fn run_mem_tier_checkpoint_tick(&self);

    /// Identifier used in log messages.
    fn mem_tier_checkpoint_target_name(&self) -> &str;

    /// The (possibly re-read) interval to use for the NEXT wake. `None` keeps the
    /// spawn-time interval. Mirrors [`CompactionRunner::background_interval_hint`]
    /// so a future auto-tuner can widen/tighten the cadence at runtime.
    fn checkpoint_interval_hint(&self) -> Option<Duration> {
        None
    }
}

/// Per-table background mem-tier checkpointer (`cdc_durability: memory`).
///
/// Owns a tokio task that wakes every `interval` and runs ONE checkpoint tick
/// (`run_mem_tier_checkpoint_tick`), which flushes the RAM tier to a durable
/// Vortex file and advances the deferred source slot ack. Modeled on
/// [`BackgroundCompactor`]: a `Weak` runner so the task never pins the provider,
/// a `select!` over `sleep(interval)` vs a shutdown `Notify`, the interval
/// re-read each wake, and `Drop`-fires-shutdown + a bounded detached-thread drain
/// so dropping the provider never blocks a Tokio worker.
///
/// Unlike the compactor there is NO shared semaphore and NO multi-pass drain
/// loop: a single `checkpoint_mem_tier` flushes the entire tier in one call, and
/// the per-table `mem_checkpoint_lock` (taken inside the tick) is the only
/// serialization needed — it already excludes the write-path spill and the
/// event-driven checkpoints, so two checkpoints for one table can never overlap.
pub(crate) struct BackgroundMemTierCheckpointer {
    handle: Option<tokio::task::JoinHandle<()>>,
    shutdown: Arc<Notify>,
}

impl BackgroundMemTierCheckpointer {
    /// Spawn the periodic checkpoint task. Returns `None` if `interval` is zero
    /// (the task is disabled — the write-path caps still bound hot tables).
    pub(crate) fn spawn(
        runner: Weak<dyn MemTierCheckpointRunner>,
        interval: Duration,
    ) -> Option<Self> {
        if interval.is_zero() {
            return None;
        }

        let shutdown = Arc::new(Notify::new());
        let shutdown_task = Arc::clone(&shutdown);

        // Spawn onto the dedicated compaction runtime (shared low-priority
        // background runtime) when one is injected, otherwise the ambient
        // runtime — same routing as the compactor so background work stays off
        // the query/refresh runtimes.
        let handle = spawn_compaction(async move {
            // Re-read the interval each wake so a future auto-tuner can adjust the
            // cadence (defaults to the spawn-time interval when no hint is given).
            let mut current = interval;
            loop {
                tokio::select! {
                    () = tokio::time::sleep(current) => {}
                    () = shutdown_task.notified() => break,
                }

                let Some(runner) = runner.upgrade() else {
                    // Provider dropped — task exits naturally.
                    break;
                };

                if let Some(next) = runner.checkpoint_interval_hint() {
                    current = next;
                }

                tracing::trace!(
                    target: "cayenne::mem_tier",
                    table = runner.mem_tier_checkpoint_target_name(),
                    "Periodic mem-tier checkpoint wake",
                );

                // One checkpoint per tick. The tick itself is a no-op on an empty
                // or unarmed tier and takes the per-table lock only when there is
                // something to flush, so an idle table costs one cheap wake.
                let Some(_pass) = try_track_compaction_pass() else {
                    break;
                };
                runner.run_mem_tier_checkpoint_tick().await;
            }
        });

        Some(Self {
            handle: Some(handle),
            shutdown,
        })
    }
}

fn drain_and_abort_checkpointer(handle: &JoinHandle<()>) {
    // Let an in-flight checkpoint finish its current Vortex write before the
    // surrounding runtime tears down, for the same vortex-io reason as the
    // compactor drain (a task whose runtime is dropped mid-write panics).
    let deadline = Instant::now() + COMPACTOR_SHUTDOWN_DRAIN;
    while !handle.is_finished() && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(25));
    }
    handle.abort();
}

fn spawn_checkpointer_drain_thread(handle: JoinHandle<()>) {
    let handle = Arc::new(Mutex::new(Some(handle)));
    let handle_for_thread = Arc::clone(&handle);

    match std::thread::Builder::new()
        .name("cayenne-memtier-checkpoint-drain".to_string())
        .spawn(move || {
            let Some(handle) = handle_for_thread.lock().take() else {
                return;
            };
            drain_and_abort_checkpointer(&handle);
        }) {
        Ok(join_handle) => drop(join_handle),
        Err(error) => {
            if let Some(handle) = handle.lock().take() {
                handle.abort();
            }
            tracing::warn!(target: "cayenne::mem_tier", "Failed to spawn background mem-tier checkpointer drain thread; aborted task immediately: {error}");
        }
    }
}

impl Drop for BackgroundMemTierCheckpointer {
    fn drop(&mut self) {
        self.shutdown.notify_one();
        let Some(handle) = self.handle.take() else {
            return;
        };
        spawn_checkpointer_drain_thread(handle);
    }
}

/// Periodic driver for the cold-tier promotion worker (storage-cascade bottom
/// tier). Implemented by `CayenneTableProvider`; mirrors [`MemTierCheckpointRunner`]
/// so the scheduler is decoupled from the provider and unit-testable with a stub.
#[async_trait::async_trait]
pub(crate) trait ColdTierPromotionRunner: Send + Sync {
    /// Run one promotion tick. A no-op when the cold tier is disabled or the warm
    /// tier has not crossed its promotion threshold. Errors are logged by the
    /// implementation (a failed promotion leaves the warm tier intact and the
    /// next tick retries).
    async fn run_cold_tier_promotion_tick(&self);

    /// Identifier used in log messages.
    fn cold_tier_promotion_target_name(&self) -> &str;

    /// The (possibly re-read) interval for the NEXT wake. `None` keeps the
    /// spawn-time interval.
    fn cold_tier_promotion_interval_hint(&self) -> Option<Duration> {
        None
    }
}

/// Per-table background cold-tier promoter (storage-cascade bottom tier).
///
/// Owns a tokio task that wakes every `interval` and runs ONE promotion tick
/// (`run_cold_tier_promotion_tick`), which graduates the warm tier to the cold
/// object store when its size/file thresholds are crossed. Modeled exactly on
/// [`BackgroundMemTierCheckpointer`]: a `Weak` runner so the task never pins the
/// provider, a `select!` over `sleep(interval)` vs a shutdown `Notify`, the
/// interval re-read each wake, and `Drop`-fires-shutdown + a bounded detached
/// drain. Runs on the shared low-priority compaction runtime via
/// [`spawn_compaction`], on its OWN cadence — so the heavy whole-table
/// graduation never blocks the compaction tick or the query/refresh runtimes.
pub(crate) struct BackgroundColdTierPromoter {
    handle: Option<tokio::task::JoinHandle<()>>,
    shutdown: Arc<Notify>,
}

impl BackgroundColdTierPromoter {
    /// Spawn the periodic promotion task. Returns `None` if `interval` is zero
    /// (the task is disabled).
    pub(crate) fn spawn(
        runner: Weak<dyn ColdTierPromotionRunner>,
        interval: Duration,
    ) -> Option<Self> {
        if interval.is_zero() {
            return None;
        }

        let shutdown = Arc::new(Notify::new());
        let shutdown_task = Arc::clone(&shutdown);

        let handle = spawn_compaction(async move {
            let mut current = interval;
            loop {
                tokio::select! {
                    () = tokio::time::sleep(current) => {}
                    () = shutdown_task.notified() => break,
                }

                let Some(runner) = runner.upgrade() else {
                    break;
                };

                if let Some(next) = runner.cold_tier_promotion_interval_hint() {
                    current = next;
                }

                tracing::trace!(
                    target: "cayenne::compaction",
                    table = runner.cold_tier_promotion_target_name(),
                    "Datalake background tiering check: wake",
                );

                let Some(_pass) = try_track_compaction_pass() else {
                    break;
                };
                runner.run_cold_tier_promotion_tick().await;
            }
        });

        Some(Self {
            handle: Some(handle),
            shutdown,
        })
    }
}

impl Drop for BackgroundColdTierPromoter {
    fn drop(&mut self) {
        self.shutdown.notify_one();
        let Some(handle) = self.handle.take() else {
            return;
        };
        spawn_checkpointer_drain_thread(handle);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A partitioned pass merges only keys holding two or more files of the
    /// tier, most first and each smallest first, up to the unpartitioned pass's
    /// files and, past the first `max_files_per_pick` files, its bytes; a key
    /// whose files would pass the bytes is skipped for a smaller one, and a key's
    /// lone file, or its files of another tier, never.
    #[test]
    fn a_keyed_pass_merges_keys_with_two_files_of_the_tier_most_first() {
        const MIB: u64 = 1024 * 1024;
        // Target 64 MiB: small below 16 MiB, mid below 32 MiB.
        let cfg = CompactionPickerConfig::new(8, 32, 64 * MIB);
        // The same tiers, four files a pick: files past the fourth count bytes.
        let pick_four = CompactionPickerConfig::new(8, 4, 64 * MIB);
        let key = |name: &'static str, sizes: &[u64]| -> Vec<FileEntry<String>> {
            sizes
                .iter()
                .enumerate()
                .map(|(index, size)| FileEntry {
                    path: format!("{name}{index}"),
                    size_bytes: *size,
                })
                .collect()
        };
        let groups = || {
            vec![
                key("lone", &[MIB]),
                key("pair", &[2 * MIB, MIB]),
                key("five", &[5 * MIB, 4 * MIB, 3 * MIB, 2 * MIB, MIB]),
                key("mixed", &[MIB, 20 * MIB, 30 * MIB]),
                key("heavy", &[15 * MIB, 15 * MIB, 15 * MIB]),
            ]
        };
        let paths = |candidate: Option<CompactionCandidate<String>>| {
            let candidate = candidate.expect("a key has two small files");
            (candidate.tier, candidate.paths, candidate.total_bytes)
        };

        // Room for every key with two small files: most first, smallest first.
        assert_eq!(
            paths(pick_keyed_candidates(
                groups(),
                Tier::Small,
                32,
                u64::MAX,
                &cfg
            )),
            (
                Tier::Small,
                [
                    "five4", "five3", "five2", "five1", "five0", "heavy0", "heavy1", "heavy2",
                    "pair1", "pair0"
                ]
                .map(String::from)
                .to_vec(),
                15 * MIB + 45 * MIB + 3 * MIB,
            ),
        );
        // Six files: the first key, then no room for another key's two.
        assert_eq!(
            paths(pick_keyed_candidates(
                groups(),
                Tier::Small,
                6,
                u64::MAX,
                &cfg
            ))
            .1,
            ["five4", "five3", "five2", "five1", "five0"]
                .map(String::from)
                .to_vec(),
        );
        // Within a full pick, files are taken whatever their bytes.
        assert_eq!(
            paths(pick_keyed_candidates(groups(), Tier::Small, 32, MIB, &cfg)).2,
            63 * MIB,
        );
        // Past a pick of four, a byte budget the heavy key would pass: it is
        // skipped for the pair.
        assert_eq!(
            paths(pick_keyed_candidates(
                groups(),
                Tier::Small,
                32,
                20 * MIB,
                &pick_four
            )),
            (
                Tier::Small,
                [
                    "five4", "five3", "five2", "five1", "five0", "pair1", "pair0"
                ]
                .map(String::from)
                .to_vec(),
                18 * MIB,
            ),
        );
        // The first four files are taken whatever their bytes, and no more.
        assert_eq!(
            paths(pick_keyed_candidates(
                groups(),
                Tier::Small,
                32,
                MIB,
                &pick_four
            )),
            (
                Tier::Small,
                ["five4", "five3", "five2", "five1"]
                    .map(String::from)
                    .to_vec(),
                10 * MIB,
            ),
        );
        // A pass limited to six files stops at six, as `max_files` does.
        let six = CompactionPickerConfig {
            max_merge_files: 6,
            ..cfg
        };
        assert_eq!(
            paths(pick_keyed_candidates(
                groups(),
                Tier::Small,
                32,
                u64::MAX,
                &six
            ))
            .1,
            ["five4", "five3", "five2", "five1", "five0"]
                .map(String::from)
                .to_vec(),
        );
        // Thousands of keys with one tiny file each (which the unpartitioned pass
        // would merge, 16 MiB of them) and one key with 256 files just under the
        // small bound: the pass merges a full pick of that key's files, not all
        // 256 (16 GiB).
        let wide = CompactionPickerConfig::new(8, 32, 256 * MIB);
        let mut many: Vec<Vec<FileEntry<String>>> = (0..4096)
            .map(|index| {
                vec![FileEntry {
                    path: format!("tiny{index}"),
                    size_bytes: 4 * 1024,
                }]
            })
            .collect();
        many.push(
            (0..256)
                .map(|index| FileEntry {
                    path: format!("big{index}"),
                    size_bytes: 63 * MIB,
                })
                .collect(),
        );
        let (tier, picked, bytes) = paths(pick_keyed_candidates(
            many,
            Tier::Small,
            4096,
            16 * MIB,
            &wide,
        ));
        assert_eq!(tier, Tier::Small);
        assert_eq!(picked.len(), 32, "a full pick of the big key's files");
        assert!(picked.iter().all(|path| path.starts_with("big")));
        assert_eq!(bytes, 32 * 63 * MIB);
        // Mid: only the mixed key holds two mid files.
        assert_eq!(
            paths(pick_keyed_candidates(
                groups(),
                Tier::Mid,
                32,
                u64::MAX,
                &cfg
            ))
            .1,
            ["mixed1", "mixed2"].map(String::from).to_vec(),
        );
        // No key holds two: nothing to merge.
        assert!(
            pick_keyed_candidates(
                vec![key("a", &[MIB]), key("b", &[MIB])],
                Tier::Small,
                32,
                u64::MAX,
                &cfg
            )
            .is_none()
        );
    }

    fn entries(sizes: &[u64]) -> Vec<FileEntry<String>> {
        sizes
            .iter()
            .enumerate()
            .map(|(idx, &size)| FileEntry {
                path: format!("file_{idx:04}.vortex"),
                size_bytes: size,
            })
            .collect()
    }

    fn last_merge_cfg(wide: bool) -> CompactionPickerConfig {
        let mut cfg = CompactionPickerConfig::new(4, 32, 256 * 1024 * 1024);
        cfg.tiers = CompactionTiers::with_wide_last_merge(cfg.tiers.target_file_size, wide);
        cfg
    }

    #[test]
    fn last_merge_waits_for_four_targets() {
        const MIB: u64 = 1024 * 1024;
        let files = entries(&[100 * MIB, 100 * MIB, 100 * MIB, 100 * MIB, 112 * MIB]);
        let old = pick_candidates(files.clone(), &last_merge_cfg(false)).expect("one target");
        assert_eq!((old.tier, old.total_bytes), (Tier::Mid, 512 * MIB));
        assert!(pick_candidates(files, &last_merge_cfg(true)).is_none());
    }

    #[test]
    fn last_merge_keeps_one_group_with_cpu_headroom() {
        const MIB: u64 = 1024 * 1024;
        let sizes = [100 * MIB; 10];
        let groups = |wide, tier| {
            let tiers = last_merge_cfg(wide).tiers;
            merge_group_ranges(
                &sizes,
                tiers.max_groups(tier, 2),
                tiers.target_file_size / 2,
            )
        };
        assert_eq!(groups(false, Tier::Mid), vec![0..5, 5..10]);
        assert_eq!(groups(true, Tier::Small), vec![0..5, 5..10]);
        let mid = groups(true, Tier::Mid);
        assert_eq!(mid.len(), 1);
        assert_eq!(mid[0], 0..10);
    }

    #[test]
    fn last_merge_qualifies_and_picks_within_one_hour() {
        const MIB: u64 = 1024 * 1024;
        let cfg = last_merge_cfg(true);
        let hour = |name, count| {
            vec![
                FileEntry {
                    path: name,
                    size_bytes: 100 * MIB
                };
                count
            ]
        };
        let pick =
            |groups| pick_keyed_candidates(groups, Tier::Mid, 32, cfg.tiers.merge_bytes(), &cfg);
        assert!(pick(vec![hour("A", 6), hour("B", 6)]).is_none());
        let keyed = pick(vec![hour("A", 6), hour("B", 11)]).expect("one full hour");
        let plain = pick_candidates(hour("B", 11), &cfg).expect("one full merge");
        for candidate in [keyed, plain] {
            assert_eq!(candidate.paths, vec!["B"; 10]);
            assert_eq!(
                (candidate.tier, candidate.total_bytes),
                (Tier::Mid, 1000 * MIB)
            );
        }
    }

    #[test]
    fn last_merge_keeps_the_table_wide_file_trigger() {
        const MIB: u64 = 1024 * 1024;
        let mut cfg = last_merge_cfg(true);
        cfg.trigger_files = 8;
        let groups = [0, 1].map(|hour| {
            (0..6)
                .map(|id| FileEntry {
                    path: (hour, id),
                    size_bytes: 180 * MIB,
                })
                .collect::<Vec<_>>()
        });
        let trigger =
            pick_candidates(groups.iter().flatten().cloned(), &cfg).expect("twelve Mid files");
        let pick = pick_keyed_candidates(
            groups,
            trigger.tier,
            trigger.paths.len(),
            trigger.total_bytes,
            &cfg,
        )
        .expect("each key has a full merge");
        assert_eq!(pick.paths, [(0, 0), (0, 1), (0, 2), (0, 3), (0, 4)]);
        assert_eq!(pick.total_bytes, 900 * MIB);
    }

    #[test]
    fn last_merge_settles_at_three_quarters() {
        const MIB: u64 = 1024 * 1024;
        let tiers = last_merge_cfg(true).tiers;
        assert_eq!(
            Tier::classify(150 * MIB, &last_merge_cfg(false).tiers),
            None
        );
        for size in [150 * MIB, 192 * MIB - 1] {
            assert_eq!(Tier::classify(size, &tiers), Some(Tier::Mid));
        }
        assert_eq!(Tier::classify(192 * MIB, &tiers), None);
    }

    #[test]
    fn last_merge_cuts_equal_files_above_the_floor() {
        const MIB: u64 = 1024 * 1024;
        let tiers = last_merge_cfg(true).tiers;
        let files = tiers.last_merge_files(1000 * MIB);
        assert_eq!(files, 4);
        assert_eq!(1000 * MIB / files, 250 * MIB);
        for mib in 1..=1024 {
            let count = tiers.last_merge_files(mib * MIB);
            assert!(count == 1 || mib * MIB / count >= 192 * MIB);
        }
    }

    /// Helper: target file size of 256 MiB, matching the default.
    fn default_cfg() -> CompactionPickerConfig {
        CompactionPickerConfig::new(8, 32, 256 * 1024 * 1024)
    }

    /// `spawn_on(Some(handle))` runs the task on the provided runtime's worker
    /// thread — the dedicated-compaction-runtime path. Asserted via the worker
    /// thread name rather than touching the process-global `COMPACTION_RUNTIME`.
    #[test]
    fn spawn_on_uses_provided_handle() {
        let dedicated = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .thread_name("test-compaction-rt")
            .enable_all()
            .build()
            .expect("build dedicated runtime");
        let handle = dedicated.handle().clone();

        let thread_name = dedicated.block_on(async move {
            spawn_on(Some(&handle), async {
                std::thread::current().name().map(String::from)
            })
            .await
            .expect("spawned task completes")
        });

        assert_eq!(
            thread_name.as_deref(),
            Some("test-compaction-rt"),
            "task should run on the provided runtime's worker thread"
        );
    }

    /// `spawn_on(None)` falls back to the ambient runtime via `tokio::spawn`,
    /// preserving prior behavior when no dedicated compaction runtime is set.
    #[tokio::test(flavor = "multi_thread")]
    async fn spawn_on_falls_back_to_ambient_runtime() {
        let value = spawn_on(None, async { 7_u8 })
            .await
            .expect("spawned task completes");
        assert_eq!(value, 7, "fallback path should run and return the value");
    }

    /// A budget where files under a quarter of `bytes` join, with no count bound.
    fn quarter_rule(bytes: u64) -> MergeBudget {
        MergeBudget {
            bytes,
            file_below_bytes: bytes / 4,
            files: usize::MAX,
        }
    }

    /// The count bound holds the candidate to `files` paths however small the files are, and
    /// files at the size bound stay out whatever room the bytes leave.
    #[test]
    fn extend_candidate_to_bytes_stops_at_the_file_and_size_bounds() {
        const MIB: u64 = 1024 * 1024;
        let tiers = CompactionTiers::from_target_file_size_bytes(256 * MIB);
        // 600 files of 1 KiB, then 10 of 4 MiB: Small-tier files all.
        let mut files: Vec<(String, u64)> = (0..600)
            .map(|i| (format!("tiny_{i:03}.vortex"), 1024))
            .collect();
        files.extend((0..10).map(|i| (format!("big_{i}.vortex"), 4 * MIB)));
        let candidate = CompactionCandidate {
            tier: Tier::Small,
            paths: files[..32].iter().map(|(path, _)| path.as_str()).collect(),
            total_bytes: 32 * 1024,
        };
        let budget = MergeBudget {
            bytes: 1024 * MIB,
            file_below_bytes: 4 * MIB,
            files: 512,
        };
        let extended = extend_candidate_to_bytes(candidate, &files, &tiers, budget);
        assert_eq!(
            extended.paths.len(),
            512,
            "the count bound, not the bytes, stops it"
        );
        assert_eq!(extended.total_bytes, 512 * 1024);
        assert!(
            !extended.paths.iter().any(|path| path.starts_with("big_")),
            "files at the size bound never join"
        );
    }

    /// A candidate below the budget takes the tier's next-smallest files under a quarter of the
    /// budget, smallest first, until the next would pass it; files of another tier, and files of a
    /// quarter of the budget or more, never join it; a candidate at or above the budget is returned
    /// as it is.
    #[test]
    fn extend_candidate_to_bytes_fills_the_budget_with_the_tiers_small_files() {
        const MIB: u64 = 1024 * 1024;
        let tiers = CompactionTiers::from_target_file_size_bytes(256 * MIB);
        // Ten 100 KiB files, six 3 MiB files, one 5 MiB file (all Small), one 100 MiB (Mid).
        let mut files: Vec<(String, u64)> = (0..10)
            .map(|i| (format!("tiny_{i}.vortex"), 100 * 1024))
            .collect();
        files.extend((0..6).map(|i| (format!("small_{i}.vortex"), 3 * MIB)));
        files.push(("merged.vortex".to_string(), 5 * MIB));
        files.push(("mid.vortex".to_string(), 100 * MIB));
        let two_tiny = || CompactionCandidate {
            tier: Tier::Small,
            paths: files[..2].iter().map(|(path, _)| path.as_str()).collect(),
            total_bytes: 200 * 1024,
        };

        // 16 MiB: every tiny file, then 3 MiB files until a sixth would pass the budget.
        let extended =
            extend_candidate_to_bytes(two_tiny(), &files, &tiers, quarter_rule(16 * MIB));
        assert_eq!(extended.total_bytes, 1000 * 1024 + 15 * MIB);
        assert_eq!(
            extended.paths.len(),
            15,
            "ten tiny files and five 3 MiB ones"
        );
        assert!(
            !extended
                .paths
                .iter()
                .any(|path| *path == "merged.vortex" || *path == "mid.vortex"),
            "never the 5 MiB merge output (over a quarter of the budget) or the Mid file"
        );

        // 11 MiB: a quarter is under 3 MiB, so only the tiny files join.
        let extended =
            extend_candidate_to_bytes(two_tiny(), &files, &tiers, quarter_rule(11 * MIB));
        assert_eq!(extended.total_bytes, 1000 * 1024);
        assert_eq!(extended.paths.len(), 10);

        // At or above the budget, unchanged.
        let candidate = CompactionCandidate {
            tier: Tier::Small,
            paths: vec!["small_0.vortex", "small_1.vortex"],
            total_bytes: 6 * MIB,
        };
        let extended = extend_candidate_to_bytes(candidate, &files, &tiers, quarter_rule(6 * MIB));
        assert_eq!(extended.paths, vec!["small_0.vortex", "small_1.vortex"]);
    }

    /// A table with no primary key whose Small tier is below its byte threshold still compacts
    /// once the tier holds a full pick of files, taking the smallest; one file short, it waits.
    #[test]
    fn pick_append_only_candidates_qualifies_the_small_tier_by_count() {
        let cfg = default_cfg();
        // 32 files of 30 KiB: far below the 64 MiB byte threshold.
        let files = entries(&[30 * 1024; 32]);
        assert!(
            pick_candidates(files.clone(), &cfg).is_none(),
            "precondition: the byte threshold alone does not qualify the tier"
        );
        let candidate =
            pick_append_only_candidates(&files, &cfg).expect("a full pick of files qualifies");
        assert_eq!(candidate.tier, Tier::Small);
        assert_eq!(candidate.paths.len(), 32);
        assert_eq!(candidate.total_bytes, 32 * 30 * 1024);

        // 40 files: the 32 smallest.
        let mut sizes = vec![30 * 1024; 40];
        for size in sizes.iter_mut().skip(32) {
            *size = 60 * 1024;
        }
        let files = entries(&sizes);
        let candidate = pick_append_only_candidates(&files, &cfg).expect("qualifies");
        assert_eq!(candidate.paths.len(), 32);
        assert_eq!(candidate.total_bytes, 32 * 30 * 1024, "the 32 smallest");

        // 31 files: one short of a pick.
        assert!(pick_append_only_candidates(&entries(&[30 * 1024; 31]), &cfg).is_none());
    }

    /// With a trigger above the pick width, the Small tier qualifies by count at the trigger,
    /// and its candidate still keeps at most `max_files_per_pick` paths, as
    /// [`pick_candidates`] does.
    #[test]
    fn pick_append_only_candidates_keeps_at_most_a_pick_of_paths() {
        let cfg = CompactionPickerConfig::new(8, 4, 256 * 1024 * 1024);
        assert!(
            pick_append_only_candidates(&entries(&[1024; 7]), &cfg).is_none(),
            "below the trigger"
        );
        let candidate = pick_append_only_candidates(&entries(&[1024; 8]), &cfg)
            .expect("the trigger's count qualifies");
        assert_eq!(candidate.paths.len(), 4, "at most a pick of paths");
        assert_eq!(candidate.total_bytes, 4 * 1024);
    }

    /// A pass limited to fewer files than a pick (`max_merge_files`) takes a
    /// window of that many files that the size-ratio rule allows, not the
    /// first files of a pick: past the tiny bound, no file holds more than
    /// twice the bytes of the smaller files merged with it. Qualifying is not
    /// changed by the limit.
    #[test]
    fn a_pass_limited_to_fewer_files_keeps_the_size_ratio_rule() {
        const MIB: u64 = 1024 * 1024;
        // Target 256 MiB: tiny below 4 MiB, small below 64 MiB.
        let cfg = CompactionPickerConfig::new(3, 3, 256 * MIB);
        let files: Vec<FileEntry<String>> = [5 * MIB, 15 * MIB, 20 * MIB]
            .into_iter()
            .enumerate()
            .map(|(index, size)| FileEntry {
                path: format!("file{index}"),
                size_bytes: size,
            })
            .collect();
        // Unlimited: 20 MiB is at most twice the 20 MiB before it, so all three.
        let all = pick_append_only_candidates(&files, &cfg).expect("three files qualify");
        assert_eq!(all.paths, ["file0", "file1", "file2"].map(String::from));
        // Two files: 15 MiB holds more than twice 5 MiB, so the first two
        // break the rule; 20 MiB is at most twice 15 MiB.
        let two = CompactionPickerConfig {
            max_merge_files: 2,
            ..cfg
        };
        let limited = pick_append_only_candidates(&files, &two).expect("still qualifies");
        assert_eq!(limited.tier, Tier::Small);
        assert_eq!(limited.paths, ["file1", "file2"].map(String::from));
        assert_eq!(limited.total_bytes, 35 * MIB);
    }

    /// A key whose smallest files, cut to the pass's file budget, break the
    /// size-ratio rule merges a later window of its files that keeps it, as
    /// the unpartitioned picker does, rather than being skipped.
    #[test]
    fn a_keyed_pass_cut_to_fewer_files_slides_to_a_window_the_size_rule_allows() {
        const MIB: u64 = 1024 * 1024;
        // Target 256 MiB: tiny below 4 MiB, small below 64 MiB.
        let cfg = CompactionPickerConfig::new(3, 3, 256 * MIB);
        let key = || {
            vec![
                [5 * MIB, 15 * MIB, 20 * MIB]
                    .into_iter()
                    .enumerate()
                    .map(|(index, size)| FileEntry {
                        path: format!("file{index}"),
                        size_bytes: size,
                    })
                    .collect::<Vec<_>>(),
            ]
        };
        let all = pick_keyed_candidates(key(), Tier::Small, 3, u64::MAX, &cfg)
            .expect("the key's three files merge");
        assert_eq!(all.paths, ["file0", "file1", "file2"].map(String::from));
        // Two files: 15 MiB holds more than twice 5 MiB; 20 MiB at most twice 15.
        for (max_files, limited_cfg) in [
            (2, cfg.clone()),
            (
                3,
                CompactionPickerConfig {
                    max_merge_files: 2,
                    ..cfg
                },
            ),
        ] {
            let limited =
                pick_keyed_candidates(key(), Tier::Small, max_files, u64::MAX, &limited_cfg)
                    .expect("a later window of the key merges");
            assert_eq!(limited.paths, ["file1", "file2"].map(String::from));
            assert_eq!(limited.total_bytes, 35 * MIB);
        }
    }

    #[test]
    fn a_two_file_keyed_pick_falls_back_only_when_no_key_has_a_window() {
        const MIB: u64 = 1024 * 1024;
        let cfg = CompactionPickerConfig::new(2, 2, 256 * MIB);
        let key = |sizes: &[u64]| {
            sizes
                .iter()
                .map(|&size| FileEntry {
                    path: size,
                    size_bytes: size * MIB,
                })
                .collect::<Vec<_>>()
        };
        // All three files together reach 64 MiB, but neither adjacent pair
        // leaves Small or meets the size ratio. A later key's valid pair wins.
        let first = || key(&[45, 5, 15]);
        let picked = pick_keyed_candidates([first(), key(&[8, 9])], Tier::Small, 2, u64::MAX, &cfg)
            .expect("the second key holds a pair");
        assert_eq!(picked.paths, [8, 9]);

        // Neither key has a valid pair. The key with fewer total bytes goes first.
        let picked =
            pick_keyed_candidates([key(&[6, 16, 46]), first()], Tier::Small, 2, u64::MAX, &cfg)
                .expect("the first key's two smallest files merge");
        assert_eq!(picked.paths, [5, 15]);
        assert_eq!(picked.total_bytes, 20 * MIB);
    }

    #[test]
    fn tiers_derived_from_target_size() {
        let tiers = CompactionTiers::from_target_file_size_bytes(128 * 1024 * 1024);
        assert_eq!(tiers.small_max_bytes, 32 * 1024 * 1024);
        assert_eq!(tiers.mid_max_bytes, 64 * 1024 * 1024);
        assert_eq!(tiers.target_file_size, 128 * 1024 * 1024);
    }

    #[test]
    fn tier_classify_assigns_correct_buckets() {
        let tiers = CompactionTiers::from_target_file_size_bytes(128 * 1024 * 1024);
        assert_eq!(Tier::classify(1, &tiers), Some(Tier::Small));
        assert_eq!(
            Tier::classify(32 * 1024 * 1024 - 1, &tiers),
            Some(Tier::Small)
        );
        assert_eq!(Tier::classify(32 * 1024 * 1024, &tiers), Some(Tier::Mid));
        assert_eq!(
            Tier::classify(64 * 1024 * 1024 - 1, &tiers),
            Some(Tier::Mid)
        );
        assert_eq!(Tier::classify(64 * 1024 * 1024, &tiers), None);
        assert_eq!(Tier::classify(u64::MAX, &tiers), None);
    }

    /// The writer closes files near the target, most often below it. A file of
    /// half the target or more is settled: merging such files would write as many
    /// files back, so every Mid pass would pick them again.
    #[test]
    fn files_of_half_the_target_or_more_are_settled() {
        const MIB: u64 = 1024 * 1024;
        let cfg = CompactionPickerConfig::new(4, 32, 256 * MIB);
        assert!(
            pick_candidates(entries(&[200 * MIB; 5]), &cfg).is_none(),
            "full files below the target are settled"
        );
        let candidate = pick_candidates(entries(&[100 * MIB; 4]), &cfg)
            .expect("files under half the target merge");
        assert_eq!(
            (candidate.tier, candidate.paths.len()),
            (Tier::Mid, 4),
            "four Mid files hold the target's bytes"
        );
    }

    /// Past the tiny bound, a file joins a Small merge only when it holds at most
    /// twice the bytes of the others merged with it, or when the merge leaves the
    /// tier: a merge output is not rewritten with every few new files until it
    /// leaves the tier.
    #[test]
    fn a_small_merge_leaves_a_larger_merge_output_out() {
        const MIB: u64 = 1024 * 1024;
        // Tiny below 4 MiB, Small below 64 MiB.
        let cfg = CompactionPickerConfig::new(4, 32, 256 * MIB);
        let keyed = |sizes: &[u64]| {
            pick_keyed_candidates(vec![entries(sizes)], Tier::Small, 32, u64::MAX, &cfg)
                .map(|candidate| candidate.total_bytes)
        };

        // A merge output and four new files that together leave the tier merge:
        // the output is rewritten once more, into the Mid tier.
        let files = mergeable_files_of_key(entries(&[60 * MIB, MIB, MIB, MIB, MIB]), &cfg.tiers);
        assert_eq!(files.len(), 5);
        // Short of the tier's bound, the merge would rewrite 50 MiB for 4 MiB:
        // the four new files cannot qualify a pass on their own.
        let files = mergeable_files_of_key(entries(&[50 * MIB, MIB, MIB, MIB, MIB]), &cfg.tiers);
        assert_eq!(files.len(), 4);
        assert!(pick_candidates(files.clone(), &cfg).is_none());
        assert!(pick_append_only_candidates(&files, &cfg).is_none());
        // A key's new files merge without its merge output.
        let mut snowball = vec![300 * 1024; 10];
        snowball.push(50 * MIB);
        assert_eq!(keyed(&snowball), Some(10 * 300 * 1024));
        // Tiny files merge whatever their ratio.
        assert_eq!(
            keyed(&[100 * 1024, 500 * 1024, MIB, 2 * MIB]),
            Some(3_672 * 1024)
        );
        // Files of a size merge.
        assert_eq!(keyed(&[15 * MIB; 4]), Some(60 * MIB));
        // A smaller file merges with larger ones that each hold at most twice the
        // bytes of the rest.
        assert_eq!(keyed(&[5 * MIB, 20 * MIB, 20 * MIB]), Some(45 * MIB));
        // No two files make a merge.
        assert_eq!(keyed(&[5 * MIB, 20 * MIB]), None);
    }

    /// Two tiny files do not hide the tier's larger files: a Small merge drops
    /// only its largest files, each while it holds more than twice the bytes of
    /// the rest. A pick cut to fewer files keeps what one merge of those takes.
    #[test]
    fn tiny_files_do_not_hide_larger_small_files() {
        const MIB: u64 = 1024 * 1024;
        let cfg = CompactionPickerConfig::new(4, 32, 256 * MIB);
        let mut sizes = vec![MIB, MIB];
        sizes.extend([20 * MIB; 30]);

        let files = mergeable_files_of_key(entries(&sizes), &cfg.tiers);
        assert_eq!(files.len(), 32);
        let candidate = pick_candidates(files, &cfg).expect("the Small tier qualifies");
        assert_eq!(
            (candidate.tier, candidate.paths.len(), candidate.total_bytes),
            (Tier::Small, 32, 602 * MIB)
        );
        let keyed = |max_files: usize| {
            pick_keyed_candidates(
                vec![entries(&sizes)],
                Tier::Small,
                max_files,
                u64::MAX,
                &cfg,
            )
            .map(|candidate| (candidate.paths.len(), candidate.total_bytes))
        };
        assert_eq!(keyed(32), Some((32, 602 * MIB)));

        // Three files would merge a 20 MiB file into 2 MiB: only the tiny ones merge.
        assert_eq!(keyed(3), Some((2, 2 * MIB)));
        let three = CompactionPickerConfig::new(2, 3, 256 * MIB);
        let candidate = pick_candidates(entries(&sizes), &three).expect("the Small tier qualifies");
        assert_eq!((candidate.paths.len(), candidate.total_bytes), (2, 2 * MIB));
    }

    /// A key that takes no more writes, such as a closed hour, merges its largest
    /// Small file once the merge leaves the tier. Short of that it keeps its
    /// files, each more than twice the bytes of the smaller ones.
    #[test]
    fn a_closed_keys_small_files_merge_once_the_merge_leaves_the_tier() {
        const MIB: u64 = 1024 * 1024;
        let cfg = CompactionPickerConfig::new(4, 32, 256 * MIB);
        let keyed = |sizes: &[u64]| {
            pick_keyed_candidates(vec![entries(sizes)], Tier::Small, 32, u64::MAX, &cfg)
                .map(|candidate| candidate.total_bytes)
        };
        assert_eq!(keyed(&[20 * MIB, 55 * MIB]), Some(75 * MIB));
        assert_eq!(keyed(&[3 * MIB, 12 * MIB, 60 * MIB]), Some(75 * MIB));
        assert_eq!(keyed(&[MIB, 30 * MIB]), None);
    }

    /// A pick narrower than the tier moves to the next window of files when the
    /// smallest files hold no merge.
    #[test]
    fn a_narrow_pick_moves_past_files_that_merge_with_nothing() {
        const MIB: u64 = 1024 * 1024;
        let four = CompactionPickerConfig::new(4, 4, 256 * MIB);
        let sizes = [
            MIB,
            4 * MIB,
            11 * MIB,
            33 * MIB,
            33 * MIB,
            33 * MIB,
            33 * MIB,
        ];
        let candidate = pick_candidates(entries(&sizes), &four).expect("the Small tier qualifies");
        assert_eq!(
            (candidate.paths.len(), candidate.total_bytes),
            (4, 81 * MIB)
        );
        let two = CompactionPickerConfig::new(2, 2, 256 * MIB);
        let candidate = pick_candidates(entries(&[5 * MIB, 20 * MIB, 20 * MIB, 20 * MIB]), &two)
            .expect("the Small tier qualifies");
        assert_eq!(
            (candidate.paths.len(), candidate.total_bytes),
            (2, 40 * MIB)
        );
    }

    #[test]
    fn a_two_file_pick_still_merges_a_qualifying_small_tier() {
        const MIB: u64 = 1024 * 1024;
        let two = CompactionPickerConfig::new(2, 2, 256 * MIB);
        let picked = pick_candidates(entries(&[5 * MIB, 15 * MIB, 45 * MIB]), &two)
            .expect("a qualifying Small tier merges something");
        assert_eq!(picked.paths, ["file_0000.vortex", "file_0001.vortex"]);
        assert_eq!(picked.total_bytes, 20 * MIB);
    }

    /// Under sustained writes the Small tier can qualify again by the end of
    /// every pass. Mid goes first once it holds more files than Small, so its
    /// backlog stays bounded.
    #[test]
    fn mid_goes_first_once_it_holds_more_files_than_small() {
        const MIB: u64 = 1024 * 1024;
        let cfg = default_cfg();
        let mut sizes = vec![16 * MIB; 8];
        sizes.extend(vec![100 * MIB; 9]);
        let candidate = pick_candidates(entries(&sizes), &cfg).expect("both tiers qualify");
        assert_eq!((candidate.tier, candidate.paths.len()), (Tier::Mid, 9));
    }

    #[test]
    fn picker_handles_empty_input() {
        let cfg = default_cfg();
        assert!(pick_candidates(std::iter::empty::<FileEntry<String>>(), &cfg).is_none());
    }

    #[test]
    fn picker_returns_none_when_below_trigger_count() {
        let cfg = default_cfg();
        // 7 small files of 5 MiB each — below trigger_files = 8.
        let files = entries(&[5 * 1024 * 1024; 7]);
        assert!(pick_candidates(files.iter().cloned(), &cfg).is_none());
    }

    #[test]
    fn picker_returns_none_when_total_bytes_below_target() {
        let cfg = default_cfg();
        // 8 small files of 1 MiB each — meets trigger_files but total = 8 MiB,
        // well below the 64 MiB Small-tier byte threshold (target_size / 4).
        let files = entries(&[1024 * 1024; 8]);
        assert!(pick_candidates(files.iter().cloned(), &cfg).is_none());
    }

    #[test]
    fn picker_picks_small_tier_first() {
        let cfg = default_cfg();
        // 8 small (16 MiB) + 8 mid (64 MiB). Both tiers are eligible (total
        // 128 MiB and 512 MiB respectively). The picker should choose Small
        // first.
        let mut sizes = vec![16 * 1024 * 1024; 8];
        sizes.extend(vec![64 * 1024 * 1024; 8]);
        let files = entries(&sizes);
        let candidate = pick_candidates(files.iter().cloned(), &cfg).expect("expected a candidate");
        assert_eq!(candidate.tier, Tier::Small);
        assert_eq!(candidate.paths.len(), 8);
        assert_eq!(candidate.total_bytes, 8 * 16 * 1024 * 1024);
    }

    #[test]
    fn picker_caps_at_max_files_per_pick() {
        // Target = 64 MiB → mid_max = 32 MiB, small_max = 16 MiB.
        // 10 small files of 10 MiB each. The whole Small tier totals 100 MiB,
        // which is above the 16 MiB Small-tier threshold, so the picker has
        // work and then caps the retained candidate paths at max_files_per_pick.
        let cfg = CompactionPickerConfig::new(2, 8, 64 * 1024 * 1024);
        let files = entries(&[10 * 1024 * 1024; 10]);
        let candidate = pick_candidates(files.iter().cloned(), &cfg).expect("expected a candidate");
        assert_eq!(
            candidate.paths.len(),
            8,
            "picker should grab exactly max_files_per_pick files"
        );
        assert_eq!(candidate.total_bytes, 8 * 10 * 1024 * 1024);
    }

    #[test]
    fn picker_returns_none_when_only_one_file_above_target() {
        let cfg = default_cfg();
        let files = entries(&[512 * 1024 * 1024]);
        assert!(pick_candidates(files.iter().cloned(), &cfg).is_none());
    }

    #[test]
    fn picker_picks_smallest_files_first_within_tier() {
        // Cap max_files_per_pick = 8 so the picker must choose 8 of 12 files.
        // Target = 128 MiB → small_max = 32 MiB. Sizes 17..28 MiB are all in
        // Small (< 32 MiB); the tier qualifies on all 12 files' bytes, and no
        // file holds more than twice the bytes of the smaller ones, so the pick
        // is the 8 smallest: 17..24 MiB.
        let cfg = CompactionPickerConfig::new(8, 8, 128 * 1024 * 1024);
        let sizes_mib: [u64; 12] = [25, 17, 27, 19, 28, 21, 23, 18, 26, 20, 22, 24];
        let sizes: Vec<u64> = sizes_mib.iter().map(|m| m * 1024 * 1024).collect();
        let files = entries(&sizes);
        let candidate = pick_candidates(files.iter().cloned(), &cfg).expect("expected a candidate");
        assert_eq!(candidate.tier, Tier::Small);
        assert_eq!(candidate.paths.len(), 8);

        // The 8 smallest by size: 17..24 (MiB).
        let expected_bytes: u64 = (17_u64..=24).map(|mb| mb * 1024 * 1024).sum();
        assert_eq!(candidate.total_bytes, expected_bytes);
    }

    /// A busy table reaches its Mid tier with many files in it. One pass takes
    /// the smallest of them that hold at most four target files of bytes, not
    /// a full pick of files: 100..=108 MiB hold 936 MiB, and the 109 MiB file
    /// would take the pass past 1 GiB.
    #[test]
    fn a_mid_pick_holds_at_most_four_target_files_of_bytes() {
        const MIB: u64 = 1024 * 1024;
        let cfg = default_cfg();
        // Largest first, so the pick is by size and not by position.
        let sizes: Vec<u64> = (100..=124).rev().map(|mib| mib * MIB).collect();
        let candidate = pick_candidates(entries(&sizes), &cfg).expect("the Mid tier qualifies");
        let mut picked = candidate.paths.clone();
        picked.sort_unstable();
        let expected: Vec<String> = (16..=24).map(|i| format!("file_{i:04}.vortex")).collect();
        assert_eq!(
            (candidate.tier, picked, candidate.total_bytes),
            (Tier::Mid, expected, 936 * MIB)
        );
    }

    /// Files that fill the budget to the byte are all taken, and the next is not.
    #[test]
    fn a_mid_pick_fills_its_byte_budget_exactly() {
        const MIB: u64 = 1024 * 1024;
        let cfg = default_cfg();
        let candidate =
            pick_candidates(entries(&[64 * MIB; 20]), &cfg).expect("the Mid tier qualifies");
        assert_eq!(
            (candidate.tier, candidate.paths.len(), candidate.total_bytes),
            (Tier::Mid, 16, 1024 * MIB)
        );
    }

    /// A pick still merges when two files alone are past the budget, which a
    /// target under a file's size makes possible: a tier that qualifies merges.
    #[test]
    fn a_mid_pick_takes_two_files_whatever_the_budget() {
        let tiers = CompactionTiers {
            small_max_bytes: 10,
            mid_max_bytes: 100,
            target_file_size: 20,
            wide_last_merge: false,
        };
        let cfg = CompactionPickerConfig {
            trigger_files: 2,
            max_files_per_pick: 32,
            max_merge_files: usize::MAX,
            tiers,
        };
        let candidate =
            pick_candidates(entries(&[90, 70, 60]), &cfg).expect("the Mid tier qualifies");
        let mut picked = candidate.paths.clone();
        picked.sort_unstable();
        assert_eq!(
            (candidate.tier, picked, candidate.total_bytes),
            (
                Tier::Mid,
                vec![
                    "file_0001.vortex".to_string(),
                    "file_0002.vortex".to_string()
                ],
                130
            )
        );
    }

    #[test]
    fn picker_promotes_to_mid_tier_when_small_tier_drained() {
        let cfg = default_cfg();
        // Simulate post-merge state: small tier is empty, mid tier has 8 files
        // totaling > 256 MiB.
        let files = entries(&[64 * 1024 * 1024; 8]);
        let candidate = pick_candidates(files.iter().cloned(), &cfg).expect("expected a candidate");
        assert_eq!(candidate.tier, Tier::Mid);
    }

    /// Failures in a row double the pause, and a pass that declines between them
    /// keeps it. A pass that commits ends it, and so does a quiet spell: a failure
    /// long after the last pause ended starts at the shortest pause again.
    #[test]
    fn the_failure_pause_doubles_until_a_pass_commits_or_failures_stop() {
        let backoff = CompactionBackoff::default();
        backoff.record(&Err::<bool, ()>(()), Instant::now());
        backoff.end_pause();
        backoff.record(&Ok::<bool, ()>(false), Instant::now());
        assert_eq!(
            backoff.last_pause(),
            Some(COMPACTION_FAILURE_BACKOFF_MIN),
            "a pass that declines keeps the pause"
        );
        backoff.record(&Err::<bool, ()>(()), Instant::now());
        assert_eq!(
            backoff.last_pause(),
            Some(COMPACTION_FAILURE_BACKOFF_MIN * 2),
            "a failure in a row doubles it"
        );
        backoff.record(&Ok::<bool, ()>(true), Instant::now());
        assert_eq!(backoff.last_pause(), None, "a pass that commits ends it");
        assert_eq!(backoff.current_pause(), None);

        // The window runs for the longest pause from when the last pause ended,
        // to when the next failing pass started.
        let second = Duration::from_secs(1);
        let minute = Duration::from_secs(60);
        let start = Instant::now();
        backoff.record_at(&Err::<bool, ()>(()), start, start, 1000);
        let ended = start + COMPACTION_FAILURE_BACKOFF_MIN;
        let inside = ended + COMPACTION_FAILURE_BACKOFF_MAX.saturating_sub(second);
        backoff.record_at(&Err::<bool, ()>(()), inside, inside, 1000);
        assert_eq!(
            backoff.last_pause(),
            Some(COMPACTION_FAILURE_BACKOFF_MIN * 2),
            "a failure just inside the window doubles the pause"
        );
        let ended = inside + COMPACTION_FAILURE_BACKOFF_MIN * 2;
        let late = ended + COMPACTION_FAILURE_BACKOFF_MAX + second;
        backoff.record_at(&Err::<bool, ()>(()), late, late, 1000);
        assert_eq!(
            backoff.last_pause(),
            Some(COMPACTION_FAILURE_BACKOFF_MIN),
            "a failure past the window starts over"
        );

        // A pass that starts as the pause ends and fails long after is the next
        // failure in a row, and pauses for as long as it ran.
        let ended = late + COMPACTION_FAILURE_BACKOFF_MIN;
        let failed = ended + COMPACTION_FAILURE_BACKOFF_MAX + minute;
        backoff.record_at(&Err::<bool, ()>(()), ended, failed, 1000);
        assert_eq!(
            backoff.last_pause(),
            Some(COMPACTION_FAILURE_BACKOFF_MAX),
            "a pass that ran past the longest pause pauses for the longest"
        );
        backoff.record_at(&Ok::<bool, ()>(true), failed, failed, 1000);
        let started = failed + minute;
        let failed = started + 3 * minute;
        backoff.record_at(&Err::<bool, ()>(()), started, failed, 1000);
        assert_eq!(
            backoff.last_pause(),
            Some(3 * minute),
            "a first failure that ran three minutes pauses three minutes"
        );
        // A pass that starts just inside the window and fails just past it, sooner
        // than the doubled pause, is the next failure in a row: the window runs to
        // when it started.
        backoff.record_at(&Ok::<bool, ()>(true), failed, failed, 1000);
        let start = failed + minute;
        backoff.record_at(&Err::<bool, ()>(()), start, start, 1000);
        let ended = start + COMPACTION_FAILURE_BACKOFF_MIN;
        let half_second = Duration::from_millis(500);
        let started = ended + COMPACTION_FAILURE_BACKOFF_MAX.saturating_sub(half_second);
        let failed = started + second;
        backoff.record_at(&Err::<bool, ()>(()), started, failed, 1000);
        assert_eq!(
            backoff.last_pause(),
            Some(2 * second),
            "a pass that started inside the window doubles the pause, though it failed past it"
        );

        // A first failure pauses for as long as its pass ran, and each failure in a
        // row doubles that, as a commit ends the run.
        backoff.record_at(&Ok::<bool, ()>(true), failed, failed, 1000);
        let started = failed + minute;
        let ran = Duration::from_millis(1_800);
        backoff.record_at(&Err::<bool, ()>(()), started, started + ran, 1000);
        assert_eq!(
            backoff.last_pause(),
            Some(ran),
            "a first failure pauses as long as it ran"
        );
        let started = started + 2 * ran;
        backoff.record_at(&Err::<bool, ()>(()), started, started + ran, 1000);
        assert_eq!(
            backoff.last_pause(),
            Some(2 * ran),
            "the next failure in a row doubles it"
        );
        backoff.record_at(&Ok::<bool, ()>(true), started + ran, started + ran, 1000);
        let started = started + 2 * ran;
        backoff.record_at(&Err::<bool, ()>(()), started, started + ran, 1000);
        assert_eq!(
            backoff.last_pause(),
            Some(ran),
            "a commit ends the run, so the next failure starts it again"
        );
    }

    /// Each pause is spread by up to a fifth either way, so tables that fail together
    /// retry apart, and never past the longest pause. The next failure in a row
    /// doubles the pause before its spread.
    #[test]
    fn a_failure_pause_is_spread_by_up_to_a_fifth() {
        let lengths: Vec<Duration> = (0..64)
            .map(|_| {
                let backoff = CompactionBackoff::default();
                backoff.record(&Err::<bool, ()>(()), Instant::now());
                assert_eq!(backoff.last_pause(), Some(COMPACTION_FAILURE_BACKOFF_MIN));
                backoff
                    .current_pause()
                    .map(|(length, _)| length)
                    .expect("the failure pauses the pass")
            })
            .collect();
        let shortest = COMPACTION_FAILURE_BACKOFF_MIN * 4 / 5;
        let longest = COMPACTION_FAILURE_BACKOFF_MIN * 6 / 5;
        assert!(
            lengths
                .iter()
                .all(|length| (shortest..=longest).contains(length)),
            "{lengths:?}"
        );
        assert!(
            lengths.iter().any(|length| *length != lengths[0]),
            "the pauses differ: {lengths:?}"
        );

        let backoff = CompactionBackoff::default();
        let now = Instant::now();
        backoff.record_at(&Err::<bool, ()>(()), now, now, 1200);
        assert_eq!(
            backoff.current_pause().map(|(length, _)| length),
            Some(COMPACTION_FAILURE_BACKOFF_MIN * 6 / 5)
        );
        let started = now + COMPACTION_FAILURE_BACKOFF_MIN * 2;
        backoff.record_at(&Err::<bool, ()>(()), started, started, 1200);
        assert_eq!(
            backoff.last_pause(),
            Some(COMPACTION_FAILURE_BACKOFF_MIN * 2),
            "the next failure doubles the length before the spread"
        );
        let started = started + COMPACTION_FAILURE_BACKOFF_MAX;
        backoff.record_at(
            &Err::<bool, ()>(()),
            started,
            started + COMPACTION_FAILURE_BACKOFF_MAX,
            1200,
        );
        assert_eq!(
            backoff.pause.lock().map(|pause| pause.length),
            Some(COMPACTION_FAILURE_BACKOFF_MAX),
            "the spread never takes a pause past the longest"
        );
    }

    /// A pause is attributed to a pass only when a failure since that pass began
    /// started it.
    #[test]
    fn a_pause_belongs_to_the_failure_that_started_it() {
        let backoff = CompactionBackoff::default();
        let started = Instant::now();
        backoff.record_at(&Err::<bool, ()>(()), started, started, 1000);
        let before = started
            .checked_sub(Duration::from_secs(1))
            .expect("an earlier instant");
        assert_eq!(
            backoff
                .pause_started_since(before)
                .map(|(length, _)| length),
            Some(COMPACTION_FAILURE_BACKOFF_MIN),
            "a pass that began before the failure started the pause"
        );
        assert_eq!(
            backoff.pause_started_since(started + Duration::from_millis(1)),
            None,
            "a pass that began after the failure did not"
        );
    }

    #[test]
    fn picker_skips_settled_files() {
        let cfg = default_cfg();
        // All files at exactly target size — none are candidates.
        let files = entries(&[256 * 1024 * 1024; 16]);
        assert!(pick_candidates(files.iter().cloned(), &cfg).is_none());
    }

    #[test]
    fn picker_threshold_uses_tier_total_not_picked_subset() {
        // Regression: 100 files of 2 MiB each (200 MiB tier total) used to be
        // skipped because the smallest 32 only sum to 64 MiB. The eligibility
        // check should consider the whole tier's bytes, not just the picked
        // subset — otherwise tiny-but-numerous files would never trigger
        // compaction.
        let cfg = CompactionPickerConfig::new(8, 32, 128 * 1024 * 1024);
        let files = entries(&[2 * 1024 * 1024; 100]);
        let candidate = pick_candidates(files.iter().cloned(), &cfg)
            .expect("expected a candidate from 100 small files");
        assert_eq!(candidate.tier, Tier::Small);
        assert_eq!(candidate.paths.len(), 32);
        // `total_bytes` on the candidate reports the picked subset, not the
        // whole tier — 32 * 2 MiB.
        assert_eq!(candidate.total_bytes, 32 * 2 * 1024 * 1024);
    }

    #[test]
    fn picker_config_enforces_minimum_trigger_files() {
        // trigger_files=0 should be clamped to 2 (a single file can't be
        // compacted).
        let cfg = CompactionPickerConfig::new(0, 32, 128 * 1024 * 1024);
        assert!(cfg.trigger_files >= 2);
    }

    #[test]
    fn picker_config_enforces_minimum_max_files_per_pick() {
        // max_files_per_pick=0 should be clamped to 2 as well.
        let cfg = CompactionPickerConfig::new(8, 0, 128 * 1024 * 1024);
        assert!(cfg.max_files_per_pick >= 2);
    }

    // ------------------------------------------------------------------
    // Active compaction pass tracker tests
    // ------------------------------------------------------------------

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn compaction_pass_tracker_drains_when_guard_drops() {
        let tracker = Arc::new(CompactionPassTracker::default());
        let guard = tracker.start();
        assert_eq!(tracker.in_flight(), 1);

        let drain_tracker = Arc::clone(&tracker);
        let drain = tokio::spawn(async move { drain_tracker.drain(Duration::from_secs(5)).await });

        // Give the drain task a chance to observe the active pass and register
        // for notification, then finish the pass.
        tokio::task::yield_now().await;
        drop(guard);

        let drained = tokio::time::timeout(Duration::from_secs(1), drain)
            .await
            .expect("drain should not wait for its full timeout")
            .expect("drain task should not panic");
        assert!(drained);
        assert_eq!(tracker.in_flight(), 0);
    }

    // ------------------------------------------------------------------
    // BackgroundCompactor smoke tests
    // ------------------------------------------------------------------

    struct CountingRunner {
        name: String,
        calls: Arc<std::sync::atomic::AtomicU32>,
        ticks: Arc<std::sync::atomic::AtomicU32>,
        stopped: Arc<std::sync::atomic::AtomicU32>,
    }

    #[async_trait::async_trait]
    impl CompactionRunner for CountingRunner {
        async fn run_compaction_trigger(&self) -> Result<bool, String> {
            self.calls
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            Ok(false)
        }

        fn compaction_target_name(&self) -> &str {
            &self.name
        }

        fn on_background_tick(&self) {
            self.ticks.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        }

        fn periodic_compaction_stopped(&self) {
            self.stopped
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn background_compactor_ticks_at_interval_and_stops_on_shutdown() {
        let calls = Arc::new(std::sync::atomic::AtomicU32::new(0));
        let runner = Arc::new(CountingRunner {
            name: "test_table".to_string(),
            calls: Arc::clone(&calls),
            ticks: Arc::new(std::sync::atomic::AtomicU32::new(0)),
            stopped: Arc::new(std::sync::atomic::AtomicU32::new(0)),
        });

        let weak: Weak<dyn CompactionRunner> =
            Arc::downgrade(&runner) as Weak<dyn CompactionRunner>;
        let semaphore = Arc::new(Semaphore::new(1));
        let compactor = BackgroundCompactor::spawn(weak, Duration::from_secs(1), semaphore)
            .expect("scheduler should spawn with non-zero interval");

        // Advance a few intervals.
        for _ in 0..3 {
            tokio::time::advance(Duration::from_secs(1)).await;
            tokio::task::yield_now().await;
            tokio::task::yield_now().await;
        }

        // Dropping the compactor signals shutdown and aborts the task.
        drop(compactor);

        let observed = calls.load(std::sync::atomic::Ordering::Relaxed);
        assert!(
            (1..=5).contains(&observed),
            "expected background task to fire between 1 and 5 times, got {observed}"
        );
    }

    /// Runner whose compaction takes a beat and records when it *finishes*.
    struct DrainRunner {
        name: String,
        started: Arc<std::sync::atomic::AtomicU32>,
        completed: Arc<std::sync::atomic::AtomicBool>,
    }

    #[async_trait::async_trait]
    impl CompactionRunner for DrainRunner {
        async fn run_compaction_trigger(&self) -> Result<bool, String> {
            self.started
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            tokio::time::sleep(Duration::from_millis(200)).await;
            self.completed
                .store(true, std::sync::atomic::Ordering::SeqCst);
            Ok(true)
        }

        fn compaction_target_name(&self) -> &str {
            &self.name
        }

        fn periodic_compaction_stopped(&self) {}
    }

    /// Dropping the compactor while a compaction is in flight must let it finish
    /// (drain) rather than abort it mid-write, while `Drop` itself returns
    /// promptly from the caller's thread.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn background_compactor_drains_in_flight_compaction_on_drop() {
        use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};

        let started = Arc::new(AtomicU32::new(0));
        let completed = Arc::new(AtomicBool::new(false));
        let runner = Arc::new(DrainRunner {
            name: "drain_test".to_string(),
            started: Arc::clone(&started),
            completed: Arc::clone(&completed),
        });
        let weak: Weak<dyn CompactionRunner> =
            Arc::downgrade(&runner) as Weak<dyn CompactionRunner>;
        let semaphore = Arc::new(Semaphore::new(1));
        let compactor = BackgroundCompactor::spawn(weak, Duration::from_millis(10), semaphore)
            .expect("scheduler should spawn with non-zero interval");

        // Wait until a compaction is actually in flight (started, not finished).
        for _ in 0..400 {
            if started.load(Ordering::SeqCst) > 0 && !completed.load(Ordering::SeqCst) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert!(
            started.load(Ordering::SeqCst) > 0 && !completed.load(Ordering::SeqCst),
            "a compaction should be in flight before we drop the compactor"
        );

        drop(compactor);

        for _ in 0..400 {
            if completed.load(Ordering::SeqCst) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }

        assert!(
            completed.load(Ordering::SeqCst),
            "Drop must drain the in-flight compaction to completion, not abort it mid-write"
        );
    }

    #[test]
    fn background_compactor_returns_none_when_interval_is_zero() {
        let runner = Arc::new(CountingRunner {
            name: "test_table".to_string(),
            calls: Arc::new(std::sync::atomic::AtomicU32::new(0)),
            ticks: Arc::new(std::sync::atomic::AtomicU32::new(0)),
            stopped: Arc::new(std::sync::atomic::AtomicU32::new(0)),
        });
        let weak: Weak<dyn CompactionRunner> =
            Arc::downgrade(&runner) as Weak<dyn CompactionRunner>;
        let semaphore = Arc::new(Semaphore::new(1));
        assert!(BackgroundCompactor::spawn(weak, Duration::ZERO, semaphore).is_none());
    }

    /// What a [`CountingRunner`] counted: triggers run, ticks, and stop calls.
    struct RunnerCounts {
        calls: Arc<std::sync::atomic::AtomicU32>,
        ticks: Arc<std::sync::atomic::AtomicU32>,
        stopped: Arc<std::sync::atomic::AtomicU32>,
    }

    impl RunnerCounts {
        fn read(&self) -> (u32, u32, u32) {
            use std::sync::atomic::Ordering::SeqCst;
            (
                self.calls.load(SeqCst),
                self.ticks.load(SeqCst),
                self.stopped.load(SeqCst),
            )
        }
    }

    fn counting_runner(name: &str) -> (Arc<CountingRunner>, RunnerCounts) {
        use std::sync::atomic::AtomicU32;
        let counts = RunnerCounts {
            calls: Arc::new(AtomicU32::new(0)),
            ticks: Arc::new(AtomicU32::new(0)),
            stopped: Arc::new(AtomicU32::new(0)),
        };
        let runner = Arc::new(CountingRunner {
            name: name.to_string(),
            calls: Arc::clone(&counts.calls),
            ticks: Arc::clone(&counts.ticks),
            stopped: Arc::clone(&counts.stopped),
        });
        (runner, counts)
    }

    /// Runner whose compaction trigger panics; counts the stop calls it gets.
    struct PanickingRunner {
        stopped: Arc<std::sync::atomic::AtomicU32>,
    }

    #[async_trait::async_trait]
    impl CompactionRunner for PanickingRunner {
        async fn run_compaction_trigger(&self) -> Result<bool, String> {
            panic!("a compaction pass panicked");
        }

        fn compaction_target_name(&self) -> &'static str {
            "panicking_runner"
        }

        fn periodic_compaction_stopped(&self) {
            self.stopped
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        }
    }

    /// Whether `compactor`'s task has ended.
    fn task_ended(compactor: &BackgroundCompactor) -> bool {
        compactor
            .handle
            .as_ref()
            .is_some_and(tokio::task::JoinHandle::is_finished)
    }

    /// Yield to the other tasks, up to 1,000 times, until `done` holds; report
    /// whether it does.
    async fn yields_until(mut done: impl FnMut() -> bool) -> bool {
        for _ in 0..1_000 {
            if done() {
                return true;
            }
            tokio::task::yield_now().await;
        }
        done()
    }

    /// A compactor whose compaction semaphore closes while its runner lives
    /// ends, reads as stopped, and tells its runner once. The test holds the
    /// semaphore's only permit, so the tick that wakes waits on it and runs no
    /// trigger.
    #[tokio::test(start_paused = true)]
    async fn a_compactor_whose_semaphore_closes_stops_and_tells_its_runner_once() {
        let (runner, counts) = counting_runner("closed_semaphore");
        let semaphore = Arc::new(Semaphore::new(1));
        let permit = Arc::clone(&semaphore)
            .acquire_owned()
            .await
            .expect("the semaphore is open");
        let compactor = BackgroundCompactor::spawn(
            Arc::downgrade(&runner) as Weak<dyn CompactionRunner>,
            Duration::from_secs(1),
            Arc::clone(&semaphore),
        )
        .expect("a compactor with a non-zero interval spawns");
        tokio::time::sleep(Duration::from_secs(1)).await;
        let woke = yields_until(|| counts.read().1 == 1).await;
        let blocked = !yields_until(|| task_ended(&compactor)).await;
        let running_while_blocked = compactor.is_running();
        semaphore.close();
        let ended = yields_until(|| task_ended(&compactor)).await;
        drop(permit);
        assert_eq!(
            (
                (woke, blocked, running_while_blocked),
                ended,
                compactor.is_running(),
                counts.read()
            ),
            ((true, true, true), true, false, (0, 1, 1)),
            "a closed semaphore ends the compactor, which tells its runner once"
        );
    }

    /// A compactor whose runner is dropped between wakes reads as stopped at
    /// once, before its task wakes to find the runner gone; the task then ends
    /// at that wake and tells no one. Between wakes the task holds no
    /// reference to its runner.
    #[tokio::test(start_paused = true)]
    async fn a_compactor_reads_as_stopped_once_its_runner_drops_and_tells_no_one() {
        let (runner, counts) = counting_runner("dropped_runner");
        let compactor = BackgroundCompactor::spawn(
            Arc::downgrade(&runner) as Weak<dyn CompactionRunner>,
            Duration::from_secs(1),
            Arc::new(Semaphore::new(1)),
        )
        .expect("a compactor with a non-zero interval spawns");
        tokio::time::sleep(Duration::from_secs(1)).await;
        let woke = yields_until(|| counts.read().0 == 1).await;
        let let_go = yields_until(|| Arc::strong_count(&runner) == 1).await;
        let running_before = compactor.is_running();
        drop(runner);
        let at_the_drop = (compactor.is_running(), task_ended(&compactor));
        tokio::time::sleep(Duration::from_secs(1)).await;
        let ended = yields_until(|| task_ended(&compactor)).await;
        assert_eq!(
            (
                (woke, let_go, running_before),
                at_the_drop,
                ended,
                compactor.is_running(),
                counts.read()
            ),
            ((true, true, true), (false, false), true, false, (1, 1, 0)),
            "a dropped runner reads as a stopped compactor before the task notices, \
             and no one is told"
        );
    }

    /// A compactor whose semaphore closes while its wake holds the runner's
    /// last reference still tells the runner: the test drops its own
    /// reference once the wake has upgraded its runner and waits on the permit
    /// the test holds.
    #[tokio::test(start_paused = true)]
    async fn a_compactor_tells_its_runner_it_stopped_while_holding_the_runners_last_reference() {
        let (runner, counts) = counting_runner("last_reference");
        let semaphore = Arc::new(Semaphore::new(1));
        let permit = Arc::clone(&semaphore)
            .acquire_owned()
            .await
            .expect("the semaphore is open");
        let compactor = BackgroundCompactor::spawn(
            Arc::downgrade(&runner) as Weak<dyn CompactionRunner>,
            Duration::from_secs(1),
            Arc::clone(&semaphore),
        )
        .expect("a compactor with a non-zero interval spawns");
        tokio::time::sleep(Duration::from_secs(1)).await;
        let woke = yields_until(|| counts.read().1 == 1).await;
        drop(runner);
        let running_on_the_wakes_reference = compactor.is_running();
        semaphore.close();
        let ended = yields_until(|| task_ended(&compactor)).await;
        drop(permit);
        assert_eq!(
            (
                (woke, running_on_the_wakes_reference),
                ended,
                compactor.is_running(),
                counts.read()
            ),
            ((true, true), true, false, (0, 1, 1)),
            "a compactor that stops mid-wake tells the runner it holds, even its last \
             reference"
        );
    }

    /// A compactor dropped while its runner lives, as the loser of two spawns
    /// for one table is, shuts down and tells no one: it did not stop on its
    /// own.
    #[tokio::test(start_paused = true)]
    async fn a_compactor_dropped_while_its_runner_lives_tells_no_one() {
        let (runner, counts) = counting_runner("dropped_compactor");
        let mut compactor = BackgroundCompactor::spawn(
            Arc::downgrade(&runner) as Weak<dyn CompactionRunner>,
            Duration::from_secs(1),
            Arc::new(Semaphore::new(1)),
        )
        .expect("a compactor with a non-zero interval spawns");
        tokio::time::sleep(Duration::from_secs(1)).await;
        let woke = yields_until(|| counts.read().0 == 1).await;
        // Keep the task's handle, so the test sees the task end; the drop
        // still signals the shutdown.
        let handle = compactor
            .handle
            .take()
            .expect("a spawned compactor holds its task's handle");
        drop(compactor);
        let ended = yields_until(|| handle.is_finished()).await;
        assert_eq!(
            (woke, ended, counts.read(), Arc::strong_count(&runner)),
            (true, true, (1, 1, 0), 1),
            "a dropped compactor shuts down without telling its live runner"
        );
    }

    /// A compactor whose pass panics while its runner lives ends, reads as
    /// stopped, and tells its runner once.
    #[tokio::test(start_paused = true)]
    async fn a_compactor_whose_pass_panics_stops_and_tells_its_runner_once() {
        let stopped = Arc::new(std::sync::atomic::AtomicU32::new(0));
        let runner = Arc::new(PanickingRunner {
            stopped: Arc::clone(&stopped),
        });
        let compactor = BackgroundCompactor::spawn(
            Arc::downgrade(&runner) as Weak<dyn CompactionRunner>,
            Duration::from_secs(1),
            Arc::new(Semaphore::new(1)),
        )
        .expect("a compactor with a non-zero interval spawns");
        tokio::time::sleep(Duration::from_secs(1)).await;
        let ended = yields_until(|| task_ended(&compactor)).await;
        assert_eq!(
            (
                ended,
                compactor.is_running(),
                stopped.load(std::sync::atomic::Ordering::SeqCst)
            ),
            (true, false, 1),
            "a panicked pass ends the compactor, which tells its runner once"
        );
    }

    /// A compactor whose runtime drops its task before the task's first poll
    /// reads as stopped and tells its runner once: its stop guard is built
    /// before the task is spawned and moved into the task, so dropping the
    /// unpolled task drops the guard.
    #[test]
    fn a_compactor_dropped_unpolled_with_its_runtime_stops_and_tells_its_runner_once() {
        let (runner, counts) = counting_runner("dropped_unpolled");
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .build()
            .expect("a current-thread runtime builds");
        let compactor = {
            let _entered = runtime.enter();
            BackgroundCompactor::spawn(
                Arc::downgrade(&runner) as Weak<dyn CompactionRunner>,
                Duration::from_secs(1),
                Arc::new(Semaphore::new(1)),
            )
            .expect("a compactor with a non-zero interval spawns")
        };
        let running_before = compactor.is_running();
        drop(runtime);
        let after = (compactor.is_running(), counts.read());
        drop(compactor);
        assert_eq!(
            (running_before, after),
            (true, (false, (0, 0, 1))),
            "a compactor dropped unpolled with its runtime reads as stopped and tells \
             its runner once"
        );
    }

    /// The groups a pass splits its pick into tile the pick in order, hold two
    /// files or more each, and stay within the group cap and the bytes floor.
    #[test]
    #[expect(
        clippy::single_range_in_vec_init,
        reason = "a case's expected groups are ranges, and a pass that stays one merge has one"
    )]
    fn merge_groups_tile_the_pick_within_the_caps() {
        /// The file sizes, group cap and bytes floor, and the groups expected.
        type Case<'a> = (&'a [u64], usize, u64, &'a [std::ops::Range<usize>]);
        let cases: &[Case] = &[
            (&[], 3, 10, &[0..0]),
            (&[5], 3, 1, &[0..1]),
            (&[5, 5, 5], 3, 1, &[0..3]),
            (&[5, 5, 5, 5], 1, 1, &[0..4]),
            (&[5, 5, 5, 5], 2, 1, &[0..2, 2..4]),
            (&[5, 5, 5, 5, 5, 5], 3, 1, &[0..2, 2..4, 4..6]),
            // The bytes floor allows two groups of 15 bytes, not three.
            (&[5, 5, 5, 5, 5, 5], 3, 15, &[0..3, 3..6]),
            // A floor above the pick's bytes keeps one merge.
            (&[5, 5, 5, 5], 4, 100, &[0..4]),
            // One large file fills the first share; the rest share the second.
            (&[40, 1, 1, 1, 1, 1], 2, 1, &[0..2, 2..6]),
            // The same pick under a floor of 20 has 45 bytes, two groups' worth on
            // average, but no cut leaves both groups 20 bytes, so it stays one merge.
            (&[40, 1, 1, 1, 1, 1], 2, 20, &[0..6]),
            // A floor of 10 cuts at the first share, 14 bytes, which leaves the
            // second group 11.
            (&[1, 1, 1, 1, 10, 10, 1], 2, 10, &[0..5, 5..7]),
            // A floor of zero leaves the group cap and file counts to decide.
            (&[1, 1, 1, 1, 1], 4, 0, &[0..2, 2..5]),
        ];
        for (sizes, max_groups, floor, expected) in cases {
            assert_eq!(
                merge_group_ranges(sizes, *max_groups, *floor),
                expected.to_vec(),
                "sizes {sizes:?}, at most {max_groups} groups, floor {floor}"
            );
        }
    }

    /// Over seeded random picks, every split tiles the pick exactly once, in
    /// order, with at least two files a group, at most the cap, and at most as
    /// many groups as the floor allows.
    #[test]
    fn merge_groups_seeded_sweep_keeps_every_file_once() {
        let seed: u64 = 0x5eed_2026_1220;
        eprintln!("merge_groups_seeded_sweep_keeps_every_file_once seed {seed:#x}");
        let mut state = seed;
        let mut next = move || {
            state = state
                .wrapping_mul(6_364_136_223_846_793_005)
                .wrapping_add(1_442_695_040_888_963_407);
            state >> 33
        };
        for _ in 0..20_000 {
            let len = usize::try_from(next() % 300).expect("small");
            let sizes: Vec<u64> = (0..len).map(|_| 1 + next() % 8_000_000).collect();
            let max_groups = usize::try_from(1 + next() % 5).expect("small");
            let floor = next() % 400_000_000;
            let ranges = merge_group_ranges(&sizes, max_groups, floor);
            let mut covered = 0;
            for range in &ranges {
                assert_eq!(range.start, covered, "ranges are contiguous: {ranges:?}");
                covered = range.end;
            }
            assert_eq!(covered, sizes.len(), "ranges cover the pick: {ranges:?}");
            assert!(
                ranges.len() <= max_groups.max(1),
                "{ranges:?} over cap {max_groups}"
            );
            if ranges.len() > 1 {
                let total: u64 = sizes.iter().sum();
                assert!(
                    ranges.iter().all(|range| range.len() >= 2),
                    "a group of one file: {ranges:?}"
                );
                assert!(
                    ranges
                        .iter()
                        .all(|range| sizes[range.clone()].iter().sum::<u64>() >= floor),
                    "a group under floor {floor} of {total} bytes: {ranges:?}"
                );
            }
        }
    }

    /// A partitioned pick is split by key: each key goes to one group whole, and
    /// only a key over a group's share of the bytes is cut, into parts of two
    /// files or more. Expected groups are worked by hand from that rule.
    #[test]
    fn partitioned_merge_groups_keep_each_key_whole_unless_it_outgrows_a_share() {
        /// Keys ('?' for none recorded) and sizes in pick order, group cap and bytes
        /// floor, groups expected.
        type Case<'a> = (&'a [char], &'a [u64], usize, u64, &'a [&'a [usize]]);
        let cases: &[Case] = &[
            // Pick order interleaves the keys; the groups do not.
            (
                &['a', 'b', 'a', 'b'],
                &[5, 5, 5, 5],
                2,
                0,
                &[&[0, 2], &[1, 3]],
            ),
            // Key a, 30 of 35 bytes, is over a share (12) and cut into three parts;
            // key b joins the first group.
            (
                &['a', 'a', 'a', 'a', 'a', 'a', 'b'],
                &[5, 5, 5, 5, 5, 5, 5],
                3,
                0,
                &[&[0, 1, 6], &[2, 3], &[4, 5]],
            ),
            // The floor allows one group of 15 bytes, not two.
            (
                &['a', 'a', 'b', 'b'],
                &[5, 5, 5, 5],
                2,
                15,
                &[&[0, 1, 2, 3]],
            ),
            // One group asked for.
            (&['a', 'b', 'a', 'b'], &[5, 5, 5, 5], 1, 0, &[&[0, 1, 2, 3]]),
            // Two keys of very different sizes: the large one is cut, the small
            // one rides with a part.
            (
                &['a', 'b', 'a', 'a', 'a'],
                &[10, 1, 10, 10, 10],
                2,
                0,
                &[&[0, 1, 2], &[3, 4]],
            ),
            (&[], &[], 3, 0, &[&[]]),
            // A file with no recorded key ('?') may hold rows of any key, so the
            // pass that would split as the first case stays one merge.
            (&['a', 'b', 'a', '?'], &[5, 5, 5, 5], 2, 0, &[&[0, 1, 2, 3]]),
        ];
        for (keys, sizes, max_groups, floor, expected) in cases {
            let expected: Vec<Vec<usize>> = expected.iter().map(|group| group.to_vec()).collect();
            let keys: Vec<Option<char>> = keys
                .iter()
                .map(|key| (*key != '?').then_some(*key))
                .collect();
            assert_eq!(
                partitioned_merge_groups(&keys, sizes, *max_groups, *floor),
                expected,
                "keys {keys:?}, sizes {sizes:?}, at most {max_groups} groups, floor {floor}"
            );
        }
    }

    /// Over seeded random picks, the groups cover every file once, in pick order
    /// within each group, stay within the cap, and never split a key that holds
    /// no more than its share of the groups the pick allows; a key that is split
    /// has two files or more, and the floor's bytes, in each group it is in.
    #[test]
    fn partitioned_merge_groups_cover_the_pick_and_split_only_large_keys() {
        let seed: u64 = 0x5EED_17780;
        eprintln!("seed {seed:#x}");
        let mut state = seed;
        let mut next = |bound: u64| {
            state = state
                .wrapping_mul(6_364_136_223_846_793_005)
                .wrapping_add(1_442_695_040_888_963_407);
            (state >> 33) % bound
        };
        for case in 0..5_000 {
            let files = usize::try_from(next(40)).expect("file count");
            let key_count = next(6) + 1;
            let keys: Vec<Option<u64>> = (0..files).map(|_| Some(next(key_count))).collect();
            let sizes: Vec<u64> = (0..files).map(|_| next(100) + 1).collect();
            let max_groups = usize::try_from(next(5) + 1).expect("cap");
            let floor = if next(2) == 0 { 0 } else { next(200) };
            let groups = partitioned_merge_groups(&keys, &sizes, max_groups, floor);
            let context = format!(
                "case {case}: keys {keys:?}, sizes {sizes:?}, cap {max_groups}, floor {floor}: {groups:?}"
            );
            assert!(groups.len() <= max_groups, "{context}");
            let mut covered: Vec<usize> = groups.iter().flatten().copied().collect();
            assert!(groups.iter().all(|group| group.is_sorted()), "{context}");
            covered.sort_unstable();
            assert_eq!(covered, (0..files).collect::<Vec<_>>(), "{context}");
            if groups.len() < 2 {
                continue;
            }
            let total: u64 = sizes.iter().sum();
            for key in 0..key_count {
                let holding: Vec<&Vec<usize>> = groups
                    .iter()
                    .filter(|group| group.iter().any(|index| keys[*index] == Some(key)))
                    .collect();
                if holding.len() < 2 {
                    continue;
                }
                let key_bytes: u64 = (0..files)
                    .filter(|index| keys[*index] == Some(key))
                    .map(|index| sizes[index])
                    .sum();
                // A key is cut only past its share of the groups the pick allows.
                let allowed = merge_group_count(files, u128::from(total), max_groups, floor);
                assert!(
                    u128::from(key_bytes) > u128::from(total).div_ceil(allowed as u128),
                    "key {key} of {key_bytes} bytes was split: {context}"
                );
                for group in holding {
                    let part: Vec<usize> = group
                        .iter()
                        .copied()
                        .filter(|index| keys[*index] == Some(key))
                        .collect();
                    assert!(part.len() >= 2, "key {key} part {part:?}: {context}");
                    assert!(
                        part.iter().map(|index| sizes[*index]).sum::<u64>() >= floor,
                        "key {key} part {part:?} under the floor: {context}"
                    );
                }
            }
        }
    }

    const MIB: i64 = 1024 * 1024;

    fn mid(names: &[&'static str]) -> HashSet<&'static str> {
        names.iter().copied().collect()
    }

    /// A file merges keep writing back sits out 1, 2 and then 4 picks, and is
    /// offered to the pick after each wait. A merge that changes it ends the
    /// count: written back again later, it sits out one pick.
    #[test]
    fn a_file_written_back_sits_out_twice_as_many_picks_each_time() {
        let shape = (281, 124 * MIB);
        let mut returned = ReturnedFiles::default();
        let mut name = "w0";
        for (next, picks) in [("w1", 1), ("w2", 2), ("w3", 4)] {
            returned.record_merge([("a", (9, MIB)), (name, shape)], [(next, shape)]);
            for left in (0..picks).rev() {
                assert!(
                    returned.sits_out(next),
                    "{next} with {left} picks after this one"
                );
                assert_eq!(returned.count_pick(&mid(&[next, "b"]), true), left == 0);
            }
            assert!(
                !returned.sits_out(next),
                "{next} is offered after {picks} picks"
            );
            name = next;
        }
        returned.record_merge([("w3", shape)], [("changed", (281, 125 * MIB))]);
        assert!(
            !returned.any_sits_out(),
            "a changed output is not a file written back"
        );
        returned.record_merge([("changed", shape)], [("w4", shape)]);
        assert!(
            returned.count_pick(&mid(&["w4"]), true),
            "one pick, as the first time"
        );
    }

    /// Each output stands for one input: two outputs with one input's rows and
    /// bytes are not both that file.
    #[test]
    fn an_output_is_matched_to_one_input() {
        let shape = (281, 124 * MIB);
        let mut returned = ReturnedFiles::default();
        returned.record_merge(
            [("a", shape), ("b", (300, 70 * MIB))],
            [("x", shape), ("y", shape), ("z", (300, 71 * MIB))],
        );
        let waiting = ["x", "y", "z"].map(|name| returned.sits_out(name));
        assert_eq!(waiting, [true, false, false]);
    }

    /// A pick that finds nothing counts toward the waits only once for each time
    /// Mid files were written, so a table without writes stops merging, and one
    /// with writes offers the file again even if nothing else ever merges.
    #[test]
    fn only_new_files_end_a_wait_when_nothing_merges() {
        let shape = (281, 124 * MIB);
        let mut returned = ReturnedFiles::default();
        assert!(!returned.count_pick(&mid(&["w", "b"]), true));
        returned.record_merge([("w", shape)], [("w1", shape)]);
        returned.record_merge([("w1", shape)], [("w2", shape)]);
        for _ in 0..8 {
            assert!(!returned.count_pick(&mid(&["w2", "b"]), false));
        }
        assert!(returned.sits_out("w2"), "no file was written since");
        assert!(!returned.count_pick(&mid(&["w2", "b", "c"]), false));
        assert!(!returned.count_pick(&mid(&["w2", "b", "c"]), false));
        assert!(returned.sits_out("w2"), "one new file counts for one pick");
        assert!(returned.count_pick(&mid(&["w2", "b", "c", "d"]), false));
        assert!(!returned.sits_out("w2"));
    }

    /// Files the snapshot no longer holds as Mid files leave no entry behind.
    #[test]
    fn files_that_are_gone_are_forgotten() {
        let names: Vec<String> = (0..1000).map(|i| format!("f{i}")).collect();
        let files = || {
            names
                .iter()
                .enumerate()
                .map(|(rows, name)| (name.as_str(), (rows as u64, 100 * MIB)))
        };
        let mut returned = ReturnedFiles::default();
        returned.record_merge(files(), files());
        assert_eq!(returned.files.len(), 1000);
        returned.retain(&mid(&["f7"]));
        assert_eq!(returned.files.keys().collect::<Vec<_>>(), ["f7"]);
        assert!(returned.forget("f7"));
        assert!(returned.files.is_empty());
    }
}
