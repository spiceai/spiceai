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

//! Process-global encode-concurrency budget shared across all Cayenne tables.
//!
//! Per-table `cayenne_write_concurrency` sizes each table's intra-write encode
//! sharding *in isolation* — the unset default is conservative, but it can be
//! raised per table. Under a fleet of tables receiving CDC simultaneously the
//! per-table values simply SUM, with nothing coordinating them: e.g.
//! `order_line` 48, `stock` 32,
//! `customer` 32, … easily exceeds the core count, so independent datasets
//! oversubscribe the machine — contending for cores, encode-buffer memory, and
//! the query threads. Compaction already guards against exactly this with a
//! shared semaphore (see [`super::compaction::BackgroundCompactor`], "so a fleet
//! of tables can't overwhelm the writer pool"); this is the equivalent global
//! cap for the steady-state write/encode path, which previously had none.
//!
//! A write acquires `min(shards, total)` permits **atomically** before encoding
//! and holds them while it encodes, so the aggregate number of concurrent
//! encode shards across every table is bounded by `total`. Acquiring all of a
//! write's permits in one call (never one-at-a-time) is what keeps the cap
//! deadlock-free: a write can never hold some permits while waiting for the
//! rest, so independent writes can't form a hold-and-wait cycle.
//!
//! The permits are a statement about CPU, so they cover encoding, not the wait
//! for the object store. The write hands them to its Vortex sink as an
//! [`vortex_datafusion::EncodeLease`], which gives them back once every encode
//! shard has encoded its last file and before that file's last upload step:
//! the one PUT of a file small enough to go up whole, or the remaining parts and
//! the completion of a multipart upload. Held across that upload, one permit on
//! a 3-core host was busy for a whole 90 s run of staged writes while the
//! process used 0.09 cores. What the permits still cover besides encoding is
//! bounded and deliberate: the input the encode pulls (a compaction's scan and
//! merge is CPU too), a multipart upload's back-pressure while 8 parts are in
//! flight (it bounds the encode's buffered bytes; giving the permits back there
//! would mean re-acquiring them mid-write, a hold-and-wait through the sink's
//! shard channels like #11818), and the upload of a file a shard finishes
//! before rolling to its next. Once given back, a file waiting on its upload
//! holds at most one part (16 MiB) of encoded bytes.
//!
//! That argument only holds for writes that are **independent**. Writes into a
//! partitioned table are not: the partition insert path demuxes one input
//! stream into per-partition writes over bounded channels
//! (`runtime_table_partition::insert`), so a child write parked on this budget
//! stalls the demux, which starves the permit-holding sibling writes of input —
//! a hold-and-wait cycle *through the channels* that left partitioned tables
//! permanently unready (spiceai/spiceai#11818). Such COUPLED writers — tables
//! whose writes someone else stands behind, marked at construction via
//! `CayenneContext::new_for_partition_child` — are therefore **exempt from the
//! budget** ([`acquire_for_write`]): an exempt write can always drain its
//! input, so the demux always makes progress, for any partition count. The
//! exemption is safe because coupled tables are also forced to serial writes
//! (one encode shard — the pre-budget baseline; the budget exists to cap
//! encode *fan-out*), so an exempt child contributes the minimum possible
//! encode footprint.
//!
//! A refresh's append encodes at the pace of the refresh's source, so permits it
//! held would wait for that source with every other table's writes behind them.
//! Into a table that holds rows it takes none and is limited to one encode shard
//! (`WritePolicy::REFRESH_APPEND`). Every other uncoupled write, a first load
//! and a serial write included, still queues.
//!
//! When unset (unit tests, embedders that don't wire it up) acquisition is a
//! no-op and writes proceed ungated, preserving the prior per-table behavior.

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, LazyLock};
use std::time::{Duration, Instant};

use parking_lot::RwLock;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

use super::delta_encoding::WriteClass;

/// Floor of the maintenance permit reserve: even the smallest budget keeps a
/// little guaranteed `Delta` headroom (see [`maintenance_permit_reserve`] and,
/// for a budget smaller than the reserve, [`maintenance_main_cap`]).
const MAINTENANCE_PERMIT_RESERVE_MIN: usize = 2;

/// Ceiling of the maintenance permit reserve. A mem-tier checkpoint or staged
/// CDC append encodes with a handful of shards, so guaranteed headroom past
/// ~6 permits buys no additional apply-path latency — it would only idle
/// permits that compaction could use to drain read-amp.
const MAINTENANCE_PERMIT_RESERVE_MAX: usize = 6;

/// Encode permits the `Maintenance` class (compaction outputs, sorted
/// rewrites, overwrites) may never hold in aggregate, reserved so `Delta`
/// writes — CDC staged appends and mem-tier checkpoints, whose latency bounds
/// the apply path and the deferred slot ack — always find headroom instead of
/// queueing a whole-tier flush behind a multi-shard compaction encode (the
/// measured 14-41s checkpoint outages that stalled the CDC appliers).
/// Maintenance is throughput-oriented: under contention it merely proceeds
/// narrower.
///
/// Sized with the total budget (~25%, clamped to
/// `[MAINTENANCE_PERMIT_RESERVE_MIN, MAINTENANCE_PERMIT_RESERVE_MAX]`) at
/// install time: a flat reserve was proportionally huge on a 4-core container
/// (starving maintenance) and negligible on a 96-permit host (one fleet-wide
/// checkpoint wave could still queue). The reserve is deliberately **static
/// per install, not adaptively resized**: (1) the budget is process-global
/// while the closed-loop tuner runs one controller *per table* — uncoordinated
/// per-table controllers mutating one global semaphore would break the
/// one-bounded-move-per-tick safety design; (2) shrinking a tokio `Semaphore`
/// (`forget_permits`) only takes effect as held permits return, and a pending
/// `acquire_many` clamped against the *old* gate capacity could exceed the new
/// capacity forever (a permanent stall), so correct dynamic resizing needs
/// resize/clamp coordination that isn't justified by the bounded benefit;
/// (3) the failure mode this guards (a checkpoint queued behind compaction) is
/// already observable per-write via the `inmemory_spill`/write-phase metrics
/// if the sizing ever needs revisiting.
fn maintenance_permit_reserve(total: usize) -> usize {
    (total / 4).clamp(
        MAINTENANCE_PERMIT_RESERVE_MIN,
        MAINTENANCE_PERMIT_RESERVE_MAX,
    )
}

/// Aggregate permits the `Maintenance` class may hold for a budget of `total`:
/// `total - reserve`, floored at 1 so maintenance always makes progress. The
/// single source of truth for the gate size — used both when the gate
/// semaphore is created and when a request is clamped against it, so the two
/// can never disagree.
pub(crate) fn maintenance_gate_cap(total: usize) -> usize {
    total
        .saturating_sub(maintenance_permit_reserve(total))
        .max(1)
}

/// Permits of the main budget the `Maintenance` class may hold in aggregate
/// for a budget of `total`: the gate's size, but never the last permit, so a
/// `Delta` write always finds one that maintenance cannot take.
///
/// For every `total` of 2 or more this is [`maintenance_gate_cap`], which the
/// reserve already keeps at most `total - 1`. At `total` 1 (a host of 3 cores,
/// after `cpu_budget` keeps 2 for everything else) it is 0: a maintenance
/// write then holds only its gate permit and encodes beside the budget's one
/// permit instead of from it. That is the trade-off, chosen over the
/// alternatives: on the smallest hosts up to one maintenance encode (the gate
/// admits one) runs beyond the budget, two encodes on a budget of one. Drawn
/// from the budget it took the only permit, and every delta write waited out
/// the whole compaction pass behind it: measured on a 3-core instance, 76 s of
/// encode-permit wait over 347 writes and a 17-20 s write P99, against 5 ms
/// and ~275 ms with compaction off. Never running maintenance there instead
/// would leave read amplification to grow without bound.
pub(crate) fn maintenance_main_cap(total: usize) -> usize {
    maintenance_gate_cap(total).min(total.saturating_sub(1))
}

/// The encode permits [`acquire_from`] grants a `Maintenance` write that asks
/// for `shards` from a budget of `total`: its slice of the gate, and as many
/// main permits as that slice, unless the budget is too small to spare one and
/// the write encodes on its gate permits alone.
fn maintenance_grant(total: usize, shards: usize) -> usize {
    let gate = shards.clamp(1, maintenance_gate_cap(total));
    match gate.min(maintenance_main_cap(total)) {
        0 => gate,
        main => main,
    }
}

/// The encode permits a `Maintenance` write that asks for `shards` is granted
/// under the installed budget, or `shards` when none is installed and the write
/// is ungated.
pub(crate) fn maintenance_encode_grant(shards: usize) -> usize {
    GLOBAL_ENCODE_BUDGET
        .read()
        .as_ref()
        .map_or(shards.max(1), |budget| {
            maintenance_grant(budget.total.load(Ordering::Acquire), shards)
        })
}

#[derive(Clone, Debug)]
struct EncodeBudget {
    semaphore: Arc<Semaphore>,
    /// Class gate sized [`maintenance_gate_cap`] (`total - reserve`, min 1). A
    /// `Maintenance` write holds gate permits 1:1 alongside its main permits
    /// (none at a budget of 1: see [`maintenance_main_cap`]), so maintenance
    /// writes COLLECTIVELY can never occupy the reserved slice — a per-request
    /// clamp alone would still let two maintenance writes sum to the full
    /// budget. Acquisition order is uniform (gate, then main) and `Delta`
    /// never touches the gate, so no hold-and-wait cycle exists across
    /// classes.
    maintenance_gate: Arc<Semaphore>,
    /// The current budget ceiling, shared (an `Arc<AtomicUsize>` rather than a
    /// plain `usize`) so [`cap_global_encode_concurrency`] can lower it IN
    /// PLACE on the live `semaphore`/`maintenance_gate` — every clone an
    /// in-flight acquirer holds observes the new ceiling. Per-acquire clamps
    /// (`acquire_from`) read this, not a stale snapshot, so a request can never
    /// ask for more permits than the (possibly just-shrunk) budget can ever
    /// hold — closing the "pending `acquire_many` clamped to the old cap stalls
    /// forever" hazard.
    total: Arc<AtomicUsize>,
    /// Permits a cap-shrink still owes on `semaphore`: tokio's `forget_permits`
    /// can only remove *available* permits, so when held permits exceed the new
    /// cap the residual is recorded here and forgotten as those permits return
    /// (drained best-effort in `acquire_from`). This converges the live budget
    /// down to the cap WITHOUT ever re-adding capacity — the prior swap-in of a
    /// fresh full-size semaphore left old held permits running alongside a new
    /// full budget, transiently over-subscribing the shared EBS pipe by
    /// `old_held + new_cap`.
    pending_forget: Arc<AtomicUsize>,
    /// As [`Self::pending_forget`], for the `maintenance_gate` semaphore.
    pending_gate_forget: Arc<AtomicUsize>,
    /// Set once another budget is installed in this one's place. A retired
    /// budget gives a growing write no more permits; those it already gave out
    /// return to it as before.
    retired: Arc<AtomicBool>,
}

/// Permits held for one write's encode, released together on drop.
#[derive(Debug)]
pub(crate) struct EncodePermits {
    /// Main-budget permits: always held by a `Delta` write; `None` for a
    /// `Maintenance` write on a budget of 1, which holds only its gate permit
    /// (see [`maintenance_main_cap`]).
    main: Option<OwnedSemaphorePermit>,
    gate: Option<OwnedSemaphorePermit>,
    /// The budget the permits came from.
    from: EncodeBudget,
}

impl EncodePermits {
    /// Encode shards these permits pay for. A `Delta` write can be granted
    /// fewer than it asked for (see [`acquire_from`]); the write must then
    /// shard no wider than this.
    pub(crate) fn granted(&self) -> usize {
        self.main
            .as_ref()
            .or(self.gate.as_ref())
            .map_or(0, OwnedSemaphorePermit::num_permits)
    }
}

/// Encode shards a seq-prefix bake may run: half of what the maintenance class
/// may hold, at least one, or `None` when no budget is installed.
///
/// A bake re-encodes a protected prefix that can run to hundreds of megabytes
/// and tens of seconds. Sized like any other maintenance write it held every
/// maintenance permit for all of that time, which on a small host left the
/// other tables' compaction nothing and their checkpoints only the reserve.
pub(crate) fn bake_encode_shard_cap() -> Option<usize> {
    let guard = GLOBAL_ENCODE_BUDGET.read();
    let budget = guard.as_ref()?;
    let total = budget.total.load(Ordering::Acquire);
    Some((maintenance_gate_cap(total) / 2).max(1))
}

/// How long a delta write waits for every permit it asked for before it takes
/// what is free and shards narrower (see [`acquire_delta`]).
pub(crate) const DELTA_FULL_WIDTH_WAIT: Duration = Duration::from_secs(1);

/// How long a delta write into a table waits for its full width.
///
/// A table without a primary key never does. Its rows arrive already grouped,
/// and a flush that waits holds up the writes queued behind it: with a merge
/// holding one of two permits, its instances then wrote more and smaller files,
/// not fewer. A keyed table keeps the wait (see [`acquire_delta`]).
pub(crate) fn delta_width_wait(has_primary_key: bool) -> Duration {
    if has_primary_key {
        DELTA_FULL_WIDTH_WAIT
    } else {
        Duration::ZERO
    }
}

/// `wanted` permits for a delta write: all of them, if they come free within
/// `wait`; otherwise what is free then, at least one.
///
/// For a keyed table the wait is load-bearing, not only a cost. The runtime groups the appends
/// that queue while a dataset's write runs into its next write, so the time a
/// write takes sets how many appends the next one carries, and each write is
/// one protected snapshot to merge. Measured on an append-mode rig that
/// upserts metrics, a
/// delta write that waited for its whole request averaged 206 ms of wait and
/// wrote 14.7k snapshots an hour for one table; one that never waited averaged
/// 18 ms and wrote 36.4k, and the extra snapshots outran the merges: protected
/// snapshots per table spiked to 96-129 and query P99 rose two- to four-fold.
/// Unbounded, though, the wait parked a checkpoint behind a seq-prefix bake for
/// that bake's tens of seconds. Bounded, a write keeps the common wait and its
/// grouping, and a bake costs it at most this long.
async fn acquire_delta(
    semaphore: &Arc<Semaphore>,
    wanted: usize,
    wait: Duration,
) -> Option<OwnedSemaphorePermit> {
    if wait.is_zero() {
        return acquire_available(semaphore, wanted).await;
    }
    let count = u32::try_from(wanted.max(1)).unwrap_or(u32::MAX);
    match tokio::time::timeout(wait, Arc::clone(semaphore).acquire_many_owned(count)).await {
        Ok(permit) => permit.ok(),
        Err(_) => acquire_available(semaphore, wanted).await,
    }
}

/// Up to `wanted` permits from `semaphore` without waiting for more than one:
/// the largest count free right now, else the next single permit to come free.
///
/// Released permits go to queued waiters before they become free, so taking
/// what is free never overtakes a write already waiting.
async fn acquire_available(
    semaphore: &Arc<Semaphore>,
    wanted: usize,
) -> Option<OwnedSemaphorePermit> {
    for count in (1..=wanted.max(1)).rev() {
        let Ok(count) = u32::try_from(count) else {
            continue;
        };
        if let Ok(permit) = Arc::clone(semaphore).try_acquire_many_owned(count) {
            return Some(permit);
        }
    }
    Arc::clone(semaphore).acquire_many_owned(1).await.ok()
}

/// Process-wide encode budget, injected once at startup by the binary (sized to
/// the host core budget). Replaceable so a test binary that builds and drops
/// multiple runtimes does not retain a stale semaphore.
static GLOBAL_ENCODE_BUDGET: LazyLock<RwLock<Option<EncodeBudget>>> =
    LazyLock::new(|| RwLock::new(None));

/// Held by every test that installs the process-global encode budget or reads
/// it as unset: under `cargo test` this crate's tests share one process.
#[cfg(test)]
pub(crate) static GLOBAL_ENCODE_BUDGET_TEST_LOCK: tokio::sync::Mutex<()> =
    tokio::sync::Mutex::const_new(());

/// How long the last delta write that used the process-global budget would wait for
/// its full width.
#[cfg(test)]
pub(crate) static LAST_DELTA_WIDTH_WAIT: parking_lot::Mutex<Option<Duration>> =
    parking_lot::Mutex::new(None);

/// Remove the process-global encode budget, so a test that installed one leaves
/// the process as it found it.
#[cfg(test)]
pub(crate) fn clear_global_encode_budget() {
    *GLOBAL_ENCODE_BUDGET.write() = None;
}

/// Install the process-global encode-concurrency budget. Called once at startup
/// with the host core budget (optionally minus a reserve for query threads).
/// `permits` is clamped to at least 1. Later calls replace the previous budget.
pub fn set_global_encode_concurrency(permits: usize) {
    let permits = permits.max(1);
    let budget = EncodeBudget {
        semaphore: Arc::new(Semaphore::new(permits)),
        maintenance_gate: Arc::new(Semaphore::new(maintenance_gate_cap(permits))),
        total: Arc::new(AtomicUsize::new(permits)),
        pending_forget: Arc::new(AtomicUsize::new(0)),
        pending_gate_forget: Arc::new(AtomicUsize::new(0)),
        retired: Arc::new(AtomicBool::new(false)),
    };
    let mut guard = GLOBAL_ENCODE_BUDGET.write();
    if let Some(replaced) = guard.as_ref() {
        replaced.retired.store(true, Ordering::Release);
    }
    if guard.is_some() {
        tracing::debug!(
            target: "cayenne::write_budget",
            permits,
            "Replacing global encode-concurrency budget"
        );
    }
    *guard = Some(budget);
}

/// Forget up to `delta` permits on `sem` now, recording any that could not be
/// forgotten (because they are currently held) as owed in `owed` — to be
/// forgotten as those permits return (see [`drain_owed`]). Never adds capacity.
fn forget_or_owe(sem: &Semaphore, owed: &AtomicUsize, delta: usize) {
    if delta == 0 {
        return;
    }
    let forgot = sem.forget_permits(delta);
    if forgot < delta {
        owed.fetch_add(delta - forgot, Ordering::AcqRel);
    }
}

/// Forget any still-owed permits that have become available since the last
/// cap-shrink (a held permit released back to `sem`). Best-effort and cheap: a
/// single `forget_permits` of whatever is owed, capped by what is available
/// now; the remainder drains on a later call. Called on the acquire path so the
/// live budget converges to its cap as in-flight encodes finish, without ever
/// having re-added capacity.
fn drain_owed(sem: &Semaphore, owed: &AtomicUsize) {
    // Take from the debt, by compare and swap, only what is free to forget now,
    // so two writes draining at once never both forget the same permits, and
    // the debt never reads lower than what is still owed while a write takes
    // permits. What an acquire took first is owed again.
    let mut debt = owed.load(Ordering::Acquire);
    loop {
        let take = debt.min(sem.available_permits());
        if take == 0 {
            return;
        }
        match owed.compare_exchange_weak(debt, debt - take, Ordering::AcqRel, Ordering::Acquire) {
            Ok(_) => {
                let forgot = sem.forget_permits(take);
                if forgot < take {
                    owed.fetch_add(take - forgot, Ordering::AcqRel);
                }
                return;
            }
            Err(now) => debt = now,
        }
    }
}

impl EncodeBudget {
    /// Lower this budget's ceiling to `max_permits` IN PLACE (never raises).
    /// Returns the previous total when the cap bound (shrank), or `None` when it
    /// was already at or below `max_permits`. The caller serializes (the global
    /// write lock); `max_permits` is clamped to ≥ 1.
    ///
    /// This is the SINGLE source of the cap-shrink arithmetic —
    /// [`cap_global_encode_concurrency`] and the unit test both drive it, so the
    /// test can never validate a drifted copy of the shrink logic.
    ///
    /// Shrinks via `forget_permits` on the live semaphores rather than swapping
    /// in fresh ones. A swap left every permit already held against the old
    /// semaphore running ALONGSIDE a brand-new full-size budget, so aggregate
    /// concurrency could transiently reach `old_held + max_permits` —
    /// over-subscribing the very EBS pipe the cap protects. Forgetting in place
    /// never adds capacity: it removes available permits immediately and records
    /// the residual still held as owed (`pending_forget`/`pending_gate_forget`),
    /// forgotten as those permits return ([`drain_owed`] on the acquire path), so
    /// the budget converges DOWN to the cap and never temporarily up.
    fn shrink_to(&self, max_permits: usize) -> Option<usize> {
        let max_permits = max_permits.max(1);
        let current = self.total.load(Ordering::Acquire);
        if current <= max_permits {
            return None; // Already at or below the cap — never raises.
        }
        forget_or_owe(&self.semaphore, &self.pending_forget, current - max_permits);
        let gate_delta =
            maintenance_gate_cap(current).saturating_sub(maintenance_gate_cap(max_permits));
        forget_or_owe(
            &self.maintenance_gate,
            &self.pending_gate_forget,
            gate_delta,
        );
        self.total.store(max_permits, Ordering::Release);
        Some(current)
    }
}

/// Lower the process-global encode budget to at most `max_permits`, never raising
/// it. The integration point for the instance EBS-bandwidth cap: a single EBS
/// volume is a shared, bandwidth-bounded pipe, so the aggregate parallel
/// encode/upload streams must be bounded below the core-derived budget or they
/// just fan out small files without adding throughput. Idempotent and safe across
/// multiple table registrations — each EBS-class table proposes its
/// bandwidth-derived cap and the tightest wins; a local-SSD table proposes
/// nothing. A no-op when no budget is installed yet or the cap does not bind.
pub fn cap_global_encode_concurrency(max_permits: usize) {
    // The write lock serializes concurrent registrations proposing different
    // caps: `shrink_to` re-reads the current total and shrinks only while it still
    // exceeds `max_permits`, so a looser cap landing last cannot raise the budget
    // back up ("tightest wins, never raises"). The semaphores are mutated in place
    // (the shared `Arc`s every in-flight acquirer holds), so the lock guards the
    // total/forget bookkeeping, not an `Option` swap.
    let guard = GLOBAL_ENCODE_BUDGET.write();
    let Some(budget) = guard.as_ref() else {
        return; // No budget installed yet.
    };
    if let Some(previous) = budget.shrink_to(max_permits) {
        tracing::info!(
            target: "cayenne::write_budget",
            max_permits,
            previous,
            "Capping global encode-concurrency budget to the instance EBS write-bandwidth ceiling"
        );
    }
}

/// Point-in-time occupancy of the process-global encode budget, for operator
/// metrics. `available`/`total` are the main-semaphore permits (aggregate encode
/// concurrency headroom / ceiling); `maintenance_gate_available` is the headroom
/// left in the reserved maintenance slice. `available == 0` under a growing WAL
/// backlog is the direct signature of the encode-semaphore stall that this
/// budget exists to bound.
#[derive(Debug, Clone, Copy)]
pub struct EncodeBudgetSnapshot {
    /// Available (unheld) main-semaphore permits — aggregate encode-concurrency
    /// headroom right now. `0` means every permit is held (writes queue).
    pub available: u64,
    /// The current budget ceiling (total main permits).
    pub total: u64,
    /// Available permits in the reserved maintenance slice (compaction/rewrite
    /// outputs); `Delta` writes never consume these.
    pub maintenance_gate_available: u64,
}

/// Snapshot the process-global encode budget's occupancy, or `None` when no
/// budget is installed (unit tests / embedders that don't wire it up). Cheap and
/// lock-light: a read-guard plus three atomic loads — safe to call from a metrics
/// scrape callback.
#[must_use]
pub fn encode_budget_snapshot() -> Option<EncodeBudgetSnapshot> {
    let guard = GLOBAL_ENCODE_BUDGET.read();
    let budget = guard.as_ref()?;
    Some(EncodeBudgetSnapshot {
        available: budget.semaphore.available_permits() as u64,
        total: budget.total.load(Ordering::Acquire) as u64,
        maintenance_gate_available: budget.maintenance_gate.available_permits() as u64,
    })
}

/// Acquire up to `shards` encode permits from the global budget, atomically.
///
/// Returns the held permits (which release on drop, so callers scope them to
/// the write) or `None` when the write proceeds ungated: no budget installed,
/// or a coupled writer (see [`acquire_for_write`]). For gated writes, `shards`
/// is clamped to `[1, class cap]` so the request is always satisfiable and can
/// never block forever waiting for more permits than the budget can ever hold.
/// `Delta` writes may use the whole budget; `Maintenance` writes are capped to
/// [`maintenance_gate_cap`] in aggregate (see `maintenance_gate`), and never
/// hold the budget's last permit ([`maintenance_main_cap`]).
///
/// `coupled_writer` is `CayenneContext::is_coupled_writer()` — whether this
/// table's writes are fed by a shared demux alongside sibling writers
/// (partition child tables).
///
/// `width_wait` is how long a `Delta` write waits for every permit it asked for
/// before it takes what is free ([`delta_width_wait`]).
pub(crate) async fn acquire_encode_permits(
    shards: usize,
    class: WriteClass,
    coupled_writer: bool,
    width_wait: Duration,
) -> Option<EncodePermits> {
    let budget = GLOBAL_ENCODE_BUDGET.read().clone()?;
    #[cfg(test)]
    if class == WriteClass::Delta {
        *LAST_DELTA_WIDTH_WAIT.lock() = Some(width_wait);
    }
    acquire_for_write(&budget, shards, class, coupled_writer, width_wait).await
}

/// Budget policy for a write: independent writes acquire permits
/// ([`acquire_from`]); **coupled writers are exempt** and proceed ungated
/// (`None`).
///
/// The exemption is load-bearing, not an optimization. Coupled writers — the
/// partition child tables of a partitioned dataset — are all fed by one
/// routing demux over bounded channels, and deadlock if any of them can park
/// on this budget: the parked write stalls the demux, starving the
/// permit-holding siblings of input, and no permit is ever released
/// (spiceai/spiceai#11818). An exempt write never parks, so the demux always
/// drains, for any partition count. The budget's purpose — capping aggregate
/// encode *fan-out* — is preserved: coupled tables are also forced to serial
/// (single-shard) writes at creation, the pre-budget baseline of one encode
/// stream per writer, and compaction's aggregate concurrency stays bounded by
/// the `BackgroundCompactor` semaphore independently of this gate. Uncoupled
/// writes — including serial ones — queue exactly as before.
async fn acquire_for_write(
    budget: &EncodeBudget,
    shards: usize,
    class: WriteClass,
    coupled_writer: bool,
    width_wait: Duration,
) -> Option<EncodePermits> {
    if coupled_writer {
        return None;
    }
    acquire_from(budget, shards, class, width_wait).await
}

/// Acquire `min(shards, class cap)` permits from a specific budget. Extracted
/// from [`acquire_encode_permits`] so the clamp/cap behavior is unit-testable
/// against a local budget, without mutating the process-global state (which would
/// race sibling tests in the same binary).
///
/// Yields `None` only if a semaphore has been closed (teardown); a live
/// budget's semaphores are never closed, so in practice this always returns
/// permits. Returning `None` rather than panicking keeps a shutdown race
/// ungated instead of failing the write.
async fn acquire_from(
    budget: &EncodeBudget,
    shards: usize,
    class: WriteClass,
    width_wait: Duration,
) -> Option<EncodePermits> {
    // Forget any permits a prior cap-shrink still owes that have since returned,
    // converging the live budget down to its cap before we read it. Cheap no-op
    // in the common case (nothing owed).
    drain_owed(&budget.semaphore, &budget.pending_forget);
    drain_owed(&budget.maintenance_gate, &budget.pending_gate_forget);
    // Read the LIVE ceiling (not a stale snapshot) so a request is always
    // satisfiable under the current — possibly just-shrunk — budget and can
    // never block forever waiting for more permits than it can ever hold.
    let total = budget.total.load(Ordering::Acquire);
    // Time the blocking acquire so the wait attributable to encode-budget
    // contention is observable (`cayenne_encode_acquire_wait_ms{class}`). This is
    // the CDC apply-path backpressure signal: near-zero under headroom, seconds
    // when a fleet of tables saturates the shared budget.
    let wait_start = Instant::now();
    let gate = match class {
        WriteClass::Delta => None,
        WriteClass::Maintenance => {
            // Gate first (uniform order; see `maintenance_gate` docs). The gate
            // is sized below `total`, so the subsequent main acquisition of the
            // same count can always be satisfied once delta holders release.
            let gate_cap = maintenance_gate_cap(total);
            let permits = u32::try_from(shards.clamp(1, gate_cap)).unwrap_or(u32::MAX);
            Some(
                Arc::clone(&budget.maintenance_gate)
                    .acquire_many_owned(permits)
                    .await
                    .ok()?,
            )
        }
    };
    let main = match gate.as_ref() {
        // A maintenance write already holds its slice of the gate, sized below
        // the total, so it waits for the same count of main permits, but never
        // for the budget's last one: at a budget of 1 it draws none and encodes
        // on its gate permit alone (see `maintenance_main_cap`). The cap reads
        // the live total again, so a cap-shrink while this write queued on the
        // gate cannot leave it waiting for more than the budget now holds.
        Some(gate) => {
            let main_count = gate
                .num_permits()
                .min(maintenance_main_cap(budget.total.load(Ordering::Acquire)));
            match u32::try_from(main_count) {
                Ok(0) => None,
                Ok(count) => Some(
                    Arc::clone(&budget.semaphore)
                        .acquire_many_owned(count)
                        .await
                        .ok()?,
                ),
                Err(_) => Some(
                    Arc::clone(&budget.semaphore)
                        .acquire_many_owned(u32::MAX)
                        .await
                        .ok()?,
                ),
            }
        }
        // A delta write waits a bounded time for its whole request, then takes
        // what is free and shards no wider. Waiting without a bound parked a
        // checkpoint that asked for the budget's full width behind any
        // maintenance write holding even one permit — a bake held its permits for
        // tens of seconds — while its table's appends backed up behind the tier it
        // could not flush. See `acquire_delta` for why a keyed table's still waits.
        None => Some(acquire_delta(&budget.semaphore, shards.clamp(1, total), width_wait).await?),
    };
    let class_label = match class {
        WriteClass::Delta => "delta",
        WriteClass::Maintenance => "maintenance",
    };
    telemetry::cayenne::track_encode_acquire_wait(
        wait_start.elapsed(),
        &[telemetry::KeyValue::new("class", class_label)],
    );
    Some(EncodePermits {
        main,
        gate,
        from: budget.clone(),
    })
}

/// One more encode permit, in `class`, for a write that holds permits already:
/// taken only if one is free now beyond the budget's reserve, else `None`.
///
/// It never waits, so a write that takes permits this way never waits for some
/// while holding others, and the module's argument against a hold-and-wait
/// cycle still holds. A permit another write releases goes to a waiting write
/// before it is free, so taking a free one never overtakes a write that waits.
/// It leaves the last [`maintenance_permit_reserve`] permits free, so one
/// write's extra encoders never take the permits another table's next write
/// needs to start, and a maintenance write's leave the last permit of the
/// maintenance share free, so another table's maintenance write can start
/// too. It takes what it leaves along with its permit and hands it straight
/// back, so finding it free and taking the permit are one step: writes taking
/// at once never leave less.
fn try_acquire_one(budget: &EncodeBudget, class: WriteClass) -> Option<EncodePermits> {
    if budget.retired.load(Ordering::Acquire) {
        return None;
    }
    // Permits a lowered cap still owes are forgotten first, so a write never
    // takes one the cap no longer allows.
    drain_owed(&budget.semaphore, &budget.pending_forget);
    drain_owed(&budget.maintenance_gate, &budget.pending_gate_forget);
    let total = budget.total.load(Ordering::Acquire);
    let with_reserve = u32::try_from(maintenance_permit_reserve(total) + 1).ok()?;
    let gate = match class {
        WriteClass::Delta => None,
        WriteClass::Maintenance => {
            let mut with_last = Arc::clone(&budget.maintenance_gate)
                .try_acquire_many_owned(2)
                .ok()?;
            let gate = with_last.split(1)?;
            drop(with_last);
            Some(gate)
        }
    };
    let mut reserve = Arc::clone(&budget.semaphore)
        .try_acquire_many_owned(with_reserve)
        .ok()?;
    let main = reserve.split(1)?;
    drop(reserve);
    // Checked again once the permit is held: a budget replaced while it was
    // being taken gives it back, so none is claimed after its replacement.
    if budget.retired.load(Ordering::Acquire) {
        return None;
    }
    Some(EncodePermits {
        main: Some(main),
        gate,
        from: budget.clone(),
    })
}

/// The encoders a write of a partitioned table takes beyond the permits it was
/// granted: one permit of the process-wide budget, in the write's class, for
/// each key file it opens past them, while one is free (see
/// [`vortex_datafusion::PartitionEncoders`]). It holds the permits the write
/// was granted as well, which its file writers keep with it, so a write
/// cancelled while they encode gives none back until they stop, and one that
/// ends gives them back once it has published or aborted its files.
///
/// A write splits its rows into one file per key, so the files it keeps open
/// decide how many keys it encodes and uploads side by side, not how many files
/// it writes. Its permits are sized before it sees a key, from its bytes, so
/// it takes more as keys arrive rather than reserving encoders for keys it may
/// never meet. A process with no budget installed gates no write, and hands out
/// an encoder whenever asked.
#[derive(Debug)]
pub(crate) struct PartitionEncoderBudget {
    class: WriteClass,
    _granted: Option<EncodePermits>,
    /// The budget its grant came from, or the one installed when the write
    /// started if it was granted none: every permit it takes comes from that
    /// one, which gives none once another is installed in its place.
    budget: Option<EncodeBudget>,
}

impl PartitionEncoderBudget {
    pub(crate) fn new(class: WriteClass, granted: Option<EncodePermits>) -> Self {
        Self {
            class,
            budget: granted
                .as_ref()
                .map(|granted| granted.from.clone())
                .or_else(|| GLOBAL_ENCODE_BUDGET.read().clone()),
            _granted: granted,
        }
    }

    fn try_take_from(
        &self,
        budget: Option<&EncodeBudget>,
    ) -> Option<Box<dyn std::any::Any + Send>> {
        let Some(budget) = budget else {
            return Some(Box::new(()));
        };
        try_acquire_one(budget, self.class)
            .map(|permits| Box::new(permits) as Box<dyn std::any::Any + Send>)
    }
}

impl vortex_datafusion::PartitionEncoders for PartitionEncoderBudget {
    fn try_take(&self) -> Option<Box<dyn std::any::Any + Send>> {
        self.try_take_from(self.budget.as_ref())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// [`super::acquire_from`], with a delta write that waits for its width.
    async fn acquire_from(
        budget: &EncodeBudget,
        shards: usize,
        class: WriteClass,
    ) -> Option<EncodePermits> {
        super::acquire_from(budget, shards, class, DELTA_FULL_WIDTH_WAIT).await
    }

    fn budget(total: usize) -> EncodeBudget {
        EncodeBudget {
            semaphore: Arc::new(Semaphore::new(total)),
            maintenance_gate: Arc::new(Semaphore::new(maintenance_gate_cap(total))),
            total: Arc::new(AtomicUsize::new(total)),
            pending_forget: Arc::new(AtomicUsize::new(0)),
            pending_gate_forget: Arc::new(AtomicUsize::new(0)),
            retired: Arc::new(AtomicBool::new(false)),
        }
    }

    /// The grant a maintenance write is planned for is the one it acquires, at
    /// every budget size and width.
    #[tokio::test]
    async fn a_maintenance_write_acquires_the_grant_it_is_planned_for() {
        for total in 1..=12 {
            for shards in 1..=8 {
                let permits = acquire_from(&budget(total), shards, WriteClass::Maintenance)
                    .await
                    .expect("a live budget grants permits");
                assert_eq!(
                    maintenance_grant(total, shards),
                    permits.granted(),
                    "a budget of {total} asked for {shards}"
                );
            }
        }
    }

    /// REGRESSION (the resize-without-coordination bug): capping the budget while
    /// permits are held must NOT add capacity. The prior implementation swapped in
    /// a fresh `Semaphore::new(max_permits)`, so the already-held permits kept
    /// running alongside a brand-new full budget — a further acquire succeeded
    /// immediately, pushing aggregate concurrency to `old_held + new_cap` and
    /// over-subscribing the shared EBS pipe the cap exists to protect.
    ///
    /// With the in-place forget, capping below the held count leaves zero
    /// available, so a further acquire BLOCKS (no new capacity) — and once the
    /// over-cap held permits drain, the budget converges to the new cap rather
    /// than reverting to the old total.
    #[tokio::test]
    async fn cap_under_held_permits_never_oversubscribes() {
        let b = budget(4);
        // Hold the entire budget (4 permits), modelling 4 in-flight encodes.
        let held = acquire_from(&b, 4, WriteClass::Delta)
            .await
            .expect("initial acquire of the full budget succeeds");
        assert_eq!(b.semaphore.available_permits(), 0, "all 4 permits held");

        // A registration tightens the EBS cap to 2 while those 4 are in flight.
        b.shrink_to(2);

        // BUG would allow this: a fresh 2-permit semaphore grants immediately,
        // so 4 (old) + up-to-2 (new) = up to 6 concurrent encodes. FIX: the live
        // semaphore has 0 available, so the new acquire must block.
        let pending = acquire_from(&b, 1, WriteClass::Delta);
        tokio::pin!(pending);
        assert!(
            tokio::time::timeout(Duration::from_millis(50), &mut pending)
                .await
                .is_err(),
            "capping below the held count must NOT grant new permits \
             (the swap re-added capacity, over-subscribing to old_held + new_cap)"
        );

        // Release the 4 over-cap in-flight permits; the budget must converge DOWN
        // to the new cap of 2, not revert to the old total of 4.
        drop(held);
        // The blocked acquire now proceeds (a returned permit satisfies it).
        let resumed = tokio::time::timeout(Duration::from_millis(500), &mut pending)
            .await
            .expect("the waiter proceeds once an in-flight encode releases")
            .expect("acquire yields permits after release");
        // One more acquire drives the owed-forget drain to completion, then with
        // 1 of the 2 capped permits held by `resumed`, exactly 1 remains.
        let _second = acquire_from(&b, 1, WriteClass::Delta)
            .await
            .expect("a second acquire fits within the capped budget of 2");
        assert_eq!(
            b.semaphore.available_permits(),
            0,
            "budget converged to the cap of 2 (both held), not the old total of 4"
        );
        // And a THIRD acquire must block: the cap of 2 is now fully held, proving
        // the old total of 4 was not silently restored when the held permits returned.
        let third = acquire_from(&b, 1, WriteClass::Delta);
        tokio::pin!(third);
        assert!(
            tokio::time::timeout(Duration::from_millis(50), &mut third)
                .await
                .is_err(),
            "the capped budget of 2 must stay enforced after the held permits drained"
        );
        drop(resumed);
    }

    /// The reserve scales with the total (~25%) within `[2, 6]`, and the gate
    /// never collapses to zero — pinning the whole derivation curve so the
    /// install-time sizing and the per-acquire clamp stay coherent on every
    /// budget size.
    #[test]
    fn maintenance_reserve_scales_with_total() {
        for (total, expected_reserve) in [
            (1, 2), // floor dominates tiny budgets...
            (2, 2), // ...where the gate floor of 1 takes over below
            (4, 2),
            (8, 2),
            (12, 3),
            (16, 4),
            (24, 6),
            (48, 6), // ceiling: guaranteed delta headroom needn't scale forever
            (96, 6),
        ] {
            assert_eq!(
                maintenance_permit_reserve(total),
                expected_reserve,
                "reserve for total={total}"
            );
            let gate = maintenance_gate_cap(total);
            assert!(gate >= 1, "gate floor for total={total}");
            assert!(
                gate <= total.max(1),
                "gate never exceeds the budget (total={total})"
            );
            if total > expected_reserve {
                assert_eq!(gate, total - expected_reserve, "gate for total={total}");
            }
        }
    }

    /// A request for more shards than the budget holds is clamped to the total,
    /// so it is always satisfiable rather than blocking forever.
    #[tokio::test]
    async fn acquire_clamps_to_total() {
        let b = budget(4);
        let _permit = acquire_from(&b, 16, WriteClass::Delta).await; // 16 clamped to 4
        assert_eq!(
            b.semaphore.available_permits(),
            0,
            "an over-large request takes all permits (clamped), never more"
        );
    }

    /// A request below the total takes exactly that many permits.
    #[tokio::test]
    async fn acquire_takes_requested_when_under_total() {
        let b = budget(8);
        let _permit = acquire_from(&b, 3, WriteClass::Delta).await;
        assert_eq!(b.semaphore.available_permits(), 5, "took exactly 3 of 8");
    }

    /// The budget caps aggregate concurrency: with `total` permits held, a
    /// further acquire blocks until one is released.
    #[tokio::test]
    async fn budget_caps_aggregate_concurrency() {
        let b = budget(2);
        let held = acquire_from(&b, 2, WriteClass::Delta).await; // holds all 2
        let pending = acquire_from(&b, 1, WriteClass::Delta);
        tokio::pin!(pending);
        assert!(
            tokio::time::timeout(Duration::from_millis(50), &mut pending)
                .await
                .is_err(),
            "acquire must block while the budget is fully held"
        );
        drop(held); // release — the waiter can now proceed.
        tokio::time::timeout(Duration::from_millis(500), &mut pending)
            .await
            .expect("waiter proceeds after a permit is released");
    }

    /// Maintenance writes can never exhaust the budget: even an over-large
    /// maintenance request leaves the derived reserve of main permits for
    /// delta writes, which then acquire without blocking.
    #[tokio::test]
    async fn maintenance_leaves_delta_reserve() {
        let total = 12;
        let reserve = maintenance_permit_reserve(total);
        let b = budget(total);
        let _maint = acquire_from(&b, 16, WriteClass::Maintenance).await; // clamped to the gate
        assert_eq!(
            b.semaphore.available_permits(),
            reserve,
            "maintenance is capped to total - reserve"
        );
        let delta = acquire_from(&b, reserve, WriteClass::Delta);
        tokio::pin!(delta);
        tokio::time::timeout(Duration::from_millis(500), &mut delta)
            .await
            .expect("a delta write acquires the reserved permits without waiting");
    }

    /// Two concurrent maintenance writes cannot SUM past the maintenance cap:
    /// the second queues on the gate while the first holds it, so the reserve
    /// stays available to delta writes throughout.
    #[tokio::test]
    async fn maintenance_aggregate_capped_by_gate() {
        let total = 12;
        let gate = maintenance_gate_cap(total);
        let b = budget(total);
        let held = acquire_from(&b, gate, WriteClass::Maintenance).await; // gate exhausted
        let second = acquire_from(&b, 1, WriteClass::Maintenance);
        tokio::pin!(second);
        assert!(
            tokio::time::timeout(Duration::from_millis(50), &mut second)
                .await
                .is_err(),
            "a second maintenance write must queue on the gate, not take the reserve"
        );
        assert_eq!(
            b.semaphore.available_permits(),
            maintenance_permit_reserve(total),
            "the reserve is untouched while maintenance queues"
        );
        drop(held);
        tokio::time::timeout(Duration::from_millis(500), &mut second)
            .await
            .expect("the queued maintenance write proceeds once the gate frees");
    }

    /// A tiny budget still admits maintenance (gate floor of 1) — the reserve
    /// never starves maintenance entirely.
    #[tokio::test]
    async fn tiny_budget_still_admits_maintenance() {
        let b = budget(2); // reserve = 2 → gate = max(2 - 2, 1) = 1
        let permits = acquire_from(&b, 4, WriteClass::Maintenance).await;
        assert!(
            permits.is_some(),
            "maintenance proceeds (narrower) on tiny budgets"
        );
        assert_eq!(
            b.semaphore.available_permits(),
            1,
            "maintenance took the single gated permit"
        );
    }

    /// On every budget size, maintenance at its widest leaves a delta write a
    /// permit: a delta acquire completes at once while maintenance writes hold
    /// everything the gate admits. At a budget of 1 maintenance holds only its
    /// gate permit (one encode beyond the budget, see `maintenance_main_cap`);
    /// drawn from the budget it took the only permit, and every delta waited
    /// out the whole compaction pass.
    #[tokio::test]
    async fn a_delta_write_finds_a_permit_while_maintenance_holds_its_widest() {
        for total in [1, 2, 3, 7] {
            let b = budget(total);
            let mut maintenance = Vec::new();
            // As many maintenance writes as the gate admits, each as wide as it
            // can be: the most maintenance can ever hold at once.
            while b.maintenance_gate.available_permits() > 0 {
                maintenance.push(
                    tokio::time::timeout(
                        Duration::from_millis(500),
                        acquire_from(&b, total * 4, WriteClass::Maintenance),
                    )
                    .await
                    .unwrap_or_else(|_| panic!("maintenance acquires (total={total})"))
                    .expect("maintenance permits"),
                );
            }
            let held: usize = total - b.semaphore.available_permits();
            assert_eq!(
                held,
                maintenance_main_cap(total),
                "maintenance holds its cap of the budget (total={total})"
            );
            let delta = tokio::time::timeout(
                Duration::from_millis(500),
                acquire_from(&b, 1, WriteClass::Delta),
            )
            .await
            .unwrap_or_else(|_| {
                panic!("a delta write waited behind maintenance (total={total}, held={held})")
            })
            .expect("delta permits");
            assert_eq!(delta.granted(), 1, "total={total}");
        }
    }

    /// The main-budget cap of maintenance on each budget size: the gate's size
    /// less nothing above 1, and nothing at 1.
    #[test]
    fn maintenance_never_holds_the_last_permit() {
        for (total, gate, main) in [(1, 1, 0), (2, 1, 1), (3, 1, 1), (7, 5, 5), (12, 9, 9)] {
            assert_eq!(maintenance_gate_cap(total), gate, "gate for total={total}");
            assert_eq!(maintenance_main_cap(total), main, "main for total={total}");
        }
    }

    /// With no global budget installed, acquisition is a no-op (`None`) and
    /// writes proceed ungated. A test that installs the global holds
    /// [`GLOBAL_ENCODE_BUDGET_TEST_LOCK`] until it removes it again, so the global
    /// is unset while this one holds the lock.
    #[tokio::test]
    async fn acquire_encode_permits_is_noop_when_unset() {
        let _serialized = GLOBAL_ENCODE_BUDGET_TEST_LOCK.lock().await;
        assert!(
            acquire_encode_permits(8, WriteClass::Delta, false, DELTA_FULL_WIDTH_WAIT)
                .await
                .is_none()
        );
    }

    /// A delta write that cannot get every permit it asked for waits for them,
    /// up to its bound, rather than start narrower at once: the wait is what
    /// groups the appends that queue behind it into its table's next write.
    #[tokio::test(start_paused = true)]
    async fn a_delta_write_waits_for_its_full_width() {
        let b = Arc::new(budget(4));
        let held = acquire_from(&b, 2, WriteClass::Maintenance)
            .await
            .expect("maintenance permits");
        let delta = tokio::spawn({
            let b = Arc::clone(&b);
            async move { acquire_from(&b, 4, WriteClass::Delta).await }
        });
        tokio::time::sleep(DELTA_FULL_WIDTH_WAIT / 2).await;
        assert!(
            !delta.is_finished(),
            "the delta write waits for the two permits it is missing"
        );
        drop(held);
        let granted = delta
            .await
            .expect("delta task")
            .expect("delta permits")
            .granted();
        assert_eq!(granted, 4, "once they come free it gets its whole width");
    }

    /// The wait is bounded: a delta write still missing permits after
    /// `DELTA_FULL_WIDTH_WAIT` takes what is free and shards narrower, so a
    /// long maintenance write — a seq-prefix bake — cannot hold it back.
    #[tokio::test(start_paused = true)]
    async fn a_delta_write_narrows_once_its_wait_is_spent() {
        let b = budget(4);
        let _held = acquire_from(&b, 2, WriteClass::Maintenance)
            .await
            .expect("maintenance permits");
        let start = tokio::time::Instant::now();
        let granted = acquire_from(&b, 4, WriteClass::Delta)
            .await
            .expect("delta permits")
            .granted();
        assert_eq!(granted, 2, "it takes the two permits that are free");
        assert_eq!(
            start.elapsed(),
            DELTA_FULL_WIDTH_WAIT,
            "after waiting out its bound, not before"
        );
    }

    /// A write waits as long as its table tells it to, by the process-global budget too.
    #[tokio::test(start_paused = true)]
    async fn the_global_budget_honors_a_writes_wait() {
        let _serialized = GLOBAL_ENCODE_BUDGET_TEST_LOCK.lock().await;
        set_global_encode_concurrency(4);
        let held = acquire_encode_permits(1, WriteClass::Maintenance, false, Duration::ZERO).await;
        for wait in [Duration::ZERO, DELTA_FULL_WIDTH_WAIT] {
            let start = tokio::time::Instant::now();
            let granted = acquire_encode_permits(4, WriteClass::Delta, false, wait).await;
            assert_eq!(granted.expect("the budget is installed").granted(), 3);
            assert_eq!(start.elapsed(), wait);
        }
        drop(held);
        clear_global_encode_budget();
    }

    /// A delta write told not to wait takes what is free at once, and with
    /// nothing free takes the first permit released, without holding up the
    /// writes behind it for more.
    #[tokio::test(start_paused = true)]
    async fn a_delta_write_without_a_wait_takes_what_is_free() {
        let b = budget(4);
        let held = acquire_from(&b, 2, WriteClass::Maintenance)
            .await
            .expect("maintenance permits");
        let start = tokio::time::Instant::now();
        let first = super::acquire_from(&b, 4, WriteClass::Delta, Duration::ZERO)
            .await
            .expect("delta permits");
        assert_eq!(first.granted(), 2, "it takes the two permits that are free");
        assert_eq!(start.elapsed(), Duration::ZERO, "without waiting");

        let mut queued = std::pin::pin!(super::acquire_from(
            &b,
            4,
            WriteClass::Delta,
            Duration::ZERO
        ));
        assert!(
            tokio::time::timeout(Duration::from_secs(5), &mut queued)
                .await
                .is_err(),
            "with nothing free it still waits for a permit"
        );
        drop(held);
        assert_eq!(
            queued.await.expect("delta permits").granted(),
            1,
            "the first permit released is enough to start"
        );
    }

    /// REGRESSION (spiceai/spiceai#11818): a coupled write must proceed
    /// ungated even when the budget is fully held. Partitioned-table inserts
    /// feed their per-partition writes through one bounded-channel demux, so a
    /// child write that parks on the budget stalls the demux, starves the
    /// permit-holding siblings of input, and deadlocks the whole insert —
    /// datasets loaded but the table never ready.
    #[tokio::test]
    async fn coupled_write_is_exempt_even_at_zero_headroom() {
        let b = budget(2);
        let held = acquire_from(&b, 2, WriteClass::Delta).await;
        assert!(held.is_some());
        assert_eq!(b.semaphore.available_permits(), 0, "budget fully held");

        let exempt = tokio::time::timeout(
            Duration::from_millis(500),
            acquire_for_write(&b, 1, WriteClass::Delta, true, DELTA_FULL_WIDTH_WAIT),
        )
        .await
        .expect("a coupled write must never block on the budget");
        assert!(exempt.is_none(), "exempt writes hold no permits");
        assert_eq!(
            b.semaphore.available_permits(),
            0,
            "the exemption consumes no budget"
        );
    }

    /// The exemption applies to `Maintenance` too: a coupled table's
    /// compaction output must not park on the gate — its aggregate concurrency
    /// is bounded by the compactor's own semaphore, not this budget.
    #[tokio::test]
    async fn coupled_maintenance_is_exempt() {
        let total = 16;
        let b = budget(total);
        let gate = maintenance_gate_cap(total);
        let _held = acquire_from(&b, gate, WriteClass::Maintenance).await;
        assert_eq!(b.maintenance_gate.available_permits(), 0, "gate exhausted");

        let exempt = tokio::time::timeout(
            Duration::from_millis(500),
            acquire_for_write(&b, 1, WriteClass::Maintenance, true, DELTA_FULL_WIDTH_WAIT),
        )
        .await
        .expect("a coupled maintenance write must never block on the gate");
        assert!(exempt.is_none());
    }

    /// Uncoupled writes stay gated — the exemption is strictly for coupled
    /// writers. A serial (1-shard) independent write still claims its permit
    /// and queues at zero headroom, preserving the budget's aggregate
    /// accounting for everything outside partitioned inserts.
    #[tokio::test]
    async fn uncoupled_writes_stay_gated() {
        let b = budget(2);
        let held = acquire_for_write(&b, 2, WriteClass::Delta, false, DELTA_FULL_WIDTH_WAIT).await;
        assert!(held.is_some(), "a gated acquire succeeds under headroom");
        assert_eq!(b.semaphore.available_permits(), 0);

        let mut pending = std::pin::pin!(acquire_for_write(
            &b,
            1,
            WriteClass::Delta,
            false,
            DELTA_FULL_WIDTH_WAIT
        ));
        assert!(
            tokio::time::timeout(Duration::from_millis(100), &mut pending)
                .await
                .is_err(),
            "an uncoupled serial write queues while the budget is held"
        );
        drop(held);
        tokio::time::timeout(Duration::from_millis(500), &mut pending)
            .await
            .expect("the queued write proceeds once permits release");
    }

    /// A write takes one more permit only while one is free beyond the
    /// budget's reserve, in its class: a delta write from the budget, a
    /// maintenance write also from the maintenance share. Each permit returns
    /// when its holder drops it, and a permit a waiting write is owed is never
    /// taken from it.
    #[tokio::test]
    async fn a_partitioned_write_takes_one_more_permit_only_while_one_is_free() {
        const TOTAL: usize = 8;
        let reserve = maintenance_permit_reserve(TOTAL);
        let b = budget(TOTAL);
        let granted = acquire_from(&b, 2, WriteClass::Delta)
            .await
            .expect("the write's own permits");
        let delta = PartitionEncoderBudget::new(WriteClass::Delta, None);
        let mut taken = Vec::new();
        while let Some(permit) = delta.try_take_from(Some(&b)) {
            taken.push(permit);
        }
        assert_eq!(
            taken.len(),
            TOTAL - 2 - reserve,
            "the write takes every free permit but the {reserve} reserved"
        );
        assert_eq!(b.semaphore.available_permits(), reserve);
        taken.pop();
        assert_eq!(
            b.semaphore.available_permits(),
            reserve + 1,
            "a permit taken returns when dropped"
        );

        // A write waiting for more permits than are free is owed the next ones
        // released: the free ones are not taken from it.
        let waiting = acquire_from(&b, reserve + 2, WriteClass::Delta);
        tokio::pin!(waiting);
        assert!(
            tokio::time::timeout(Duration::from_millis(50), &mut waiting)
                .await
                .is_err(),
            "premise: the second write waits for {} permits",
            reserve + 2
        );
        assert!(
            delta.try_take_from(Some(&b)).is_none(),
            "a permit a waiting write is owed is not taken"
        );
        drop(taken);
        drop(granted);
        let second_write = tokio::time::timeout(Duration::from_secs(5), &mut waiting)
            .await
            .expect("the waiting write gets its permits")
            .expect("permits");
        drop(second_write);

        // A maintenance write takes from the maintenance share as well, so it
        // takes none once that share is held, even with permits free beyond
        // the reserve.
        let gate_cap = maintenance_gate_cap(TOTAL);
        let maintenance_write = acquire_from(&b, gate_cap, WriteClass::Maintenance)
            .await
            .expect("the whole maintenance share");
        let maintenance = PartitionEncoderBudget::new(WriteClass::Maintenance, None);
        assert!(
            maintenance.try_take_from(Some(&b)).is_none(),
            "the maintenance share is held"
        );
        drop(maintenance_write);
        assert!(
            maintenance.try_take_from(Some(&b)).is_some(),
            "a maintenance write takes one once its share is free"
        );
    }

    /// Writes taking one more permit at once never leave fewer than the
    /// reserve free: with one permit free beyond it, exactly one write of
    /// those asking together gets it, in either class.
    #[test]
    fn writes_taking_at_once_leave_the_reserve_free() {
        const TOTAL: usize = 8;
        const TAKERS: usize = 8;
        let reserve = maintenance_permit_reserve(TOTAL);
        for class in [WriteClass::Delta, WriteClass::Maintenance] {
            for trial in 0..500 {
                let b = budget(TOTAL);
                let held = Arc::clone(&b.semaphore)
                    .try_acquire_many_owned(u32::try_from(TOTAL - reserve - 1).expect("permits"))
                    .expect("hold all but the reserve and one");
                let start = std::sync::Barrier::new(TAKERS);
                let taken = std::thread::scope(|scope| {
                    let takers: Vec<_> = (0..TAKERS)
                        .map(|_| {
                            scope.spawn(|| {
                                start.wait();
                                try_acquire_one(&b, class)
                            })
                        })
                        .collect();
                    takers
                        .into_iter()
                        .map(|taker| taker.join().expect("taker thread"))
                        .collect::<Vec<_>>()
                });
                assert_eq!(
                    (
                        taken.iter().filter(|permit| permit.is_some()).count(),
                        b.semaphore.available_permits()
                    ),
                    (1, reserve),
                    "trial {trial} ({class:?}): one write takes the one permit beyond the reserve"
                );
                drop(taken);
                drop(held);
            }
        }
    }

    /// A maintenance write's extra encoders leave the last permit of the
    /// maintenance share free, so another table's maintenance write can still
    /// start: of the writes taking one at once while two are free, exactly
    /// one gets it, and none takes the last; a delta write is not held to the
    /// share.
    #[tokio::test]
    async fn maintenance_writes_taking_at_once_leave_another_room_to_start() {
        const TOTAL: usize = 16;
        const TAKERS: usize = 8;
        let gate_cap = maintenance_gate_cap(TOTAL);
        for trial in 0..200 {
            let b = budget(TOTAL);
            let held = Arc::clone(&b.maintenance_gate)
                .try_acquire_many_owned(u32::try_from(gate_cap - 2).expect("permits"))
                .expect("hold all of the maintenance share but two");
            let start = std::sync::Barrier::new(TAKERS);
            let taken = std::thread::scope(|scope| {
                let takers: Vec<_> = (0..TAKERS)
                    .map(|_| {
                        scope.spawn(|| {
                            start.wait();
                            try_acquire_one(&b, WriteClass::Maintenance)
                        })
                    })
                    .collect();
                takers
                    .into_iter()
                    .map(|taker| taker.join().expect("taker thread"))
                    .collect::<Vec<_>>()
            });
            assert_eq!(
                (
                    taken.iter().filter(|permit| permit.is_some()).count(),
                    b.maintenance_gate.available_permits()
                ),
                (1, 1),
                "trial {trial}: one maintenance write takes a permit, and the last one of the share stays free"
            );
            assert!(
                try_acquire_one(&b, WriteClass::Delta).is_some(),
                "trial {trial}: a delta write takes one outside the maintenance share"
            );
            let next = tokio::time::timeout(
                Duration::from_secs(5),
                acquire_from(&b, 1, WriteClass::Maintenance),
            )
            .await
            .expect("another table's maintenance write starts")
            .expect("permits");
            drop(next);
            drop(taken);
            drop(held);
        }
    }

    /// Writes draining a shrunk budget's debt at once forget exactly the debt:
    /// the budget ends at its new cap, owes nothing, and a write can take every
    /// permit of it.
    #[test]
    fn concurrent_drains_forget_a_shrunk_budgets_debt_once() {
        const TOTAL: usize = 64;
        const CAP: usize = 8;
        const DRAINERS: usize = 8;
        for trial in 0..200 {
            let b = budget(TOTAL);
            let held = Arc::clone(&b.semaphore)
                .try_acquire_many_owned(u32::try_from(TOTAL).expect("permits"))
                .expect("hold the whole budget");
            b.shrink_to(CAP);
            assert_eq!(b.pending_forget.load(Ordering::Acquire), TOTAL - CAP);
            drop(held);
            let start = std::sync::Barrier::new(DRAINERS);
            std::thread::scope(|scope| {
                for _ in 0..DRAINERS {
                    scope.spawn(|| {
                        start.wait();
                        drain_owed(&b.semaphore, &b.pending_forget);
                    });
                }
            });
            assert_eq!(
                (
                    b.semaphore.available_permits(),
                    b.pending_forget.load(Ordering::Acquire)
                ),
                (CAP, 0),
                "trial {trial}: the budget ends at its cap and owes nothing"
            );
        }
    }

    /// Without a budget installed no write is gated, so an encoder is always
    /// handed out.
    #[test]
    fn without_a_budget_a_partitioned_write_takes_an_encoder_whenever_it_asks() {
        let delta = PartitionEncoderBudget::new(WriteClass::Delta, None);
        for _ in 0..64 {
            assert!(delta.try_take_from(None).is_some());
        }
    }

    /// A partitioned write takes its encoders only from the budget its grant
    /// came from, and takes none once another budget is installed in that
    /// one's place, whether that happens before or after the write builds its
    /// encoder source: it never holds permits of two budgets, nor grows on a
    /// budget no longer installed.
    #[tokio::test]
    async fn a_partitioned_write_takes_its_encoders_only_from_its_grants_budget() {
        use vortex_datafusion::PartitionEncoders as _;
        const REPLACED_BY: usize = 16;
        /// Clears the global budget however the test ends, before the lock
        /// that serializes the tests installing one is released.
        struct InstalledBudget;
        impl Drop for InstalledBudget {
            fn drop(&mut self) {
                clear_global_encode_budget();
            }
        }
        let _serialized = GLOBAL_ENCODE_BUDGET_TEST_LOCK.lock().await;
        let _installed = InstalledBudget;
        let installed_free = || {
            GLOBAL_ENCODE_BUDGET
                .read()
                .as_ref()
                .map(|budget| budget.semaphore.available_permits())
        };

        // Replaced after the grant, before the source is built.
        set_global_encode_concurrency(8);
        let grant = acquire_encode_permits(1, WriteClass::Delta, false, DELTA_FULL_WIDTH_WAIT)
            .await
            .expect("a grant from the installed budget");
        set_global_encode_concurrency(REPLACED_BY);
        let delta = PartitionEncoderBudget::new(WriteClass::Delta, Some(grant));
        assert!(
            delta.try_take().is_none(),
            "a write granted by a replaced budget takes no more"
        );
        assert_eq!(
            installed_free(),
            Some(REPLACED_BY),
            "nor any of the new one"
        );
        drop(delta);

        // Replaced after the source is built.
        set_global_encode_concurrency(8);
        let grant = acquire_encode_permits(1, WriteClass::Delta, false, DELTA_FULL_WIDTH_WAIT)
            .await
            .expect("a grant from the installed budget");
        let delta = PartitionEncoderBudget::new(WriteClass::Delta, Some(grant));
        let taken = delta.try_take();
        assert!(
            taken.is_some(),
            "premise: the write grows on its own budget"
        );
        set_global_encode_concurrency(REPLACED_BY);
        assert!(
            delta.try_take().is_none(),
            "a write whose budget was replaced takes no more"
        );
        assert_eq!(
            installed_free(),
            Some(REPLACED_BY),
            "nor any of the new one"
        );
        drop(taken);
        drop(delta);
    }
}
