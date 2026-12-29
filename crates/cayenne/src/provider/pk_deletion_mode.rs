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

//! How a primary-key table records the delete of a row: fixed by
//! `deletion_mode: key` / `position`, or chosen by `auto` as the table grows.
//!
//! The two modes reclaim their deletion state differently, and that is what the
//! choice is about. A position-mode table reclaims by rewriting its whole current
//! snapshot, folding in every protected snapshot and every tombstone, which leaves
//! one compact snapshot, an empty deletion index and a bloom keyset. That is the
//! cheapest state to scan and to hold in memory, and the rewrite costs time in
//! proportion to the table. A key-mode table reclaims with the seq-prefix bake,
//! which rewrites only the settled prefix of its protected snapshots — cheap at any
//! size, but it leaves the table in several snapshots behind a deletion filter.
//!
//! `auto` therefore keeps a table in position mode while it is small enough that
//! rewriting it whole reads faster than the bake
//! ([`AutoDeletionMode::max_position_bytes_for`]), and moves it to key mode once it
//! is not.
//!
//! A table whose rows sit in its current snapshot — which is where every
//! whole-table rewrite leaves them — needs that rewrite whatever its mode: the bake
//! folds only protected snapshots, so it cannot apply a key delete to a row in the
//! current snapshot, and its clean-prefix check then keeps it from pruning any
//! delete at or below that row's sequence. So an `auto` table on key deletes whose
//! current snapshot holds rows reclaims by rewriting itself whole too; one whose
//! rows are all in protected snapshots leaves them to the bake. Every whole-table
//! reclaim of an `auto` table, on either kind of delete, is paced to a small share
//! of the time ([`RECLAIM_SHARE_DENOMINATOR`]).

use std::fmt;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use parking_lot::Mutex;

use crate::metadata::{DeletionMode, ResolvedDeletionMode};

/// An `auto` table takes at most this fraction (one tenth) of the time rewriting
/// itself whole, on position or key deletes, counted over each reclaim and the
/// wait after it. After each whole-table reclaim the next one waits, the deletion
/// index growing past its trigger meanwhile, until 9 times that reclaim's
/// duration has passed since it ended, so each reclaim and its wait are at most a
/// tenth rewriting however the durations change from one reclaim to the next. A
/// reclaim's duration is known only when it ends, so a window that ends just after
/// a long reclaim, before its wait, can show more than a tenth. Over the deletion
/// index's memory ceiling it does not wait.
///
/// On key deletes the pace bounds what a table of any size can spend on
/// whole-table rewrites when the bake cannot reach its rows. On position deletes
/// it bounds a small table under a high write rate: at 32,000 upserts a second in
/// a Linux virtual machine held to four CPUs, a 250K-row table rewrote itself
/// every 1.8 s for 236 ms, 13% of the time, and its write P99 was 16% above key
/// deletes'; paced to a tenth, its writes were even with key deletes'. On a
/// runtime with fewer than 8 physical CPU cores, or not on Linux, an `auto` table keeps key
/// deletes from the start ([`auto_keeps_small_tables_compacted`]), so there the
/// pace bounds only the rewrites that reclaim rows the bake cannot reach.
///
/// The pace costs reads while it holds a reclaim back, because the index grows
/// past the trigger: a 1M-row table under 8,000 upserts a second read at a 10 ms
/// P99 rewriting at every trigger, with a rewrite running 4.3% of the time, and at
/// 16–19 ms paced to a fiftieth. A tenth leaves that table unpaced, as it does
/// every position-delete table measured at 8,000 upserts a second on 16 cores,
/// which rewrote for 44–145 ms every ~6.25 s.
pub(crate) const RECLAIM_SHARE_DENOMINATOR: u32 = 10;

/// Whether `deletion_mode: auto` may keep a small primary-key table on position
/// deletes, compacted whole alongside its writes, on this runtime: where
/// [`auto_key_deletes_reason`] finds no reason not to. Where it answers no, the
/// accelerator and a Cayenne catalog open an `auto` table on key deletes from the
/// start ([`crate::metadata::VortexConfig::auto_keeps_key_deletes`]).
#[must_use]
pub fn auto_keeps_small_tables_compacted() -> bool {
    auto_key_deletes_reason().is_none()
}

/// Why `deletion_mode: auto` keeps key deletes from the start on this runtime, or
/// `None` where it may keep a small table compacted whole.
///
/// That takes the physical cores for it
/// (`CpuBudget::cayenne_keeps_small_tables_compacted`), and compaction that runs
/// below the priority of queries and writes, which only Linux gives `spiced`'s
/// compaction runtime: there `setpriority` lowers each of its worker threads, while
/// on macOS it lowers the whole process, and elsewhere it is not called. On macOS
/// with 16 cores, 20 tables of 200K rows, each upserting 8,000 keys a second, wrote
/// at a P99 76% above key deletes' on position deletes, and read 95–161% slower at
/// the P99.
#[must_use]
pub fn auto_key_deletes_reason() -> Option<AutoKeyDeletesReason> {
    if !cfg!(target_os = "linux") {
        return Some(AutoKeyDeletesReason::NotLinux);
    }
    let budget = cpu_budget::cpu_budget();
    let Some(physical) = budget.known_physical_cores() else {
        return Some(AutoKeyDeletesReason::UnknownCpuTopology);
    };
    (!budget.cayenne_keeps_small_tables_compacted()).then_some(AutoKeyDeletesReason::FewCores {
        logical: budget.cores(),
        physical,
    })
}

/// Why `deletion_mode: auto` keeps key deletes from the start on a runtime.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AutoKeyDeletesReason {
    /// Fewer physical CPU cores than
    /// [`cpu_budget::CAYENNE_SMALL_TABLE_COMPACTION_PHYSICAL_CORES`]: `logical`
    /// CPUs in the runtime's budget, on `physical` cores.
    FewCores {
        /// Logical CPUs in the runtime's budget.
        logical: usize,
        /// The physical cores behind them.
        physical: usize,
    },
    /// The host did not report enough CPU topology to count physical cores.
    UnknownCpuTopology,
    /// Not Linux, so compaction cannot run below queries and writes.
    NotLinux,
}

/// A kind of primary-key table that `deletion_mode: auto` keeps on key deletes
/// throughout.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AutoKeyTableKind {
    /// `refresh_mode: changes`, which the accelerator pins to key deletes: its
    /// staged writes and in-memory durability tier were not evaluated for position
    /// deletes.
    Cdc,
    /// A table with a datalake tier, which requires key deletes.
    Datalake,
    /// `mode: memory`.
    InMemory,
    /// A partitioned table, or one partition of one.
    Partitioned,
    /// A table whose data files are on object storage, where a whole-table rewrite
    /// reads and writes it over the network, which was not measured.
    ObjectStorage,
}

/// Where a table's data lives, for [`AutoKeyTableKind::of`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TableStorage {
    /// In memory (`mode: memory`).
    Memory,
    /// On local disk.
    LocalDisk,
    /// On object storage.
    ObjectStorage,
}

impl AutoKeyTableKind {
    /// The kind of a table from its storage and layout, among those Cayenne keeps
    /// on key deletes itself, or `None` for a table `auto` adapts. The accelerator
    /// pins [`Self::Cdc`] itself.
    #[must_use]
    pub const fn of(storage: TableStorage, partitioned: bool, datalake: bool) -> Option<Self> {
        match storage {
            TableStorage::Memory => Some(Self::InMemory),
            _ if partitioned => Some(Self::Partitioned),
            _ if datalake => Some(Self::Datalake),
            TableStorage::ObjectStorage => Some(Self::ObjectStorage),
            TableStorage::LocalDisk => None,
        }
    }
}

/// What `cayenne_deletion_mode` resolves to for one table, and why: the
/// `deletion_mode` value of the accelerator's auto-tuned config line, in the
/// Spicepod's spelling.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DeletionModeChoice {
    /// `key`, set explicitly.
    Key,
    /// `position`, set explicitly.
    Position,
    /// No primary key: position deletes, whatever the setting.
    NoPrimaryKey,
    /// `auto`, on position deletes while the table is within `max_position_bytes`
    /// and on key deletes once it outgrows them.
    Adaptive {
        /// The bound, in on-disk bytes.
        max_position_bytes: u64,
    },
    /// `auto`, on key deletes from the start on this runtime.
    AutoOnKeyDeletes(AutoKeyDeletesReason),
    /// `auto`, on key deletes throughout for the table's kind.
    AutoAsKey(AutoKeyTableKind),
}

impl DeletionModeChoice {
    /// The choice for a table configured with `mode`: `kind` is the table's kind
    /// when `auto` keeps it on key deletes throughout, and `auto_key_deletes` the
    /// runtime's reason to keep key deletes from the start, if any.
    #[must_use]
    pub fn resolve(
        mode: DeletionMode,
        has_primary_key: bool,
        kind: Option<AutoKeyTableKind>,
        auto_key_deletes: Option<AutoKeyDeletesReason>,
        target_file_size_bytes: usize,
    ) -> Self {
        if !has_primary_key {
            return Self::NoPrimaryKey;
        }
        match mode {
            DeletionMode::Key => Self::Key,
            DeletionMode::Position => Self::Position,
            DeletionMode::Auto => match (kind, auto_key_deletes) {
                (Some(kind), _) => Self::AutoAsKey(kind),
                (None, Some(reason)) => Self::AutoOnKeyDeletes(reason),
                (None, None) => Self::Adaptive {
                    max_position_bytes: AutoDeletionMode::max_position_bytes_for(
                        target_file_size_bytes,
                    ),
                },
            },
        }
    }
}

impl fmt::Display for DeletionModeChoice {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Key => f.write_str("key"),
            Self::Position => f.write_str("position"),
            Self::NoPrimaryKey => f.write_str("position (no primary key)"),
            Self::Adaptive { max_position_bytes } => write!(
                f,
                "auto (position deletes up to {}, then key deletes)",
                ByteSize(*max_position_bytes)
            ),
            Self::AutoOnKeyDeletes(AutoKeyDeletesReason::FewCores { logical, physical }) => {
                let fewer_than = cpu_budget::CAYENNE_SMALL_TABLE_COMPACTION_PHYSICAL_CORES;
                if physical < logical {
                    write!(
                        f,
                        "auto (key deletes: {physical} physical cores, fewer than {fewer_than}; {logical} CPUs with SMT)"
                    )
                } else {
                    write!(
                        f,
                        "auto (key deletes: {physical} physical cores, fewer than {fewer_than})"
                    )
                }
            }
            Self::AutoOnKeyDeletes(AutoKeyDeletesReason::NotLinux) => {
                f.write_str("auto (key deletes: position deletes need Linux)")
            }
            Self::AutoOnKeyDeletes(AutoKeyDeletesReason::UnknownCpuTopology) => {
                f.write_str("auto (key deletes: physical CPU count unavailable)")
            }
            Self::AutoAsKey(kind) => f.write_str(match kind {
                AutoKeyTableKind::Cdc => "key (auto: CDC dataset)",
                AutoKeyTableKind::Datalake => "key (auto: datalake tier)",
                AutoKeyTableKind::InMemory => "key (auto: in-memory dataset)",
                AutoKeyTableKind::Partitioned => "key (auto: partitioned dataset)",
                AutoKeyTableKind::ObjectStorage => "key (auto: dataset on object storage)",
            }),
        }
    }
}

/// Bytes in the largest of MiB or KiB that divides them, else bytes.
struct ByteSize(u64);

impl fmt::Display for ByteSize {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        const KIB: u64 = 1024;
        const MIB: u64 = 1024 * KIB;
        match self.0 {
            0 => f.write_str("0 bytes"),
            bytes if bytes % MIB == 0 => write!(f, "{} MiB", bytes / MIB),
            bytes if bytes % KIB == 0 => write!(f, "{} KiB", bytes / KIB),
            bytes => write!(f, "{bytes} bytes"),
        }
    }
}

/// How a primary-key table records the delete of a row right now.
#[derive(Clone, Debug)]
pub(crate) enum PkDeletionMode {
    /// Key deletes: `deletion_mode: key`, or `auto` on a table it does not adapt.
    Key,
    /// Position deletes, configured explicitly with `deletion_mode: position`.
    Position,
    /// `deletion_mode: auto` choosing between the two as the table grows.
    Auto(Arc<AutoDeletionMode>),
}

impl PkDeletionMode {
    /// Resolve the configured `mode` for one table.
    ///
    /// `adapts` says whether `auto` may choose position deletes for this table at
    /// all: it may not for a table whose rows live in RAM (`mode: memory`), a
    /// partitioned table, a table with a datalake tier, or one on object storage,
    /// which keep key deletes. An `auto` table starts on position deletes until it
    /// is sized ([`AutoDeletionMode::size_at_open`]).
    ///
    /// With `keeps_key_deletes` an `auto` table starts, and stays, on key deletes
    /// (see [`crate::metadata::VortexConfig::auto_keeps_key_deletes`]).
    pub(crate) fn for_table(
        mode: DeletionMode,
        has_primary_key: bool,
        adapts: bool,
        keeps_key_deletes: bool,
        target_file_size_bytes: usize,
    ) -> Self {
        match mode.resolved(has_primary_key) {
            ResolvedDeletionMode::Key => Self::Key,
            ResolvedDeletionMode::Position => Self::Position,
            ResolvedDeletionMode::Adaptive if !adapts => Self::Key,
            ResolvedDeletionMode::Adaptive => {
                let max_position_bytes =
                    AutoDeletionMode::max_position_bytes_for(target_file_size_bytes);
                Self::Auto(Arc::new(if keeps_key_deletes {
                    AutoDeletionMode::on_key_deletes(max_position_bytes)
                } else {
                    AutoDeletionMode::new(max_position_bytes)
                }))
            }
        }
    }

    /// Whether the table records position deletes where a row's position is
    /// known (and reclaims by rewriting itself), rather than key deletes only.
    pub(crate) fn uses_positions(&self) -> bool {
        match self {
            Self::Key => false,
            Self::Position => true,
            Self::Auto(auto) => auto.uses_positions(),
        }
    }

    /// The `auto` state, when this table's mode is `auto`.
    pub(crate) fn auto(&self) -> Option<&Arc<AutoDeletionMode>> {
        match self {
            Self::Auto(auto) => Some(auto),
            Self::Key | Self::Position => None,
        }
    }
}

/// `deletion_mode: auto` on a primary-key table: position deletes while the table
/// is small enough to rewrite whole, key deletes once it is not.
///
/// While on position deletes, every rewrite of the table — the whole-table
/// reclaim and the protected-snapshot merges — runs alongside writers, as on a
/// key-delete table (see `CayenneTableProvider::position_rewrites_exclude_writers`).
///
/// The switch goes one way. A table that outgrows the bound stays on key deletes
/// for the life of this provider; the next open sizes it again.
#[derive(Debug)]
pub(crate) struct AutoDeletionMode {
    /// Whether the table still records position deletes.
    position: AtomicBool,
    /// Set by a check that found the table past its bound where it cannot take
    /// `compaction_lock`. The next compaction trigger performs the switch.
    switch_requested: AtomicBool,
    /// See [`Self::max_position_bytes`].
    max_position_bytes: u64,
    /// See [`Self::reclaim_due`].
    reclaims: Mutex<ReclaimPace>,
    /// Whether a whole-table reclaim has committed while the table was on
    /// position deletes (see [`Self::was_kept_compacted`]).
    kept_compacted: AtomicBool,
}

#[derive(Debug, Default)]
struct ReclaimPace {
    /// When the previous whole-table reclaim ended; `None` before the first.
    last_end: Option<Instant>,
    /// How long the previous whole-table reclaim took.
    busy: Duration,
}

/// The pace of a table's whole-table reclaims when it is not `auto`: they take at
/// most one [`RECLAIM_SHARE_DENOMINATOR`]th of the time, as an `auto` table's do
/// (see [`AutoDeletionMode::reclaim_due`]).
#[derive(Debug, Default)]
pub(crate) struct WholeTableReclaimPace {
    pace: Mutex<ReclaimPace>,
    /// Whether the previous reclaim left the deletion index over the memory ceiling.
    left_over_ceiling: AtomicBool,
}

impl WholeTableReclaimPace {
    /// Whether a whole-table reclaim may start at `now`.
    pub(crate) fn due(&self, now: Instant) -> bool {
        let pace = self.pace.lock();
        pace.last_end.is_none_or(|last_end| {
            now.saturating_duration_since(last_end)
                >= pace.busy.saturating_mul(RECLAIM_SHARE_DENOMINATOR - 1)
        })
    }

    /// Whether a whole-table reclaim may start at `now` for a deletion index over the
    /// memory ceiling: at once if the previous one brought the index under it, since
    /// this one can too. One that did not (an append overtook it, or a datalake file
    /// still needs the tombstones) would free nothing again, so the pace holds.
    pub(crate) fn due_over_ceiling(&self, now: Instant) -> bool {
        !self.left_over_ceiling.load(Ordering::Acquire) || self.due(now)
    }

    /// Record a whole-table reclaim that took `busy` and ended at `ended`, and
    /// whether the deletion index is over the memory ceiling after it.
    pub(crate) fn record(&self, busy: Duration, ended: Instant, left_over_ceiling: bool) {
        let mut pace = self.pace.lock();
        pace.busy = busy;
        pace.last_end = Some(ended);
        self.left_over_ceiling
            .store(left_over_ceiling, Ordering::Release);
    }

    /// Forget the pace, so the next reclaim is due at once.
    pub(crate) fn forget(&self) {
        *self.pace.lock() = ReclaimPace::default();
        self.left_over_ceiling.store(false, Ordering::Release);
    }
}

/// The largest bound `auto` keeps position deletes within, whatever the target file
/// size: the size up to which they were measured to read faster (see
/// [`AutoDeletionMode::max_position_bytes_for`]).
pub(crate) const MAX_POSITION_BYTES: u64 = 8 * 1024 * 1024;

impl AutoDeletionMode {
    /// A table at most `max_position_bytes` on-disk bytes keeps position deletes.
    /// It starts on them; [`Self::size_at_open`] moves it to key deletes when the
    /// table is past the bound, or cannot be sized, when it is opened.
    pub(crate) fn new(max_position_bytes: u64) -> Self {
        Self {
            position: AtomicBool::new(true),
            switch_requested: AtomicBool::new(false),
            max_position_bytes,
            reclaims: Mutex::new(ReclaimPace::default()),
            kept_compacted: AtomicBool::new(false),
        }
    }

    /// An `auto` table on key deletes from the start, in the state one opened past
    /// its bound is in: `auto` on a runtime where it may not keep a small table
    /// compacted whole ([`auto_keeps_small_tables_compacted`]). Opening it records
    /// no switch.
    pub(crate) fn on_key_deletes(max_position_bytes: u64) -> Self {
        let auto = Self::new(max_position_bytes);
        auto.position.store(false, Ordering::Release);
        auto
    }

    /// Choose the starting mode for a table of `table_bytes` on-disk bytes (`None`
    /// when it could not be sized), before anything has written to it. Not a
    /// switch: nothing has recorded a position yet.
    pub(crate) fn size_at_open(&self, table_bytes: Option<u64>) {
        if !table_bytes.is_some_and(|bytes| self.fits(bytes)) {
            self.position.store(false, Ordering::Release);
        }
    }

    /// Record that a whole-table reclaim committed while the table was on
    /// position deletes.
    pub(crate) fn record_kept_compacted(&self) {
        self.kept_compacted.store(true, Ordering::Release);
    }

    /// Whether the table was kept fully compacted since this provider opened it: a
    /// whole-table reclaim committed while it was on position deletes. A table that
    /// outgrew the bound during its first load never was, and neither, until such a
    /// reclaim, was one an earlier load compacted: the metastore records no kind of
    /// commit to tell that from an overwrite.
    pub(crate) fn was_kept_compacted(&self) -> bool {
        self.kept_compacted.load(Ordering::Acquire)
    }

    /// The bound for a table whose target file size is `target_file_size_bytes`:
    /// 1/32 of it, and at most [`MAX_POSITION_BYTES`] (8 MiB, the default's 1/32).
    ///
    /// Under one writer upserting 8,000 keys a second, against key deletes the
    /// table's bake could serve, position deletes read faster with 1.8 MB, 4.8 MB
    /// and 7.8 MB of table data (P99 scans 5–12% and P99 point lookups 9–16%
    /// faster, 15–30% more reads, writes even), and slower at the P99 with 11.4 MB
    /// and 16 MB (scans 20–25%), sizes measured once compaction had re-encoded the
    /// table. The bound is measured against what a whole-table rewrite reads, which
    /// includes the upserts it is about to fold and freshly written files, encoded
    /// lightly until compaction re-encodes them (in that harness about twice their
    /// compacted size). So it never admits a table past the size where position
    /// deletes won, and a freshly loaded table qualifies only up to about half of
    /// it; the target it derives from follows the storage the table is on.
    /// A larger target does not raise the bound past what was measured.
    pub(crate) fn max_position_bytes_for(target_file_size_bytes: usize) -> u64 {
        u64::try_from(target_file_size_bytes / 32)
            .unwrap_or(u64::MAX)
            .min(MAX_POSITION_BYTES)
    }

    /// Largest on-disk size, in bytes, at which the table keeps position deletes.
    pub(crate) fn max_position_bytes(&self) -> u64 {
        self.max_position_bytes
    }

    /// Whether the table records position deletes.
    pub(crate) fn uses_positions(&self) -> bool {
        self.position.load(Ordering::Acquire)
    }

    /// Whether a table of `table_bytes` on-disk bytes is within the bound.
    pub(crate) fn fits(&self, table_bytes: u64) -> bool {
        table_bytes <= self.max_position_bytes
    }

    /// Whether a whole-table reclaim may start at `now` with the table's reclaims
    /// still taking at most one [`RECLAIM_SHARE_DENOMINATOR`]th of the time: the
    /// first always may, and each later one once the time since the previous one
    /// ended is at least `RECLAIM_SHARE_DENOMINATOR - 1` times that reclaim's
    /// duration.
    pub(crate) fn reclaim_due(&self, now: Instant) -> bool {
        let pace = self.reclaims.lock();
        pace.last_end.is_none_or(|last_end| {
            now.saturating_duration_since(last_end)
                >= pace.busy.saturating_mul(RECLAIM_SHARE_DENOMINATOR - 1)
        })
    }

    /// Record a whole-table reclaim that took `busy` and ended at `ended`.
    pub(crate) fn record_reclaim(&self, busy: Duration, ended: Instant) {
        let mut pace = self.reclaims.lock();
        pace.busy = busy;
        pace.last_end = Some(ended);
    }

    /// Forget the pace, so the next reclaim is due at once: lets a test run
    /// reclaims back to back (via [`crate::CayenneTableProvider::forget_auto_reclaim_pace`]).
    pub(crate) fn forget_reclaim_pace(&self) {
        *self.reclaims.lock() = ReclaimPace::default();
    }

    /// Ask the next compaction trigger to move the table to key deletes. Returns
    /// `true` when this call raised the request (the table was still on position
    /// deletes and no request was pending).
    pub(crate) fn request_switch_to_key(&self) -> bool {
        self.uses_positions() && !self.switch_requested.swap(true, Ordering::AcqRel)
    }

    /// Whether a switch to key deletes is pending.
    pub(crate) fn switch_requested(&self) -> bool {
        self.switch_requested.load(Ordering::Acquire)
    }

    /// Move the table to key deletes. Returns `true` when this call switched it.
    pub(crate) fn switch_to_key(&self) -> bool {
        self.switch_requested.store(false, Ordering::Release);
        self.position.swap(false, Ordering::AcqRel)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const TARGET: usize = 256 * 1024 * 1024;
    const BOUND: u64 = 8 * 1024 * 1024;

    /// The `deletion_mode` value the auto-tuned config line prints, for every
    /// choice: the setting in the Spicepod's spelling, and why.
    #[test]
    fn a_deletion_mode_choice_names_the_mode_and_its_reason() {
        let resolve = |mode, has_pk, kind, reason, target| {
            DeletionModeChoice::resolve(mode, has_pk, kind, reason, target).to_string()
        };
        let few = |logical, physical| Some(AutoKeyDeletesReason::FewCores { logical, physical });
        assert_eq!(
            [
                resolve(DeletionMode::Auto, true, None, None, TARGET),
                resolve(DeletionMode::Auto, true, None, None, 64 * 1024 * 1024),
                resolve(DeletionMode::Auto, true, None, None, 1024 * 1024),
                resolve(DeletionMode::Auto, true, None, few(4, 4), TARGET),
                resolve(DeletionMode::Auto, true, None, few(8, 4), TARGET),
                resolve(
                    DeletionMode::Auto,
                    true,
                    None,
                    Some(AutoKeyDeletesReason::UnknownCpuTopology),
                    TARGET
                ),
                resolve(
                    DeletionMode::Auto,
                    true,
                    None,
                    Some(AutoKeyDeletesReason::NotLinux),
                    TARGET
                ),
                resolve(
                    DeletionMode::Auto,
                    true,
                    Some(AutoKeyTableKind::Cdc),
                    few(4, 4),
                    TARGET
                ),
                resolve(
                    DeletionMode::Auto,
                    true,
                    Some(AutoKeyTableKind::Datalake),
                    None,
                    TARGET
                ),
                resolve(
                    DeletionMode::Auto,
                    true,
                    Some(AutoKeyTableKind::InMemory),
                    None,
                    TARGET
                ),
                resolve(
                    DeletionMode::Auto,
                    true,
                    Some(AutoKeyTableKind::Partitioned),
                    None,
                    TARGET
                ),
                resolve(
                    DeletionMode::Auto,
                    true,
                    Some(AutoKeyTableKind::ObjectStorage),
                    None,
                    TARGET
                ),
                resolve(
                    DeletionMode::Key,
                    true,
                    Some(AutoKeyTableKind::Cdc),
                    few(4, 4),
                    TARGET
                ),
                resolve(
                    DeletionMode::Position,
                    true,
                    None,
                    Some(AutoKeyDeletesReason::NotLinux),
                    TARGET
                ),
                resolve(DeletionMode::Auto, false, None, None, TARGET),
                resolve(DeletionMode::Key, false, None, None, TARGET),
            ],
            [
                "auto (position deletes up to 8 MiB, then key deletes)",
                "auto (position deletes up to 2 MiB, then key deletes)",
                "auto (position deletes up to 32 KiB, then key deletes)",
                "auto (key deletes: 4 physical cores, fewer than 8)",
                "auto (key deletes: 4 physical cores, fewer than 8; 8 CPUs with SMT)",
                "auto (key deletes: physical CPU count unavailable)",
                "auto (key deletes: position deletes need Linux)",
                "key (auto: CDC dataset)",
                "key (auto: datalake tier)",
                "key (auto: in-memory dataset)",
                "key (auto: partitioned dataset)",
                "key (auto: dataset on object storage)",
                "key",
                "position",
                "position (no primary key)",
                "position (no primary key)",
            ]
        );
    }

    /// `auto` keeps key deletes throughout for these kinds of table, in this order
    /// when a table is more than one, and adapts any other.
    #[test]
    fn auto_key_table_kind_names_the_kinds_auto_does_not_adapt() {
        assert_eq!(
            [
                AutoKeyTableKind::of(TableStorage::LocalDisk, false, false),
                AutoKeyTableKind::of(TableStorage::Memory, true, true),
                AutoKeyTableKind::of(TableStorage::ObjectStorage, true, true),
                AutoKeyTableKind::of(TableStorage::ObjectStorage, false, true),
                AutoKeyTableKind::of(TableStorage::ObjectStorage, false, false),
            ],
            [
                None,
                Some(AutoKeyTableKind::InMemory),
                Some(AutoKeyTableKind::Partitioned),
                Some(AutoKeyTableKind::Datalake),
                Some(AutoKeyTableKind::ObjectStorage),
            ]
        );
    }

    /// An `auto` table opened at `table_bytes` (`None`: could not be sized).
    fn opened(table_bytes: Option<u64>) -> AutoDeletionMode {
        let auto = AutoDeletionMode::new(BOUND);
        auto.size_at_open(table_bytes);
        auto
    }

    #[test]
    fn the_bound_is_a_thirty_second_of_the_target_file_size_up_to_8_mib() {
        assert_eq!(AutoDeletionMode::max_position_bytes_for(TARGET), BOUND);
        assert_eq!(
            AutoDeletionMode::max_position_bytes_for(64 * 1024 * 1024),
            2 * 1024 * 1024
        );
        assert_eq!(AutoDeletionMode::max_position_bytes_for(0), 0);
        // A larger target, such as an object store's, does not raise it.
        assert_eq!(
            AutoDeletionMode::max_position_bytes_for(1024 * 1024 * 1024),
            BOUND
        );
    }

    #[test]
    fn a_table_starts_on_position_deletes_only_within_the_bound() {
        assert!(opened(Some(0)).uses_positions());
        assert!(opened(Some(BOUND)).uses_positions());
        assert!(!opened(Some(BOUND + 1)).uses_positions());
        assert!(
            !opened(None).uses_positions(),
            "an unknown size must start on key deletes"
        );
    }

    #[test]
    fn the_switch_to_key_is_one_way_and_reported_once() {
        let auto = opened(Some(1));
        assert!(auto.request_switch_to_key());
        assert!(
            !auto.request_switch_to_key(),
            "a pending request is not raised twice"
        );
        assert!(auto.switch_requested());
        assert!(auto.switch_to_key());
        assert!(!auto.uses_positions());
        assert!(!auto.switch_requested());
        assert!(!auto.switch_to_key(), "a second switch changes nothing");
        assert!(
            !auto.request_switch_to_key(),
            "a key-mode table has nothing to switch"
        );
    }

    #[test]
    fn a_table_is_kept_compacted_only_once_a_reclaim_recorded_it() {
        let auto = opened(Some(1));
        assert!(!auto.was_kept_compacted());
        auto.record_kept_compacted();
        assert!(auto.was_kept_compacted());
    }

    #[test]
    fn the_first_reclaim_is_due_at_once() {
        let auto = opened(Some(1));
        assert!(auto.reclaim_due(Instant::now()));
    }

    #[test]
    fn a_reclaim_waits_until_reclaims_take_at_most_a_tenth_of_the_time() {
        let auto = opened(Some(1));
        let ended = Instant::now();
        auto.record_reclaim(Duration::from_millis(100), ended);
        // 9 × 100 ms after it ended, and not a moment before.
        assert!(!auto.reclaim_due(ended + Duration::from_millis(899)));
        assert!(auto.reclaim_due(ended + Duration::from_millis(900)));
    }

    #[test]
    fn a_slower_reclaim_waits_nine_times_its_own_duration() {
        let auto = opened(Some(1));
        // A 100 ms reclaim from 0 ms, then a 2.1 s one from the moment the next is
        // due (1,000 ms): it ends at 3,100 ms.
        let start = Instant::now();
        auto.record_reclaim(
            Duration::from_millis(100),
            start + Duration::from_millis(100),
        );
        assert!(auto.reclaim_due(start + Duration::from_millis(1_000)));
        let second_end = start + Duration::from_millis(3_100);
        auto.record_reclaim(Duration::from_millis(2_100), second_end);
        // The third waits 9 × 2.1 s = 18.9 s, to 22 s: 2.2 s of rewriting in 22 s,
        // a tenth. Paced from the two reclaims' mean (1.1 s), it would have been
        // due at 13 s, with rewriting 16.9% of the time.
        assert!(!auto.reclaim_due(second_end + Duration::from_millis(18_899)));
        assert!(auto.reclaim_due(second_end + Duration::from_millis(18_900)));
    }

    #[test]
    fn fits_is_inclusive_of_the_bound() {
        let auto = opened(Some(0));
        assert!(auto.fits(BOUND));
        assert!(!auto.fits(BOUND + 1));
    }

    #[test]
    fn for_table_resolves_each_configuration() {
        let resolve = |mode, has_pk, adapts| {
            PkDeletionMode::for_table(mode, has_pk, adapts, false, TARGET).uses_positions()
        };
        // Explicit modes ignore eligibility.
        assert!(!resolve(DeletionMode::Key, true, true));
        assert!(resolve(DeletionMode::Position, true, true));
        // `auto` on an eligible primary-key table starts on position deletes, until
        // it is sized.
        assert!(resolve(DeletionMode::Auto, true, true));
        // `auto` on a table it does not adapt keeps key deletes.
        assert!(!resolve(DeletionMode::Auto, true, false));
        assert!(matches!(
            PkDeletionMode::for_table(DeletionMode::Auto, true, false, false, TARGET),
            PkDeletionMode::Key
        ));
        let PkDeletionMode::Auto(auto) =
            PkDeletionMode::for_table(DeletionMode::Auto, true, true, false, TARGET)
        else {
            panic!("an eligible primary-key table is auto");
        };
        assert_eq!(auto.max_position_bytes(), BOUND);
        // On a runtime that keeps key deletes, an eligible table is still `auto`,
        // starting on key deletes, so it keeps `auto`'s reclaim of rows the bake
        // cannot reach. Explicit modes are unaffected.
        let PkDeletionMode::Auto(auto) =
            PkDeletionMode::for_table(DeletionMode::Auto, true, true, true, TARGET)
        else {
            panic!("an eligible primary-key table that keeps key deletes is still auto");
        };
        assert!(!auto.uses_positions());
        assert!(
            PkDeletionMode::for_table(DeletionMode::Position, true, true, true, TARGET)
                .uses_positions()
        );
    }
}
