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

//! Per-file aggregate caching: the partial aggregate state of an immutable
//! data file, remembered per file and reused by later runs of the same
//! aggregate.
//!
//! A dashboard re-aggregates a sliding window (`timestamp > now() - INTERVAL
//! '15 minutes'`) several times a second. Every run decodes and aggregates
//! every file in the window although only the newest files and the one file
//! the window's edge cuts through changed since the last run. A Cayenne data
//! file never changes once written, so the partial aggregate state of a file
//! that lies wholly inside the window is the same on every run. With this cache
//! a run aggregates only new files, the boundary file and the unflushed
//! in-memory rows, and takes the state of every other file from the cache.
//!
//! # Why the answer is exact
//!
//! A partial aggregate's output for any set of input rows is a valid input to
//! the final aggregate, which merges states regardless of how the rows were
//! split; one file's state is one more such split. The run therefore answers a
//! query from: the states of cached files, the states of files it computes, and
//! the state of every other input, which it reads in full. Each row of the scan
//! reaches the final aggregate through exactly one of them.
//!
//! An entry may be reused only when it holds the state the run would compute
//! for that file. The key holds everything that state depends on:
//!
//! * The file: its name and size. Data files are written under fresh uuid7
//!   names and never rewritten (see [`super::predicate_cache`] for why the
//!   name, not the path, identifies one).
//! * Its deleted rows: a digest of the position-delete selection in the file's
//!   access plan. A scan with key deletions, protected snapshots, a cold tier
//!   or a limit never offers the cache (see
//!   [`super::scan::CayenneAccelerationExec::with_file_aggregate_cache`]).
//! * The rows the scan's filter keeps: the filter's top-level conjuncts other
//!   than ranges (`<`, `<=`, `>`, `>=`), by their structural `Hash`/`Eq`. A
//!   file is cached only when its own footer statistics prove every range
//!   conjunct TRUE for all its rows, and a conjunct TRUE for every row keeps
//!   every row, so leaving the ranges out changes nothing; this is what lets
//!   a window whose bound moves on every run reuse the state of a file wholly
//!   inside it. A file whose range conjuncts are not all proven, such as the
//!   file the window's edge cuts through, is computed and never cached.
//! * The plan: the partial aggregate (its groups, its aggregate functions with
//!   their arguments, orderings and flags, its input and output schemas), the
//!   scan's file schema, and the projections, filters and casts between them,
//!   composed into expressions over the file's columns (structural
//!   `Hash`/`Eq`), so where the optimizer placed a projection does not change
//!   the key.
//!
//! # What is cached
//!
//! Only a partial aggregate directly over a Cayenne scan, through projections,
//! filters, casts, round-robin repartitioning and unions with the table's
//! in-memory rows, whose every
//! expression is deterministic and whose aggregate functions merge states
//! (`count`, `sum`, `min`, `max`, `avg`, the variance and standard deviation
//! family, `bool_and`/`bool_or`, `approx_distinct`, `approx_median`,
//! `approx_percentile_cont`), with no `DISTINCT`, `FILTER` or grouping sets.
//! A plan shape — the plan and the conjuncts other than ranges — is cached
//! only from its second run: a run before that, and every run of a shape
//! that stopped being cached, executes the aggregate as if it were not
//! wrapped, deciding so without reading any file, so a one-off query costs no
//! memory and no extra work. So does a run all of whose files an earlier run
//! of the shape found the same range conjuncts unproven on (see
//! [`Unprovable`]): a filter whose range no file's statistics prove, such as
//! `balance > 0` over files that all hold negative balances, is never answered
//! from the cache, and proving it again on every run would only delay the
//! aggregate.
//!
//! # Memory
//!
//! Entries live in one process-wide store bounded by [`BUDGET_BYTES`] and
//! evicted least recently used first, across all tables. A file whose state
//! exceeds [`MAX_ENTRY_BYTES`] is not kept, and its plan shape stops being
//! cached: a high-cardinality grouping gains little from a cache. Entries of
//! retired files are the first evicted (see [`FileAggregateCache::retire`] for
//! why they are not dropped), and a table's entries are dropped with the table.
//! A table remembers at most [`MAX_UNPROVABLE_FILES`] unprovable files over all
//! its shapes, forgetting those of the least recently run shapes first.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::fmt;
use std::hash::{Hash, Hasher};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, LazyLock};

use arrow::array::RecordBatch;
use arrow_schema::{FieldRef, SchemaRef};
use datafusion::logical_expr::AggregateUDF;
use datafusion_physical_expr::{PhysicalExprRef, PhysicalSortExpr};
use object_store::path::Path;
use parking_lot::Mutex;

/// Bytes of cached aggregate states every table together may hold.
pub(crate) const BUDGET_BYTES: usize = 64 * 1024 * 1024;

/// Bytes one file's state may take and still be kept.
pub(crate) const MAX_ENTRY_BYTES: usize = 1024 * 1024;

/// Bytes a fill may buffer before it gives up: a file's state is compacted
/// into one batch before it is measured against [`MAX_ENTRY_BYTES`], and the
/// batches a partial aggregate emits may hold more than their rows need.
const MAX_FILL_BUFFER_BYTES: usize = 4 * MAX_ENTRY_BYTES;

/// Bytes an entry costs beyond its batches: its key and bookkeeping.
const ENTRY_OVERHEAD_BYTES: usize = 256;

/// Distinct plan shapes a table remembers having run, for admission.
const MAX_TRACKED_SHAPES: usize = 256;

/// Runs of a plan shape before its files are cached.
const ADMIT_AFTER_RUNS: u32 = 2;

/// Files a table remembers, over all its plan shapes, as leaving a shape's
/// range conjuncts unproven (see [`Unprovable`]).
const MAX_UNPROVABLE_FILES: usize = 16 * 1024;

/// Process-wide store of cached states.
static STORE: LazyLock<Mutex<Store>> = LazyLock::new(|| Mutex::new(Store::new(BUDGET_BYTES)));

/// Distinguishes the entries of one [`FileAggregateCache`] (one table) from
/// another's in the shared store.
static NEXT_CACHE_ID: AtomicU64 = AtomicU64::new(1);

/// One element of a plan shape's canonical form: the nodes from the partial
/// aggregate down to the file scan, each as a tag followed by what it
/// evaluates.
#[derive(Clone)]
pub(crate) enum Part {
    Tag(&'static str),
    Text(Arc<str>),
    Number(u64),
    Expr(PhysicalExprRef),
    Aggregate(AggregateUDF),
    Sort(PhysicalSortExpr),
    Field(FieldRef),
    Schema(SchemaRef),
}

// Written out rather than derived: a derive over a `dyn PhysicalExpr` field
// does not compile (rust-lang/rust#78808).
impl PartialEq for Part {
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Tag(a), Self::Tag(b)) => a == b,
            (Self::Text(a), Self::Text(b)) => a == b,
            (Self::Number(a), Self::Number(b)) => a == b,
            (Self::Expr(a), Self::Expr(b)) => a.eq(b),
            (Self::Aggregate(a), Self::Aggregate(b)) => a == b,
            (Self::Sort(a), Self::Sort(b)) => a == b,
            (Self::Field(a), Self::Field(b)) => a == b,
            (Self::Schema(a), Self::Schema(b)) => a == b,
            _ => false,
        }
    }
}

impl Eq for Part {}

impl Hash for Part {
    fn hash<H: Hasher>(&self, state: &mut H) {
        std::mem::discriminant(self).hash(state);
        match self {
            Self::Tag(tag) => tag.hash(state),
            Self::Text(text) => text.hash(state),
            Self::Number(number) => number.hash(state),
            Self::Expr(expr) => expr.hash(state),
            Self::Aggregate(function) => function.hash(state),
            Self::Sort(sort) => sort.hash(state),
            Self::Field(field) => field.hash(state),
            Self::Schema(schema) => schema.hash(state),
        }
    }
}

/// A plan shape: the canonical form of a partial aggregate and the plan
/// beneath it, and the filter conjuncts a file's rows are filtered by.
pub(crate) struct ShapeKey {
    plan: Arc<[Part]>,
    residual: Vec<PhysicalExprRef>,
    /// `plan` and `residual` hashed once, so a lookup does not walk them.
    hash: u64,
}

impl ShapeKey {
    pub(crate) fn new(plan: Arc<[Part]>, residual: Vec<PhysicalExprRef>) -> Self {
        let mut hasher = std::hash::DefaultHasher::new();
        plan.hash(&mut hasher);
        residual.hash(&mut hasher);
        let hash = hasher.finish();
        Self {
            plan,
            residual,
            hash,
        }
    }
}

impl PartialEq for ShapeKey {
    fn eq(&self, other: &Self) -> bool {
        self.hash == other.hash
            && (Arc::ptr_eq(&self.plan, &other.plan) || self.plan == other.plan)
            && self.residual.len() == other.residual.len()
            && self
                .residual
                .iter()
                .zip(&other.residual)
                .all(|(a, b)| a.eq(b))
    }
}

impl Eq for ShapeKey {}

impl Hash for ShapeKey {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.hash.hash(state);
    }
}

impl fmt::Debug for ShapeKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ShapeKey")
            .field("parts", &self.plan.len())
            .field("residual", &self.residual.len())
            .finish_non_exhaustive()
    }
}

/// One file's state for one plan shape of one table.
#[derive(Clone, PartialEq, Eq, Hash, Debug)]
pub(crate) struct EntryKey {
    cache: u64,
    /// The file's name, the last segment of its path.
    name: Arc<str>,
    size: u64,
    /// Digest of the file's position-delete selection; `None` when it has none.
    deletions: Option<[u8; 32]>,
    shape: Arc<ShapeKey>,
}

struct StoreEntry {
    batches: Arc<[RecordBatch]>,
    bytes: usize,
    last_used: u64,
}

/// Where a store's clock starts. Uses count up from here; a retired entry takes
/// a tick below every other (see [`Store::demote`]), counting down from here.
const CLOCK_START: u64 = 1 << 62;

/// Cached states under a byte budget, evicted least recently used first.
struct Store {
    budget: usize,
    bytes: usize,
    clock: u64,
    /// The tick the last demoted entry took; every use's tick is above it.
    front: u64,
    entries: HashMap<EntryKey, StoreEntry>,
    /// `last_used` → key, oldest first.
    recency: BTreeMap<u64, EntryKey>,
    evictions: u64,
}

impl Store {
    fn new(budget: usize) -> Self {
        Self {
            budget,
            bytes: 0,
            clock: CLOCK_START,
            front: CLOCK_START,
            entries: HashMap::new(),
            recency: BTreeMap::new(),
            evictions: 0,
        }
    }

    fn tick(&mut self) -> u64 {
        self.clock += 1;
        self.clock
    }

    fn get(&mut self, key: &EntryKey) -> Option<Arc<[RecordBatch]>> {
        let now = self.tick();
        let entry = self.entries.get_mut(key)?;
        self.recency.remove(&entry.last_used);
        entry.last_used = now;
        self.recency.insert(now, key.clone());
        Some(Arc::clone(&entry.batches))
    }

    /// Keeps `batches` under `key`, evicting the least recently used entries to
    /// make room. Returns whether it was kept: an entry larger than the whole
    /// budget is not.
    fn insert(&mut self, key: EntryKey, batches: Arc<[RecordBatch]>, bytes: usize) -> bool {
        if bytes > self.budget {
            return false;
        }
        self.remove(&key);
        while self.bytes + bytes > self.budget {
            let Some((_, oldest)) = self.recency.pop_first() else {
                break;
            };
            if let Some(evicted) = self.entries.remove(&oldest) {
                self.bytes -= evicted.bytes;
                self.evictions += 1;
            }
        }
        let now = self.tick();
        self.recency.insert(now, key.clone());
        self.entries.insert(
            key,
            StoreEntry {
                batches,
                bytes,
                last_used: now,
            },
        );
        self.bytes += bytes;
        true
    }

    fn remove(&mut self, key: &EntryKey) {
        if let Some(entry) = self.entries.remove(key) {
            self.recency.remove(&entry.last_used);
            self.bytes -= entry.bytes;
        }
    }

    /// Makes `key` the next entry evicted, ahead of every entry not demoted;
    /// a later use moves it back like any other.
    fn demote(&mut self, key: &EntryKey) {
        let Some(entry) = self.entries.get_mut(key) else {
            return;
        };
        self.recency.remove(&entry.last_used);
        self.front -= 1;
        entry.last_used = self.front;
        self.recency.insert(self.front, key.clone());
    }

    fn retain(&mut self, mut keep: impl FnMut(&EntryKey) -> bool) {
        let dropped: Vec<EntryKey> = self
            .entries
            .keys()
            .filter(|key| !keep(key))
            .cloned()
            .collect();
        for key in &dropped {
            self.remove(key);
        }
    }
}

/// The last segment of `path`, which names a data file uniquely.
pub(crate) fn file_name(path: &Path) -> &str {
    path.filename().unwrap_or(path.as_ref())
}

/// The data files whose footer statistics leave a shape's range conjuncts
/// unproven, under those conjuncts.
///
/// A data file never changes, so neither does what its statistics prove: a
/// later run with the same range conjuncts reads these files with the ordinary
/// scan without opening them to prove the conjuncts again, and a run all of
/// whose files are among them executes the aggregate as if it were not wrapped
/// (an aggregate filtered by a range every file holds values on both sides of,
/// such as `balance > 0`, is never answered from the cache). Files are held by
/// a digest of their name and size: a file whose digest matches a remembered
/// one is read with the ordinary scan, which costs it a cache entry, never a
/// wrong answer. At most [`MAX_UNPROVABLE_FILES`] are held: a run that finds
/// more remembers the first of them, and the next run proves the rest again.
pub(crate) struct Unprovable {
    ranges: Vec<PhysicalExprRef>,
    files: HashSet<u64>,
}

impl Unprovable {
    /// No file yet, under `ranges`.
    pub(crate) fn new(ranges: &[PhysicalExprRef]) -> Self {
        Self {
            ranges: ranges.to_vec(),
            files: HashSet::new(),
        }
    }

    /// Adds the file named `name` of `size` bytes, unless
    /// [`MAX_UNPROVABLE_FILES`] are already held.
    pub(crate) fn insert(&mut self, name: &str, size: u64) {
        if self.files.len() < MAX_UNPROVABLE_FILES {
            self.files.insert(file_digest(name, size));
        }
    }

    /// Whether the file named `name` of `size` bytes is one of these.
    pub(crate) fn contains(&self, name: &str, size: u64) -> bool {
        self.files.contains(&file_digest(name, size))
    }

    /// Whether these files were found under exactly `ranges`.
    fn under(&self, ranges: &[PhysicalExprRef]) -> bool {
        self.ranges.len() == ranges.len() && self.ranges.iter().zip(ranges).all(|(a, b)| a.eq(b))
    }

    fn len(&self) -> usize {
        self.files.len()
    }
}

fn file_digest(name: &str, size: u64) -> u64 {
    let mut hasher = std::hash::DefaultHasher::new();
    name.hash(&mut hasher);
    size.hash(&mut hasher);
    hasher.finish()
}

/// Runs per plan shape, bounded to the most recently run shapes.
#[derive(Default)]
struct SeenShapes {
    clock: u64,
    seen: HashMap<Arc<ShapeKey>, Seen>,
    /// Files in every shape's `unprovable`, at most [`MAX_UNPROVABLE_FILES`].
    unprovable_files: usize,
}

struct Seen {
    runs: u32,
    last: u64,
    /// A file's state for this shape exceeded [`MAX_ENTRY_BYTES`]; the shape
    /// is no longer cached.
    oversized: bool,
    /// The files the shape's last consulting run found its range conjuncts
    /// unproven on.
    unprovable: Option<Arc<Unprovable>>,
}

impl SeenShapes {
    /// Records one more run of `key` and returns whether its files are cached.
    fn record(&mut self, key: &Arc<ShapeKey>) -> bool {
        self.clock += 1;
        let clock = self.clock;
        if !self.seen.contains_key(key) && self.seen.len() >= MAX_TRACKED_SHAPES {
            let oldest = self
                .seen
                .iter()
                .min_by_key(|(_, seen)| seen.last)
                .map(|(key, _)| Arc::clone(key));
            if let Some(oldest) = oldest
                && let Some(removed) = self.seen.remove(&oldest)
            {
                TOTALS.shapes_forgotten.fetch_add(1, Ordering::Relaxed);
                if let Some(unprovable) = removed.unprovable {
                    self.unprovable_files -= unprovable.len();
                }
            }
        }
        let entry = self.seen.entry(Arc::clone(key)).or_insert(Seen {
            runs: 0,
            last: clock,
            oversized: false,
            unprovable: None,
        });
        entry.runs = entry.runs.saturating_add(1);
        entry.last = clock;
        !entry.oversized && entry.runs >= ADMIT_AFTER_RUNS
    }

    fn mark_oversized(&mut self, key: &Arc<ShapeKey>) {
        if let Some(seen) = self.seen.get_mut(key) {
            seen.oversized = true;
        }
    }

    /// The files `key`'s last consulting run found `ranges` unproven on, if
    /// that run had the same `ranges`.
    fn unprovable(
        &self,
        key: &Arc<ShapeKey>,
        ranges: &[PhysicalExprRef],
    ) -> Option<Arc<Unprovable>> {
        self.seen
            .get(key)?
            .unprovable
            .as_ref()
            .filter(|unprovable| unprovable.under(ranges))
            .map(Arc::clone)
    }

    /// Replaces `key`'s unprovable files with `unprovable`, making room by
    /// forgetting those of the least recently run shapes. Kept only while the
    /// shape is tracked.
    fn remember_unprovable(&mut self, key: &Arc<ShapeKey>, unprovable: Unprovable) {
        let Some(seen) = self.seen.get_mut(key) else {
            return;
        };
        if let Some(old) = seen.unprovable.take() {
            self.unprovable_files -= old.len();
        }
        let len = unprovable.len();
        if len == 0 || len > MAX_UNPROVABLE_FILES {
            return;
        }
        while self.unprovable_files + len > MAX_UNPROVABLE_FILES {
            let Some(oldest) = self
                .seen
                .values_mut()
                .filter(|seen| seen.unprovable.is_some())
                .min_by_key(|seen| seen.last)
                .and_then(|seen| seen.unprovable.take())
            else {
                break;
            };
            self.unprovable_files -= oldest.len();
        }
        if let Some(seen) = self.seen.get_mut(key) {
            self.unprovable_files += len;
            seen.unprovable = Some(Arc::new(unprovable));
        }
    }
}

/// Counts that let a check prove a run answered files from the cache rather
/// than reading them.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct FileAggregateCacheCounters {
    /// Runs of a cacheable partial aggregate that consulted the cache.
    pub runs: u64,
    /// Files answered from a cached entry.
    pub hits: u64,
    /// Files computed on their own to fill an entry.
    pub fills: u64,
    /// Entries kept in the store.
    pub inserts: u64,
    /// Fills whose state exceeded the per-entry limit and was not kept.
    pub oversized: u64,
    /// Files whose statistics did not prove every range conjunct of the
    /// filter TRUE for all their rows (the window's boundary file, or files
    /// outside it), read by the run's ordinary scan.
    pub unproven_files: u64,
    /// Files a run read with its ordinary scan rather than from or into the
    /// cache, including `unproven_files`.
    pub fresh_files: u64,
    /// Files a run opened to prove the filter's range conjuncts on; a file an
    /// earlier run found them unproven on under the same conjuncts is not
    /// opened again.
    pub proofs: u64,
    /// Entries of this table the store holds now (eviction removes them;
    /// retirement only puts them first in line for it).
    pub resident_entries: u64,
}

#[derive(Default)]
struct Counters {
    runs: AtomicU64,
    hits: AtomicU64,
    fills: AtomicU64,
    inserts: AtomicU64,
    oversized: AtomicU64,
    unproven_files: AtomicU64,
    fresh_files: AtomicU64,
    proofs: AtomicU64,
    /// Plan shapes forgotten to track a new one; only the process total counts.
    shapes_forgotten: AtomicU64,
}

impl Counters {
    const fn new() -> Self {
        Self {
            runs: AtomicU64::new(0),
            hits: AtomicU64::new(0),
            fills: AtomicU64::new(0),
            inserts: AtomicU64::new(0),
            oversized: AtomicU64::new(0),
            unproven_files: AtomicU64::new(0),
            fresh_files: AtomicU64::new(0),
            proofs: AtomicU64::new(0),
            shapes_forgotten: AtomicU64::new(0),
        }
    }
}

/// Every table's counters together, for the process's metrics.
static TOTALS: Counters = Counters::new();

/// The per-file aggregate cache of the whole process: every table's counters
/// summed, and the store they share.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct FileAggregateCacheStats {
    /// See [`FileAggregateCacheCounters::runs`].
    pub runs: u64,
    /// See [`FileAggregateCacheCounters::hits`].
    pub hits: u64,
    /// See [`FileAggregateCacheCounters::fills`].
    pub fills: u64,
    /// See [`FileAggregateCacheCounters::inserts`].
    pub inserts: u64,
    /// See [`FileAggregateCacheCounters::oversized`].
    pub oversized: u64,
    /// See [`FileAggregateCacheCounters::fresh_files`].
    pub fresh_files: u64,
    /// Plan shapes a table stopped tracking to track another, so a shape run
    /// again starts its admission over.
    pub shapes_forgotten: u64,
    /// Entries removed to make room for another.
    pub evictions: u64,
    /// Entries the store holds.
    pub entries: u64,
    /// Bytes the store's entries count against its budget.
    pub bytes: u64,
    /// Bytes the store may hold.
    pub budget_bytes: u64,
}

/// The process's per-file aggregate cache statistics.
#[must_use]
pub fn process_stats() -> FileAggregateCacheStats {
    let load = |counter: &AtomicU64| counter.load(Ordering::Relaxed);
    let store = STORE.lock();
    FileAggregateCacheStats {
        runs: load(&TOTALS.runs),
        hits: load(&TOTALS.hits),
        fills: load(&TOTALS.fills),
        inserts: load(&TOTALS.inserts),
        oversized: load(&TOTALS.oversized),
        fresh_files: load(&TOTALS.fresh_files),
        shapes_forgotten: load(&TOTALS.shapes_forgotten),
        evictions: store.evictions,
        entries: store.entries.len() as u64,
        bytes: store.bytes as u64,
        budget_bytes: store.budget as u64,
    }
}

/// One table's per-file aggregate cache: its admission state and in-flight
/// fills, and its entries in the process-wide store.
pub(crate) struct FileAggregateCache {
    id: u64,
    store: &'static Mutex<Store>,
    seen: Mutex<SeenShapes>,
    /// Entries a run is computing now. Another run that needs one of them
    /// reads the file itself rather than waiting.
    fills: Mutex<HashSet<EntryKey>>,
    counters: Counters,
}

impl fmt::Debug for FileAggregateCache {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FileAggregateCache")
            .field("id", &self.id)
            .finish_non_exhaustive()
    }
}

impl Default for FileAggregateCache {
    fn default() -> Self {
        Self {
            id: NEXT_CACHE_ID.fetch_add(1, Ordering::Relaxed),
            store: &STORE,
            seen: Mutex::default(),
            fills: Mutex::default(),
            counters: Counters::default(),
        }
    }
}

impl Drop for FileAggregateCache {
    fn drop(&mut self) {
        let id = self.id;
        self.store.lock().retain(|key| key.cache != id);
    }
}

/// What a run does with one file of an admitted shape.
pub(crate) enum Lookup {
    /// The file's state, from the cache.
    Hit(Arc<[RecordBatch]>),
    /// The file is computed on its own; its state fills the entry.
    Fill(Arc<Fill>),
    /// Another run is filling the entry; this run reads the file itself.
    Busy,
}

impl FileAggregateCache {
    /// Adds `n` to the counter `pick` selects, for this table and the process.
    fn count(&self, pick: fn(&Counters) -> &AtomicU64, n: u64) {
        pick(&self.counters).fetch_add(n, Ordering::Relaxed);
        pick(&TOTALS).fetch_add(n, Ordering::Relaxed);
    }

    /// Makes the entries of files Cayenne retired the first to be evicted.
    ///
    /// They are not dropped, because a retired path need not be the file's
    /// last name. A subset compaction hard-links the files it leaves unchanged
    /// into the new snapshot's directory, so the sweep that later unlinks the
    /// old directory retires names the live snapshot still reads; an entry
    /// describes the file's rows, which never change, so it stays exact.
    /// Dropping it made the first run after each sweep aggregate every
    /// unchanged file again. A demoted entry a later run uses is moved back by
    /// that use; one no run uses again goes before any other.
    pub(crate) fn retire<'a>(&self, paths: impl IntoIterator<Item = &'a Path>) {
        let names: HashSet<&str> = paths.into_iter().map(file_name).collect();
        if names.is_empty() {
            return;
        }
        let id = self.id;
        let mut store = self.store.lock();
        let retired: Vec<EntryKey> = store
            .entries
            .keys()
            .filter(|key| key.cache == id && names.contains(key.name.as_ref()))
            .cloned()
            .collect();
        for key in &retired {
            store.demote(key);
        }
    }

    /// Every entry of this table as `(file name, file size)`, sorted.
    pub(crate) fn entries(&self) -> Vec<(String, u64)> {
        let id = self.id;
        let mut entries: Vec<(String, u64)> = self
            .store
            .lock()
            .entries
            .keys()
            .filter(|key| key.cache == id)
            .map(|key| (key.name.to_string(), key.size))
            .collect();
        entries.sort();
        entries
    }

    /// Drops every entry of this table, keeping what it has admitted.
    pub(crate) fn drop_entries(&self) {
        let id = self.id;
        self.store.lock().retain(|key| key.cache != id);
    }

    pub(crate) fn counters(&self) -> FileAggregateCacheCounters {
        let load = |counter: &AtomicU64| counter.load(Ordering::Relaxed);
        let id = self.id;
        let resident_entries = self
            .store
            .lock()
            .entries
            .keys()
            .filter(|key| key.cache == id)
            .count() as u64;
        FileAggregateCacheCounters {
            runs: load(&self.counters.runs),
            hits: load(&self.counters.hits),
            fills: load(&self.counters.fills),
            inserts: load(&self.counters.inserts),
            oversized: load(&self.counters.oversized),
            unproven_files: load(&self.counters.unproven_files),
            fresh_files: load(&self.counters.fresh_files),
            proofs: load(&self.counters.proofs),
            resident_entries,
        }
    }

    /// Records one run of `shape`, whose scan's filter has the range
    /// conjuncts `ranges`, and returns whether the run consults the cache:
    /// from the shape's second run, until one of its files' states was too
    /// large to keep, and unless `all_unprovable` says every file of the run
    /// is one the shape's last consulting run found `ranges` unproven on.
    /// Reads no file, so a run that does not consult the cache costs a lookup
    /// here and, for a shape with unprovable files, one per file of the scan.
    pub(crate) fn consult(
        &self,
        shape: &Arc<ShapeKey>,
        ranges: &[PhysicalExprRef],
        all_unprovable: impl FnOnce(&Unprovable) -> bool,
    ) -> bool {
        let unprovable = {
            let mut seen = self.seen.lock();
            if !seen.record(shape) {
                return false;
            }
            seen.unprovable(shape, ranges)
        };
        if unprovable.is_some_and(|unprovable| all_unprovable(&unprovable)) {
            return false;
        }
        self.count(|c| &c.runs, 1);
        true
    }

    /// The files `shape`'s last consulting run found `ranges` unproven on, if
    /// that run had the same `ranges`.
    pub(crate) fn unprovable(
        &self,
        shape: &Arc<ShapeKey>,
        ranges: &[PhysicalExprRef],
    ) -> Option<Arc<Unprovable>> {
        self.seen.lock().unprovable(shape, ranges)
    }

    /// Remembers the files a consulting run of `shape` found its range
    /// conjuncts unproven on, in place of the last run's.
    pub(crate) fn remember_unprovable(&self, shape: &Arc<ShapeKey>, unprovable: Unprovable) {
        self.seen.lock().remember_unprovable(shape, unprovable);
    }

    /// Records files a run opened to prove its filter's range conjuncts on.
    pub(crate) fn record_proofs(&self, proofs: u64) {
        self.count(|c| &c.proofs, proofs);
    }

    /// Records files a run read with its ordinary scan: `fresh` in all, of
    /// which `unproven` because their statistics did not prove the filter's
    /// range conjuncts.
    pub(crate) fn record_fresh(&self, fresh: u64, unproven: u64) {
        self.count(|c| &c.fresh_files, fresh);
        self.count(|c| &c.unproven_files, unproven);
    }

    /// The entry of the file named `name` of `size` bytes with position
    /// deletes digested to `deletions`, under `shape`: its cached state, or a
    /// fill the caller runs, or `Busy` when another run is filling it.
    pub(crate) fn lookup(
        self: &Arc<Self>,
        name: &str,
        size: u64,
        deletions: Option<[u8; 32]>,
        shape: &Arc<ShapeKey>,
        schema: &SchemaRef,
    ) -> Lookup {
        let key = EntryKey {
            cache: self.id,
            name: Arc::from(name),
            size,
            deletions,
            shape: Arc::clone(shape),
        };
        if let Some(batches) = self.store.lock().get(&key) {
            self.count(|c| &c.hits, 1);
            return Lookup::Hit(batches);
        }
        let mut fills = self.fills.lock();
        if fills.contains(&key) {
            return Lookup::Busy;
        }
        // Published between the lookup above and taking the lock.
        if let Some(batches) = self.store.lock().get(&key) {
            self.count(|c| &c.hits, 1);
            return Lookup::Hit(batches);
        }
        fills.insert(key.clone());
        self.count(|c| &c.fills, 1);
        Lookup::Fill(Arc::new(Fill {
            cache: Arc::clone(self),
            key,
            schema: Arc::clone(schema),
            state: Mutex::new(FillState::default()),
        }))
    }

    /// Keeps a finished fill's state, or gives up its shape when the state is
    /// too large to keep.
    fn publish(&self, key: &EntryKey, batches: Vec<RecordBatch>, schema: &SchemaRef) {
        let compacted = match compact(schema, batches) {
            Ok(compacted) => compacted,
            Err(error) => {
                tracing::debug!(
                    %error,
                    "Per-file aggregate cache could not compact a file's state; the state is not kept"
                );
                return;
            }
        };
        let bytes = compacted
            .iter()
            .map(RecordBatch::get_array_memory_size)
            .sum::<usize>()
            + ENTRY_OVERHEAD_BYTES;
        if bytes > MAX_ENTRY_BYTES {
            self.give_up(key);
            return;
        }
        let mut fills = self.fills.lock();
        if self
            .store
            .lock()
            .insert(key.clone(), Arc::from(compacted), bytes)
        {
            self.count(|c| &c.inserts, 1);
        }
        fills.remove(key);
    }

    /// Stops caching `key`'s shape: one of its files' states is too large.
    fn give_up(&self, key: &EntryKey) {
        self.count(|c| &c.oversized, 1);
        self.seen.lock().mark_oversized(&key.shape);
    }
}

/// `batches` as at most one batch, so an entry holds only the bytes its rows
/// need rather than the buffers they were sliced from.
fn compact(
    schema: &SchemaRef,
    batches: Vec<RecordBatch>,
) -> Result<Vec<RecordBatch>, arrow::error::ArrowError> {
    let batches: Vec<RecordBatch> = batches
        .into_iter()
        .filter(|batch| batch.num_rows() > 0)
        .collect();
    if batches.is_empty() {
        return Ok(batches);
    }
    Ok(vec![arrow::compute::concat_batches(schema, &batches)?])
}

#[derive(Default)]
struct FillState {
    batches: Vec<RecordBatch>,
    bytes: usize,
    /// Partitions of the file's plan that finished reading.
    finished: usize,
    /// A partition failed, or the state grew too large: nothing is kept.
    abandoned: bool,
}

/// A file being computed on its own: the states its plan's partitions emitted
/// so far. The entry is kept once every partition of the plan has finished.
pub(crate) struct Fill {
    cache: Arc<FileAggregateCache>,
    key: EntryKey,
    schema: SchemaRef,
    state: Mutex<FillState>,
}

impl fmt::Debug for Fill {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Fill")
            .field("file", &self.key.name)
            .finish_non_exhaustive()
    }
}

impl Fill {
    /// Keeps a batch one of the file's partitions emitted.
    pub(crate) fn record(&self, batch: &RecordBatch) {
        let mut state = self.state.lock();
        if state.abandoned {
            return;
        }
        state.bytes += batch.get_array_memory_size();
        if state.bytes > MAX_FILL_BUFFER_BYTES {
            state.abandoned = true;
            state.batches = Vec::new();
            drop(state);
            self.cache.give_up(&self.key);
            return;
        }
        state.batches.push(batch.clone());
    }

    /// A partition of the file's plan failed: the entry is not kept.
    pub(crate) fn abandon(&self) {
        let mut state = self.state.lock();
        state.abandoned = true;
        state.batches = Vec::new();
    }

    /// One of the file's `partitions` partitions read to its end; after the
    /// last one the file's state is kept.
    pub(crate) fn partition_finished(&self, partitions: usize) {
        let batches = {
            let mut state = self.state.lock();
            state.finished += 1;
            if state.abandoned || state.finished < partitions {
                return;
            }
            // Only the last partition to finish gets here, once.
            state.abandoned = true;
            std::mem::take(&mut state.batches)
        };
        self.cache.publish(&self.key, batches, &self.schema);
    }
}

impl Drop for Fill {
    fn drop(&mut self) {
        self.cache.fills.lock().remove(&self.key);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::Int64Array;
    use arrow_schema::{DataType, Field, Schema};

    fn shape(tag: &'static str) -> Arc<ShapeKey> {
        Arc::new(ShapeKey::new(Arc::from(vec![Part::Tag(tag)]), Vec::new()))
    }

    fn key(cache: u64, name: &str, shape: &Arc<ShapeKey>) -> EntryKey {
        EntryKey {
            cache,
            name: Arc::from(name),
            size: 1,
            deletions: None,
            shape: Arc::clone(shape),
        }
    }

    fn batch(rows: i64) -> Arc<[RecordBatch]> {
        let schema = Arc::new(Schema::new(vec![Field::new("n", DataType::Int64, false)]));
        let values: Vec<i64> = (0..rows).collect();
        let batch =
            RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from(values))]).expect("batch");
        Arc::from(vec![batch])
    }

    /// The store evicts the least recently used entry, not the oldest
    /// inserted, and never holds more than its budget.
    #[test]
    fn store_evicts_least_recently_used_within_budget() {
        let shape = shape("s");
        let mut store = Store::new(300);
        assert!(store.insert(key(1, "a", &shape), batch(1), 100));
        assert!(store.insert(key(1, "b", &shape), batch(1), 100));
        assert!(store.insert(key(1, "c", &shape), batch(1), 100));
        assert!(store.get(&key(1, "a", &shape)).is_some());
        assert!(store.insert(key(1, "d", &shape), batch(1), 100));
        let mut names: Vec<String> = store.entries.keys().map(|k| k.name.to_string()).collect();
        names.sort();
        assert_eq!(names, vec!["a", "c", "d"]);
        assert_eq!(store.bytes, 300);
        assert!(!store.insert(key(1, "e", &shape), batch(1), 301));
        assert_eq!(store.bytes, 300);
    }

    /// Retiring a path keeps the file's entries, since the same file may be
    /// live under another directory, but makes them the first evicted, ahead
    /// of an entry used before them.
    #[test]
    fn retiring_a_path_keeps_its_entries_first_in_line_for_eviction() {
        let store: &'static Mutex<Store> = Box::leak(Box::new(Mutex::new(Store::new(300))));
        let cache = FileAggregateCache {
            id: NEXT_CACHE_ID.fetch_add(1, Ordering::Relaxed),
            store,
            seen: Mutex::default(),
            fills: Mutex::default(),
            counters: Counters::default(),
        };
        let shape = shape("s");
        {
            let mut store = store.lock();
            for name in ["a.vortex", "b.vortex", "c.vortex"] {
                assert!(store.insert(key(cache.id, name, &shape), batch(1), 100));
            }
            // `a` is now the most recently used.
            assert!(store.get(&key(cache.id, "a.vortex", &shape)).is_some());
        }
        // A sweep unlinked `a`'s old name; the live snapshot may still read it.
        cache.retire([&Path::from("table/snapshot/a.vortex")]);
        let names = |cache: &FileAggregateCache| -> Vec<String> {
            cache.entries().into_iter().map(|(name, _)| name).collect()
        };
        assert_eq!(names(&cache), vec!["a.vortex", "b.vortex", "c.vortex"]);
        assert!(
            store
                .lock()
                .insert(key(cache.id, "d.vortex", &shape), batch(1), 100)
        );
        assert_eq!(
            names(&cache),
            vec!["b.vortex", "c.vortex", "d.vortex"],
            "the retired entry is evicted before the least recently used one"
        );
    }

    /// A shape is cached from its second run, and never again once a file's
    /// state was too large.
    #[test]
    fn shapes_are_admitted_on_the_second_run_until_oversized() {
        let shape = shape("s");
        let mut seen = SeenShapes::default();
        assert!(!seen.record(&shape));
        assert!(seen.record(&shape));
        seen.mark_oversized(&shape);
        assert!(!seen.record(&shape));
    }

    /// Two shapes differing only in a residual literal are different keys.
    #[test]
    fn residual_literal_is_part_of_the_shape() {
        use datafusion::scalar::ScalarValue;
        use datafusion_physical_expr::expressions::Literal;
        let plan: Arc<[Part]> = Arc::from(vec![Part::Tag("p")]);
        let one: PhysicalExprRef = Arc::new(Literal::new(ScalarValue::Int64(Some(1))));
        let two: PhysicalExprRef = Arc::new(Literal::new(ScalarValue::Int64(Some(2))));
        let a = ShapeKey::new(Arc::clone(&plan), vec![Arc::clone(&one)]);
        let b = ShapeKey::new(Arc::clone(&plan), vec![two]);
        let c = ShapeKey::new(plan, vec![one]);
        assert_ne!(a, b);
        assert_eq!(a, c);
    }

    /// A shape's unprovable files hold only under the range conjuncts they
    /// were found under, and a table keeps at most `MAX_UNPROVABLE_FILES` of
    /// them over all its shapes, forgetting the least recently run shape's
    /// first.
    #[test]
    fn unprovable_files_are_kept_per_range_within_the_bound() {
        use datafusion::scalar::ScalarValue;
        use datafusion_physical_expr::expressions::Literal;
        let range = |bound: i64| -> Vec<PhysicalExprRef> {
            vec![Arc::new(Literal::new(ScalarValue::Int64(Some(bound))))]
        };
        let files = |prefix: &str, count: usize, ranges: &[PhysicalExprRef]| {
            let mut unprovable = Unprovable::new(ranges);
            for index in 0..count {
                unprovable.insert(&format!("{prefix}{index}.vortex"), 1);
            }
            unprovable
        };
        let (a, b) = (shape("a"), shape("b"));
        let mut seen = SeenShapes::default();
        seen.record(&a);
        seen.record(&b);
        seen.remember_unprovable(&a, files("a", 10, &range(1)));
        let known = seen
            .unprovable(&a, &range(1))
            .expect("a's files, under the range they were found under");
        assert!(known.contains("a3.vortex", 1));
        assert!(
            !known.contains("a3.vortex", 2),
            "another size is another file"
        );
        assert!(!known.contains("b3.vortex", 1));
        assert!(
            seen.unprovable(&a, &range(2)).is_none(),
            "another range knows no file"
        );
        assert_eq!(seen.unprovable_files, 10);

        // b, run after a, needs all but 5 of the bound: a's are forgotten.
        seen.remember_unprovable(&b, files("b", MAX_UNPROVABLE_FILES - 5, &range(1)));
        assert!(seen.unprovable(&a, &range(1)).is_none());
        assert!(seen.unprovable(&b, &range(1)).is_some());
        assert_eq!(seen.unprovable_files, MAX_UNPROVABLE_FILES - 5);

        // A run that finds more than the bound keeps the first of them, in
        // place of b's old set.
        seen.remember_unprovable(&b, files("c", MAX_UNPROVABLE_FILES + 1, &range(1)));
        let known = seen
            .unprovable(&b, &range(1))
            .expect("the first files of a run over the bound");
        assert!(known.contains("c0.vortex", 1));
        assert!(!known.contains(&format!("c{MAX_UNPROVABLE_FILES}.vortex"), 1));
        assert!(!known.contains("b0.vortex", 1), "the old set is replaced");
        assert_eq!(seen.unprovable_files, MAX_UNPROVABLE_FILES);
    }
}
