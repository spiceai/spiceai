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
//!   file is cached only when its own statistics, as listed or in its footer,
//!   prove every range conjunct TRUE for all its rows, and a conjunct TRUE for
//!   every row keeps every row, so leaving the ranges out changes nothing; this
//!   is what lets a window whose bound moves on every run reuse the state of a
//!   file wholly inside it. A file whose range conjuncts are not all proven, such as the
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
//! only from its second run, unless its form alone says that a file's state is
//! small (see [`ShapeKey::small`]): a run before that, and every run of a shape
//! that stopped being cached, executes the aggregate as if it were not
//! wrapped, deciding so without reading any file, so a one-off query of any
//! other shape costs no memory and no extra work. A small shape's first run fills its files too, but
//! opens none to prove a range, keeps only states of at most
//! [`MAX_FIRST_RUN_ENTRY_BYTES`], and never evicts a state some run has used to
//! keep one (see [`Store::insert_unused`]). A run all of whose files an earlier
//! run of the shape found the same range conjuncts unproven on (see
//! [`Unprovable`]) also executes the aggregate directly: a filter whose range no
//! file's statistics prove, such as `balance > 0` over files that all hold
//! negative balances, is never answered from the cache, and proving it again on
//! every run would only delay the aggregate.
//!
//! # A total from a chart
//!
//! A logs screen counts the same rows twice: per time bucket for its chart and
//! in all for its total. Every row the filter keeps is in one group of the
//! chart, so a file's groups' counts add up to the file's total whatever the
//! chart groups by, a NULL group included. A total without a state for a file
//! takes that sum from the state of any shape that counts the rows of the same
//! filter (see [`RowCount`]).
//!
//! # Memory
//!
//! Entries live in one process-wide [`Store`] and are evicted least recently
//! used first, across all tables. The runtime sizes the store from the memory
//! it keeps outside its pools (see [`set_budget`]). A file whose state
//! exceeds [`MAX_ENTRY_BYTES`] is not kept, and its plan shape stops being
//! cached: a high-cardinality grouping gains little from a cache. Entries of
//! retired files are the first evicted (see [`FileAggregateCache::retire`] for
//! why they are not dropped), and a table's entries are dropped with the table.
//! A table remembers at most [`MAX_UNPROVABLE_FILES`] unprovable files over all
//! its shapes, forgetting those of the least recently run shapes first.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::fmt;
use std::hash::{Hash, Hasher};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, LazyLock};

use arrow::array::{AsArray, Int64Array, RecordBatch};
use arrow::datatypes::Int64Type;
use arrow_schema::{FieldRef, SchemaRef};
use datafusion::logical_expr::AggregateUDF;
use datafusion_physical_expr::{PhysicalExprRef, PhysicalSortExpr};
use object_store::path::Path;
use parking_lot::Mutex;
use tokio::sync::watch;
use tokio::time::{Instant, timeout_at};

use super::scan_cache_store::{Store, StoreKey};

/// Bytes of cached aggregate states every table together may hold until the
/// runtime sets the budget (see [`set_budget`]).
const DEFAULT_BUDGET_BYTES: usize = 64 * 1024 * 1024;

/// Bytes one file's state may take and still be kept.
pub(crate) const MAX_ENTRY_BYTES: usize = 1024 * 1024;

/// Bytes one file's state may take and still be kept by its shape's first run.
const MAX_FIRST_RUN_ENTRY_BYTES: usize = 4 * 1024;

/// Bytes a fill may buffer before it gives up: a file's state is compacted
/// into one batch before it is measured against [`MAX_ENTRY_BYTES`], and the
/// batches a partial aggregate emits may hold more than their rows need.
const MAX_FILL_BUFFER_BYTES: usize = 4 * MAX_ENTRY_BYTES;

/// Bytes an entry costs beyond what its batches report as their arrays'
/// memory: its key, the store's index and recency entries, the batch, and the
/// allocations around its arrays. Measured as resident bytes per entry (glibc
/// malloc, each case in its own process) and averaged over the load the store's
/// index keeps as it grows: 1,253 for a one-row, one-column state whose arrays
/// report 104 bytes (1,159 to 1,402 across that load).
const ENTRY_OVERHEAD_BYTES: usize = 1_150;

/// Bytes each column of a state past the first costs beyond what its array
/// reports: the allocations around the array and its buffers. Measured as
/// resident bytes per compacted state of 1 to 16 columns: 128 with glibc
/// malloc, 133 with jemalloc.
const COLUMN_OVERHEAD_BYTES: usize = 136;

/// Distinct plan shapes a table remembers having run, for admission. A shape
/// keeps its plan's expressions and schemas alive: about 7 KB of heap each,
/// measured over the logs dashboard's aggregates. At that size a full
/// history costs about 28 MiB per table outside the state store. The cap
/// lets repeated dashboard queries survive a cycle of literal variations.
const MAX_TRACKED_SHAPES: usize = 4_096;

/// Runs of a plan shape before its files are cached, unless it is small.
const ADMIT_AFTER_RUNS: u32 = 2;

/// Files a table remembers, over all its plan shapes, as leaving a shape's
/// range conjuncts unproven (see [`Unprovable`]).
const MAX_UNPROVABLE_FILES: usize = 16 * 1024;

/// Process-wide store of cached states.
static STORE: LazyLock<Mutex<Store<EntryKey, Arc<[RecordBatch]>>>> =
    LazyLock::new(|| Mutex::new(Store::new(DEFAULT_BUDGET_BYTES)));

/// Bounds the store by `bytes`, evicting what no longer fits.
pub(crate) fn set_budget(bytes: usize) {
    STORE.lock().resize(bytes);
}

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
    /// Whether the plan's form keeps a file's state small: no groups, or groups
    /// of time buckets, and functions whose states are single values. Follows
    /// from `plan`, so it is not compared.
    small: bool,
    /// The count of rows its states hold, if they hold one. Follows from `plan`
    /// and `residual`, so it is not compared.
    row_count: Option<RowCount>,
}

/// A `count(*)` among the functions of a plan shape.
pub(crate) struct RowCount {
    /// The rows it counts: a key equal for any two shapes that filter a file's
    /// rows alike, over the same file schema and with expressions adapted to the
    /// file alike.
    pub(crate) rows: Arc<ShapeKey>,
    /// Its column in the shape's states.
    pub(crate) column: usize,
    /// Whether it is all the shape computes, over all rows: a total, which the
    /// states of other shapes that count the same rows add up to.
    pub(crate) total: bool,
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
            small: false,
            row_count: None,
        }
    }

    pub(crate) fn with_state(mut self, small: bool, row_count: Option<RowCount>) -> Self {
        self.small = small;
        self.row_count = row_count;
        self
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

/// A plan shape its table tracks, as a run that consults the cache uses it.
#[derive(Clone, Debug)]
pub(crate) struct Tracked {
    /// The shape the table tracks.
    pub(crate) shape: Arc<ShapeKey>,
    /// The shape's entries in the store, by an id the table gave it when it
    /// began tracking the shape: entries hold no plan, so those of a shape the
    /// table forgot hold nothing but their states and age out.
    id: u64,
    /// The schema the shape's entries are built with, shared by all of them.
    schema: SchemaRef,
    /// Whether this is a small shape's first run (see
    /// [`MAX_FIRST_RUN_ENTRY_BYTES`]).
    pub(crate) first_run: bool,
    /// For a total, the shapes whose states add up to it, each as its
    /// [`Tracked::id`] and the column of its counts.
    counted_by: Vec<(u64, usize)>,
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
    /// The shape's [`Tracked::id`].
    shape: u64,
}

impl StoreKey for EntryKey {
    fn table(&self) -> u64 {
        self.cache
    }

    fn file(&self) -> &Arc<str> {
        &self.name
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
    /// The last [`Tracked::id`] given.
    last_id: u64,
    seen: HashMap<Arc<ShapeKey>, Seen>,
    /// Index by last run so eviction never scans the whole history. The
    /// second index contains only ticks with an unprovable file set.
    recency: BTreeMap<u64, Arc<ShapeKey>>,
    unprovable_ticks: BTreeSet<u64>,
    /// The shapes other than totals that count rows, by the rows they count
    /// (see [`RowCount::rows`]), as [`Tracked::counted_by`] names them.
    counting: HashMap<Arc<ShapeKey>, Vec<(u64, usize)>>,
    /// Files in every shape's `unprovable`, at most [`MAX_UNPROVABLE_FILES`].
    unprovable_files: usize,
}

struct Seen {
    id: u64,
    /// The output schema of the run that began tracking the shape.
    schema: SchemaRef,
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
    /// Records one more run of `key`, whose output schema is `schema`, and
    /// returns the shape as this table tracks it, or `None` while its files
    /// are not cached. A shape forgotten and run again is tracked under a new
    /// id.
    fn record(&mut self, key: &Arc<ShapeKey>, schema: &SchemaRef) -> Option<Tracked> {
        self.clock += 1;
        let clock = self.clock;
        if self.seen.len() >= MAX_TRACKED_SHAPES
            && !self.seen.contains_key(key)
            && let Some((tick, oldest)) = self.recency.pop_first()
            && let Some(removed) = self.seen.remove(&oldest)
        {
            if let Some(count) = oldest.row_count.as_ref()
                && let Some(counting) = self.counting.get_mut(&count.rows)
            {
                counting.retain(|&(id, _)| id != removed.id);
                if counting.is_empty() {
                    self.counting.remove(&count.rows);
                }
            }
            if let Some(unprovable) = removed.unprovable {
                self.unprovable_ticks.remove(&tick);
                self.unprovable_files -= unprovable.len();
            }
        }
        let entry = self.seen.entry(Arc::clone(key));
        let shape = Arc::clone(entry.key());
        let counting = &mut self.counting;
        let last_id = &mut self.last_id;
        let seen = entry.or_insert_with(|| {
            *last_id += 1;
            if let Some(count) = key.row_count.as_ref().filter(|count| !count.total) {
                counting
                    .entry(Arc::clone(&count.rows))
                    .or_default()
                    .push((*last_id, count.column));
            }
            Seen {
                id: *last_id,
                schema: Arc::clone(schema),
                runs: 0,
                last: clock,
                oversized: false,
                unprovable: None,
            }
        });
        seen.runs = seen.runs.saturating_add(1);
        self.recency.remove(&seen.last);
        self.recency.insert(clock, Arc::clone(&shape));
        if seen.unprovable.is_some() {
            self.unprovable_ticks.remove(&seen.last);
            self.unprovable_ticks.insert(clock);
        }
        seen.last = clock;
        let first_run = seen.runs < ADMIT_AFTER_RUNS;
        (!seen.oversized && (!first_run || shape.small)).then(|| Tracked {
            id: seen.id,
            schema: Arc::clone(&seen.schema),
            first_run,
            counted_by: shape
                .row_count
                .as_ref()
                .filter(|count| count.total)
                .and_then(|count| self.counting.get(&count.rows))
                .cloned()
                .unwrap_or_default(),
            shape,
        })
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
            self.unprovable_ticks.remove(&seen.last);
            self.unprovable_files -= old.len();
        }
        let len = unprovable.len();
        if len == 0 || len > MAX_UNPROVABLE_FILES {
            return;
        }
        while self.unprovable_files + len > MAX_UNPROVABLE_FILES {
            let Some(oldest) = self
                .unprovable_ticks
                .pop_first()
                .and_then(|tick| self.recency.get(&tick))
                .and_then(|oldest| self.seen.get_mut(oldest))
                .and_then(|seen| seen.unprovable.take())
            else {
                break;
            };
            self.unprovable_files -= oldest.len();
        }
        if let Some(seen) = self.seen.get_mut(key) {
            self.unprovable_ticks.insert(seen.last);
            self.unprovable_files += len;
            seen.unprovable = Some(Arc::new(unprovable));
        }
    }
}

/// Counts that let a check prove a run answered files from the cache rather
/// than reading them. Process-local, never exported as metrics.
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
    /// Files a run opened to prove the filter's range conjuncts on, because the
    /// statistics they were listed with do not decide them; a file an earlier
    /// run found them unproven on under the same conjuncts is not opened again.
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
}

/// One table's per-file aggregate cache: its admission state and in-flight
/// fills, and its entries in the process-wide store.
pub(crate) struct FileAggregateCache {
    id: u64,
    store: &'static Mutex<Store<EntryKey, Arc<[RecordBatch]>>>,
    seen: Mutex<SeenShapes>,
    /// Entries a run is computing now, each with where its state will appear.
    fills: Mutex<HashMap<EntryKey, FilledState>>,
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
        self.drop_entries();
    }
}

/// What a run does with one file of an admitted shape.
pub(crate) enum Lookup {
    /// The file's state, from the cache.
    Hit(Arc<[RecordBatch]>),
    /// The file is computed on its own; its state fills the entry.
    Fill(Arc<Fill>),
    /// Another run is computing the state.
    Busy(Awaited),
}

/// Where a fill leaves its state for the runs that wait for it: `None` until it
/// has one, and closed without one when it fails or its run is dropped.
type FilledState = watch::Receiver<Option<Arc<[RecordBatch]>>>;

/// A file's state that another run is computing.
pub(crate) struct Awaited {
    cache: Arc<FileAggregateCache>,
    state: FilledState,
    /// For a total that awaits another shape's counts, the total's schema and
    /// the column of the counts.
    counts: Option<(SchemaRef, usize)>,
}

impl Awaited {
    /// The state, once the other run has it; `None` when that run ends without
    /// one, or has none by `deadline`.
    pub(crate) async fn state(mut self, deadline: Instant) -> Option<Arc<[RecordBatch]>> {
        let filled = timeout_at(deadline, self.state.wait_for(Option::is_some));
        let state = filled.await.ok().and_then(|state| state.ok()?.clone());
        let state = match &self.counts {
            Some((schema, column)) => state.and_then(|state| total(schema, &state, *column)),
            None => state,
        };
        if state.is_some() {
            self.cache.counters.hits.fetch_add(1, Ordering::Relaxed);
        } else {
            self.cache.record_fresh(1, 0);
        }
        state
    }
}

impl FileAggregateCache {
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
        self.store.lock().demote_files(self.id, &names);
    }

    /// Every entry of this table as `(file name, file size)`, sorted.
    pub(crate) fn entries(&self) -> Vec<(String, u64)> {
        let mut entries: Vec<(String, u64)> = self
            .store
            .lock()
            .table_keys(self.id)
            .map(|key| (key.name.to_string(), key.size))
            .collect();
        entries.sort();
        entries
    }

    /// Drops every entry of this table, keeping what it has admitted.
    pub(crate) fn drop_entries(&self) {
        // Freed once the lock is released.
        let entries = self.store.lock().drop_table(self.id);
        drop(entries);
    }

    pub(crate) fn counters(&self) -> FileAggregateCacheCounters {
        let load = |counter: &AtomicU64| counter.load(Ordering::Relaxed);
        let resident_entries = self.store.lock().table_keys(self.id).count() as u64;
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

    /// Records one run of `shape`, whose output schema is `schema` and whose
    /// scan's filter has the range conjuncts `ranges`, and returns the shape
    /// as this table tracks it when the run consults the cache: from the
    /// shape's second run, or its first when it is small, until one of its
    /// files' states was too large to keep, and unless `all_unprovable` says every file of the run is one the
    /// shape's last consulting run found `ranges` unproven on. Reads no file,
    /// so a run that does not consult the cache costs a lookup here and, for a
    /// shape with unprovable files, one per file of the scan.
    pub(crate) fn consult(
        &self,
        shape: &Arc<ShapeKey>,
        schema: &SchemaRef,
        ranges: &[PhysicalExprRef],
        all_unprovable: impl FnOnce(&Unprovable) -> bool,
    ) -> Option<Tracked> {
        let (tracked, unprovable) = {
            let mut seen = self.seen.lock();
            let tracked = seen.record(shape, schema)?;
            let unprovable = seen.unprovable(&tracked.shape, ranges);
            (tracked, unprovable)
        };
        if unprovable.is_some_and(|unprovable| all_unprovable(&unprovable)) {
            return None;
        }
        self.counters.runs.fetch_add(1, Ordering::Relaxed);
        Some(tracked)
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
        self.counters.proofs.fetch_add(proofs, Ordering::Relaxed);
    }

    /// Records files a run read with its ordinary scan: `fresh` in all, of
    /// which `unproven` because their statistics did not prove the filter's
    /// range conjuncts.
    pub(crate) fn record_fresh(&self, fresh: u64, unproven: u64) {
        self.counters
            .fresh_files
            .fetch_add(fresh, Ordering::Relaxed);
        self.counters
            .unproven_files
            .fetch_add(unproven, Ordering::Relaxed);
    }

    /// The entry of the file named `name` of `size` bytes with position
    /// deletes digested to `deletions`, under `tracked`: its cached state, or
    /// for a total the sum of another shape's counts of the same rows, or a fill
    /// the caller runs, or `Busy` when another run is computing any of these.
    pub(crate) fn lookup(
        self: &Arc<Self>,
        name: &str,
        size: u64,
        deletions: Option<[u8; 32]>,
        tracked: &Tracked,
    ) -> Lookup {
        let key = EntryKey {
            cache: self.id,
            name: Arc::from(name),
            size,
            deletions,
            shape: tracked.id,
        };
        if let Some(batches) = self.held(&key, tracked) {
            self.counters.hits.fetch_add(1, Ordering::Relaxed);
            return Lookup::Hit(batches);
        }
        let mut fills = self.fills.lock();
        if let Some(awaited) = self.awaited(&fills, &key, tracked) {
            return Lookup::Busy(awaited);
        }
        // Published between the lookup above and taking the lock.
        if let Some(batches) = self.held(&key, tracked) {
            self.counters.hits.fetch_add(1, Ordering::Relaxed);
            return Lookup::Hit(batches);
        }
        let (sender, state) = watch::channel(None);
        fills.insert(key.clone(), state);
        self.counters.fills.fetch_add(1, Ordering::Relaxed);
        Lookup::Fill(Arc::new(Fill {
            cache: Arc::clone(self),
            key,
            shape: Arc::clone(&tracked.shape),
            schema: Arc::clone(&tracked.schema),
            first_run: tracked.first_run,
            state: Mutex::new(FillState {
                filled: Some(sender),
                ..FillState::default()
            }),
        }))
    }

    /// The state among `fills` that [`Self::held`] would find once it is kept.
    fn awaited(
        self: &Arc<Self>,
        fills: &HashMap<EntryKey, FilledState>,
        key: &EntryKey,
        tracked: &Tracked,
    ) -> Option<Awaited> {
        let awaited = |state: &FilledState, counts| Awaited {
            cache: Arc::clone(self),
            state: state.clone(),
            counts,
        };
        if let Some(state) = fills.get(key) {
            return Some(awaited(state, None));
        }
        tracked.counted_by.iter().find_map(|&(shape, column)| {
            let key = EntryKey {
                shape,
                ..key.clone()
            };
            let counts = Some((Arc::clone(&tracked.schema), column));
            fills.get(&key).map(|state| awaited(state, counts))
        })
    }

    /// The state the store holds under `key` for the shape `tracked`, or the one
    /// that the first of [`Tracked::counted_by`] with a state for the same file
    /// and deletions adds up to.
    fn held(&self, key: &EntryKey, tracked: &Tracked) -> Option<Arc<[RecordBatch]>> {
        let mut store = self.store.lock();
        if let Some(batches) = store.get(key) {
            return Some(batches);
        }
        let (counts, column) = tracked.counted_by.iter().find_map(|&(shape, column)| {
            let key = EntryKey {
                shape,
                ..key.clone()
            };
            store.get(&key).map(|counts| (counts, column))
        })?;
        drop(store);
        total(&tracked.schema, &counts, column)
    }

    /// Keeps a finished fill's state, or gives up its shape when the state is
    /// too large to keep.
    fn publish(
        &self,
        fill: &Fill,
        batches: Vec<RecordBatch>,
        filled: &watch::Sender<Option<Arc<[RecordBatch]>>>,
    ) {
        let compacted = match compact(&fill.schema, batches) {
            Ok(compacted) => compacted,
            Err(error) => {
                tracing::debug!(
                    %error,
                    "Per-file aggregate cache could not compact a file's state; the state is not kept"
                );
                return;
            }
        };
        let compacted: Arc<[RecordBatch]> = Arc::from(compacted);
        filled.send_replace(Some(Arc::clone(&compacted)));
        let bytes = compacted
            .iter()
            .map(RecordBatch::get_array_memory_size)
            .sum::<usize>()
            + ENTRY_OVERHEAD_BYTES
            + fill.schema.fields().len().saturating_sub(1) * COLUMN_OVERHEAD_BYTES;
        if bytes > MAX_ENTRY_BYTES {
            self.give_up(&fill.shape);
            return;
        }
        if fill.first_run && bytes > MAX_FIRST_RUN_ENTRY_BYTES {
            return;
        }
        let (key, state) = (fill.key.clone(), compacted);
        let mut store = self.store.lock();
        let kept = if fill.first_run {
            store.insert_unused(key, state, bytes)
        } else {
            store.insert(key, state, bytes)
        };
        drop(store);
        if kept {
            self.counters.inserts.fetch_add(1, Ordering::Relaxed);
        }
    }

    /// Stops caching `shape`: one of its files' states is too large.
    fn give_up(&self, shape: &Arc<ShapeKey>) {
        self.counters.oversized.fetch_add(1, Ordering::Relaxed);
        self.seen.lock().mark_oversized(shape);
    }
}

/// The state, in `schema`, of a total whose rows `counts` holds the counts of
/// in `column`. `None` when they are not such states.
fn total(schema: &SchemaRef, counts: &[RecordBatch], column: usize) -> Option<Arc<[RecordBatch]>> {
    let mut rows = 0_i64;
    for batch in counts {
        let counts = batch
            .columns()
            .get(column)?
            .as_primitive_opt::<Int64Type>()?;
        rows = rows.checked_add(arrow::compute::sum_checked(counts).ok()?.unwrap_or(0))?;
    }
    let state = Arc::new(Int64Array::from(vec![rows]));
    let batch = RecordBatch::try_new(Arc::clone(schema), vec![state]).ok()?;
    Some(Arc::from(vec![batch]))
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
    /// Gives the state to the runs that wait for it. Taken once, when every
    /// partition finished, one failed or was dropped, or the state grew too
    /// large; nothing is recorded after that.
    filled: Option<watch::Sender<Option<Arc<[RecordBatch]>>>>,
}

/// A file being computed on its own: the states its plan's partitions emitted
/// so far. The entry is kept once every partition of the plan has finished.
pub(crate) struct Fill {
    cache: Arc<FileAggregateCache>,
    key: EntryKey,
    shape: Arc<ShapeKey>,
    /// The shape's [`Tracked::schema`].
    schema: SchemaRef,
    /// [`Tracked::first_run`].
    first_run: bool,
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
        if state.filled.is_none() {
            return;
        }
        state.bytes += batch.get_array_memory_size();
        if state.bytes > MAX_FILL_BUFFER_BYTES {
            drop(state);
            if self.abandon() {
                self.cache.give_up(&self.shape);
            }
            return;
        }
        state.batches.push(batch.clone());
    }

    /// The file's state will not be whole, as when a partition of its plan
    /// failed: the entry is not kept, and the runs that wait for it are told.
    /// Returns whether the fill had not ended before.
    pub(crate) fn abandon(&self) -> bool {
        let filled = {
            let mut state = self.state.lock();
            state.batches = Vec::new();
            state.filled.take()
        };
        let Some(filled) = filled else {
            return false;
        };
        self.end(filled);
        true
    }

    /// Lets another run fill the entry, and ends the wait of those that wait on
    /// `filled`. Whoever took it calls this, so it cannot end a later fill of
    /// the same entry.
    fn end(&self, filled: watch::Sender<Option<Arc<[RecordBatch]>>>) {
        self.cache.fills.lock().remove(&self.key);
        drop(filled);
    }

    /// One of the file's `partitions` partitions read to its end; after the
    /// last one the file's state is kept.
    pub(crate) fn partition_finished(&self, partitions: usize) {
        let (batches, filled) = {
            let mut state = self.state.lock();
            state.finished += 1;
            if state.finished < partitions {
                return;
            }
            let Some(filled) = state.filled.take() else {
                return;
            };
            (std::mem::take(&mut state.batches), filled)
        };
        self.cache.publish(self, batches, &filled);
        self.end(filled);
    }
}

impl Drop for Fill {
    fn drop(&mut self) {
        self.abandon();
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

    fn key(cache: u64, name: &str) -> EntryKey {
        EntryKey {
            cache,
            name: Arc::from(name),
            size: 1,
            deletions: None,
            shape: 1,
        }
    }

    fn schema() -> SchemaRef {
        Arc::new(Schema::new(vec![Field::new("n", DataType::Int64, false)]))
    }

    fn batch(rows: i64) -> Arc<[RecordBatch]> {
        let values: Vec<i64> = (0..rows).collect();
        let batch = RecordBatch::try_new(schema(), vec![Arc::new(Int64Array::from(values))])
            .expect("batch");
        Arc::from(vec![batch])
    }

    /// Retiring a path keeps the file's entries, since the same file may be
    /// live under another directory, but makes them the first evicted, ahead
    /// of an entry used before them.
    #[test]
    fn retiring_a_path_keeps_its_entries_first_in_line_for_eviction() {
        let store: &'static Mutex<Store<EntryKey, Arc<[RecordBatch]>>> =
            Box::leak(Box::new(Mutex::new(Store::new(300))));
        let cache = FileAggregateCache {
            id: NEXT_CACHE_ID.fetch_add(1, Ordering::Relaxed),
            store,
            seen: Mutex::default(),
            fills: Mutex::default(),
            counters: Counters::default(),
        };
        {
            let mut store = store.lock();
            for name in ["a.vortex", "b.vortex", "c.vortex"] {
                assert!(store.insert(key(cache.id, name), batch(1), 100));
            }
            // `a` is now the most recently used.
            assert!(store.get(&key(cache.id, "a.vortex")).is_some());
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
                .insert(key(cache.id, "d.vortex"), batch(1), 100)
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
        let (shape, schema) = (shape("s"), schema());
        let mut seen = SeenShapes::default();
        assert!(seen.record(&shape, &schema).is_none());
        assert!(seen.record(&shape, &schema).is_some());
        seen.mark_oversized(&shape);
        assert!(seen.record(&shape, &schema).is_none());
    }

    /// Queries that never come back leave the states in use where they are:
    /// their own go only into room those do not take.
    #[test]
    fn one_off_small_shapes_never_evict_states_in_use() {
        let bytes = batch(1)[0].get_array_memory_size() + ENTRY_OVERHEAD_BYTES;
        let store: &'static Mutex<Store<EntryKey, Arc<[RecordBatch]>>> =
            Box::leak(Box::new(Mutex::new(Store::new(5 * bytes))));
        let cache = Arc::new(FileAggregateCache {
            id: NEXT_CACHE_ID.fetch_add(1, Ordering::Relaxed),
            store,
            seen: Mutex::default(),
            fills: Mutex::default(),
            counters: Counters::default(),
        });
        let schema = schema();
        let run = |shape: &Arc<ShapeKey>, files: u64| -> (u64, u64) {
            let before = cache.counters();
            if let Some(tracked) = cache.consult(shape, &schema, &[], |_| false) {
                for file in 0..files {
                    let name = format!("{file}.vortex");
                    if let Lookup::Fill(fill) = cache.lookup(&name, 1, None, &tracked) {
                        fill.record(&batch(1)[0]);
                        fill.partition_finished(1);
                    }
                }
            }
            let after = cache.counters();
            (after.inserts - before.inserts, after.hits - before.hits)
        };
        let dashboard = shape("dashboard");
        assert_eq!(run(&dashboard, 4), (0, 0));
        assert_eq!(run(&dashboard, 4), (4, 0));
        for id in 0..100 {
            let one_off = ShapeKey::new(Arc::from(vec![Part::Number(id)]), Vec::new());
            run(&Arc::new(one_off.with_state(true, None)), 4);
        }
        assert_eq!(run(&dashboard, 4), (0, 4), "(kept, answered) of 4 files");
        assert_eq!(
            cache.entries().len(),
            5,
            "one-off states use the spare room"
        );
    }

    /// A total started while a chart fills the same files gets their counts
    /// when the chart has them, and learns at once that the chart gave up or was
    /// dropped. A chart started after a total computes its own states.
    #[tokio::test]
    async fn a_total_awaits_the_counts_a_chart_is_computing() {
        let cache = Arc::new(FileAggregateCache::default());
        let counting = |tag, total| {
            let rows = RowCount {
                rows: shape("rows"),
                column: 0,
                total,
            };
            let key = ShapeKey::new(Arc::from(vec![Part::Tag(tag)]), Vec::new());
            Arc::new(key.with_state(true, Some(rows)))
        };
        let schema = schema();
        let consult = |shape| {
            cache
                .consult(shape, &schema, &[], |_| false)
                .expect("a small shape consults the cache")
        };
        let (chart, total) = (counting("chart", false), counting("total", true));
        let (chart, total) = (consult(&chart), consult(&total));
        let far = Instant::now() + std::time::Duration::from_secs(60);
        let pair = |file: &str| match (
            cache.lookup(file, 1, None, &chart),
            cache.lookup(file, 1, None, &total),
        ) {
            (Lookup::Fill(fill), Lookup::Busy(awaited)) => (fill, awaited),
            _ => panic!("the chart fills {file} and its total awaits it"),
        };

        let (fill, awaited) = pair("finished");
        let finish = async {
            fill.record(&batch(5)[0]);
            fill.partition_finished(1);
        };
        let (state, ()) = tokio::join!(awaited.state(far), finish);
        let state = state.expect("the chart's counts");
        assert_eq!(
            state[0].column(0).as_primitive::<Int64Type>().values(),
            &[10],
            "the sum of 0..5"
        );

        let (fill, awaited) = pair("abandoned");
        let (state, ended) = tokio::join!(awaited.state(far), async { fill.abandon() });
        assert!(state.is_none() && ended);
        assert!(!fill.abandon(), "a fill ends once");

        let (fill, awaited) = pair("dropped");
        let (state, ()) = tokio::join!(awaited.state(far), async { drop(fill) });
        assert!(state.is_none());

        let (_fill, awaited) = pair("stalled");
        assert!(awaited.state(Instant::now()).await.is_none());

        // A state too large for a first run is not kept, so the next run fills
        // the entry again, and the first fill's drop leaves that fill alone.
        let Lookup::Fill(first) = cache.lookup("refilled", 1, None, &chart) else {
            panic!("nothing holds the entry");
        };
        first.record(&batch(1000)[0]);
        first.partition_finished(1);
        let Lookup::Fill(_second) = cache.lookup("refilled", 1, None, &chart) else {
            panic!("the finished fill no longer claims the entry");
        };
        drop(first);
        let third = cache.lookup("refilled", 1, None, &chart);
        assert!(matches!(third, Lookup::Busy(_)));

        let first = cache.lookup("total first", 1, None, &total);
        assert!(matches!(first, Lookup::Fill(_)));
        let second = cache.lookup("total first", 1, None, &chart);
        assert!(matches!(second, Lookup::Fill(_)));
    }

    /// A plan revisited after 4,095 other shapes still earns admission. Inserting
    /// one more shape then forgets the oldest untouched one, not the reused plan.
    #[test]
    fn admission_remembers_4096_shapes_and_evicts_the_least_recent() {
        let mut seen = SeenShapes::default();
        let schema = schema();
        let plan = |id| Arc::new(ShapeKey::new(Arc::from(vec![Part::Number(id)]), Vec::new()));
        for id in 0..4096 {
            assert!(seen.record(&plan(id), &schema).is_none());
        }
        let first = seen
            .record(&plan(0), &schema)
            .expect("the first plan survives a cycle of 4,096 shapes");
        assert!(seen.record(&plan(4096), &schema).is_none());
        assert_eq!(seen.seen.len(), 4096);
        assert_eq!(seen.recency.len(), 4096);
        assert!(seen.record(&plan(1), &schema).is_none());
        let reused = seen.record(&plan(0), &schema).expect("recently reused");
        assert_eq!(reused.id, first.id);
    }

    /// Entries name their shape by the id the table tracks it under and share
    /// its schema, so they keep no plan alive: those of a forgotten shape hold
    /// only their states, and a run after the shape is tracked again fills its
    /// files again.
    #[test]
    fn a_forgotten_shapes_entries_keep_no_plan_alive() {
        let cache = Arc::new(FileAggregateCache::default());
        let first_schema = schema();
        let first = shape("s");
        assert!(
            cache
                .consult(&first, &first_schema, &[], |_| false)
                .is_none()
        );
        let tracked = cache
            .consult(&shape("s"), &schema(), &[], |_| false)
            .expect("a second run is cached");
        assert!(
            Arc::ptr_eq(&tracked.shape, &first),
            "runs share the tracked shape"
        );
        let Lookup::Fill(fill) = cache.lookup("0.vortex", 1, None, &tracked) else {
            panic!("an empty cache fills the file");
        };
        fill.record(&batch(1)[0]);
        fill.partition_finished(1);
        drop((fill, tracked));
        let entries: Vec<Arc<[RecordBatch]>> = cache
            .store
            .lock()
            .table_entries(cache.id)
            .map(|(_, batches)| Arc::clone(batches))
            .collect();
        assert_eq!(entries.len(), 1);
        assert!(
            Arc::ptr_eq(&entries[0][0].schema(), &first_schema),
            "an entry is built with the shape's schema"
        );

        for index in 0..MAX_TRACKED_SHAPES as u64 {
            let other = Arc::new(ShapeKey::new(
                Arc::from(vec![Part::Number(index)]),
                Vec::new(),
            ));
            assert!(
                cache
                    .consult(&other, &first_schema, &[], |_| false)
                    .is_none()
            );
        }
        assert_eq!(cache.entries().len(), 1, "the entry stays until evicted");
        assert_eq!(
            Arc::strong_count(&first),
            1,
            "no entry keeps the forgotten plan"
        );

        assert!(
            cache
                .consult(&first, &first_schema, &[], |_| false)
                .is_none()
        );
        let again = cache
            .consult(&first, &first_schema, &[], |_| false)
            .expect("tracked again from its second run");
        assert!(
            matches!(cache.lookup("0.vortex", 1, None, &again), Lookup::Fill(_)),
            "a shape tracked again fills its files again"
        );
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
        seen.record(&a, &schema());
        seen.record(&b, &schema());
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
