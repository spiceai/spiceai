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
//! only from its second run, unless a write may already have prepared its
//! counts (see [`window`]) or its state is small (see [`ShapeKey::small`]).
//! A run before that, and every run of a shape that stopped being cached,
//! executes the aggregate as if it were not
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
//! # Compaction
//!
//! A compaction that merges files into one writes the same rows under a new
//! name, so without more the first run after it would aggregate every merged
//! row again, on every plan shape, although the states of the files it merged
//! are still held. A merge that removes no row instead leaves its output the
//! merged files' states: for each plan shape that has run twice and holds a
//! state for every merged file, those states are merged group by group, by the
//! shape's own aggregate functions reading states and writing states, and kept
//! as the output's entry (see [`FileAggregateCache::merged_states`] and
//! [`FileAggregateCache::carry`]). The rows are the same rows split another
//! way, so the argument above holds for it unchanged. A shape that lacks the
//! state of any merged file computes the output on its next run, as before,
//! and so does a small shape that has run once.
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

pub(crate) mod window;

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::fmt;
use std::hash::{Hash, Hasher};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, LazyLock};

use arrow::array::{AsArray, Int64Array, RecordBatch};
use arrow::datatypes::Int64Type;
use arrow_schema::{FieldRef, SchemaRef};
use datafusion::datasource::memory::MemorySourceConfig;
use datafusion::error::{DataFusionError, Result as DataFusionResult};
use datafusion::execution::TaskContext;
use datafusion::logical_expr::AggregateUDF;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::aggregates::{AggregateExec, AggregateMode, PhysicalGroupBy};
use datafusion_physical_expr::aggregate::AggregateFunctionExpr;
use datafusion_physical_expr::{PhysicalExprRef, PhysicalSortExpr};
use object_store::path::Path;
use parking_lot::Mutex;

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

static HITS: AtomicU64 = AtomicU64::new(0);
static MISSES: AtomicU64 = AtomicU64::new(0);
static INSERTS: AtomicU64 = AtomicU64::new(0);
static EVICTIONS: AtomicU64 = AtomicU64::new(0);

/// Process-wide totals. Each lookup counts once, including a miss when
/// another query is filling the entry. Compaction also inserts entries.
#[must_use]
pub fn stats() -> [(&'static str, u64); 4] {
    [
        ("hits", HITS.load(Ordering::Relaxed)),
        ("misses", MISSES.load(Ordering::Relaxed)),
        ("inserts", INSERTS.load(Ordering::Relaxed)),
        ("evictions", EVICTIONS.load(Ordering::Relaxed)),
    ]
}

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
    /// of time buckets, and functions whose states are a few values. Follows
    /// from `plan`, so it is not compared.
    small: bool,
    /// The count of rows its states hold, if they hold one. Follows from `plan`
    /// and `residual`, so it is not compared.
    row_count: Option<RowCount>,
    /// Execution-specific binding for the writer's counts. An otherwise
    /// identical shape without a range has no binding.
    pub(crate) window: Option<window::Window>,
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
            window: None,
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

/// Merges states of one plan shape: the shape's partial aggregate as an
/// aggregate that reads states and writes states, one row a group.
pub(crate) struct Reducer {
    /// The partial aggregate's groups, as columns of its output.
    groups: Arc<PhysicalGroupBy>,
    functions: Vec<Arc<AggregateFunctionExpr>>,
    /// The schema of the rows the partial aggregate reads.
    input_schema: SchemaRef,
}

impl Reducer {
    /// The reducer of the partial aggregate `plan`; `None` when `plan` is not
    /// one.
    pub(crate) fn of(plan: &Arc<dyn ExecutionPlan>) -> Option<Self> {
        let aggregate = plan.downcast_ref::<AggregateExec>()?;
        (*aggregate.mode() == AggregateMode::Partial).then(|| Self {
            groups: Arc::new(aggregate.group_expr().as_final()),
            functions: aggregate.aggr_expr().to_vec(),
            input_schema: aggregate.input_schema(),
        })
    }

    /// `states`, each in `schema`, merged into the state of all their rows.
    async fn reduce(
        &self,
        schema: &SchemaRef,
        states: Vec<RecordBatch>,
        context: Arc<TaskContext>,
    ) -> DataFusionResult<Vec<RecordBatch>> {
        let input = MemorySourceConfig::try_new_exec(&[states], Arc::clone(schema), None)?;
        let merge = Arc::new(AggregateExec::try_new(
            AggregateMode::PartialReduce,
            Arc::clone(&self.groups),
            self.functions.clone(),
            vec![None; self.functions.len()],
            input,
            Arc::clone(&self.input_schema),
        )?);
        if merge.schema() != *schema {
            return Err(DataFusionError::Internal(format!(
                "merging aggregate states changes their schema from {schema} to {}",
                merge.schema()
            )));
        }
        datafusion::physical_plan::collect(merge, context).await
    }
}

/// The states [`FileAggregateCache::merged_states`] built for the file a
/// compaction is about to publish, by [`Tracked::id`], each with the bytes it
/// costs to keep.
#[derive(Default)]
pub(crate) struct MergedStates(Vec<(u64, Arc<[RecordBatch]>, usize)>);

impl MergedStates {
    pub(crate) fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
}

/// A plan shape its table tracks, as a run that consults the cache uses it.
#[derive(Clone, Debug)]
pub(crate) struct Tracked {
    /// This execution's range is absent from the shape key. An unbounded
    /// run may have installed the shape, so use this run's binding.
    window: Option<(u64, window::Window)>,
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
    fn record_eviction() {
        EVICTIONS.fetch_add(1, Ordering::Relaxed);
    }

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
    windows: window::Windows,
    clock: u64,
    /// The last [`Tracked::id`] given.
    last_id: u64,
    seen: HashMap<Arc<ShapeKey>, Seen>,
    /// Index by last run so eviction never scans the whole history. The
    /// second index contains only ticks with an unprovable file set.
    recency: BTreeMap<u64, Arc<ShapeKey>>,
    unprovable_ticks: BTreeSet<u64>,
    /// The shapes other than totals that count rows and whose files are cached,
    /// by the rows they count (see [`RowCount::rows`]), as
    /// [`Tracked::counted_by`] names them.
    counting: HashMap<Arc<ShapeKey>, Vec<(u64, usize)>>,
    /// Files in every shape's `unprovable`, at most [`MAX_UNPROVABLE_FILES`].
    unprovable_files: usize,
}

struct Seen {
    id: u64,
    /// The output schema of the run that began tracking the shape.
    schema: SchemaRef,
    /// Merges the shape's states; `None` when that run's plan gave none.
    reducer: Option<Arc<Reducer>>,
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
    /// Records one more run of `key`, whose output schema is `schema` and
    /// whose states `reducer` merges, and returns the shape as this table
    /// tracks it, or `None` while its files are not cached. A shape forgotten
    /// and run again is tracked under a new id.
    fn record(
        &mut self,
        key: &Arc<ShapeKey>,
        schema: &SchemaRef,
        reducer: impl FnOnce() -> Option<Reducer>,
    ) -> Option<Tracked> {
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
        let window_id = key
            .window
            .as_ref()
            .and_then(|window| self.windows.observe(&window.columns, &mut self.last_id));
        let entry = self.seen.entry(Arc::clone(key));
        let shape = Arc::clone(entry.key());
        let last_id = &mut self.last_id;
        let seen = entry.or_insert_with(|| {
            *last_id += 1;
            Seen {
                id: *last_id,
                schema: Arc::clone(schema),
                reducer: reducer().map(Arc::new),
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
        if seen.runs == if shape.small { 1 } else { ADMIT_AFTER_RUNS }
            && let Some(count) = shape.row_count.as_ref().filter(|count| !count.total)
        {
            self.counting
                .entry(Arc::clone(&count.rows))
                .or_default()
                .push((seen.id, count.column));
        }
        (!seen.oversized && (!first_run || shape.small || window_id.is_some())).then(|| Tracked {
            window: window_id.zip(key.window.clone()),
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
/// than reading them. These counts belong to a single table.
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
    /// Entries given to a file a compaction wrote, merged from the entries of
    /// the files it rewrote.
    pub carried: u64,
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
    carried: AtomicU64,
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
        self.drop_entries();
    }
}

/// What a run does with one file of an admitted shape.
pub(crate) enum Lookup {
    /// The file's state, from the cache.
    Hit(Arc<[RecordBatch]>),
    /// The file is computed on its own; its state fills the entry.
    Fill(Arc<Fill>),
    /// The file stays in the ordinary scan, without a new fill.
    Scan,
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
            carried: load(&self.counters.carried),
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
    ///
    /// `reducer` gives what merges the shape's states (see [`Reducer::of`]);
    /// it is called only by the run that begins tracking the shape.
    pub(crate) fn consult(
        &self,
        shape: &Arc<ShapeKey>,
        schema: &SchemaRef,
        reducer: impl FnOnce() -> Option<Reducer>,
        ranges: &[PhysicalExprRef],
        all_unprovable: impl FnOnce(&Unprovable) -> bool,
    ) -> Option<Tracked> {
        let (tracked, unprovable) = {
            let mut seen = self.seen.lock();
            let tracked = seen.record(shape, schema, reducer)?;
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
    /// the caller runs, or `Scan` when the ordinary scan should read it.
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
            HITS.fetch_add(1, Ordering::Relaxed);
            self.counters.hits.fetch_add(1, Ordering::Relaxed);
            return Lookup::Hit(batches);
        }
        // A new grouped query may reuse counts the writer has already
        // produced. Keep the ordinary scan for misses until this exact
        // query recurs, as for a grouped query without a window.
        if tracked.first_run && !tracked.shape.small {
            MISSES.fetch_add(1, Ordering::Relaxed);
            return Lookup::Scan;
        }
        let mut fills = self.fills.lock();
        if fills.contains(&key) {
            MISSES.fetch_add(1, Ordering::Relaxed);
            return Lookup::Scan;
        }
        // Published between the lookup above and taking the lock.
        if let Some(batches) = self.store.lock().get(&key) {
            HITS.fetch_add(1, Ordering::Relaxed);
            self.counters.hits.fetch_add(1, Ordering::Relaxed);
            return Lookup::Hit(batches);
        }
        fills.insert(key.clone());
        MISSES.fetch_add(1, Ordering::Relaxed);
        self.counters.fills.fetch_add(1, Ordering::Relaxed);
        Lookup::Fill(Arc::new(Fill {
            cache: Arc::clone(self),
            key,
            shape: Arc::clone(&tracked.shape),
            schema: Arc::clone(&tracked.schema),
            first_run: tracked.first_run,
            state: Mutex::new(FillState::default()),
        }))
    }

    /// The state the store holds under `key` for the shape `tracked`, or the one
    /// that the first of [`Tracked::counted_by`] with a state for the same file
    /// and deletions adds up to.
    fn held(&self, key: &EntryKey, tracked: &Tracked) -> Option<Arc<[RecordBatch]>> {
        let mut store = self.store.lock();
        if let Some(batches) = store.get(key) {
            return Some(batches);
        }
        if key.deletions.is_none()
            && let Some((id, window)) = &tracked.window
            && let Some(counts) = store.get(&EntryKey {
                shape: *id,
                ..key.clone()
            })
        {
            drop(store);
            return window.select(counts.first()?, &tracked.schema);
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
    fn publish(&self, fill: &Fill, batches: Vec<RecordBatch>) {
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
        let bytes = entry_bytes(&fill.schema, &compacted);
        if bytes > MAX_ENTRY_BYTES {
            self.give_up(&fill.shape);
            return;
        }
        if fill.first_run && bytes > MAX_FIRST_RUN_ENTRY_BYTES {
            return;
        }
        let (key, state) = (fill.key.clone(), Arc::from(compacted));
        let mut store = self.store.lock();
        let kept = if fill.first_run {
            store.insert_unused(key, state, bytes)
        } else {
            store.insert(key, state, bytes)
        };
        drop(store);
        if kept {
            INSERTS.fetch_add(1, Ordering::Relaxed);
            self.counters.inserts.fetch_add(1, Ordering::Relaxed);
        }
    }

    /// The states of the one file that holds exactly the rows of `files`
    /// (each a file's name and size, none with position deletes): for every
    /// plan shape that has run [`ADMIT_AFTER_RUNS`] times and holds a state for
    /// each of `files`, those states merged group by group. A shape that lacks
    /// any of them, or whose merged state is too large to keep, is left out,
    /// and computes the file on its next run; so is a small shape that has run
    /// once, whose states are kept only while nothing else needs their room.
    ///
    /// A compaction calls this once it has written such a file and before it
    /// publishes it, and hands the result to [`Self::carry`] when the
    /// publication lands. Reads no file: the work is one small aggregate over
    /// the held states for each shape, run on `context`.
    pub(crate) async fn merged_states(
        &self,
        files: &[(&str, u64)],
        context: &Arc<TaskContext>,
    ) -> MergedStates {
        if files.is_empty() {
            return MergedStates::default();
        }
        let shapes: Vec<(u64, SchemaRef, Arc<Reducer>)> = self
            .seen
            .lock()
            .seen
            .values()
            .filter(|seen| !seen.oversized && seen.runs >= ADMIT_AFTER_RUNS)
            .filter_map(|seen| {
                let reducer = Arc::clone(seen.reducer.as_ref()?);
                Some((seen.id, Arc::clone(&seen.schema), reducer))
            })
            .collect();
        let files: Vec<(Arc<str>, u64)> = files
            .iter()
            .map(|(name, size)| (Arc::from(*name), *size))
            .collect();
        let mut merged = Vec::new();
        for (shape, schema, reducer) in shapes {
            let held: Option<Vec<Arc<[RecordBatch]>>> = {
                let store = self.store.lock();
                files
                    .iter()
                    .map(|(name, size)| {
                        store
                            .peek(&EntryKey {
                                cache: self.id,
                                name: Arc::clone(name),
                                size: *size,
                                deletions: None,
                                shape,
                            })
                            .map(|(state, _)| Arc::clone(state))
                    })
                    .collect()
            };
            let Some(held) = held else {
                continue;
            };
            let states: Vec<RecordBatch> = held
                .iter()
                .flat_map(|state| state.iter())
                .filter(|batch| batch.num_rows() > 0)
                .cloned()
                .collect();
            let state = if states.len() > 1 {
                reducer
                    .reduce(&schema, states, Arc::clone(context))
                    .await
                    .and_then(|state| Ok(compact(&schema, state)?))
            } else {
                Ok(states)
            };
            let state = match state {
                Ok(state) => state,
                Err(error) => {
                    tracing::debug!(
                        %error,
                        "Per-file aggregate cache could not merge the states of compacted files; the compaction's output is computed by the next run"
                    );
                    continue;
                }
            };
            let bytes = entry_bytes(&schema, &state);
            if bytes <= MAX_ENTRY_BYTES {
                merged.push((shape, Arc::from(state), bytes));
            }
        }
        MergedStates(merged)
    }

    /// Keeps `states` as the entries of the file named `name` of `size` bytes:
    /// the file [`Self::merged_states`] built them for, once the compaction
    /// that wrote it has published it and before any scan can list it.
    pub(crate) fn carry(&self, states: MergedStates, name: &str, size: u64) {
        if states.is_empty() {
            return;
        }
        let name: Arc<str> = Arc::from(name);
        let fills = self.fills.lock();
        let mut store = self.store.lock();
        for (shape, state, bytes) in states.0 {
            let key = EntryKey {
                cache: self.id,
                name: Arc::clone(&name),
                size,
                deletions: None,
                shape,
            };
            if !fills.contains(&key) && store.insert(key, state, bytes) {
                INSERTS.fetch_add(1, Ordering::Relaxed);
                self.counters.carried.fetch_add(1, Ordering::Relaxed);
            }
        }
    }

    /// Stops caching `shape`: one of its files' states is too large.
    fn give_up(&self, shape: &Arc<ShapeKey>) {
        self.counters.oversized.fetch_add(1, Ordering::Relaxed);
        self.seen.lock().mark_oversized(shape);
    }
}

/// Bytes the store counts for an entry holding `state`, whose batches are in
/// `schema`.
fn entry_bytes(schema: &SchemaRef, state: &[RecordBatch]) -> usize {
    state
        .iter()
        .map(RecordBatch::get_array_memory_size)
        .sum::<usize>()
        + ENTRY_OVERHEAD_BYTES
        + schema.fields().len().saturating_sub(1) * COLUMN_OVERHEAD_BYTES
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
    /// A partition failed, or the state grew too large: nothing is kept.
    abandoned: bool,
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
        if state.abandoned {
            return;
        }
        state.bytes += batch.get_array_memory_size();
        if state.bytes > MAX_FILL_BUFFER_BYTES {
            state.abandoned = true;
            state.batches = Vec::new();
            drop(state);
            self.cache.give_up(&self.shape);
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
        self.cache.publish(self, batches);
    }
}

/// Only this removes a fill's key, after its state is kept or given up: a
/// second removal could take the key of a later fill of the same file.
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
        assert!(seen.record(&shape, &schema, || None).is_none());
        assert!(seen.record(&shape, &schema, || None).is_some());
        seen.mark_oversized(&shape);
        assert!(seen.record(&shape, &schema, || None).is_none());
    }

    /// A total is offered the counts of a grouped shape only once that shape's
    /// files are cached: from its second run, or its first when it is small.
    #[test]
    fn a_total_looks_only_at_shapes_that_are_cached() {
        let counts = |tag, small, total| {
            Arc::new(
                ShapeKey::new(Arc::from(vec![Part::Tag(tag)]), Vec::new()).with_state(
                    small,
                    Some(RowCount {
                        rows: shape("rows"),
                        column: 0,
                        total,
                    }),
                ),
            )
        };
        let (total, by_host, by_minute) = (
            counts("total", true, true),
            counts("by host", false, false),
            counts("by minute", true, false),
        );
        let (mut seen, schema) = (SeenShapes::default(), schema());
        let mut offered = |run: &Arc<ShapeKey>| {
            seen.record(run, &schema, || None);
            seen.record(&total, &schema, || None)
                .map(|total| total.counted_by.len())
        };
        assert_eq!(offered(&by_host), Some(0));
        assert_eq!(offered(&by_host), Some(1));
        assert_eq!(offered(&by_minute), Some(2));
        assert_eq!(offered(&by_minute), Some(2), "named once");
    }

    /// A fill whose state was not kept holds its place until it is dropped, and
    /// then leaves the place of a later fill of the same file alone.
    #[test]
    fn a_finished_fill_never_frees_a_later_fill() {
        let store: &'static Mutex<Store<EntryKey, Arc<[RecordBatch]>>> =
            Box::leak(Box::new(Mutex::new(Store::new(0))));
        let cache = Arc::new(FileAggregateCache {
            id: NEXT_CACHE_ID.fetch_add(1, Ordering::Relaxed),
            store,
            seen: Mutex::default(),
            fills: Mutex::default(),
            counters: Counters::default(),
        });
        let (shape, schema) = (shape("s"), schema());
        cache.consult(&shape, &schema, || None, &[], |_| false);
        let tracked = cache
            .consult(&shape, &schema, || None, &[], |_| false)
            .expect("a second run is tracked");
        let fill = || match cache.lookup("f.vortex", 1, None, &tracked) {
            Lookup::Fill(fill) => Some(fill),
            Lookup::Hit(_) | Lookup::Scan => None,
        };
        let first = fill().expect("the file is free");
        first.record(&batch(1)[0]);
        first.partition_finished(1);
        assert!(fill().is_none(), "the first fill is still there");
        drop(first);
        let second = fill().expect("the file is free again");
        assert!(fill().is_none(), "the second fill is running");
        drop(second);
        assert!(fill().is_some());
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
            if let Some(tracked) = cache.consult(shape, &schema, || None, &[], |_| false) {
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

    /// A plan revisited after 4,095 other shapes still earns admission. Inserting
    /// one more shape then forgets the oldest untouched one, not the reused plan.
    #[test]
    fn admission_remembers_4096_shapes_and_evicts_the_least_recent() {
        let mut seen = SeenShapes::default();
        let schema = schema();
        let plan = |id| Arc::new(ShapeKey::new(Arc::from(vec![Part::Number(id)]), Vec::new()));
        for id in 0..4096 {
            assert!(seen.record(&plan(id), &schema, || None).is_none());
        }
        let first = seen
            .record(&plan(0), &schema, || None)
            .expect("the first plan survives a cycle of 4,096 shapes");
        assert!(seen.record(&plan(4096), &schema, || None).is_none());
        assert_eq!(seen.seen.len(), 4096);
        assert_eq!(seen.recency.len(), 4096);
        assert!(seen.record(&plan(1), &schema, || None).is_none());
        let reused = seen
            .record(&plan(0), &schema, || None)
            .expect("recently reused");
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
                .consult(&first, &first_schema, || None, &[], |_| false)
                .is_none()
        );
        let tracked = cache
            .consult(&shape("s"), &schema(), || None, &[], |_| false)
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
                    .consult(&other, &first_schema, || None, &[], |_| false)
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
                .consult(&first, &first_schema, || None, &[], |_| false)
                .is_none()
        );
        let again = cache
            .consult(&first, &first_schema, || None, &[], |_| false)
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
        seen.record(&a, &schema(), || None);
        seen.record(&b, &schema(), || None);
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
