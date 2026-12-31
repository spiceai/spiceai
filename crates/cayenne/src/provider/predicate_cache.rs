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

//! Predicate caching: the rows of an immutable data file where an expensive
//! filter conjunct is TRUE, remembered per file and reused by later scans.
//!
//! A cache miss never reads a file. The ordinary Vortex filter supplies two
//! sets of absolute row positions: those it evaluated, and the subset that
//! were TRUE. A later scan tests only input rows outside the first set and
//! keeps matching rows from both. Only complete coverage lets a runtime
//! access plan replace the conjunct with a file-wide selection.
//!
//! # Why the answer is exact
//!
//! * A Cayenne data file never changes once written: new data lands in new
//!   files under fresh uuid7 names, and a rewrite (compaction) writes new files
//!   too. An entry is keyed by the file's name and size, so it can only ever
//!   describe the bytes it was computed from. The name, not the whole path: a
//!   write stages its files and publishes them by moving them into the
//!   snapshot's directory, and a subset compaction links unchanged files into a
//!   new one, and each is the same file under the same name.
//! * A split's input mask already accounts for zone pruning, row selections
//!   and earlier conjuncts. Skipped rows stay unknown, including when a scan
//!   stops early or another tenant reads a different part of the same file.
//!   An entry can therefore stay partial indefinitely (e.g. a position
//!   delete or a pruned prefix). FALSE and NULL both fail the filter, even
//!   for `NOT LIKE`.
//! * Concurrent scans can contribute overlapping masks in any order: union
//!   both sets outside the store lock and publish the pair only if the
//!   snapshot is still current. An eviction loses only reuse.
//! * Only a top-level conjunct of the scan's predicate is answered, so the rows
//!   it excludes fail the whole predicate. A top-level `OR` is TRUE for exactly
//!   the union of the rows its branches are TRUE for, whichever of the others
//!   are NULL, so it is answered from an entry per branch. That holds only
//!   there: an `OR` under a `NOT` is not split, and no branch alone excludes a
//!   row.
//! * Deleted rows are not this cache's concern: position deletes travel in the
//!   file's planning-time access plan, which the opener intersects with the
//!   selection returned here, and key deletes are filtered above the scan. A
//!   row deleted after its bitmap was built therefore stays excluded.
//! * Two different conjuncts or branches never share an entry: the key is the
//!   expression's structural `Hash`/`Eq` (not its display string) plus the name
//!   and type of every column it reads, so a column whose type changed is a new
//!   key.
//!
//! # What is cached
//!
//! A conjunct is a candidate when it is deterministic (no dynamic filter, no
//! function that is not immutable, only expression kinds listed in
//! [`is_deterministic`]), reads only columns the files store, and is expensive
//! to evaluate: `LIKE`/`ILIKE`/`NOT LIKE` with a leading or inner wildcard,
//! regular-expression matches, and predicates over a `json_get*` function.
//! Cheap comparisons (`timestamp > literal`, `severity_text = 'ERROR'`) are
//! not: their literal usually changes from query to query, and evaluating them
//! costs less than a selection saves. An `OR` is a candidate when every branch
//! is, and its branches are then tracked, admitted and stored as if each were a
//! conjunct, so `a OR b` shares its entries with `a`, `b` and `b OR c`.
//!
//! A candidate is admitted only once a second scan of the table has used it,
//! so a one-off search stores no positions. Writes do no filter evaluation.
//!
//! # Memory
//!
//! Entries live in one process-wide [`Store`] and are evicted least recently
//! used first, across all tables. The runtime sizes the store from the memory
//! it keeps outside its pools (see [`set_budget`]): it is an accelerator for
//! repeated filters, never a place data must fit. Entries for retired files
//! are the first evicted (see [`PredicateCache::retire`] for why they are not
//! dropped), and a table's entries are dropped with the table.
//!
//! Only conjuncts the Vortex scan evaluates reach a file's open: a regular
//! expression or a `json_get*` predicate is evaluated above the scan today, so
//! a scan never asks for one and the classification above only admits them for
//! when it does.

use std::collections::{HashMap, HashSet};
use std::fmt;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, LazyLock, OnceLock, Weak};

use arrow::array::{Array, BooleanArray, RecordBatch};
use arrow_schema::{FieldRef, Schema};
use async_trait::async_trait;
use datafusion::logical_expr::{Expr, Operator, Volatility};
use datafusion::physical_expr_adapter::{
    DefaultPhysicalExprAdapterFactory, PhysicalExprAdapterFactory,
};
use datafusion::scalar::ScalarValue;
use datafusion_datasource::PartitionedFile;
use datafusion_physical_expr::expressions::{
    BinaryExpr, CaseExpr, CastExpr, Column, DynamicFilterPhysicalExpr, InListExpr, IsNotNullExpr,
    IsNullExpr, LikeExpr, Literal, NegativeExpr, NotExpr, TryCastExpr,
};
use datafusion_physical_expr::utils::{split_conjunction, split_disjunction};
use datafusion_physical_expr::{PhysicalExprRef, ScalarFunctionExpr};
use futures::FutureExt;
use futures::future::{BoxFuture, Shared};
use object_store::path::Path;
use parking_lot::Mutex;
use roaring::RoaringTreemap;
use vortex_datafusion::{
    CachedTerm, KnownRows, VortexAccessPlan, VortexConjunctEvaluator,
    VortexRuntimeAccessPlanProvider, VortexWriteObserver,
};
use vortex_scan::selection::Selection;

use super::scan_cache_store::{Store, StoreKey};

/// Bytes of cached positions every table together may hold until the runtime
/// sets the budget (see [`set_budget`]).
const DEFAULT_BUDGET_BYTES: usize = 64 * 1024 * 1024;

/// Bytes an entry costs beyond its serialized bitmap when the bitmap is empty:
/// its key, the store's index and recency entries, and the bitmap. Measured as
/// resident bytes per entry (glibc malloc, each case in its own process) and
/// averaged over the load the store's index keeps as it grows: 643 for an
/// empty bitmap (8 bytes serialized; 580 to 745 across that load) and 1,058
/// for one container of ten positions (48 serialized; 995 to 1,160).
const ENTRY_OVERHEAD_BYTES: usize = 640;

/// Bytes a non-empty bitmap's first container costs beyond its serialized
/// form: the B-tree leaf that holds the bitmap's high keys, and the container.
/// Measured as above.
const FIRST_CONTAINER_BYTES: usize = 380;

/// Bytes each container of a bitmap past the first costs beyond its
/// serialized form: its slot in the bitmap and its own allocation. Measured as
/// resident bytes per bitmap of 1 to 256 sparse containers: 62 with glibc
/// malloc, 38 with jemalloc.
const CONTAINER_OVERHEAD_BYTES: usize = 64;

/// Distinct conjuncts a table remembers having seen, for admission.
const MAX_TRACKED_CONJUNCTS: usize = 256;

/// Abandoned fills (unfinished, and no caller awaits them) a table keeps for
/// the next caller to resume. Each new fill drops the oldest beyond this many,
/// so a table holds at most this many plus the fills running when its last
/// fill started.
const MAX_PARKED_FILLS: usize = 16;

/// Scans of a table that must have used a conjunct before it is admitted.
const ADMIT_AFTER_SCANS: u32 = 2;

/// Branches an `OR` may have and still be answered from the cache.
const MAX_BRANCHES: usize = 8;

/// Admitted conjuncts a write evaluates on its rows: the most recently used.
const MAX_WRITE_CONJUNCTS: usize = 8;

/// A write evaluates only conjuncts a scan used this recently, so a search a
/// dashboard stopped running stops costing every write.
const WRITE_CONJUNCT_IDLE: std::time::Duration = std::time::Duration::from_mins(15);

/// Process-wide store of cached positions.
static STORE: LazyLock<Mutex<Store<EntryKey, CachedRows>>> =
    LazyLock::new(|| Mutex::new(Store::new(DEFAULT_BUDGET_BYTES)));

/// Bounds the store by `bytes`, evicting what no longer fits.
pub(crate) fn set_budget(bytes: usize) {
    STORE.lock().resize(bytes);
}

/// Distinguishes the entries of one [`PredicateCache`] (one table) from
/// another's in the shared store.
static NEXT_CACHE_ID: AtomicU64 = AtomicU64::new(1);

/// The identity of a conjunct, or of a branch of one that is an `OR`: its
/// structure, and the columns it reads.
#[derive(Clone)]
pub(crate) struct ConjunctKey {
    conjunct: PhysicalExprRef,
    /// Every column the conjunct reads, by name and type, from the scan's file
    /// schema. Part of the key so a schema change cannot reuse an answer
    /// computed for a column of another type.
    columns: Vec<FieldRef>,
}

// Written out rather than derived, as `DataFusion`'s own expressions do: a
// derive over a `dyn PhysicalExpr` field does not compile
// (rust-lang/rust#78808).
impl PartialEq for ConjunctKey {
    fn eq(&self, other: &Self) -> bool {
        self.conjunct.eq(&other.conjunct) && self.columns == other.columns
    }
}

impl Eq for ConjunctKey {}

impl std::hash::Hash for ConjunctKey {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        self.conjunct.hash(state);
        self.columns.hash(state);
    }
}

impl fmt::Debug for ConjunctKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.conjunct)
    }
}

/// One file's answer for one conjunct of one table.
#[derive(Clone, PartialEq, Eq, Hash, Debug)]
struct EntryKey {
    cache: u64,
    /// The file's name, the last segment of its path.
    name: Arc<str>,
    size: u64,
    /// The id the table tracks the conjunct under (see [`Seen::id`]).
    conjunct: u64,
}

impl StoreKey for EntryKey {
    fn table(&self) -> u64 {
        self.cache
    }

    fn file(&self) -> &Arc<str> {
        &self.name
    }
}

/// A missing coverage bitmap means that every row has been evaluated. In
/// particular, no matches with partial coverage cannot rule out a file.
#[derive(Clone)]
struct CachedRows {
    covered: Option<Arc<RoaringTreemap>>,
    matches: Arc<RoaringTreemap>,
}

impl CachedRows {
    fn complete(matches: Arc<RoaringTreemap>) -> Self {
        Self {
            covered: None,
            matches,
        }
    }

    fn into_complete(self) -> Option<Arc<RoaringTreemap>> {
        self.is_complete().then_some(self.matches)
    }

    fn is_complete(&self) -> bool {
        self.covered.is_none()
    }

    fn bytes(&self) -> usize {
        entry_bytes(&self.matches) + self.covered.as_deref().map_or(0, bitmap_bytes)
    }
}

/// Successful evaluations from one open. Merge owned split bitmaps into
/// the accumulator, without copying the running total after each split.
/// Flush at a MiB of inputs so a large file cannot buffer all its splits.
#[derive(Default)]
struct PendingRows {
    row_count: u64,
    input_bytes: usize,
    covered: RoaringTreemap,
    matches: RoaringTreemap,
}

struct ScanFill {
    cache: Arc<PredicateCache>,
    key: EntryKey,
    pending: Mutex<PendingRows>,
}

impl ScanFill {
    fn add(&self, row_count: u64, covered: RoaringTreemap, matches: RoaringTreemap) {
        let bytes = bitmap_bytes(&covered) + bitmap_bytes(&matches);
        let mut pending = self.pending.lock();
        pending.row_count = row_count;
        pending.input_bytes += bytes;
        pending.covered |= covered;
        pending.matches |= matches;
        if pending.input_bytes >= 1024 * 1024 {
            let batch = std::mem::take(&mut *pending);
            drop(pending);
            self.publish(batch);
        }
    }

    fn publish(&self, batch: PendingRows) {
        if batch.covered.is_empty() {
            return;
        }
        let counters = &self.cache.counters;
        match record(
            self.cache.store,
            &self.key,
            batch.row_count,
            batch.covered,
            batch.matches,
        ) {
            Some(true) => {
                counters.fills.fetch_add(1, Ordering::Relaxed);
                counters.inserts.fetch_add(1, Ordering::Relaxed);
            }
            Some(false) => {}
            None => {
                counters.fills_declined.fetch_add(1, Ordering::Relaxed);
            }
        }
    }
}

impl Drop for ScanFill {
    fn drop(&mut self) {
        // The last callback went away. Even on cancellation, successful
        // splits are useful and the others have not contributed any rows.
        let batch = std::mem::take(self.pending.get_mut());
        self.publish(batch);
        self.cache
            .counters
            .scan_fills
            .fetch_sub(1, Ordering::Release);
    }
}

/// Publish one open's evaluations. A competing open may publish between
/// snapshot and insertion. Retry with its rows so neither loses coverage.
/// Returns whether this created an entry, or None when over budget.
fn record(
    store: &Mutex<Store<EntryKey, CachedRows>>,
    key: &EntryKey,
    row_count: u64,
    mut covered: RoaringTreemap,
    mut matches: RoaringTreemap,
) -> Option<bool> {
    loop {
        let prior = match store.lock().peek(key) {
            Some((_, true) | (CachedRows { covered: None, .. }, _)) => return Some(false),
            Some((rows, _)) => Some(rows.clone()),
            None => None,
        };
        if let Some(rows) = &prior
            && let Some(known) = &rows.covered
        {
            // A concurrent scan may have published the same rows. Keep
            // its snapshot so other publishers need not retry.
            if covered.is_subset(known) {
                return Some(false);
            }
            covered |= known.as_ref();
            matches |= rows.matches.as_ref();
        }
        let rows = CachedRows {
            covered: (!covered.contains_range(0..row_count)).then(|| compact(&covered)),
            matches: compact(&matches),
        };
        let bytes = rows.bytes();
        let mut store = store.lock();
        // A published pair always has a fresh matches Arc, even when empty.
        match (store.peek(key), &prior) {
            (Some((_, true)), _) => return Some(false),
            (Some((current, _)), Some(old)) if Arc::ptr_eq(&current.matches, &old.matches) => {}
            (None, None) => {}
            _ => continue,
        }
        return store
            .insert(key.clone(), rows, bytes)
            .then_some(prior.is_none());
    }
}

/// The last segment of `path`, which names a data file uniquely.
fn file_name(path: &Path) -> &str {
    path.filename().unwrap_or(path.as_ref())
}

/// `positions` as the store keeps them, with what they cost against the
/// budget: a copy whose containers hold no spare capacity, since a bitmap
/// built a range at a time can hold up to twice what [`entry_bytes`] counts.
/// Computed before the store's lock is taken for a whole-file fill.
fn stored(positions: &RoaringTreemap) -> (Arc<RoaringTreemap>, usize) {
    let positions = compact(positions);
    let bytes = entry_bytes(&positions);
    (positions, bytes)
}

fn compact(positions: &RoaringTreemap) -> Arc<RoaringTreemap> {
    Arc::new(positions.clone())
}

/// What an entry of `positions` costs against the budget.
fn entry_bytes(positions: &RoaringTreemap) -> usize {
    ENTRY_OVERHEAD_BYTES + bitmap_bytes(positions)
}

fn bitmap_bytes(positions: &RoaringTreemap) -> usize {
    let containers: usize = positions
        .bitmaps()
        .map(|(_, bitmap)| bitmap.statistics().n_containers as usize)
        .sum();
    positions.serialized_size()
        + containers.min(1) * FIRST_CONTAINER_BYTES
        + containers.saturating_sub(1) * CONTAINER_OVERHEAD_BYTES
}

/// Scans per conjunct, bounded to the most recently seen conjuncts.
#[derive(Default)]
struct SeenConjuncts {
    clock: u64,
    /// The last [`Seen::id`] given.
    last_id: u64,
    seen: HashMap<Arc<ConjunctKey>, Seen>,
}

struct Seen {
    /// Names the conjunct's entries in the store, given when the table began
    /// tracking it: entries hold no expression, so those of a conjunct the
    /// table forgot hold nothing but their positions and age out.
    id: u64,
    scans: u32,
    last: u64,
    last_used: std::time::Instant,
    /// The scan file schema the conjunct's columns index into, which a write
    /// adapts the conjunct from.
    schema: Arc<Schema>,
}

impl SeenConjuncts {
    /// Records one more scan that used `key` over `schema` and returns how many
    /// have, the id this table tracks the conjunct under, and the id of the
    /// conjunct forgotten to make room for `key`, if any. A conjunct forgotten
    /// and scanned again is tracked under a new id.
    fn record(&mut self, key: &Arc<ConjunctKey>, schema: &Arc<Schema>) -> (u32, u64, Option<u64>) {
        self.clock += 1;
        let clock = self.clock;
        let mut forgotten = None;
        if !self.seen.contains_key(key) && self.seen.len() >= MAX_TRACKED_CONJUNCTS {
            let oldest = self
                .seen
                .iter()
                .min_by_key(|(_, seen)| seen.last)
                .map(|(key, _)| Arc::clone(key));
            forgotten = oldest
                .and_then(|oldest| self.seen.remove(&oldest))
                .map(|seen| seen.id);
        }
        let now = std::time::Instant::now();
        let last_id = &mut self.last_id;
        let seen = self.seen.entry(Arc::clone(key)).or_insert_with(|| {
            *last_id += 1;
            Seen {
                id: *last_id,
                scans: 0,
                last: clock,
                last_used: now,
                schema: Arc::clone(schema),
            }
        });
        seen.scans = seen.scans.saturating_add(1);
        seen.last = clock;
        seen.last_used = now;
        (seen.scans, seen.id, forgotten)
    }

    /// The admitted conjuncts a write evaluates: those a scan used within
    /// [`WRITE_CONJUNCT_IDLE`], at most [`MAX_WRITE_CONJUNCTS`] of them, most
    /// recently used first, each with the schema it was planned against.
    fn for_writes(&self) -> Vec<WriteConjunct> {
        let mut admitted: Vec<(&Arc<ConjunctKey>, &Seen)> = self
            .seen
            .iter()
            .filter(|(_, seen)| {
                seen.scans >= ADMIT_AFTER_SCANS && seen.last_used.elapsed() <= WRITE_CONJUNCT_IDLE
            })
            .collect();
        admitted.sort_unstable_by_key(|(_, seen)| std::cmp::Reverse(seen.last));
        admitted
            .into_iter()
            .take(MAX_WRITE_CONJUNCTS)
            .map(|(key, seen)| WriteConjunct {
                id: seen.id,
                conjunct: Arc::clone(&key.conjunct),
                schema: Arc::clone(&seen.schema),
            })
            .collect()
    }
}

/// Process-local accounting for a table's predicate cache.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct PredicateCacheCounters {
    /// Scans whose predicate held at least one cacheable conjunct.
    pub scans_observed: u64,
    /// Conjuncts admitted, summed over scans, each branch of an `OR` counted
    /// as one.
    pub conjuncts_admitted: u64,
    /// Cached entries that decided a conjunct for a file open.
    pub hits: u64,
    /// First evaluations for a new file and conjunct.
    pub fills: u64,
    /// Evaluations that failed or did not fit the store.
    pub fills_declined: u64,
    /// Fills not run because the conjuncts a file open already had left no
    /// row: the file is not read.
    pub fills_skipped_empty: u64,
    /// File opens that left at least one conjunct out of the file's filter.
    pub files_decided: u64,
    /// Entries this table kept in the store, from scans and from writes.
    pub inserts: u64,
    /// Entries a write filled from the batches it wrote, so no scan had to
    /// evaluate the file.
    pub write_fills: u64,
    /// Newly evaluated input rows, including non-matches.
    pub rows_evaluated: u64,
    /// Input rows answered from cached entries that left some evaluation to
    /// the scan, counted once for each entry.
    pub rows_reused: u64,
    /// Entries of this table the store holds now (eviction removes them;
    /// retirement only puts them first in line for it).
    pub resident_entries: u64,
}

#[derive(Default)]
struct Counters {
    scan_fills: AtomicUsize,
    scans_observed: AtomicU64,
    conjuncts_admitted: AtomicU64,
    hits: AtomicU64,
    fills: AtomicU64,
    fills_declined: AtomicU64,
    fills_skipped_empty: AtomicU64,
    files_decided: AtomicU64,
    inserts: AtomicU64,
    write_fills: AtomicU64,
    rows_evaluated: AtomicU64,
    rows_reused: AtomicU64,
}

/// A file's evaluation: its positions as [`stored`] returns them.
type Fill = Shared<BoxFuture<'static, Option<(Arc<RoaringTreemap>, usize)>>>;

/// A table's unfinished fills, each with the order it started in.
#[derive(Default)]
struct Fills {
    started: u64,
    running: HashMap<EntryKey, (u64, Fill)>,
}

impl Fills {
    fn insert(&mut self, key: EntryKey, fill: Fill) {
        self.started += 1;
        self.running.insert(key, (self.started, fill));
    }

    /// Removes the fills no caller awaits whose keys `pick` selects.
    fn remove_parked(&mut self, pick: impl Fn(&EntryKey) -> bool) -> Vec<Fill> {
        let keys: Vec<EntryKey> = self
            .running
            .iter()
            .filter(|(key, (_, fill))| parked(fill) && pick(key))
            .map(|(key, _)| key.clone())
            .collect();
        keys.iter()
            .filter_map(|key| self.running.remove(key))
            .map(|(_, fill)| fill)
            .collect()
    }

    /// Removes the oldest fills no caller awaits beyond [`MAX_PARKED_FILLS`].
    fn trim_parked(&mut self) -> Vec<Fill> {
        let mut parked: Vec<(u64, EntryKey)> = self
            .running
            .iter()
            .filter(|(_, (_, fill))| parked(fill))
            .map(|(key, (started, _))| (*started, key.clone()))
            .collect();
        let excess = parked.len().saturating_sub(MAX_PARKED_FILLS);
        if excess == 0 {
            return Vec::new();
        }
        parked.select_nth_unstable_by_key(excess - 1, |(started, _)| *started);
        parked[..excess]
            .iter()
            .filter_map(|(_, key)| self.running.remove(key))
            .map(|(_, fill)| fill)
            .collect()
    }
}

/// Whether no caller awaits `fill`: only its table's map holds it.
fn parked(fill: &Fill) -> bool {
    fill.strong_count() == Some(1)
}

/// A partitioned dataset shares one cache across its children. Weak references
/// let the cache and its entries go when the dataset closes.
static CACHES: Mutex<Vec<(String, Weak<PredicateCache>)>> = Mutex::new(Vec::new());

/// One reading per dataset, collected independently by each instrument.
#[derive(Clone, Copy)]
pub enum PredicateCacheMetric {
    /// Cached entries that decided a conjunct when a file was opened.
    Hits,
    /// Input rows answered by partial entries.
    RowsReused,
    /// Input rows newly evaluated for cached predicates.
    RowsEvaluated,
    /// Entries the cache holds now.
    ResidentEntries,
}

impl PredicateCacheMetric {
    /// The newest live cache answers while a replaced dataset is still open.
    pub fn readings(self) -> impl Iterator<Item = (String, u64)> {
        let caches: std::collections::BTreeMap<_, _> = CACHES
            .lock()
            .iter()
            .filter_map(|(name, cache)| Some((name.clone(), cache.upgrade()?)))
            .collect();
        caches.into_iter().map(move |(dataset, cache)| {
            let value = match self {
                Self::Hits => cache.counters.hits.load(Ordering::Relaxed),
                Self::RowsReused => cache.counters.rows_reused.load(Ordering::Relaxed),
                Self::RowsEvaluated => cache.counters.rows_evaluated.load(Ordering::Relaxed),
                Self::ResidentEntries => cache.resident_entries(),
            };
            (dataset, value)
        })
    }
}

/// One table's predicate cache: its admission state and in-flight fills, and
/// its entries in the process-wide store.
pub(crate) struct PredicateCache {
    id: u64,
    store: &'static Mutex<Store<EntryKey, CachedRows>>,
    seen: Mutex<SeenConjuncts>,
    /// Only control tables in the integration suite request eager fills.
    eager: OnceLock<()>,
    /// Fills not finished yet, each published and removed by the first of its
    /// callers to see it finish. One whose callers all left stays here, so the
    /// next caller resumes it rather than evaluating the file again, until its
    /// file is retired, its conjunct forgotten, a new fill finds
    /// [`MAX_PARKED_FILLS`] newer ones, or the table dropped.
    fills: Mutex<Fills>,
    counters: Counters,
}

impl fmt::Debug for PredicateCache {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PredicateCache")
            .field("id", &self.id)
            .finish_non_exhaustive()
    }
}

impl Default for PredicateCache {
    fn default() -> Self {
        Self {
            id: NEXT_CACHE_ID.fetch_add(1, Ordering::Relaxed),
            store: &STORE,
            seen: Mutex::default(),
            eager: OnceLock::new(),
            fills: Mutex::default(),
            counters: Counters::default(),
        }
    }
}

impl Drop for PredicateCache {
    fn drop(&mut self) {
        self.drop_entries();
    }
}

impl PredicateCache {
    pub(crate) fn for_dataset(dataset: &str) -> Arc<Self> {
        let cache = Arc::new(Self::default());
        let mut caches = CACHES.lock();
        caches.retain(|(_, cache)| cache.strong_count() > 0);
        caches.push((dataset.to_owned(), Arc::downgrade(&cache)));
        cache
    }

    pub(crate) fn use_eager_fills_for_test(&self) {
        self.eager.get_or_init(|| ());
    }

    /// Makes the entries of files Cayenne retired the first to be evicted.
    ///
    /// They are not dropped, because a retired path need not be the file's
    /// last name. A subset compaction hard-links the files it leaves unchanged
    /// into the new snapshot's directory, so the sweep that later unlinks the
    /// old directory retires names the live snapshot still reads; an entry
    /// describes the file's bytes, which never change, so it stays exact.
    /// Dropping it made the first scan after each sweep evaluate every
    /// unchanged file again. A demoted entry a later scan uses is moved back by
    /// that use; one no scan uses again goes before any other.
    ///
    /// A fill of a retired file that no caller awaits is dropped: no scan may
    /// open that name again to resume it.
    pub(crate) fn retire<'a>(&self, paths: impl IntoIterator<Item = &'a Path>) {
        let names: HashSet<&str> = paths.into_iter().map(file_name).collect();
        if names.is_empty() {
            return;
        }
        self.store.lock().demote_files(self.id, &names);
        let abandoned = self
            .fills
            .lock()
            .remove_parked(|key| names.contains(key.name.as_ref()));
        // Dropping an unfinished evaluation can take longer than the lock
        // should be held.
        drop(abandoned);
    }

    /// Every entry of this table: file path, file size, conjunct (its id once
    /// forgotten), positions. For checks that compare how entries were filled.
    pub(crate) fn entries(&self) -> Vec<(String, u64, String, Vec<u64>)> {
        let conjuncts: HashMap<u64, String> = self
            .seen
            .lock()
            .seen
            .iter()
            .map(|(key, seen)| (seen.id, key.conjunct.to_string()))
            .collect();
        let mut entries: Vec<(String, u64, String, Vec<u64>)> = self
            .store
            .lock()
            .table_entries(self.id)
            .map(|(key, positions)| {
                (
                    key.name.to_string(),
                    key.size,
                    conjuncts
                        .get(&key.conjunct)
                        .cloned()
                        .unwrap_or_else(|| format!("forgotten conjunct {}", key.conjunct)),
                    positions.matches.iter().collect(),
                )
            })
            .collect();
        entries.sort();
        entries
    }

    /// Fills of this table that have not finished.
    pub(crate) fn pending_fills(&self) -> usize {
        self.fills.lock().running.len() + self.counters.scan_fills.load(Ordering::Acquire)
    }

    /// Handles callers hold on this table's unfinished fills of the file
    /// `name`: two for each caller awaiting one.
    pub(crate) fn fill_waiters(&self, name: &str) -> usize {
        self.fills
            .lock()
            .running
            .iter()
            .filter(|(key, _)| &*key.name == name)
            .map(|(_, (_, fill))| fill.strong_count().map_or(0, |handles| handles - 1))
            .sum()
    }

    /// Drops every entry of this table, keeping what it has admitted.
    pub(crate) fn drop_entries(&self) {
        // Freed once the lock is released.
        let entries = self.store.lock().drop_table(self.id);
        drop(entries);
    }

    fn resident_entries(&self) -> u64 {
        self.store.lock().table_keys(self.id).count() as u64
    }

    pub(crate) fn counters(&self) -> PredicateCacheCounters {
        let load = |counter: &AtomicU64| counter.load(Ordering::Relaxed);
        PredicateCacheCounters {
            resident_entries: self.resident_entries(),
            scans_observed: load(&self.counters.scans_observed),
            conjuncts_admitted: load(&self.counters.conjuncts_admitted),
            hits: load(&self.counters.hits),
            fills: load(&self.counters.fills),
            fills_declined: load(&self.counters.fills_declined),
            fills_skipped_empty: load(&self.counters.fills_skipped_empty),
            files_decided: load(&self.counters.files_decided),
            inserts: load(&self.counters.inserts),
            write_fills: load(&self.counters.write_fills),
            rows_evaluated: load(&self.counters.rows_evaluated),
            rows_reused: load(&self.counters.rows_reused),
        }
    }

    /// Records one scan whose predicate is `predicate` over `file_schema`, and
    /// returns the conjuncts of it that are admitted.
    fn observe_scan(
        &self,
        predicate: Option<&PhysicalExprRef>,
        file_schema: &Arc<Schema>,
    ) -> Vec<AdmittedConjunct> {
        let Some(predicate) = predicate else {
            return Vec::new();
        };
        let mut candidates: Vec<(&PhysicalExprRef, Vec<Arc<ConjunctKey>>)> = Vec::new();
        for conjunct in split_conjunction(predicate) {
            if candidates.iter().any(|(seen, _)| *seen == conjunct) {
                continue;
            }
            if let Some(branches) = cacheable_branches(conjunct, file_schema) {
                candidates.push((conjunct, branches));
            }
        }
        if candidates.is_empty() {
            return Vec::new();
        }
        self.counters.scans_observed.fetch_add(1, Ordering::Relaxed);
        let mut forgotten: Vec<u64> = Vec::new();
        // One scan is one use of a key, however many of its conjuncts hold it.
        let mut ids: HashMap<&Arc<ConjunctKey>, Option<u64>> = HashMap::new();
        {
            let mut seen = self.seen.lock();
            for key in candidates.iter().flat_map(|(_, branches)| branches) {
                ids.entry(key).or_insert_with(|| {
                    let (scans, id, gone) = seen.record(key, file_schema);
                    forgotten.extend(gone);
                    (scans >= ADMIT_AFTER_SCANS).then_some(id)
                });
            }
        }
        if !forgotten.is_empty() {
            // No caller asks for a forgotten conjunct until it is admitted again.
            let abandoned = self
                .fills
                .lock()
                .remove_parked(|key| forgotten.contains(&key.conjunct));
            drop(abandoned);
        }
        self.counters
            .conjuncts_admitted
            .fetch_add(ids.values().flatten().count() as u64, Ordering::Relaxed);
        candidates
            .iter()
            .map(|(conjunct, branches)| AdmittedConjunct {
                conjunct: Arc::clone(conjunct),
                branches: branches
                    .iter()
                    .map(|key| Branch {
                        expr: Arc::clone(&key.conjunct),
                        columns: key.columns.clone(),
                        id: ids.get(key).copied().flatten(),
                    })
                    .collect(),
            })
            .filter(|conjunct| conjunct.branches.iter().any(|branch| branch.id.is_some()))
            .collect()
    }

    /// The key of the entry for the conjunct or branch tracked under `id` in
    /// the file named `name` of `size` bytes.
    fn entry_key(&self, name: &Arc<str>, size: u64, id: u64) -> EntryKey {
        EntryKey {
            cache: self.id,
            name: Arc::clone(name),
            size,
            conjunct: id,
        }
    }

    /// The rows of `file` where `conjunct` is TRUE, when a complete answer for
    /// each of its branches is cached. Only that can remove the conjunct from
    /// the scan. Otherwise let the ordinary filter reuse and extend the rows
    /// each branch covers.
    fn observe_file(
        self: &Arc<Self>,
        file: &PartitionedFile,
        name: &Arc<str>,
        conjunct: &AdmittedConjunct,
    ) -> Option<Arc<RoaringTreemap>> {
        // A branch not admitted yet has no entry, and keeps none.
        let entries: Vec<Option<(EntryKey, Option<CachedRows>)>> = {
            let mut store = self.store.lock();
            conjunct
                .branches
                .iter()
                .map(|branch| {
                    let key = self.entry_key(name, file.object_meta.size, branch.id?);
                    let rows = store.get(&key);
                    Some((key, rows))
                })
                .collect()
        };
        let complete: Option<Vec<&Arc<RoaringTreemap>>> = entries
            .iter()
            .map(|entry| match entry {
                Some((_, Some(rows))) if rows.is_complete() => Some(&rows.matches),
                _ => None,
            })
            .collect();
        if let Some(branches) = complete {
            self.counters
                .hits
                .fetch_add(branches.len() as u64, Ordering::Relaxed);
            return union(&branches);
        }
        let terms = conjunct
            .branches
            .iter()
            .zip(entries)
            .map(|(branch, entry)| {
                let Some((key, rows)) = entry else {
                    return CachedTerm {
                        term: Arc::clone(&branch.expr),
                        known: None,
                        record: None,
                    };
                };
                self.counters.scan_fills.fetch_add(1, Ordering::Relaxed);
                let accumulator = ScanFill {
                    cache: Arc::clone(self),
                    key,
                    pending: Mutex::default(),
                };
                CachedTerm {
                    term: Arc::clone(&branch.expr),
                    known: rows.map(|rows| KnownRows {
                        covered: rows.covered,
                        matches: rows.matches,
                    }),
                    record: Some(Arc::new(move |row_count, reused, covered, matches| {
                        let counters = &accumulator.cache.counters;
                        if reused != 0 {
                            counters.rows_reused.fetch_add(reused, Ordering::Relaxed);
                        }
                        if !covered.is_empty() {
                            counters
                                .rows_evaluated
                                .fetch_add(covered.len(), Ordering::Relaxed);
                            accumulator.add(row_count, covered, matches);
                        }
                    })),
                }
            })
            .collect();
        VortexAccessPlan::cache_conjunct(file, &conjunct.conjunct, terms);
        None
    }

    /// The cached positions under `key`, if the store holds them.
    fn cached(&self, key: &EntryKey) -> Option<Arc<RoaringTreemap>> {
        let positions = self
            .store
            .lock()
            .get(key)
            .and_then(CachedRows::into_complete);
        if positions.is_some() {
            self.counters.hits.fetch_add(1, Ordering::Relaxed);
        }
        positions
    }

    /// The positions of `file` where `conjunct` is TRUE, for a file open that
    /// [`Self::cached`] did not answer under `key`: one evaluation of the whole
    /// file shared by every split and query that asks while it runs, and
    /// resumed by the next one to ask if they all leave first. `None` when the
    /// conjunct cannot be evaluated in the scan; the file is then read with the
    /// conjunct in its filter.
    async fn fill(
        &self,
        key: EntryKey,
        file: &PartitionedFile,
        conjunct: &PhysicalExprRef,
        evaluator: &Arc<dyn VortexConjunctEvaluator>,
    ) -> Option<Arc<RoaringTreemap>> {
        let (shared, abandoned) = {
            let mut in_flight = self.fills.lock();
            if let Some((_, running)) = in_flight.running.get(&key) {
                (running.clone(), Vec::new())
            } else if let Some(positions) = self
                .store
                .lock()
                .get(&key)
                .and_then(CachedRows::into_complete)
            {
                // Published between the caller's lookup and taking the lock.
                self.counters.hits.fetch_add(1, Ordering::Relaxed);
                return Some(positions);
            } else {
                let evaluator = Arc::clone(evaluator);
                let conjunct = Arc::clone(conjunct);
                let location = file.object_meta.location.clone();
                let evaluation = async move {
                    match evaluator.true_positions(&conjunct).await {
                        Ok(positions) => positions.as_ref().map(stored),
                        Err(error) => {
                            tracing::debug!(
                                file = %location,
                                conjunct = %conjunct,
                                %error,
                                "Predicate cache could not evaluate a conjunct over a file; the file is read with the conjunct in its filter"
                            );
                            None
                        }
                    }
                }
                .boxed()
                .shared();
                in_flight.insert(key.clone(), evaluation.clone());
                self.counters.fills.fetch_add(1, Ordering::Relaxed);
                (evaluation, in_flight.trim_parked())
            }
        };
        drop(abandoned);
        // `shared` is held until the answer is published, so the finished fill
        // never looks abandoned to another caller's trim in between.
        let evaluated = shared.clone().await;
        // The first waiter to finish publishes the answer and retires the fill,
        // in that order and under the fills lock, so no caller can find neither
        // the entry nor the fill and evaluate the file again. A fill started
        // after this one finished is left alone.
        {
            let mut in_flight = self.fills.lock();
            if in_flight
                .running
                .get(&key)
                .is_some_and(|(_, current)| current.ptr_eq(&shared))
            {
                match &evaluated {
                    Some((positions, bytes)) => {
                        if self.store.lock().insert(
                            key.clone(),
                            CachedRows::complete(Arc::clone(positions)),
                            *bytes,
                        ) {
                            self.counters.inserts.fetch_add(1, Ordering::Relaxed);
                        }
                    }
                    None => {
                        self.counters.fills_declined.fetch_add(1, Ordering::Relaxed);
                    }
                }
                in_flight.running.remove(&key);
            }
        }
        evaluated.map(|(positions, _)| positions)
    }
}

impl PredicateCache {
    /// An observer that evaluates this table's admitted conjuncts on the
    /// batches a write emits and keeps each finished file's positions, or
    /// `None` when no conjunct is admitted.
    ///
    /// Steady-state queries under ingest then find every new file, and every
    /// file compaction writes, already answered.
    pub(crate) fn write_observer(self: &Arc<Self>) -> Option<Arc<dyn VortexWriteObserver>> {
        self.eager.get()?;
        let conjuncts: Vec<WriteConjunct> = self.seen.lock().for_writes();
        (!conjuncts.is_empty()).then(|| {
            Arc::new(PredicateCacheWriteObserver {
                cache: Arc::clone(self),
                conjuncts,
                files: Mutex::default(),
            }) as Arc<dyn VortexWriteObserver>
        })
    }
}

struct WriteConjunct {
    /// The id the table tracks the conjunct under.
    id: u64,
    conjunct: PhysicalExprRef,
    /// The schema the conjunct's columns index into.
    schema: Arc<Schema>,
}

/// Evaluates admitted conjuncts on the batches of one write.
struct PredicateCacheWriteObserver {
    cache: Arc<PredicateCache>,
    conjuncts: Vec<WriteConjunct>,
    /// Per file being written, each conjunct's TRUE positions so far, or `None`
    /// once evaluating it on one of the file's batches failed.
    files: Mutex<HashMap<Path, Vec<Option<RoaringTreemap>>>>,
}

impl fmt::Debug for PredicateCacheWriteObserver {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PredicateCacheWriteObserver")
            .field("conjuncts", &self.conjuncts.len())
            .finish_non_exhaustive()
    }
}

impl PredicateCacheWriteObserver {
    /// The rows of `batch` for which `conjunct` is TRUE (FALSE and NULL
    /// excluded), with `conjunct` rewritten from the schema it was planned
    /// against to the batch's, the way a scan's adapter rewrites it for a file.
    fn true_rows(
        conjunct: &WriteConjunct,
        batch: &RecordBatch,
    ) -> datafusion_common::Result<Vec<usize>> {
        let adapter = DefaultPhysicalExprAdapterFactory
            .create(Arc::clone(&conjunct.schema), batch.schema())?;
        let expr = adapter.rewrite(Arc::clone(&conjunct.conjunct))?;
        let values = expr.evaluate(batch)?.into_array(batch.num_rows())?;
        let values = values
            .as_any()
            .downcast_ref::<BooleanArray>()
            .ok_or_else(|| {
                datafusion_common::DataFusionError::Internal(format!(
                    "predicate {} did not evaluate to booleans",
                    conjunct.conjunct
                ))
            })?;
        let truth = match values.nulls() {
            Some(nulls) => values.values() & nulls.inner(),
            None => values.values().clone(),
        };
        Ok(truth.set_indices().collect())
    }
}

impl VortexWriteObserver for PredicateCacheWriteObserver {
    fn batch_written(&self, file_path: &Path, first_row_position: u64, batch: &RecordBatch) {
        let rows: Vec<Option<Vec<usize>>> = self
            .conjuncts
            .iter()
            .map(|conjunct| match Self::true_rows(conjunct, batch) {
                Ok(rows) => Some(rows),
                Err(error) => {
                    tracing::debug!(
                        file = %file_path,
                        conjunct = %conjunct.conjunct,
                        %error,
                        "Predicate cache could not evaluate a conjunct on a written batch; a scan evaluates the file instead"
                    );
                    None
                }
            })
            .collect();
        let mut files = self.files.lock();
        let positions = files
            .entry(file_path.clone())
            .or_insert_with(|| vec![Some(RoaringTreemap::new()); self.conjuncts.len()]);
        for (slot, rows) in positions.iter_mut().zip(rows) {
            match (slot.as_mut(), rows) {
                (Some(bitmap), Some(rows)) => {
                    let positions = rows.iter().map(|row| first_row_position + *row as u64);
                    // A file's batches arrive in order, so their positions extend
                    // the set at its end; anything else is inserted one by one.
                    if bitmap.append(positions.clone()).is_err() {
                        for position in positions {
                            bitmap.insert(position);
                        }
                    }
                }
                _ => *slot = None,
            }
        }
    }

    fn file_written(
        &self,
        file_path: &Path,
        size: u64,
        _footer: &vortex::file::Footer,
        _partition: Option<&[datafusion::scalar::ScalarValue]>,
        _digest: Option<u128>,
        _e_tag: Option<&str>,
    ) {
        let Some(positions) = self.files.lock().remove(file_path) else {
            return;
        };
        let name: Arc<str> = Arc::from(file_name(file_path));
        let entries: Vec<(EntryKey, (Arc<RoaringTreemap>, usize))> = self
            .conjuncts
            .iter()
            .zip(positions)
            .filter_map(|(conjunct, positions)| {
                let key = EntryKey {
                    cache: self.cache.id,
                    name: Arc::clone(&name),
                    size,
                    conjunct: conjunct.id,
                };
                Some((key, stored(&positions?)))
            })
            .collect();
        let mut store = self.cache.store.lock();
        for (key, (positions, bytes)) in entries {
            if store.insert(key, CachedRows::complete(positions), bytes) {
                self.cache.counters.inserts.fetch_add(1, Ordering::Relaxed);
                self.cache
                    .counters
                    .write_fills
                    .fetch_add(1, Ordering::Relaxed);
            }
        }
    }
}

/// A conjunct a scan may answer from the cache.
#[derive(Clone)]
struct AdmittedConjunct {
    /// The scan's own conjunct, which it evaluates and marks decided.
    conjunct: PhysicalExprRef,
    /// The branches of a conjunct that is an `OR`, or else the conjunct alone:
    /// it is TRUE where any of them is. At least one is admitted.
    branches: Vec<Branch>,
}

#[derive(Clone)]
struct Branch {
    expr: PhysicalExprRef,
    columns: Vec<FieldRef>,
    /// The id the table tracks the branch under, once it is admitted.
    id: Option<u64>,
}

/// The predicate cache's view of one table scan: whether the scan's
/// conjuncts are admitted is decided once, on the first file the scan opens,
/// and shared by every branch of the scan (the main snapshot and its protected
/// snapshots), so one query counts as one use.
pub(crate) struct PredicateCacheScan {
    cache: Arc<PredicateCache>,
    admitted: OnceLock<Arc<[AdmittedConjunct]>>,
}

impl PredicateCacheScan {
    /// A scan view for a query whose filters are `filters`, or `None` when no
    /// filter can hold a conjunct worth caching, so the scan registers nothing.
    pub(crate) fn for_filters(cache: &Arc<PredicateCache>, filters: &[Expr]) -> Option<Arc<Self>> {
        filters.iter().any(may_hold_cacheable_conjunct).then(|| {
            Arc::new(Self {
                cache: Arc::clone(cache),
                admitted: OnceLock::new(),
            })
        })
    }

    /// The runtime access plan provider for one file branch of the scan, whose
    /// files have `file_schema`.
    pub(crate) fn provider(
        self: &Arc<Self>,
        file_schema: Arc<Schema>,
    ) -> Arc<dyn VortexRuntimeAccessPlanProvider> {
        Arc::new(PredicateCacheAccessPlanProvider {
            scan: Arc::clone(self),
            file_schema,
        })
    }
}

/// Answers a file's admitted conjuncts from the cache, as a row selection that
/// decides them.
struct PredicateCacheAccessPlanProvider {
    scan: Arc<PredicateCacheScan>,
    file_schema: Arc<Schema>,
}

impl fmt::Debug for PredicateCacheAccessPlanProvider {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PredicateCacheAccessPlanProvider")
            .finish_non_exhaustive()
    }
}

#[async_trait]
impl VortexRuntimeAccessPlanProvider for PredicateCacheAccessPlanProvider {
    async fn runtime_access_plan_for_file(
        &self,
        file: &PartitionedFile,
        predicate: Option<&PhysicalExprRef>,
        evaluator: &Arc<dyn VortexConjunctEvaluator>,
    ) -> Option<Arc<VortexAccessPlan>> {
        let predicate = predicate?;
        let admitted = self.scan.admitted.get_or_init(|| {
            self.scan
                .cache
                .observe_scan(Some(predicate), &self.file_schema)
                .into()
        });
        if admitted.is_empty() {
            return None;
        }
        let conjuncts = split_conjunction(predicate);
        let cache = &self.scan.cache;
        let name: Arc<str> = Arc::from(file_name(&file.object_meta.location));
        let mut selection: Option<RoaringTreemap> = None;
        let mut decided = Vec::with_capacity(admitted.len());
        let eager = cache.eager.get().is_some();
        let mut missed = Vec::new();
        for conjunct in admitted.iter() {
            // Admission is shared across branches; a selection is sound only
            // for a top-level conjunct this branch has with the same schema.
            let mut columns = conjunct.branches.iter().flat_map(|branch| &branch.columns);
            if !conjuncts.contains(&&conjunct.conjunct)
                || !columns.all(|field| {
                    self.file_schema
                        .field_with_name(field.name())
                        .is_ok_and(|current| current == field.as_ref())
                })
            {
                continue;
            }
            let positions = if eager {
                // An eager fill evaluates a file for one expression, so an `OR`
                // stays in the filter.
                let [Branch { id: Some(id), .. }] = conjunct.branches.as_slice() else {
                    continue;
                };
                let key = cache.entry_key(&name, file.object_meta.size, *id);
                let Some(positions) = cache.cached(&key) else {
                    missed.push((key, &conjunct.conjunct));
                    continue;
                };
                positions
            } else {
                let Some(positions) = cache.observe_file(file, &name, conjunct) else {
                    continue;
                };
                positions
            };
            selection = Some(intersect(selection.take(), &positions));
            decided.push(Arc::clone(&conjunct.conjunct));
            if !eager && selection.as_ref().is_some_and(RoaringTreemap::is_empty) {
                break;
            }
        }
        let mut missed = missed.into_iter();
        while let Some((key, conjunct)) = missed.next() {
            if selection.as_ref().is_some_and(RoaringTreemap::is_empty) {
                cache
                    .counters
                    .fills_skipped_empty
                    .fetch_add(1 + missed.len() as u64, Ordering::Relaxed);
                break;
            }
            let Some(positions) = cache.fill(key, file, conjunct, evaluator).await else {
                continue;
            };
            selection = Some(intersect(selection.take(), &positions));
            decided.push(Arc::clone(conjunct));
        }
        let selection = selection?;
        cache.counters.files_decided.fetch_add(1, Ordering::Relaxed);
        Some(Arc::new(
            VortexAccessPlan::default()
                .with_selection(Selection::IncludeRoaring(selection))
                .with_decided_conjuncts(decided),
        ))
    }
}

/// The rows of `selection`, or every row when there is none yet, that are in
/// `positions`.
fn intersect(selection: Option<RoaringTreemap>, positions: &RoaringTreemap) -> RoaringTreemap {
    match selection {
        None => positions.clone(),
        Some(selection) => selection & positions,
    }
}

/// The rows in any of `branches`, or `None` when there are none.
fn union(branches: &[&Arc<RoaringTreemap>]) -> Option<Arc<RoaringTreemap>> {
    let (first, rest) = branches.split_first()?;
    if rest.is_empty() {
        return Some(Arc::clone(first));
    }
    let mut rows = first.as_ref().clone();
    for branch in rest {
        rows |= branch.as_ref();
    }
    Some(Arc::new(rows))
}

/// Runs several runtime access plan providers over the same file and reads
/// only the rows every plan reads.
#[derive(Debug)]
pub(crate) struct IntersectedRuntimeAccessPlans {
    providers: Vec<Arc<dyn VortexRuntimeAccessPlanProvider>>,
}

impl IntersectedRuntimeAccessPlans {
    /// One provider over all of `providers`, or `None` when there are none.
    pub(crate) fn combine(
        providers: impl IntoIterator<Item = Arc<dyn VortexRuntimeAccessPlanProvider>>,
    ) -> Option<Arc<dyn VortexRuntimeAccessPlanProvider>> {
        let mut providers: Vec<_> = providers.into_iter().collect();
        match providers.len() {
            0 => None,
            1 => providers.pop(),
            _ => Some(Arc::new(Self { providers })),
        }
    }
}

#[async_trait]
impl VortexRuntimeAccessPlanProvider for IntersectedRuntimeAccessPlans {
    async fn runtime_access_plan_for_file(
        &self,
        file: &PartitionedFile,
        predicate: Option<&PhysicalExprRef>,
        evaluator: &Arc<dyn VortexConjunctEvaluator>,
    ) -> Option<Arc<VortexAccessPlan>> {
        let mut combined: Option<Arc<VortexAccessPlan>> = None;
        for provider in &self.providers {
            // A file an earlier provider proved empty is not evaluated further.
            if combined.as_deref().is_some_and(VortexAccessPlan::is_empty) {
                break;
            }
            let Some(plan) = provider
                .runtime_access_plan_for_file(file, predicate, evaluator)
                .await
            else {
                continue;
            };
            combined = Some(match combined {
                None => plan,
                Some(combined) => Arc::new(combined.intersect(&plan)),
            });
        }
        combined
    }
}

/// Whether a scan filter may hold a conjunct [`cacheable_columns`] accepts: a
/// cheap check on the logical filters that keeps every other scan free of the
/// provider.
fn may_hold_cacheable_conjunct(filter: &Expr) -> bool {
    use datafusion::common::tree_node::TreeNode;
    filter
        .exists(|expr| {
            Ok(match expr {
                Expr::Like(_) | Expr::SimilarTo(_) => true,
                Expr::BinaryExpr(binary) => matches!(
                    binary.op,
                    Operator::RegexMatch
                        | Operator::RegexIMatch
                        | Operator::RegexNotMatch
                        | Operator::RegexNotIMatch
                ),
                Expr::ScalarFunction(function) => is_json_get(function.name()),
                _ => false,
            })
        })
        .unwrap_or(false)
}

fn is_json_get(name: &str) -> bool {
    name.starts_with("json_get")
}

/// The keys `conjunct` is cached under: its branches when it is an `OR` with
/// at most [`MAX_BRANCHES`], or else itself. `None` unless each is worth caching.
fn cacheable_branches(
    conjunct: &PhysicalExprRef,
    file_schema: &Schema,
) -> Option<Vec<Arc<ConjunctKey>>> {
    let branches = split_disjunction(conjunct);
    if branches.len() > MAX_BRANCHES {
        return None;
    }
    branches
        .into_iter()
        .map(|branch| {
            Some(Arc::new(ConjunctKey {
                conjunct: Arc::clone(branch),
                columns: cacheable_columns(branch, file_schema)?,
            }))
        })
        .collect()
}

/// The columns `conjunct` reads, when it is worth caching: deterministic,
/// reading only columns of `file_schema` (the files' own columns, never a
/// partition column), and expensive to evaluate. `None` otherwise.
pub(crate) fn cacheable_columns(
    conjunct: &PhysicalExprRef,
    file_schema: &Schema,
) -> Option<Vec<FieldRef>> {
    if !is_expensive(conjunct) || !is_deterministic(conjunct) {
        return None;
    }
    let mut columns: Vec<FieldRef> = Vec::new();
    let mut readable = true;
    visit(conjunct, &mut |expr| {
        if let Some(column) = expr.downcast_ref::<Column>() {
            match file_schema.field_with_name(column.name()) {
                Ok(field) => {
                    let field = Arc::new(field.clone());
                    if !columns.contains(&field) {
                        columns.push(field);
                    }
                }
                Err(_) => readable = false,
            }
        }
    });
    (readable && !columns.is_empty()).then_some(columns)
}

fn visit(expr: &PhysicalExprRef, f: &mut impl FnMut(&PhysicalExprRef)) {
    f(expr);
    for child in expr.children() {
        visit(child, f);
    }
}

/// Whether every node of `expr` is an expression kind whose value depends only
/// on its inputs: dynamic filters, functions that are not immutable, and any
/// kind not listed here are refused.
pub(crate) fn is_deterministic(expr: &PhysicalExprRef) -> bool {
    let mut deterministic = true;
    visit(expr, &mut |node| {
        let known = node.is::<Column>()
            || node.is::<Literal>()
            || node.is::<LikeExpr>()
            || node.is::<BinaryExpr>()
            || node.is::<NotExpr>()
            || node.is::<IsNullExpr>()
            || node.is::<IsNotNullExpr>()
            || node.is::<CastExpr>()
            || node.is::<TryCastExpr>()
            || node.is::<InListExpr>()
            || node.is::<CaseExpr>()
            || node.is::<NegativeExpr>()
            || node
                .downcast_ref::<ScalarFunctionExpr>()
                .is_some_and(|function| {
                    function.fun().signature().volatility == Volatility::Immutable
                });
        if !known || node.is::<DynamicFilterPhysicalExpr>() || node.is_volatile_node() {
            deterministic = false;
        }
    });
    deterministic
}

/// Whether evaluating `conjunct` costs more than a row selection saves.
fn is_expensive(conjunct: &PhysicalExprRef) -> bool {
    if let Some(like) = conjunct.downcast_ref::<LikeExpr>() {
        return like
            .pattern()
            .downcast_ref::<Literal>()
            .and_then(|literal| string_value(literal.value()))
            .is_some_and(has_leading_or_inner_wildcard);
    }
    if let Some(binary) = conjunct.downcast_ref::<BinaryExpr>() {
        if matches!(
            binary.op(),
            Operator::RegexMatch
                | Operator::RegexIMatch
                | Operator::RegexNotMatch
                | Operator::RegexNotIMatch
        ) {
            return binary.right().is::<Literal>();
        }
        if matches!(binary.op(), Operator::And | Operator::Or) {
            return false;
        }
    }
    let mut over_json = false;
    visit(conjunct, &mut |node| {
        if node
            .downcast_ref::<ScalarFunctionExpr>()
            .is_some_and(|function| is_json_get(function.name()))
        {
            over_json = true;
        }
    });
    over_json
}

fn string_value(value: &ScalarValue) -> Option<&str> {
    match value {
        ScalarValue::Utf8(Some(value))
        | ScalarValue::LargeUtf8(Some(value))
        | ScalarValue::Utf8View(Some(value)) => Some(value.as_str()),
        ScalarValue::Dictionary(_, value) => string_value(value),
        _ => None,
    }
}

/// Whether a `LIKE` pattern has a wildcard anywhere but a trailing run of `%`.
///
/// A pattern without one is an equality, and one that only ends in `%` is a
/// prefix match: both are cheap and zone maps can prune them. A backslash
/// escapes the character after it, as in `DataFusion`'s `LIKE`.
fn has_leading_or_inner_wildcard(pattern: &str) -> bool {
    let mut wildcards: Vec<char> = Vec::new();
    let mut literal_after_wildcard = false;
    let mut chars = pattern.chars();
    while let Some(c) = chars.next() {
        match c {
            '\\' => {
                chars.next();
                literal_after_wildcard |= !wildcards.is_empty();
            }
            '%' | '_' => wildcards.push(c),
            _ => literal_after_wildcard |= !wildcards.is_empty(),
        }
    }
    if wildcards.is_empty() {
        return false;
    }
    let prefix_only = !literal_after_wildcard && wildcards.iter().all(|c| *c == '%');
    !prefix_only
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use arrow_schema::{DataType, Field};
    use datafusion::logical_expr::{col, lit};
    use datafusion::physical_expr::planner::logical2physical;
    use datafusion_common::Result as DFResult;

    /// An evaluator that never answers, for providers whose plans do not
    /// depend on one.
    pub(crate) fn no_evaluator() -> Arc<dyn VortexConjunctEvaluator> {
        struct NoEvaluator;
        #[async_trait]
        impl VortexConjunctEvaluator for NoEvaluator {
            async fn true_positions(
                &self,
                _conjunct: &PhysicalExprRef,
            ) -> DFResult<Option<RoaringTreemap>> {
                Ok(None)
            }
        }
        Arc::new(NoEvaluator)
    }

    fn schema() -> Schema {
        Schema::new(vec![
            Field::new("body", DataType::Utf8, true),
            Field::new("ts", DataType::Int64, true),
            Field::new("sev", DataType::Utf8, true),
        ])
    }

    fn physical(expr: &Expr) -> PhysicalExprRef {
        logical2physical(expr, &schema())
    }

    #[test]
    fn wildcards_that_make_a_like_expensive() {
        for (pattern, expensive) in [
            ("%timeout%", true),
            ("%timeout", true),
            ("time%out", true),
            ("time_out", true),
            ("_imeout", true),
            ("timeout%", false),
            ("timeout%%", false),
            ("timeout", false),
            ("100\\%", false),
            ("\\%x%", false),
            ("a%\\%", true),
            ("", false),
        ] {
            assert_eq!(
                has_leading_or_inner_wildcard(pattern),
                expensive,
                "pattern {pattern:?}"
            );
        }
    }

    #[test]
    fn only_expensive_deterministic_file_conjuncts_are_cacheable() {
        let schema = schema();
        let cacheable = |expr: Expr| cacheable_columns(&physical(&expr), &schema).is_some();
        assert!(cacheable(col("body").like(lit("%timeout%"))));
        assert!(cacheable(col("body").ilike(lit("%TimeOut%"))));
        assert!(cacheable(col("body").not_like(lit("%timeout%"))));
        assert!(!cacheable(col("body").like(lit("timeout%"))));
        assert!(!cacheable(col("ts").gt(lit(5_i64))));
        assert!(!cacheable(col("sev").eq(lit("ERROR"))));
        assert!(
            !cacheable(
                col("body")
                    .like(lit("%timeout%"))
                    .or(col("sev").eq(lit("ERROR")))
            ),
            "a LIKE inside an OR is not a conjunct of its own"
        );
        // A column the files do not store (a partition column) is not readable
        // from a file.
        let other = Schema::new(vec![Field::new("ts", DataType::Int64, true)]);
        assert!(cacheable_columns(&physical(&col("body").like(lit("%x%"))), &other).is_none());
    }

    #[test]
    fn an_or_is_cached_by_at_most_eight_expensive_branches_and_never_under_a_not() {
        let schema = schema();
        let branches = |expr: &Expr| {
            cacheable_branches(&physical(expr), &schema).map(|branches| {
                branches
                    .iter()
                    .map(|key| key.conjunct.to_string())
                    .collect::<Vec<_>>()
            })
        };
        let term = |i| col("body").like(lit(format!("%term{i}%")));
        let eight = (1..8).fold(term(0), |expr, i| expr.or(term(i)));
        let each: Vec<String> = (0..8).map(|i| physical(&term(i)).to_string()).collect();
        assert_eq!(branches(&eight), Some(each));
        assert_eq!(branches(&term(8).or(eight.clone())), None);
        assert_eq!(branches(&Expr::Not(Box::new(eight))), None);
        assert_eq!(
            branches(&term(1).or(term(2).or(col("body").like(lit("prefix%"))))),
            None
        );
        assert_eq!(branches(&term(1).or(term(2).and(term(3)))), None);
    }

    #[test]
    fn the_key_tells_conjuncts_apart_structurally() {
        let schema = schema();
        let key = |expr: Expr| {
            let conjunct = physical(&expr);
            let columns = cacheable_columns(&conjunct, &schema).expect("cacheable");
            ConjunctKey { conjunct, columns }
        };
        assert_eq!(
            key(col("body").like(lit("%a%"))),
            key(col("body").like(lit("%a%")))
        );
        assert_ne!(
            key(col("body").like(lit("%a%"))),
            key(col("body").like(lit("%b%")))
        );
        assert_ne!(
            key(col("body").like(lit("%a%"))),
            key(col("body").not_like(lit("%a%")))
        );
        assert_ne!(
            key(col("body").like(lit("%a%"))),
            key(col("body").ilike(lit("%a%")))
        );
        assert_ne!(
            key(col("body").like(lit("%a%"))),
            key(col("sev").like(lit("%a%")))
        );
    }

    fn entry(cache: u64, path: &str) -> EntryKey {
        EntryKey {
            cache,
            name: Arc::from(path),
            size: 1,
            conjunct: 1,
        }
    }

    fn positions(rows: std::ops::Range<u64>) -> Arc<RoaringTreemap> {
        let mut bitmap = RoaringTreemap::new();
        bitmap.insert_range(rows);
        Arc::new(bitmap)
    }

    #[test]
    fn overlapping_masks_promote_only_after_the_last_gap_closes() {
        let file = entry(1, "a");
        let store = Mutex::new(Store::new(DEFAULT_BUDGET_BYTES));
        let add = |covered: &[u64], matches: &[u64]| {
            assert!(
                record(
                    &store,
                    &file,
                    8,
                    covered.iter().copied().collect(),
                    matches.iter().copied().collect(),
                )
                .is_some()
            );
        };

        add(&[0, 1, 2, 3], &[1, 3]);
        let snapshot = store.lock().get(&file).expect("first scan");
        add(&[1, 2], &[1]);
        let duplicate = store.lock().get(&file).expect("same rows");
        assert!(Arc::ptr_eq(&snapshot.matches, &duplicate.matches));
        add(&[2, 3, 6, 7], &[3, 7]);
        // Eight evaluations but only six distinct rows. Another open still
        // holding the first snapshot must see its original pair of bitmaps.
        let partial = store.lock().get(&file).expect("overlapping scan");
        assert_eq!(
            partial.covered.as_deref(),
            Some(&[0, 1, 2, 3, 6, 7].into_iter().collect())
        );
        assert_eq!(*partial.matches, [1, 3, 7].into_iter().collect());
        assert_eq!(snapshot.covered.as_deref(), Some(&(0..4).collect()));
        assert_eq!(*snapshot.matches, [1, 3].into_iter().collect());
        assert_eq!(store.lock().bytes(), partial.bytes());

        // A scan with no hits also contributes coverage.
        add(&[4, 5], &[]);
        let complete = store.lock().get(&file).expect("all eight covered");
        assert_eq!(complete.covered, None);
        assert_eq!(*complete.matches, [1, 3, 7].into_iter().collect());
        assert_eq!(store.lock().bytes(), complete.bytes());
        assert!(store.lock().bytes() < partial.bytes());
        // A late result from an older open cannot replace the complete answer.
        add(&[0, 1], &[1]);
        let late = store.lock().get(&file).expect("late result");
        assert_eq!(late.covered, None);
        assert_eq!(late.matches, complete.matches);
    }

    #[test]
    fn the_budget_includes_rows_evaluated_even_when_none_matched() {
        let file = entry(1, "sparse");
        let covered: RoaringTreemap = (0..1024).step_by(2).collect();
        let empty = RoaringTreemap::new();
        let bytes = ENTRY_OVERHEAD_BYTES
            + FIRST_CONTAINER_BYTES
            + covered.serialized_size()
            + empty.serialized_size();
        let store = Mutex::new(Store::new(bytes));
        assert_eq!(
            record(&store, &file, 1024, covered.clone(), empty.clone()),
            Some(true)
        );
        assert_eq!(store.lock().bytes(), bytes);
        let too_small = Mutex::new(Store::new(bytes - 1));
        assert_eq!(record(&too_small, &file, 1024, covered, empty), None);
        assert_eq!(too_small.lock().bytes(), 0);
        assert!(too_small.lock().get(&file).is_none());
    }

    #[test]
    fn a_late_partial_fill_keeps_a_retired_file_first_for_eviction() {
        let store = Mutex::new(Store::new(DEFAULT_BUDGET_BYTES));
        let a = entry(1, "a");
        let b = entry(1, "b");
        for key in [&a, &b] {
            assert_eq!(
                record(&store, key, 10, (0..5).collect(), (0..2).collect()),
                Some(true)
            );
        }
        store.lock().demote_files(1, &HashSet::from(["b"]));
        assert_eq!(
            record(&store, &b, 10, (5..10).collect(), (5..7).collect()),
            Some(false)
        );
        let mut store = store.lock();
        assert_eq!(store.eviction_order(), [b.clone(), a.clone()]);
        let one = store.bytes() / 2;
        store.resize(one);
        assert!(store.get(&b).is_none());
        assert!(store.get(&a).is_some());
    }

    #[test]
    fn the_store_evicts_least_recently_used_entries_to_fit_its_budget() {
        let one = entry_bytes(&positions(0..10));
        let mut store = Store::new(2 * one);
        assert!(store.insert(entry(1, "a"), CachedRows::complete(positions(0..10)), one));
        assert!(store.insert(entry(1, "b"), CachedRows::complete(positions(0..10)), one));
        // Touch `a`, so `b` is the least recently used.
        assert!(store.get(&entry(1, "a")).is_some());
        assert!(store.insert(entry(1, "c"), CachedRows::complete(positions(0..10)), one));
        assert!(store.get(&entry(1, "a")).is_some());
        assert!(store.get(&entry(1, "b")).is_none());
        assert!(store.get(&entry(1, "c")).is_some());
        assert_eq!(store.len(), 2);
        assert_eq!(store.bytes(), 2 * one);

        store.resize(one);
        assert!(store.get(&entry(1, "a")).is_none());
        assert!(store.get(&entry(1, "c")).is_some());
        assert_eq!(store.bytes(), one);

        let mut tiny = Store::new(one - 1);
        assert!(
            !tiny.insert(entry(1, "a"), CachedRows::complete(positions(0..10)), one),
            "an entry larger than the budget is not kept"
        );
        assert_eq!(tiny.bytes(), 0);
    }

    #[test]
    fn a_full_store_evicts_retired_entries_before_any_other() {
        let one = entry_bytes(&positions(0..10));
        let mut store = Store::new(2 * one);
        assert!(store.insert(entry(1, "a"), CachedRows::complete(positions(0..10)), one));
        assert!(store.insert(entry(1, "b"), CachedRows::complete(positions(0..10)), one));
        store.demote_files(1, &HashSet::from(["b"]));
        assert!(store.insert(entry(1, "c"), CachedRows::complete(positions(0..10)), one));
        assert!(
            store.get(&entry(1, "b")).is_none(),
            "the demoted entry went first"
        );
        assert!(store.get(&entry(1, "a")).is_some());
        assert!(store.get(&entry(1, "c")).is_some());
        assert_eq!((store.len(), store.bytes()), (2, 2 * one));
    }

    #[test]
    fn retiring_a_path_makes_its_entries_the_first_evicted() {
        // A store of its own, since the test reads the whole store's order.
        let cache = PredicateCache {
            id: NEXT_CACHE_ID.fetch_add(1, Ordering::Relaxed),
            store: Box::leak(Box::new(Mutex::new(Store::new(DEFAULT_BUDGET_BYTES)))),
            seen: Mutex::default(),
            eager: OnceLock::new(),
            fills: Mutex::default(),
            counters: Counters::default(),
        };
        let other_table = cache.id + 1_000_000;
        {
            let mut store = cache.store.lock();
            for name in ["a.vortex", "b.vortex"] {
                assert!(store.insert(
                    entry(cache.id, name),
                    CachedRows::complete(positions(0..4)),
                    1
                ));
            }
            // Another table's file of the same name is not this table's to retire.
            assert!(store.insert(
                entry(other_table, "a.vortex"),
                CachedRows::complete(positions(0..4)),
                1
            ));
            assert!(store.get(&entry(cache.id, "a.vortex")).is_some());
        }
        // A sweep unlinked the file's old name; another directory may still hold it.
        cache.retire([&Path::from("table/snapshot/a.vortex")]);
        let names: Vec<String> = cache.entries().into_iter().map(|entry| entry.0).collect();
        assert_eq!(
            names,
            vec!["a.vortex".to_string(), "b.vortex".to_string()],
            "a retired file's entry is kept"
        );
        let mut store = cache.store.lock();
        // `a` was used after `b`, yet the retirement put it first in line.
        let order: Vec<(u64, String)> = store
            .eviction_order()
            .into_iter()
            .map(|key| (key.cache, key.name.to_string()))
            .collect();
        assert_eq!(
            order,
            vec![
                (cache.id, "a.vortex".to_string()),
                (cache.id, "b.vortex".to_string()),
                (other_table, "a.vortex".to_string()),
            ]
        );
        // A use moves it back behind the entries used before it.
        assert!(store.get(&entry(cache.id, "a.vortex")).is_some());
        let first = store
            .eviction_order()
            .first()
            .map(|key| key.name.to_string());
        assert_eq!(first.as_deref(), Some("b.vortex"));
    }

    /// An evaluator whose answer never comes, so a fill stays unfinished.
    fn stalled_evaluator() -> Arc<dyn VortexConjunctEvaluator> {
        struct Stalled;
        #[async_trait]
        impl VortexConjunctEvaluator for Stalled {
            async fn true_positions(
                &self,
                _conjunct: &PhysicalExprRef,
            ) -> DFResult<Option<RoaringTreemap>> {
                std::future::pending().await
            }
        }
        Arc::new(Stalled)
    }

    fn like(pattern: &str) -> PhysicalExprRef {
        physical(&col("body").like(lit(pattern)))
    }

    /// The id of `body LIKE pattern`, scanned twice so that `cache` admits it.
    fn admit(cache: &PredicateCache, pattern: &str) -> u64 {
        let schema = Arc::new(schema());
        assert!(cache.observe_scan(Some(&like(pattern)), &schema).is_empty());
        let admitted = cache.observe_scan(Some(&like(pattern)), &schema);
        assert_eq!(admitted.len(), 1, "admitted on its second scan");
        admitted[0].branches[0].id.expect("admitted")
    }

    /// Starts the fill of the conjunct tracked under `id` over the file `name`.
    /// The returned future is its caller: dropping it leaves the fill parked.
    fn start_fill<'a>(
        cache: &'a PredicateCache,
        name: &str,
        id: u64,
        evaluator: &'a Arc<dyn VortexConjunctEvaluator>,
    ) -> BoxFuture<'a, Option<Arc<RoaringTreemap>>> {
        let key = cache.entry_key(&Arc::from(name), 1, id);
        let file = PartitionedFile::new(name.to_string(), 1);
        let mut caller =
            async move { cache.fill(key, &file, &like("%a%"), evaluator).await }.boxed();
        assert!(
            (&mut caller).now_or_never().is_none(),
            "the fill is stalled"
        );
        caller
    }

    fn parked_files(cache: &PredicateCache) -> Vec<String> {
        let mut names: Vec<String> = cache
            .fills
            .lock()
            .running
            .iter()
            .filter(|(_, (_, fill))| parked(fill))
            .map(|(key, _)| key.name.to_string())
            .collect();
        names.sort_by_key(|name| name.trim_end_matches(".vortex").parse::<u32>().ok());
        names
    }

    /// A new fill leaves its table the newest [`MAX_PARKED_FILLS`] abandoned
    /// fills, and never drops a fill a caller awaits, however old.
    #[test]
    fn a_new_fill_keeps_the_sixteen_newest_abandoned_fills() {
        let cache = PredicateCache::default();
        let evaluator = stalled_evaluator();
        let admitted = admit(&cache, "%a%");
        let oldest = start_fill(&cache, "0.vortex", admitted, &evaluator);
        for file in 1..=20 {
            drop(start_fill(
                &cache,
                &format!("{file}.vortex"),
                admitted,
                &evaluator,
            ));
        }
        let newest = start_fill(&cache, "21.vortex", admitted, &evaluator);
        let kept: Vec<String> = (5..=20).map(|file| format!("{file}.vortex")).collect();
        assert_eq!(parked_files(&cache), kept);
        assert_eq!(
            cache.fill_waiters("0.vortex"),
            2,
            "an awaited fill is kept, its caller holding two handles"
        );
        assert_eq!(cache.pending_fills(), MAX_PARKED_FILLS + 2);
        drop((oldest, newest));
    }

    /// When admission forgets a conjunct, the table drops the fills of it that
    /// no caller awaits, and keeps the others.
    #[test]
    fn forgetting_a_conjunct_drops_its_abandoned_fills() {
        let cache = PredicateCache::default();
        let schema = Arc::new(schema());
        let evaluator = stalled_evaluator();
        let old = admit(&cache, "%old%");
        drop(start_fill(&cache, "1.vortex", old, &evaluator));
        let new = admit(&cache, "%new%");
        drop(start_fill(&cache, "2.vortex", new, &evaluator));
        // Two tracked, so the last of these makes the table forget the oldest.
        for i in 1..MAX_TRACKED_CONJUNCTS {
            cache.observe_scan(Some(&like(&format!("%new{i}%"))), &schema);
        }
        assert_eq!(
            parked_files(&cache),
            vec!["2.vortex".to_string()],
            "only the forgotten conjunct's fill is dropped"
        );
    }

    /// Entries name their conjunct by the id the table tracks it under, so
    /// they keep no expression alive: those of a forgotten conjunct hold only
    /// their positions, and a scan after the conjunct is admitted again fills
    /// its files again.
    #[test]
    fn a_forgotten_conjuncts_entries_keep_no_expression_alive() {
        let cache = PredicateCache::default();
        let schema = Arc::new(schema());
        let old = admit(&cache, "%old%");
        let tracked = Arc::downgrade(cache.seen.lock().seen.keys().next().expect("tracked"));
        let name: Arc<str> = Arc::from("0.vortex");
        let (positions, bytes) = stored(&positions(0..4));
        assert!(cache.store.lock().insert(
            cache.entry_key(&name, 1, old),
            CachedRows::complete(positions),
            bytes
        ));
        for i in 0..MAX_TRACKED_CONJUNCTS {
            cache.observe_scan(Some(&like(&format!("%new{i}%"))), &schema);
        }
        assert_eq!(cache.entries().len(), 1, "the entry stays until evicted");
        assert!(
            tracked.upgrade().is_none(),
            "no entry keeps the forgotten conjunct"
        );

        let again = admit(&cache, "%old%");
        assert!(
            cache.cached(&cache.entry_key(&name, 1, again)).is_none(),
            "a conjunct admitted again fills its files again"
        );
    }

    /// Fills keep bitmaps without the spare capacity a bitmap built one
    /// position at a time holds, which the charge does not count.
    #[test]
    fn a_fill_keeps_its_bitmap_without_spare_capacity() {
        struct Grown;
        #[async_trait]
        impl VortexConjunctEvaluator for Grown {
            async fn true_positions(
                &self,
                _conjunct: &PhysicalExprRef,
            ) -> DFResult<Option<RoaringTreemap>> {
                let mut bitmap = RoaringTreemap::new();
                for position in 0..2_049 {
                    bitmap.insert(2 * position);
                }
                Ok(Some(bitmap))
            }
        }
        let spare = |bitmap: &RoaringTreemap| -> u64 {
            bitmap
                .bitmaps()
                .map(|(_, bitmap)| {
                    let statistics = bitmap.statistics();
                    // `statistics` counts each array slot as four bytes.
                    statistics.n_bytes_array_containers
                        - 4 * u64::from(statistics.n_values_array_containers)
                })
                .sum()
        };
        let evaluator: Arc<dyn VortexConjunctEvaluator> = Arc::new(Grown);
        let grown = evaluator
            .true_positions(&like("%a%"))
            .now_or_never()
            .expect("ready")
            .expect("evaluated")
            .expect("positions");
        assert!(
            spare(&grown) > 0,
            "precondition: the evaluated bitmap has spare capacity"
        );

        let cache = PredicateCache::default();
        let admitted = admit(&cache, "%a%");
        let key = cache.entry_key(&Arc::from("0.vortex"), 1, admitted);
        let file = PartitionedFile::new("0.vortex".to_string(), 1);
        let filled = cache
            .fill(key.clone(), &file, &like("%a%"), &evaluator)
            .now_or_never()
            .expect("ready")
            .expect("filled");
        let kept = cache.cached(&key).expect("published");
        assert!(Arc::ptr_eq(&filled, &kept));
        assert_eq!(kept.len(), 2_049);
        assert_eq!(spare(&kept), 0);
    }

    #[test]
    fn a_conjunct_is_admitted_on_its_second_scan() {
        let cache = PredicateCache::default();
        let schema = Arc::new(schema());
        let predicate = physical(
            &col("body")
                .like(lit("%timeout%"))
                .and(col("ts").gt(lit(5_i64))),
        );
        assert!(cache.observe_scan(Some(&predicate), &schema).is_empty());
        let admitted = cache.observe_scan(Some(&predicate), &schema);
        assert_eq!(admitted.len(), 1);
        assert_eq!(
            admitted[0].conjunct.to_string(),
            physical(&col("body").like(lit("%timeout%"))).to_string()
        );
        let other = physical(&col("body").like(lit("%other%")));
        assert!(
            cache.observe_scan(Some(&other), &schema).is_empty(),
            "a different conjunct starts its own count"
        );
    }
}
