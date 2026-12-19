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
//!   FALSE and NULL both fail the filter, even for `NOT LIKE`.
//! * Concurrent scans can contribute overlapping masks in any order: union
//!   both sets under the same lock. An eviction loses only reuse.
//! * Only a top-level conjunct of the scan's predicate is cached, so the rows
//!   it excludes fail the whole predicate. A conjunct inside an `OR` is never a
//!   top-level conjunct.
//! * Deleted rows are not this cache's concern: position deletes travel in the
//!   file's planning-time access plan, which the opener intersects with the
//!   selection returned here, and key deletes are filtered above the scan. A
//!   row deleted after its bitmap was built therefore stays excluded.
//! * Two different conjuncts never share an entry: the key is the conjunct's
//!   structural `Hash`/`Eq` (not its display string) plus the name and type of
//!   every column it reads, so a column whose type changed is a new key.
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
//! costs less than a selection saves.
//!
//! A candidate is admitted only once a second scan of the table has used it,
//! so a one-off search stores no positions. Writes do no filter evaluation.
//!
//! # Memory
//!
//! Entries live in one process-wide store bounded by [`BUDGET_BYTES`] and
//! evicted least recently used first, across all tables. The bound is fixed:
//! the store is an accelerator for repeated filters, never a place data must
//! fit. Entries for retired files are the first evicted (see
//! [`PredicateCache::retire`] for why they are not dropped), and a table's
//! entries are dropped with the table.
//!
//! Only conjuncts the Vortex scan evaluates reach a file's open: a regular
//! expression or a `json_get*` predicate is evaluated above the scan today, so
//! a scan never asks for one and the classification above only admits them for
//! when it does.

use std::collections::{BTreeMap, HashMap};
use std::fmt;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, LazyLock, OnceLock};

use arrow_schema::{FieldRef, Schema};
use async_trait::async_trait;
use datafusion::logical_expr::{Expr, Operator, Volatility};
use datafusion::scalar::ScalarValue;
use datafusion_datasource::PartitionedFile;
use datafusion_physical_expr::expressions::{
    BinaryExpr, CaseExpr, CastExpr, Column, DynamicFilterPhysicalExpr, InListExpr, IsNotNullExpr,
    IsNullExpr, LikeExpr, Literal, NegativeExpr, NotExpr, TryCastExpr,
};
use datafusion_physical_expr::utils::split_conjunction;
use datafusion_physical_expr::{PhysicalExprRef, ScalarFunctionExpr};
use object_store::path::Path;
use parking_lot::Mutex;
use roaring::RoaringTreemap;
use vortex_datafusion::{
    VortexAccessPlan, VortexConjunctEvaluator, VortexRuntimeAccessPlanProvider,
};
use vortex_scan::selection::Selection;

/// Bytes of cached positions every table together may hold.
pub(crate) const BUDGET_BYTES: usize = 64 * 1024 * 1024;

/// Bytes an entry costs beyond its bitmap: its key and bookkeeping.
const ENTRY_OVERHEAD_BYTES: usize = 128;

/// Distinct conjuncts a table remembers having seen, for admission.
const MAX_TRACKED_CONJUNCTS: usize = 256;

/// Scans of a table that must have used a conjunct before it is admitted.
const ADMIT_AFTER_SCANS: u32 = 2;

/// Process-wide store of cached positions.
static STORE: LazyLock<Mutex<Store>> = LazyLock::new(|| Mutex::new(Store::new(BUDGET_BYTES)));

/// Distinguishes the entries of one [`PredicateCache`] (one table) from
/// another's in the shared store.
static NEXT_CACHE_ID: AtomicU64 = AtomicU64::new(1);

/// A conjunct's identity: its structure, and the columns it reads.
#[derive(Clone)]
struct ConjunctKey {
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
    conjunct: Arc<ConjunctKey>,
}

/// A missing coverage bitmap means that every row has been evaluated. In
/// particular, no matches with partial coverage cannot rule out a file.
#[derive(Clone)]
struct CachedRows {
    covered: Option<Arc<RoaringTreemap>>,
    matches: Arc<RoaringTreemap>,
}

struct StoreEntry {
    rows: CachedRows,
    bytes: usize,
    last_used: u64,
}

/// Where a store's clock starts. Uses count up from here; a retired entry takes
/// a tick below every other (see [`Store::demote`]), counting down from here.
const CLOCK_START: u64 = 1 << 62;

/// Cached positions under a byte budget, evicted least recently used first.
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

    fn get(&mut self, key: &EntryKey) -> Option<CachedRows> {
        let now = self.tick();
        let entry = self.entries.get_mut(key)?;
        self.recency.remove(&entry.last_used);
        entry.last_used = now;
        self.recency.insert(now, key.clone());
        Some(entry.rows.clone())
    }

    /// Merge both sets atomically. Only successful evaluations contribute
    /// coverage. Counting the union handles overlapping and repeated splits.
    fn record(
        &mut self,
        key: EntryKey,
        row_count: u64,
        covered: RoaringTreemap,
        matches: RoaringTreemap,
    ) -> bool {
        let mut rows = if let Some(mut rows) = self.remove(&key) {
            if let Some(known) = &mut rows.covered {
                // Other opens can still be reading the old pair of masks.
                *Arc::make_mut(known) |= covered;
                if !matches.is_empty() {
                    *Arc::make_mut(&mut rows.matches) |= matches;
                }
            }
            rows
        } else {
            CachedRows {
                covered: Some(Arc::new(covered)),
                matches: Arc::new(matches),
            }
        };
        if rows
            .covered
            .as_ref()
            .is_some_and(|known| known.contains_range(0..row_count))
        {
            rows.covered = None;
        }
        self.insert(key, rows)
    }

    /// Keeps `rows` under `key`, evicting the least recently used entries to
    /// make room. An entry larger than the whole budget is not kept.
    fn insert(&mut self, key: EntryKey, rows: CachedRows) -> bool {
        let bytes = entry_bytes(&rows);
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
                rows,
                bytes,
                last_used: now,
            },
        );
        self.bytes += bytes;
        true
    }

    fn remove(&mut self, key: &EntryKey) -> Option<CachedRows> {
        let entry = self.entries.remove(key)?;
        self.recency.remove(&entry.last_used);
        self.bytes -= entry.bytes;
        Some(entry.rows)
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
fn file_name(path: &Path) -> &str {
    path.filename().unwrap_or(path.as_ref())
}

/// Account for both bitmaps while an entry is partial.
fn entry_bytes(rows: &CachedRows) -> usize {
    rows.matches.serialized_size()
        + rows
            .covered
            .as_deref()
            .map_or(0, RoaringTreemap::serialized_size)
        + ENTRY_OVERHEAD_BYTES
}

/// Scans per conjunct, bounded to the most recently seen conjuncts.
#[derive(Default)]
struct SeenConjuncts {
    clock: u64,
    seen: HashMap<Arc<ConjunctKey>, Seen>,
}

struct Seen {
    scans: u32,
    last: u64,
}

impl SeenConjuncts {
    /// Records a scan using `key` and returns its scan count.
    fn record(&mut self, key: &Arc<ConjunctKey>) -> u32 {
        self.clock += 1;
        let clock = self.clock;
        if !self.seen.contains_key(key) && self.seen.len() >= MAX_TRACKED_CONJUNCTS {
            let oldest = self
                .seen
                .iter()
                .min_by_key(|(_, seen)| seen.last)
                .map(|(key, _)| Arc::clone(key));
            if let Some(oldest) = oldest {
                self.seen.remove(&oldest);
            }
        }
        let entry = self.seen.entry(Arc::clone(key)).or_insert(Seen {
            scans: 0,
            last: clock,
        });
        entry.scans = entry.scans.saturating_add(1);
        entry.last = clock;
        entry.scans
    }
}

/// Counts that let a check prove a scan used the cache rather than silently
/// evaluating the conjunct. Process-local, never exported as metrics.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct PredicateCacheCounters {
    /// Scans whose predicate held at least one cacheable conjunct.
    pub scans_observed: u64,
    /// Conjuncts admitted, summed over scans.
    pub conjuncts_admitted: u64,
    /// Complete file/conjunct answers used by the access planner.
    pub hits: u64,
    /// Distinct file/conjunct entries started by normal scan evaluations.
    pub fills: u64,
    /// Updates too large to retain within the cache budget.
    pub fills_declined: u64,
    /// File opens that left at least one conjunct out of the file's filter.
    pub files_decided: u64,
    /// New entries this table kept in the store.
    pub inserts: u64,
    /// Input rows evaluated for admitted conjuncts, excluding cache hits.
    pub rows_evaluated: u64,
    /// Input rows answered from a partial entry during filter evaluation.
    pub rows_reused: u64,
    /// Entries of this table the store holds now, including partial ones.
    pub resident_entries: u64,
}

#[derive(Default)]
struct Counters {
    scans_observed: AtomicU64,
    conjuncts_admitted: AtomicU64,
    hits: AtomicU64,
    fills: AtomicU64,
    fills_declined: AtomicU64,
    files_decided: AtomicU64,
    inserts: AtomicU64,
    rows_evaluated: AtomicU64,
    rows_reused: AtomicU64,
}

/// One table's admission state and its entries in the process-wide store.
pub(crate) struct PredicateCache {
    id: u64,
    store: &'static Mutex<Store>,
    seen: Mutex<SeenConjuncts>,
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
            counters: Counters::default(),
        }
    }
}

impl Drop for PredicateCache {
    fn drop(&mut self) {
        let id = self.id;
        self.store.lock().retain(|key| key.cache != id);
    }
}

impl PredicateCache {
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
    pub(crate) fn retire<'a>(&self, paths: impl IntoIterator<Item = &'a Path>) {
        let names: std::collections::HashSet<&str> = paths.into_iter().map(file_name).collect();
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

    /// All known matches by file and conjunct, including partial answers.
    pub(crate) fn entries(&self) -> Vec<(String, u64, String, Vec<u64>)> {
        let id = self.id;
        let mut entries: Vec<(String, u64, String, Vec<u64>)> = self
            .store
            .lock()
            .entries
            .iter()
            .filter(|(key, _)| key.cache == id)
            .map(|(key, entry)| {
                (
                    key.name.to_string(),
                    key.size,
                    key.conjunct.conjunct.to_string(),
                    entry.rows.matches.iter().collect(),
                )
            })
            .collect();
        entries.sort();
        entries
    }

    /// Drops every entry of this table, keeping what it has admitted.
    pub(crate) fn drop_entries(&self) {
        let id = self.id;
        self.store.lock().retain(|key| key.cache != id);
    }

    pub(crate) fn counters(&self) -> PredicateCacheCounters {
        let load = |counter: &AtomicU64| counter.load(Ordering::Relaxed);
        let id = self.id;
        let resident_entries = self
            .store
            .lock()
            .entries
            .keys()
            .filter(|key| key.cache == id)
            .count() as u64;
        PredicateCacheCounters {
            resident_entries,
            scans_observed: load(&self.counters.scans_observed),
            conjuncts_admitted: load(&self.counters.conjuncts_admitted),
            hits: load(&self.counters.hits),
            fills: load(&self.counters.fills),
            fills_declined: load(&self.counters.fills_declined),
            files_decided: load(&self.counters.files_decided),
            inserts: load(&self.counters.inserts),
            rows_evaluated: load(&self.counters.rows_evaluated),
            rows_reused: load(&self.counters.rows_reused),
        }
    }

    /// Records one scan whose predicate is `predicate` over `file_schema`, and
    /// returns the conjuncts of it that are admitted.
    fn observe_scan(
        &self,
        predicate: &PhysicalExprRef,
        file_schema: &Schema,
    ) -> Vec<Arc<ConjunctKey>> {
        let mut candidates = Vec::new();
        for conjunct in split_conjunction(predicate) {
            let Some(columns) = cacheable_columns(conjunct, file_schema) else {
                continue;
            };
            let key = Arc::new(ConjunctKey {
                conjunct: Arc::clone(conjunct),
                columns,
            });
            if !candidates.contains(&key) {
                candidates.push(key);
            }
        }
        if candidates.is_empty() {
            return candidates;
        }
        self.counters.scans_observed.fetch_add(1, Ordering::Relaxed);
        {
            let mut seen = self.seen.lock();
            candidates.retain(|key| seen.record(key) >= ADMIT_AFTER_SCANS);
        }
        self.counters
            .conjuncts_admitted
            .fetch_add(candidates.len() as u64, Ordering::Relaxed);
        candidates
    }

    /// Returns only complete answers to the access planner. On a miss, the
    /// ordinary scan can reuse partial coverage and extend it as it goes.
    fn positions(
        self: &Arc<Self>,
        file: &PartitionedFile,
        admitted: &Arc<ConjunctKey>,
    ) -> Option<Arc<RoaringTreemap>> {
        let key = EntryKey {
            cache: self.id,
            name: Arc::from(file_name(&file.object_meta.location)),
            size: file.object_meta.size,
            conjunct: Arc::clone(admitted),
        };
        let known = match self.store.lock().get(&key) {
            Some(CachedRows {
                covered: None,
                matches,
            }) => {
                self.counters.hits.fetch_add(1, Ordering::Relaxed);
                return Some(matches);
            }
            Some(CachedRows {
                covered: Some(covered),
                matches,
            }) => Some((covered, matches)),
            None => None,
        };

        let cache = Arc::clone(self);
        VortexAccessPlan::cache_conjunct(
            file,
            &admitted.conjunct,
            known,
            move |row_count, reused, covered, matches| {
                if reused != 0 {
                    cache
                        .counters
                        .rows_reused
                        .fetch_add(reused, Ordering::Relaxed);
                }
                if covered.is_empty() {
                    return;
                }
                cache
                    .counters
                    .rows_evaluated
                    .fetch_add(covered.len(), Ordering::Relaxed);
                let mut store = cache.store.lock();
                let new = match store.entries.get(&key) {
                    // A concurrent scan may have completed the file while
                    // this scan was filtering a split.
                    Some(entry) if entry.rows.covered.is_none() => return,
                    Some(_) => false,
                    None => true,
                };
                if new {
                    cache.counters.fills.fetch_add(1, Ordering::Relaxed);
                }
                if !store.record(key.clone(), row_count, covered, matches) {
                    cache
                        .counters
                        .fills_declined
                        .fetch_add(1, Ordering::Relaxed);
                } else if new {
                    cache.counters.inserts.fetch_add(1, Ordering::Relaxed);
                }
            },
        );
        None
    }
}

/// The predicate cache's view of one table scan: whether the scan's
/// conjuncts are admitted is decided once, on the first file the scan opens,
/// and shared by every branch of the scan (the main snapshot and its protected
/// snapshots), so one query counts as one use.
pub(crate) struct PredicateCacheScan {
    cache: Arc<PredicateCache>,
    admitted: OnceLock<Vec<Arc<ConjunctKey>>>,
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
        _evaluator: &Arc<dyn VortexConjunctEvaluator>,
    ) -> Option<Arc<VortexAccessPlan>> {
        let predicate = predicate?;
        let admitted = self
            .scan
            .admitted
            .get_or_init(|| self.scan.cache.observe_scan(predicate, &self.file_schema));
        if admitted.is_empty() {
            return None;
        }
        let mut selection: Option<RoaringTreemap> = None;
        let mut decided = Vec::with_capacity(admitted.len());
        let conjuncts = split_conjunction(predicate);
        for conjunct in admitted {
            // Admission is shared across branches; a selection is sound only
            // for a top-level conjunct this branch has with the same schema.
            if !conjuncts.contains(&&conjunct.conjunct)
                || !conjunct.columns.iter().all(|field| {
                    self.file_schema
                        .field_with_name(field.name())
                        .is_ok_and(|current| current == field.as_ref())
                })
            {
                continue;
            }
            let Some(rows) = self.scan.cache.positions(file, conjunct) else {
                continue;
            };
            let kept = match selection {
                None => rows.as_ref().clone(),
                Some(selection) => selection & rows.as_ref(),
            };
            let empty = kept.is_empty();
            selection = Some(kept);
            decided.push(Arc::clone(&conjunct.conjunct));
            if empty {
                break;
            }
        }
        let selection = selection?;
        self.scan
            .cache
            .counters
            .files_decided
            .fetch_add(1, Ordering::Relaxed);
        Some(Arc::new(
            VortexAccessPlan::default()
                .with_selection(Selection::IncludeRoaring(selection))
                .with_decided_conjuncts(decided),
        ))
    }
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

    fn entry(cache: u64, path: &str, conjunct: &Arc<ConjunctKey>) -> EntryKey {
        EntryKey {
            cache,
            name: Arc::from(path),
            size: 1,
            conjunct: Arc::clone(conjunct),
        }
    }

    fn positions(rows: std::ops::Range<u64>) -> CachedRows {
        let mut bitmap = RoaringTreemap::new();
        bitmap.insert_range(rows);
        CachedRows {
            covered: None,
            matches: Arc::new(bitmap),
        }
    }

    #[test]
    fn overlapping_masks_promote_only_after_the_last_gap_closes() {
        let conjunct = Arc::new(ConjunctKey {
            conjunct: physical(&col("body").like(lit("%a%"))),
            columns: Vec::new(),
        });
        let file = entry(1, "a", &conjunct);
        let mut store = Store::new(BUDGET_BYTES);
        let add = |store: &mut Store, covered: &[u64], matches: &[u64]| {
            assert!(store.record(
                file.clone(),
                8,
                covered.iter().copied().collect(),
                matches.iter().copied().collect(),
            ));
        };

        add(&mut store, &[0, 1, 2, 3], &[1, 3]);
        let snapshot = store.get(&file).expect("first scan");
        add(&mut store, &[2, 3, 6, 7], &[3, 7]);
        // Eight evaluations but only six distinct rows. Another open still
        // holding the first snapshot must see its original pair of bitmaps.
        let partial = store.get(&file).expect("overlapping scan");
        assert_eq!(
            partial.covered.as_deref(),
            Some(&[0, 1, 2, 3, 6, 7].into_iter().collect())
        );
        assert_eq!(*partial.matches, [1, 3, 7].into_iter().collect());
        assert_eq!(snapshot.covered.as_deref(), Some(&(0..4).collect()));
        assert_eq!(*snapshot.matches, [1, 3].into_iter().collect());
        assert_eq!(store.bytes, entry_bytes(&partial));

        // A scan with no hits also contributes coverage.
        add(&mut store, &[4, 5], &[]);
        let complete = store.get(&file).expect("all eight covered");
        assert_eq!(complete.covered, None);
        assert_eq!(*complete.matches, [1, 3, 7].into_iter().collect());
        assert_eq!(store.bytes, entry_bytes(&complete));
        assert!(store.bytes < entry_bytes(&partial));
        // A late result from an older open cannot replace the complete answer.
        add(&mut store, &[0, 1], &[1]);
        let late = store.get(&file).expect("late result");
        assert_eq!(late.covered, None);
        assert_eq!(late.matches, complete.matches);
    }

    #[test]
    fn the_budget_includes_rows_evaluated_even_when_none_matched() {
        let conjunct = Arc::new(ConjunctKey {
            conjunct: physical(&col("body").like(lit("%a%"))),
            columns: Vec::new(),
        });
        let file = entry(1, "sparse", &conjunct);
        let covered: RoaringTreemap = (0..1024).step_by(2).collect();
        let empty = RoaringTreemap::new();
        let bytes = ENTRY_OVERHEAD_BYTES + covered.serialized_size() + empty.serialized_size();
        let mut store = Store::new(bytes);
        assert!(store.record(file.clone(), 1024, covered.clone(), empty.clone()));
        assert_eq!(store.bytes, bytes);
        let mut too_small = Store::new(bytes - 1);
        assert!(!too_small.record(file.clone(), 1024, covered, empty));
        assert_eq!(too_small.bytes, 0);
        assert!(too_small.get(&file).is_none());
    }

    #[test]
    fn the_store_evicts_least_recently_used_entries_to_fit_its_budget() {
        let conjunct = Arc::new(ConjunctKey {
            conjunct: physical(&col("body").like(lit("%a%"))),
            columns: Vec::new(),
        });
        let one = entry_bytes(&positions(0..10));
        let mut store = Store::new(2 * one);
        assert!(store.insert(entry(1, "a", &conjunct), positions(0..10)));
        assert!(store.insert(entry(1, "b", &conjunct), positions(0..10)));
        // Touch `a`, so `b` is the least recently used.
        assert!(store.get(&entry(1, "a", &conjunct)).is_some());
        assert!(store.insert(entry(1, "c", &conjunct), positions(0..10)));
        assert!(store.get(&entry(1, "a", &conjunct)).is_some());
        assert!(store.get(&entry(1, "b", &conjunct)).is_none());
        assert!(store.get(&entry(1, "c", &conjunct)).is_some());
        assert_eq!(store.evictions, 1);
        assert_eq!(store.bytes, 2 * one);

        store.retain(|key| key.name.as_ref() != "a");
        assert!(store.get(&entry(1, "a", &conjunct)).is_none());
        assert_eq!(store.bytes, one);

        let mut tiny = Store::new(one - 1);
        assert!(
            !tiny.insert(entry(1, "a", &conjunct), positions(0..10)),
            "an entry larger than the budget is not kept"
        );
        assert_eq!(tiny.bytes, 0);
    }

    #[test]
    fn retiring_a_path_makes_its_entries_the_first_evicted() {
        let cache = PredicateCache::default();
        let conjunct = Arc::new(ConjunctKey {
            conjunct: physical(&col("body").like(lit("%a%"))),
            columns: Vec::new(),
        });
        let other_table = cache.id + 1_000_000;
        {
            let mut store = cache.store.lock();
            for name in ["a.vortex", "b.vortex"] {
                assert!(store.insert(entry(cache.id, name, &conjunct), positions(0..4)));
            }
            // Another table's file of the same name is not this table's to retire.
            assert!(store.insert(entry(other_table, "a.vortex", &conjunct), positions(0..4)));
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
            .recency
            .values()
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
        assert!(store.get(&entry(cache.id, "a.vortex", &conjunct)).is_some());
        let first = store
            .recency
            .values()
            .next()
            .map(|key| key.name.to_string());
        assert_eq!(first.as_deref(), Some("b.vortex"));
        store.retain(|key| key.cache != other_table);
    }

    #[test]
    fn a_full_store_evicts_retired_entries_before_any_other() {
        let conjunct = Arc::new(ConjunctKey {
            conjunct: physical(&col("body").like(lit("%a%"))),
            columns: Vec::new(),
        });
        let one = entry_bytes(&positions(0..10));
        let mut store = Store::new(2 * one);
        assert!(store.insert(entry(1, "a", &conjunct), positions(0..10)));
        assert!(store.insert(entry(1, "b", &conjunct), positions(0..10)));
        store.demote(&entry(1, "b", &conjunct));
        assert!(store.insert(entry(1, "c", &conjunct), positions(0..10)));
        assert!(
            store.get(&entry(1, "b", &conjunct)).is_none(),
            "the demoted entry went first"
        );
        assert!(store.get(&entry(1, "a", &conjunct)).is_some());
        assert!(store.get(&entry(1, "c", &conjunct)).is_some());
        assert_eq!((store.evictions, store.bytes), (1, 2 * one));
    }

    #[test]
    fn a_conjunct_is_admitted_on_its_second_scan() {
        let cache = PredicateCache::default();
        let schema = schema();
        let predicate = physical(
            &col("body")
                .like(lit("%timeout%"))
                .and(col("ts").gt(lit(5_i64))),
        );
        assert_eq!(
            cache.observe_scan(&predicate, &schema),
            Vec::<Arc<ConjunctKey>>::new()
        );
        let admitted = cache.observe_scan(&predicate, &schema);
        assert_eq!(admitted.len(), 1);
        assert_eq!(
            admitted[0].conjunct.to_string(),
            physical(&col("body").like(lit("%timeout%"))).to_string()
        );
        let other = physical(&col("body").like(lit("%other%")));
        assert_eq!(
            cache.observe_scan(&other, &schema),
            Vec::<Arc<ConjunctKey>>::new(),
            "a different conjunct starts its own count"
        );
    }
}
