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
//! A logs or alerting workload repeats the same expensive filters
//! (`body LIKE '%timeout%'`) on every refresh of a dashboard. Without a cache
//! each run decodes every `body` value of every file. With it, the first scan
//! that needs a file's answer evaluates the conjunct over the whole file once
//! and keeps the exact set of row positions where it is TRUE as a roaring
//! bitmap; every later scan of that file reads only those rows (a row
//! selection) and leaves the conjunct out of that file's filter, so the
//! conjunct's columns are not read at all.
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
//! * The positions are computed by the scan's own machinery
//!   ([`VortexConjunctEvaluator`]): the conjunct is rewritten to the file's
//!   schema by the scan's expression adapter and evaluated by the same Vortex
//!   zone pruning and filter evaluation a scan split applies. A FALSE or NULL
//!   result excludes the row, exactly as the scan's filter does, so `NOT LIKE`
//!   over a NULL value is excluded.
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
//! so a one-off search costs no memory and no extra pass. The scan that admits
//! it fills each file's entry as the file opens (single-flight across the
//! file's splits and across concurrent queries), and uses the result at once.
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
use datafusion_physical_expr::utils::split_conjunction;
use datafusion_physical_expr::{PhysicalExprRef, ScalarFunctionExpr};
use futures::FutureExt;
use futures::future::{BoxFuture, Shared};
use object_store::path::Path;
use parking_lot::Mutex;
use roaring::RoaringTreemap;
use vortex_datafusion::{
    VortexAccessPlan, VortexConjunctEvaluator, VortexRuntimeAccessPlanProvider, VortexWriteObserver,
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

/// Admitted conjuncts a write evaluates on its rows: the most recently used.
const MAX_WRITE_CONJUNCTS: usize = 8;

/// A write evaluates only conjuncts a scan used this recently, so a search a
/// dashboard stopped running stops costing every write.
const WRITE_CONJUNCT_IDLE: std::time::Duration = std::time::Duration::from_mins(15);

/// Process-wide store of cached positions.
static STORE: LazyLock<Mutex<Store>> = LazyLock::new(|| Mutex::new(Store::new(BUDGET_BYTES)));

/// Distinguishes the entries of one [`PredicateCache`] (one table) from
/// another's in the shared store.
static NEXT_CACHE_ID: AtomicU64 = AtomicU64::new(1);

/// A conjunct's identity: its structure, and the columns it reads.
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
    conjunct: Arc<ConjunctKey>,
}

struct StoreEntry {
    positions: Arc<RoaringTreemap>,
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

    fn get(&mut self, key: &EntryKey) -> Option<Arc<RoaringTreemap>> {
        let now = self.tick();
        let entry = self.entries.get_mut(key)?;
        self.recency.remove(&entry.last_used);
        entry.last_used = now;
        self.recency.insert(now, key.clone());
        Some(Arc::clone(&entry.positions))
    }

    /// Keeps `positions` under `key`, evicting the least recently used entries
    /// to make room. Returns whether it was kept: an entry larger than the
    /// whole budget is not.
    fn insert(&mut self, key: EntryKey, positions: Arc<RoaringTreemap>) -> bool {
        let bytes = entry_bytes(&positions);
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
                positions,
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
fn file_name(path: &Path) -> &str {
    path.filename().unwrap_or(path.as_ref())
}

/// What an entry of `positions` costs against the budget.
fn entry_bytes(positions: &RoaringTreemap) -> usize {
    positions.serialized_size() + ENTRY_OVERHEAD_BYTES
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
    last_used: std::time::Instant,
    /// The scan file schema the conjunct's columns index into, which a write
    /// adapts the conjunct from.
    schema: Arc<Schema>,
}

impl SeenConjuncts {
    /// Records one more scan that used `key` over `schema` and returns how many
    /// have.
    fn record(&mut self, key: &Arc<ConjunctKey>, schema: &Arc<Schema>) -> u32 {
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
        let now = std::time::Instant::now();
        let entry = self.seen.entry(Arc::clone(key)).or_insert_with(|| Seen {
            scans: 0,
            last: clock,
            last_used: now,
            schema: Arc::clone(schema),
        });
        entry.scans = entry.scans.saturating_add(1);
        entry.last = clock;
        entry.last_used = now;
        entry.scans
    }

    /// The admitted conjuncts a write evaluates: those a scan used within
    /// [`WRITE_CONJUNCT_IDLE`], at most [`MAX_WRITE_CONJUNCTS`] of them, most
    /// recently used first, each with the schema it was planned against.
    fn for_writes(&self) -> Vec<(Arc<ConjunctKey>, Arc<Schema>)> {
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
            .map(|(key, seen)| (Arc::clone(key), Arc::clone(&seen.schema)))
            .collect()
    }
}

/// Counts that let a check prove a scan used the cache rather than silently
/// evaluating the conjunct.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct PredicateCacheCounters {
    /// Scans whose predicate held at least one cacheable conjunct.
    pub scans_observed: u64,
    /// Conjuncts admitted, summed over scans.
    pub conjuncts_admitted: u64,
    /// File opens answered from a cached entry.
    pub hits: u64,
    /// Whole-file evaluations run to fill an entry.
    pub fills: u64,
    /// Evaluations that produced no answer (the conjunct could not be
    /// evaluated in the scan, or the evaluation failed); the file was then
    /// read with the conjunct in its filter.
    pub fills_declined: u64,
    /// File opens that left at least one conjunct out of the file's filter.
    pub files_decided: u64,
    /// Entries this table kept in the store, from scans and from writes.
    pub inserts: u64,
    /// Entries a write filled from the batches it wrote, so no scan had to
    /// evaluate the file.
    pub write_fills: u64,
    /// Entries of this table the store holds now (eviction and retirement
    /// remove them).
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
    write_fills: AtomicU64,
}

impl Counters {
    const fn new() -> Self {
        Self {
            scans_observed: AtomicU64::new(0),
            conjuncts_admitted: AtomicU64::new(0),
            hits: AtomicU64::new(0),
            fills: AtomicU64::new(0),
            fills_declined: AtomicU64::new(0),
            files_decided: AtomicU64::new(0),
            inserts: AtomicU64::new(0),
            write_fills: AtomicU64::new(0),
        }
    }
}

/// Every table's counters together, for the process's metrics.
static TOTALS: Counters = Counters::new();

/// The predicate cache of the whole process: every table's counters summed,
/// and the store they share.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct PredicateCacheStats {
    /// See [`PredicateCacheCounters::hits`].
    pub hits: u64,
    /// See [`PredicateCacheCounters::fills`].
    pub fills: u64,
    /// See [`PredicateCacheCounters::fills_declined`].
    pub fills_declined: u64,
    /// See [`PredicateCacheCounters::files_decided`].
    pub files_decided: u64,
    /// See [`PredicateCacheCounters::inserts`].
    pub inserts: u64,
    /// See [`PredicateCacheCounters::write_fills`].
    pub write_fills: u64,
    /// Entries removed to make room for another.
    pub evictions: u64,
    /// Entries the store holds.
    pub entries: u64,
    /// Bytes the store's entries count against its budget.
    pub bytes: u64,
    /// Bytes the store may hold.
    pub budget_bytes: u64,
}

/// The process's predicate cache statistics.
#[must_use]
pub fn process_stats() -> PredicateCacheStats {
    let load = |counter: &AtomicU64| counter.load(Ordering::Relaxed);
    let store = STORE.lock();
    PredicateCacheStats {
        hits: load(&TOTALS.hits),
        fills: load(&TOTALS.fills),
        fills_declined: load(&TOTALS.fills_declined),
        files_decided: load(&TOTALS.files_decided),
        inserts: load(&TOTALS.inserts),
        write_fills: load(&TOTALS.write_fills),
        evictions: store.evictions,
        entries: store.entries.len() as u64,
        bytes: store.bytes as u64,
        budget_bytes: store.budget as u64,
    }
}

type Fill = Shared<BoxFuture<'static, Option<Arc<RoaringTreemap>>>>;

/// A fill in flight and the number of callers awaiting it. The last caller to
/// stop waiting before it finishes takes it out, which cancels the evaluation.
struct InFlight {
    fill: Fill,
    waiters: usize,
}

/// One caller's wait on a fill: dropping it, finished or not, gives up the
/// caller's claim on the fill.
struct FillWaiter<'a> {
    fills: &'a Mutex<HashMap<EntryKey, InFlight>>,
    key: &'a EntryKey,
    fill: Fill,
}

impl Drop for FillWaiter<'_> {
    fn drop(&mut self) {
        let abandoned = {
            let mut in_flight = self.fills.lock();
            match in_flight.get_mut(self.key) {
                Some(entry) if entry.fill.ptr_eq(&self.fill) => {
                    entry.waiters -= 1;
                    if entry.waiters == 0 {
                        in_flight.remove(self.key)
                    } else {
                        None
                    }
                }
                _ => None,
            }
        };
        // Dropping the last handle on an evaluation cancels it, which can take
        // longer than the lock should be held.
        drop(abandoned);
    }
}

/// One table's predicate cache: its admission state and in-flight fills, and
/// its entries in the process-wide store.
pub(crate) struct PredicateCache {
    id: u64,
    store: &'static Mutex<Store>,
    seen: Mutex<SeenConjuncts>,
    fills: Mutex<HashMap<EntryKey, InFlight>>,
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
            fills: Mutex::default(),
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

    /// Every entry of this table: file path, file size, conjunct, positions.
    /// For checks that compare how entries were filled.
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
                    entry.positions.iter().collect(),
                )
            })
            .collect();
        entries.sort();
        entries
    }

    /// Fills of this table that have not finished.
    pub(crate) fn pending_fills(&self) -> usize {
        self.fills.lock().len()
    }

    /// Callers awaiting this table's unfinished fills of the file `name`.
    pub(crate) fn fill_waiters(&self, name: &str) -> usize {
        self.fills
            .lock()
            .iter()
            .filter(|(key, _)| &*key.name == name)
            .map(|(_, fill)| fill.waiters)
            .sum()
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
            write_fills: load(&self.counters.write_fills),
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
        let mut candidates: Vec<AdmittedConjunct> = Vec::new();
        for conjunct in split_conjunction(predicate) {
            let Some(columns) = cacheable_columns(conjunct, file_schema) else {
                continue;
            };
            let key = Arc::new(ConjunctKey {
                conjunct: Arc::clone(conjunct),
                columns,
            });
            if !candidates.iter().any(|candidate| candidate.key == key) {
                candidates.push(AdmittedConjunct {
                    conjunct: Arc::clone(conjunct),
                    key,
                });
            }
        }
        if candidates.is_empty() {
            return candidates;
        }
        self.count(|c| &c.scans_observed, 1);
        let admitted: Vec<AdmittedConjunct> = {
            let mut seen = self.seen.lock();
            candidates
                .into_iter()
                .filter(|candidate| seen.record(&candidate.key, file_schema) >= ADMIT_AFTER_SCANS)
                .collect()
        };
        self.count(|c| &c.conjuncts_admitted, admitted.len() as u64);
        admitted
    }

    /// The positions of `file` where `admitted` is TRUE: the cached entry, or
    /// one evaluation of the whole file shared by every split and query that
    /// asks while it runs. `None` when the conjunct cannot be evaluated in the
    /// scan; the file is then read with the conjunct in its filter.
    async fn positions(
        &self,
        file: &PartitionedFile,
        admitted: &AdmittedConjunct,
        evaluator: &Arc<dyn VortexConjunctEvaluator>,
    ) -> Option<Arc<RoaringTreemap>> {
        let key = EntryKey {
            cache: self.id,
            name: Arc::from(file_name(&file.object_meta.location)),
            size: file.object_meta.size,
            conjunct: Arc::clone(&admitted.key),
        };
        if let Some(positions) = self.store.lock().get(&key) {
            self.count(|c| &c.hits, 1);
            return Some(positions);
        }
        let waiter = {
            let mut in_flight = self.fills.lock();
            let fill = if let Some(running) = in_flight.get_mut(&key) {
                running.waiters += 1;
                running.fill.clone()
            } else if let Some(positions) = self.store.lock().get(&key) {
                // Published between the lookup above and taking the lock.
                self.count(|c| &c.hits, 1);
                return Some(positions);
            } else {
                let evaluator = Arc::clone(evaluator);
                let conjunct = Arc::clone(&admitted.conjunct);
                let location = file.object_meta.location.clone();
                let evaluation = async move {
                    match evaluator.true_positions(&conjunct).await {
                        Ok(positions) => positions.map(Arc::new),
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
                in_flight.insert(
                    key.clone(),
                    InFlight {
                        fill: evaluation.clone(),
                        waiters: 1,
                    },
                );
                self.count(|c| &c.fills, 1);
                evaluation
            };
            FillWaiter {
                fills: &self.fills,
                key: &key,
                fill,
            }
        };
        let positions = waiter.fill.clone().await;
        // The first waiter to finish publishes the answer and retires the fill,
        // in that order and under the fills lock, so no caller can find neither
        // the entry nor the fill and evaluate the file again. A fill started
        // after this one finished is left alone.
        {
            let mut in_flight = self.fills.lock();
            if in_flight
                .get(&key)
                .is_some_and(|current| current.fill.ptr_eq(&waiter.fill))
            {
                match positions.as_ref() {
                    Some(positions) => {
                        if self.store.lock().insert(key.clone(), Arc::clone(positions)) {
                            self.count(|c| &c.inserts, 1);
                        }
                    }
                    None => {
                        self.count(|c| &c.fills_declined, 1);
                    }
                }
                in_flight.remove(&key);
            }
        }
        positions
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
        let conjuncts: Vec<WriteConjunct> = self
            .seen
            .lock()
            .for_writes()
            .into_iter()
            .map(|(key, schema)| WriteConjunct { key, schema })
            .collect();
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
    key: Arc<ConjunctKey>,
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
        let expr = adapter.rewrite(Arc::clone(&conjunct.key.conjunct))?;
        let values = expr.evaluate(batch)?.into_array(batch.num_rows())?;
        let values = values
            .as_any()
            .downcast_ref::<BooleanArray>()
            .ok_or_else(|| {
                datafusion_common::DataFusionError::Internal(format!(
                    "predicate {} did not evaluate to booleans",
                    conjunct.key.conjunct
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
                        conjunct = %conjunct.key.conjunct,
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
    ) {
        let Some(positions) = self.files.lock().remove(file_path) else {
            return;
        };
        let mut store = self.cache.store.lock();
        for (conjunct, positions) in self.conjuncts.iter().zip(positions) {
            let Some(positions) = positions else {
                continue;
            };
            let key = EntryKey {
                cache: self.cache.id,
                name: Arc::from(file_name(file_path)),
                size,
                conjunct: Arc::clone(&conjunct.key),
            };
            if store.insert(key, Arc::new(positions)) {
                self.cache.count(|c| &c.inserts, 1);
                self.cache.count(|c| &c.write_fills, 1);
            }
        }
    }
}

/// A conjunct a scan may answer from the cache.
#[derive(Clone)]
struct AdmittedConjunct {
    conjunct: PhysicalExprRef,
    key: Arc<ConjunctKey>,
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
        let admitted = Arc::clone(self.scan.admitted.get_or_init(|| {
            self.scan
                .cache
                .observe_scan(predicate, &self.file_schema)
                .into()
        }));
        let mut selection: Option<RoaringTreemap> = None;
        let mut decided = Vec::with_capacity(admitted.len());
        for conjunct in admitted.iter() {
            let Some(positions) = self.scan.cache.positions(file, conjunct, evaluator).await else {
                continue;
            };
            selection = Some(match selection {
                None => positions.as_ref().clone(),
                Some(selection) => selection & positions.as_ref(),
            });
            decided.push(Arc::clone(&conjunct.conjunct));
        }
        let selection = selection?;
        self.scan.cache.count(|c| &c.files_decided, 1);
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

    fn positions(rows: std::ops::Range<u64>) -> Arc<RoaringTreemap> {
        let mut bitmap = RoaringTreemap::new();
        bitmap.insert_range(rows);
        Arc::new(bitmap)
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
