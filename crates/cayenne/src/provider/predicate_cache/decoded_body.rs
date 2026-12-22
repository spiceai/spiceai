// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2024-2026 The Spice.ai OSS Authors

//! File-order UTF-8 slabs for exact, positive substring predicates on settled files.

use std::collections::{HashMap, HashSet};
use std::ops::Range;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, LazyLock, Weak};

use arrow::array::{ArrayAccessor, LargeStringArray, RecordBatch, StringArray, StringViewArray};
use datafusion::scalar::ScalarValue;
use datafusion_physical_expr::PhysicalExprRef;
use datafusion_physical_expr::expressions::{Column, LikeExpr, Literal};
use datafusion_physical_expr::utils::split_disjunction;
use memchr::memmem::Finder;
use object_store::path::Path;
use parking_lot::Mutex;
use vortex::buffer::BitBufferMut;
use vortex::mask::{AllOr, Mask};
use vortex_datafusion::{VortexCachedFilter, VortexFilterFactory, VortexWriteObserver};

use super::{PredicateCache, Store, StoreKey, file_name, string_value};

// Short-lived outputs would displace the settled files that scans reuse.
const SETTLED_BYTES: u64 = 128 << 20;

pub(super) static CACHE: LazyLock<BodyCache> = LazyLock::new(BodyCache::default);

/// Set the process-wide limit. Until a table scans for a substring, it
/// produces no decoded buffers.
pub fn set_decoded_cache_budget(bytes: u64) {
    CACHE.resize(usize::try_from(bytes).unwrap_or(usize::MAX));
}

/// Process-local diagnostics for checks of the physical scan path.
#[derive(Default, Debug)]
pub struct DecodedCacheCounters {
    /// Process-wide byte limit for decoded files.
    pub capacity: usize,
    /// Bytes held by pending files, resident files and pinned readers.
    pub charged: usize,
    /// Splits that evaluated a filter against decoded strings.
    pub hits: usize,
    /// Lookups that found no decoded file while the cache was enabled.
    pub misses: usize,
    /// Committed files added to the cache.
    pub fills: usize,
    /// Files removed to honor the byte limit.
    pub evictions: usize,
    /// Files removed on retirement or table drop.
    pub retires: usize,
}

/// Read the process counters. Concurrent scans may advance them independently.
#[must_use]
pub fn decoded_cache_counters() -> DecodedCacheCounters {
    DecodedCacheCounters {
        capacity: CACHE.limit.load(Ordering::Relaxed),
        charged: CACHE.charged.load(Ordering::Relaxed),
        hits: CACHE.hits.load(Ordering::Relaxed),
        misses: CACHE.misses.load(Ordering::Relaxed),
        fills: CACHE.fills.load(Ordering::Relaxed),
        evictions: CACHE.evictions.load(Ordering::Relaxed),
        retires: CACHE.retires.load(Ordering::Relaxed),
    }
}

#[derive(Clone, Hash, PartialEq, Eq)]
struct Key {
    table: u64,
    name: Arc<str>,
    size: u64,
}

impl StoreKey for Key {
    fn table(&self) -> u64 {
        self.table
    }
    fn file(&self) -> &Arc<str> {
        &self.name
    }
}

pub(super) struct BodyCache {
    limit: AtomicUsize,
    charged: Arc<AtomicUsize>,
    files: Mutex<Store<Key, Arc<BodyFile>>>,
    hits: Arc<AtomicUsize>,
    misses: AtomicUsize,
    fills: AtomicUsize,
    evictions: AtomicUsize,
    retires: AtomicUsize,
}

impl Default for BodyCache {
    fn default() -> Self {
        Self {
            limit: AtomicUsize::new(0),
            charged: Arc::default(),
            // Admission accounts for unfinished files and pinned readers too.
            // Only reserve and resize may evict, so the store never has to.
            files: Mutex::new(Store::new(usize::MAX)),
            hits: Arc::default(),
            misses: AtomicUsize::default(),
            fills: AtomicUsize::default(),
            evictions: AtomicUsize::default(),
            retires: AtomicUsize::default(),
        }
    }
}

impl BodyCache {
    fn resize(&self, bytes: usize) {
        let mut files = self.files.lock();
        self.limit.store(bytes, Ordering::Relaxed);
        while self.charged.load(Ordering::Relaxed) > self.limit.load(Ordering::Relaxed) {
            let Some(oldest) = files.evict_oldest() else {
                break;
            };
            drop(files);
            self.evictions.fetch_add(1, Ordering::Relaxed);
            drop(oldest);
            files = self.files.lock();
        }
    }

    fn enabled(&self) -> bool {
        self.limit.load(Ordering::Relaxed) != 0
    }

    // Reserve up to 4 MiB ahead to amortize the store lock. Evict only for
    // the bytes actually needed. A pinned file stays charged until its last
    // reader returns, so recheck the available space after each eviction.
    fn reserve(&self, file: &mut BodyFile, bytes: usize) -> Option<()> {
        if file.spare >= bytes {
            file.spare -= bytes;
            return Some(());
        }
        let needed = bytes - file.spare;
        loop {
            let mut files = self.files.lock();
            let limit = self.limit.load(Ordering::Relaxed);
            if file.charge.bytes.checked_add(needed)? > limit {
                return None;
            }
            let free = limit.saturating_sub(self.charged.load(Ordering::Relaxed));
            if free >= needed {
                let grant = if free >= 4 << 20 {
                    needed.max(4 << 20)
                } else {
                    needed
                };
                self.charged.fetch_add(grant, Ordering::Relaxed);
                file.charge.bytes += grant;
                file.spare = grant - needed;
                drop(files);
                file.charge.log_usage();
                return Some(());
            }
            let oldest = files.evict_oldest()?;
            drop(files);
            self.evictions.fetch_add(1, Ordering::Relaxed);
            drop(oldest);
        }
    }

    fn publish(&self, table: u64, path: &Path, size: u64, file: BodyFile) {
        let key = Key {
            table,
            name: Arc::from(file_name(path)),
            size,
        };
        let bytes = file.charge.bytes;
        let mut files = self.files.lock();
        if self.charged.load(Ordering::Relaxed) > self.limit.load(Ordering::Relaxed) {
            return;
        }
        let replaced = files.remove(&key);
        files.insert(key, Arc::new(file), bytes);
        drop(files);
        drop(replaced);
        self.fills.fetch_add(1, Ordering::Relaxed);
    }

    pub(super) fn retire(&self, table: u64, names: &HashSet<&str>) {
        if !self.enabled() {
            return;
        }
        let mut files = self.files.lock();
        let keys: Vec<_> = files
            .table_keys(table)
            .filter(|k| names.contains(k.name.as_ref()))
            .cloned()
            .collect();
        let removed: Vec<_> = keys.iter().filter_map(|key| files.remove(key)).collect();
        drop(files);
        self.retires.fetch_add(removed.len(), Ordering::Relaxed);
        drop(removed);
    }

    pub(super) fn drop_table(&self, table: u64) {
        let released = self.files.lock().drop_table(table);
        self.retires.fetch_add(released.len(), Ordering::Relaxed);
        drop(released);
    }

    pub(super) fn probe(
        &self,
        table: u64,
        name: &Arc<str>,
        size: u64,
    ) -> Option<VortexFilterFactory> {
        if !self.enabled() {
            return None;
        }
        let key = Key {
            table,
            name: Arc::clone(name),
            size,
        };
        let Some(resident) = self.files.lock().get(&key) else {
            self.misses.fetch_add(1, Ordering::Relaxed);
            return None;
        };
        let column = Arc::clone(&resident.column);
        let weak = Arc::downgrade(&resident);
        let hits = Arc::clone(&self.hits);
        Some(Box::new(move |expr| {
            let terms = split_disjunction(expr)
                .into_iter()
                .map(|branch| {
                    let (name, term) = substring(branch)?;
                    (name == column.as_ref()).then(|| Finder::new(term.as_bytes()).into_owned())
                })
                .collect::<Option<Vec<_>>>()?;
            let file = Weak::clone(&weak);
            let hits = Arc::clone(&hits);
            let evaluate: VortexCachedFilter = Box::new(move |rows, range, input| {
                let file = file.upgrade()?;
                if file.rows != rows {
                    return None;
                }
                let result = file.evaluate(range, input, &terms)?;
                hits.fetch_add(1, Ordering::Relaxed);
                tracing::trace!(
                    table,
                    tested = input.true_count(),
                    "Evaluated cached body rows"
                );
                Some(result)
            });
            Some(evaluate)
        }))
    }
}

fn substring(expr: &PhysicalExprRef) -> Option<(&str, &str)> {
    let like = expr.downcast_ref::<LikeExpr>()?;
    if like.negated() || like.case_insensitive() {
        return None;
    }
    let pattern = string_value(like.pattern().downcast_ref::<Literal>()?.value())?;
    let term = pattern.strip_prefix('%')?.strip_suffix('%')?;
    if term.is_empty() || term.contains(['%', '_', '\\']) {
        return None;
    }
    Some((like.expr().downcast_ref::<Column>()?.name(), term))
}

struct Charge {
    total: Arc<AtomicUsize>,
    bytes: usize,
}

impl Charge {
    fn log_usage(&self) {
        tracing::debug!(
            charged_bytes = self.total.load(Ordering::Relaxed),
            "Decoded string cache usage"
        );
    }

    fn release(&mut self, bytes: usize) {
        if bytes > 0 {
            self.total.fetch_sub(bytes, Ordering::Relaxed);
            self.bytes -= bytes;
            self.log_usage();
        }
    }
}

impl Drop for Charge {
    fn drop(&mut self) {
        self.release(self.bytes);
    }
}

struct BodyFile {
    column: Arc<str>,
    spare: usize,
    rows: u64,
    slabs: Vec<Slab>,
    // Release the reservation after the last reader drops the data.
    charge: Charge,
}

struct Slab {
    first: u64,
    offsets: Box<[u32]>,
    bytes: Box<[u8]>,
}

impl BodyFile {
    fn new(cache: &BodyCache, column: Arc<str>) -> Self {
        Self {
            column,
            spare: 0,
            rows: 0,
            slabs: Vec::new(),
            charge: Charge {
                total: Arc::clone(&cache.charged),
                bytes: 0,
            },
        }
    }

    fn append(&mut self, cache: &BodyCache, first: u64, batch: &RecordBatch) -> Option<()> {
        if first != self.rows {
            return None;
        }
        if batch.num_rows() == 0 {
            return Some(());
        }
        let column = batch.column_by_name(&self.column)?.as_any();
        if let Some(a) = column.downcast_ref::<StringViewArray>() {
            self.copy(cache, a)
        } else if let Some(a) = column.downcast_ref::<StringArray>() {
            self.copy(cache, a)
        } else {
            self.copy(cache, column.downcast_ref::<LargeStringArray>()?)
        }
    }

    fn copy<'a, T: arrow::array::Array>(&mut self, cache: &BodyCache, a: &'a T) -> Option<()>
    where
        &'a T: ArrayAccessor<Item = &'a str>,
    {
        // A NULL and an empty body are both non-matches for nonempty, positive LIKE.
        let body = |i| if a.is_valid(i) { a.value(i) } else { "" };
        let len = (0..a.len()).try_fold(0usize, |n, i| n.checked_add(body(i).len()))?;
        u32::try_from(len).ok()?;
        let n = a.len().checked_add(1)?;
        let mut cost = len.checked_add(n.checked_mul(size_of::<u32>())?)?;
        if self.slabs.len() == self.slabs.capacity() {
            let extra = self.slabs.capacity().max(4);
            cost = cost.checked_add(extra.checked_mul(size_of::<Slab>())?)?;
            cache.reserve(self, cost)?;
            self.slabs.try_reserve_exact(extra).ok()?;
        } else {
            cache.reserve(self, cost)?;
        }
        let mut bytes = Vec::new();
        let mut offsets = Vec::new();
        bytes.try_reserve_exact(len).ok()?;
        offsets.try_reserve_exact(n).ok()?;
        offsets.push(0);
        for i in 0..a.len() {
            bytes.extend_from_slice(body(i).as_bytes());
            offsets.push(u32::try_from(bytes.len()).ok()?);
        }
        self.slabs.push(Slab {
            first: self.rows,
            bytes: bytes.into_boxed_slice(),
            offsets: offsets.into_boxed_slice(),
        });
        self.rows = self.rows.checked_add(a.len() as u64)?;
        Some(())
    }

    fn finish(mut self, size: u64, minimum: u64, rows: u64) -> Option<Self> {
        if size < minimum || rows == 0 || self.rows != rows {
            return None;
        }
        self.charge.release(self.spare);
        self.spare = 0;
        Some(self)
    }

    #[inline(never)]
    fn evaluate(&self, range: &Range<u64>, input: &Mask, terms: &[Finder<'_>]) -> Option<Mask> {
        if range.end > self.rows || range.end.checked_sub(range.start)? != input.len() as u64 {
            return None;
        }
        let mut bits = BitBufferMut::new_unset(input.len());
        let mut scan = |start: usize, end: usize| -> Option<()> {
            let mut pos = range.start + start as u64;
            let stop = range.start + end as u64;
            let mut index = self
                .slabs
                .partition_point(|s| s.first <= pos)
                .checked_sub(1)?;
            while pos < stop {
                let slab = self.slabs.get(index)?;
                let from = usize::try_from(pos - slab.first).ok()?;
                let to = usize::try_from(stop - slab.first)
                    .ok()?
                    .min(slab.offsets.len() - 1);
                let relative = usize::try_from(pos - range.start).ok()?;
                for (i, pair) in slab.offsets[from..=to].windows(2).enumerate() {
                    let body = &slab.bytes[pair[0] as usize..pair[1] as usize];
                    if terms.iter().any(|term| term.find(body).is_some()) {
                        bits.set(relative + i);
                    }
                }
                pos += (to - from) as u64;
                index += 1;
            }
            Some(())
        };
        match input.slices() {
            AllOr::None => {}
            AllOr::All => scan(0, input.len())?,
            AllOr::Some(slices) => {
                for &(start, end) in slices {
                    scan(start, end)?;
                }
            }
        }
        Some(Mask::from_buffer(bits.freeze()))
    }
}

/// Only the compaction that owns this handle can publish. Dropping it on
/// cancellation, conflict or failed cleanup releases all staged charges.
#[derive(Default)]
pub(crate) struct DecodedWrite(Option<Arc<BodyObserver>>);

impl DecodedWrite {
    pub(crate) fn observer(&self) -> Option<Arc<dyn VortexWriteObserver>> {
        self.0
            .as_ref()
            .map(|observer| Arc::clone(observer) as Arc<dyn VortexWriteObserver>)
    }

    pub(crate) fn commit(self) {
        if let Some(observer) = self.0 {
            let ready = std::mem::take(&mut *observer.ready.lock());
            for (path, size, file) in ready {
                CACHE.publish(observer.table.id, &path, size, file);
            }
        }
    }
}

struct BodyObserver {
    table: Arc<PredicateCache>,
    column: Arc<str>,
    minimum: u64,
    pending: Mutex<HashMap<Path, Option<BodyFile>>>,
    ready: Mutex<Vec<(Path, u64, BodyFile)>>,
}

impl std::fmt::Debug for BodyObserver {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BodyObserver")
            .field("table", &self.table.id)
            .finish_non_exhaustive()
    }
}

impl PredicateCache {
    pub(crate) fn decoded_subset_write(
        self: &Arc<Self>,
        target: usize,
        tier: crate::provider::compaction::Tier,
        input: u64,
    ) -> DecodedWrite {
        match tier {
            crate::provider::compaction::Tier::Small => DecodedWrite::default(),
            crate::provider::compaction::Tier::Mid => self.decoded_write(target, Some(input)),
        }
    }

    /// Pick one recently queried string column per rewrite. Small passes
    /// must not spend the budget while building short-lived outputs.
    pub(crate) fn decoded_write(
        self: &Arc<Self>,
        target: usize,
        input: Option<u64>,
    ) -> DecodedWrite {
        let minimum = (target as u64 / 2).max(SETTLED_BYTES);
        if !CACHE.enabled() || input.is_some_and(|bytes| bytes < minimum) {
            return DecodedWrite::default();
        }
        let column = self
            .seen
            .lock()
            .seen
            .iter()
            .filter(|(key, seen)| {
                seen.last_used.elapsed() <= super::WRITE_CONJUNCT_IDLE
                    && matches!(key.columns.as_slice(), [field] if field.data_type().is_string())
                    && split_disjunction(&key.conjunct)
                        .into_iter()
                        .all(|expr| substring(expr).is_some())
            })
            .max_by_key(|(_, seen)| seen.last)
            .map(|(key, _)| Arc::<str>::from(key.columns[0].name().as_str()));
        DecodedWrite(column.map(|column| {
            Arc::new(BodyObserver {
                table: Arc::clone(self),
                column,
                minimum,
                pending: Mutex::default(),
                ready: Mutex::default(),
            })
        }))
    }
}

impl VortexWriteObserver for BodyObserver {
    fn batch_written(&self, path: &Path, first: u64, batch: &RecordBatch) {
        // One writer per file. Copy outside the map lock so shards can run concurrently.
        let previous = self
            .pending
            .lock()
            .remove(path)
            .unwrap_or_else(|| Some(BodyFile::new(&CACHE, Arc::clone(&self.column))));
        let next = previous.and_then(|mut file| {
            file.append(&CACHE, first, batch)?;
            Some(file)
        });
        self.pending.lock().insert(path.clone(), next);
    }

    fn file_written(
        &self,
        path: &Path,
        size: u64,
        footer: &vortex::file::Footer,
        _partition: Option<&[ScalarValue]>,
        _digest: Option<u128>,
    ) {
        self.finish(path, size, footer.row_count());
    }
}

impl BodyObserver {
    fn finish(&self, path: &Path, size: u64, rows: u64) {
        let Some(Some(file)) = self.pending.lock().remove(path) else {
            return;
        };
        if let Some(file) = file.finish(size, self.minimum, rows) {
            self.ready.lock().push((path.clone(), size, file));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{Array, ArrayRef, BooleanArray};
    use datafusion::logical_expr::{col, lit};
    use datafusion::physical_expr::planner::logical2physical;

    fn publish(cache: &BodyCache, table: u64, path: &Path, size: u64, rows: u64, file: BodyFile) {
        if let Some(file) = file.finish(size, SETTLED_BYTES, rows) {
            cache.publish(table, path, size, file);
        }
    }

    fn batch(bodies: &[Option<&str>]) -> RecordBatch {
        RecordBatch::try_from_iter([(
            "body",
            Arc::new(StringArray::from(bodies.to_vec())) as ArrayRef,
        )])
        .expect("body batch")
    }

    fn file(cache: &BodyCache) -> BodyFile {
        let mut file = BodyFile::new(cache, Arc::from("body"));
        file.append(
            cache,
            0,
            &batch(&[Some("time"), Some("out"), None, Some("TimeOut")]),
        )
        .expect("first slab");
        file.append(
            cache,
            4,
            &batch(&[Some("timeout"), Some(""), Some("Été"), Some("timeout!")]),
        )
        .expect("second slab");
        file
    }

    #[test]
    fn decoded_body_matches_uncached_like_across_masked_slab_boundaries() {
        let cache = BodyCache::default();
        cache.resize(4096);
        publish(
            &cache,
            1,
            &Path::from("part"),
            SETTLED_BYTES,
            8,
            file(&cache),
        );
        let bind = cache
            .probe(1, &Arc::from("part"), SETTLED_BYTES)
            .expect("cached");
        let all = batch(&[
            Some("time"),
            Some("out"),
            None,
            Some("TimeOut"),
            Some("timeout"),
            Some(""),
            Some("Été"),
            Some("timeout!"),
        ]);
        for expr in [
            col("body").like(lit("%timeout%")),
            col("body")
                .like(lit("%Été%"))
                .or(col("body").like(lit("%TimeOut%"))),
        ] {
            let expr = logical2physical(&expr, all.schema().as_ref());
            let result = expr
                .evaluate(&all)
                .expect("uncached")
                .into_array(8)
                .expect("array");
            let truth = result
                .as_any()
                .downcast_ref::<BooleanArray>()
                .expect("booleans");
            let evaluate = bind(&expr).expect("supported");
            for (range, selected) in [
                (0..8, vec![0, 1, 2, 3, 4, 5, 6, 7]),
                (1..8, vec![0, 1, 2, 3, 5]),
                (2..7, vec![]),
            ] {
                let start = usize::try_from(range.start).expect("fixture row");
                let len = usize::try_from(range.end - range.start).expect("fixture length");
                let expected = Mask::from_indices(
                    len,
                    selected.iter().copied().filter(|&i| {
                        let row = start + i;
                        truth.is_valid(row) && truth.value(row)
                    }),
                );
                let input = Mask::from_indices(len, selected);
                assert_eq!(evaluate(8, &range, &input).expect("cache hit"), expected);
                assert!(evaluate(7, &range, &input).is_none());
            }
        }
        for expr in [
            col("body").ilike(lit("%time%")),
            col("body").not_like(lit("%time%")),
            col("body").like(lit("%ti_e%")),
            col("body").like(lit("%%")),
            col("body").like(lit("%ti%me%")),
            col("body").like(lit(r"%ti\%me%")),
            col("body").like(lit("time%")),
            col("body").like(lit(r"%a\_%")),
        ] {
            assert!(bind(&logical2physical(&expr, all.schema().as_ref())).is_none());
        }
    }

    #[test]
    fn decoded_body_limit_includes_pending_and_pinned_files() {
        let cache = BodyCache::default();
        let one = batch(&[Some("abc")]);
        assert!(
            BodyFile::new(&cache, Arc::from("body"))
                .append(&cache, 0, &one)
                .is_none()
        );
        let cost = 4 * size_of::<Slab>() + 2 * size_of::<u32>() + 3;
        cache.resize(cost);
        let mut a = BodyFile::new(&cache, Arc::from("body"));
        a.append(&cache, 0, &one).expect("exact fit");
        assert_eq!(cache.charged.load(Ordering::Relaxed), cost);
        assert!(
            BodyFile::new(&cache, Arc::from("body"))
                .append(&cache, 0, &one)
                .is_none()
        );
        publish(&cache, 3, &Path::from("a"), SETTLED_BYTES, 1, a);
        let key = Key {
            table: 3,
            name: Arc::from("a"),
            size: SETTLED_BYTES,
        };
        let pin = cache.files.lock().get(&key).expect("live scan");
        cache.retire(3, &HashSet::from(["a"]));
        assert!(cache.probe(3, &key.name, key.size).is_none());
        assert!(
            BodyFile::new(&cache, Arc::from("body"))
                .append(&cache, 0, &one)
                .is_none()
        );
        drop(pin);
        assert_eq!(cache.charged.load(Ordering::Relaxed), 0);
        cache.resize(cost - 1);
        assert!(
            BodyFile::new(&cache, Arc::from("body"))
                .append(&cache, 0, &one)
                .is_none()
        );
    }

    #[test]
    fn decoded_body_evicts_lru_and_retires_only_its_own_files() {
        let cache = BodyCache::default();
        cache.resize(4096);
        let first = file(&cache)
            .finish(SETTLED_BYTES, SETTLED_BYTES, 8)
            .expect("valid rows");
        cache.resize(2 * first.charge.bytes);
        let path = Path::from("part");
        let hit = |table| {
            cache
                .probe(table, &Arc::from("part"), SETTLED_BYTES)
                .is_some()
        };
        publish(&cache, 1, &path, SETTLED_BYTES, 8, first);
        publish(&cache, 2, &path, SETTLED_BYTES, 8, file(&cache));
        assert!(hit(1));
        publish(&cache, 3, &path, SETTLED_BYTES, 8, file(&cache));
        assert!(!hit(2));
        assert!(hit(1) && hit(3));
        cache.retire(1, &HashSet::from(["part"]));
        assert!(!hit(1) && hit(3));
        cache.drop_table(3);
        assert_eq!(cache.charged.load(Ordering::Relaxed), 0);
        publish(&cache, 1, &path, SETTLED_BYTES - 1, 8, file(&cache));
        publish(&cache, 2, &path, SETTLED_BYTES, 7, file(&cache));
        assert_eq!(cache.charged.load(Ordering::Relaxed), 0);
        assert!(
            BodyFile::new(&cache, Arc::from("body"))
                .append(&cache, 1, &batch(&[Some("out of order")]))
                .is_none()
        );
    }

    #[test]
    fn decoded_text_preserves_nulls_utf8_and_falls_back_on_escaped_patterns() {
        let cache = BodyCache::default();
        cache.resize(4096);
        let values = vec![Some("é🦀é"), Some(""), None, Some("É🦀é"), Some("é%_")];
        for column in [
            Arc::new(StringArray::from(values.clone())) as ArrayRef,
            Arc::new(LargeStringArray::from(values.clone())),
            Arc::new(StringViewArray::from(values.clone())),
        ] {
            let batch = RecordBatch::try_from_iter([("message", column)]).expect("string column");
            let mut decoded = BodyFile::new(&cache, Arc::from("message"));
            decoded.append(&cache, 0, &batch).expect("copy");
            publish(&cache, 1, &Path::from("file"), SETTLED_BYTES, 5, decoded);
            let bind = cache
                .probe(1, &Arc::from("file"), SETTLED_BYTES)
                .expect("file");
            let like = |s: &str| {
                // Physical planning expects the analyzer to have coerced both operands.
                let pattern = ScalarValue::from(s)
                    .cast_to(batch.column(0).data_type())
                    .expect("string pattern matching the column type");
                logical2physical(&col("message").like(lit(pattern)), batch.schema().as_ref())
            };
            let test = bind(&like("%é🦀%")).expect("supported");
            assert_eq!(
                test(5, &(0..5), &Mask::new_true(5)).expect("evaluate"),
                Mask::from_indices(5, [0])
            );
            for pattern in [r"%é\%%", r"%é\_%", r"%é\\%"] {
                assert!(bind(&like(pattern)).is_none());
            }
            cache.retire(1, &HashSet::from(["file"]));
            assert_eq!(cache.charged.load(Ordering::Relaxed), 0);
            assert!(test(5, &(0..5), &Mask::new_true(5)).is_none());
        }
    }

    fn require_process_per_test(why: &str) {
        assert!(
            std::env::var("NEXTEST_EXECUTION_MODE").as_deref() == Ok("process-per-test"),
            "{why}. Run cargo nextest run -p cayenne --lib decoded_body"
        );
    }

    #[test]
    fn decoded_write_publishes_only_on_commit_and_small_passes_never_evict() {
        use crate::provider::compaction::Tier;

        require_process_per_test("This test installs the shared decoded cache");
        let table = Arc::new(PredicateCache::default());
        let other = Arc::new(PredicateCache::default());
        let batch = batch(&[Some("alpha"), Some("beta")]);
        let expr = logical2physical(&col("body").like(lit("%eta%")), batch.schema().as_ref());
        let target = 64 << 20;
        let size = 128 << 20;
        let path = Path::from("file");
        let name = Arc::from("file");
        CACHE.resize(4096);
        assert!(table.decoded_write(target, None).observer().is_none());
        table.observe_scan(Some(&expr), &batch.schema());
        assert!(other.decoded_write(target, None).observer().is_none());
        // A large target raises the admission threshold above the absolute floor.
        assert!(
            table
                .decoded_subset_write(512 << 20, Tier::Mid, (256 << 20) - 1)
                .observer()
                .is_none()
        );
        assert!(
            table
                .decoded_subset_write(512 << 20, Tier::Mid, 256 << 20)
                .observer()
                .is_some()
        );

        let write = || {
            let stage = table.decoded_subset_write(target, Tier::Mid, size);
            let observer = stage.0.as_ref().expect("eligible");
            observer.batch_written(&path, 0, &batch);
            observer.finish(&path, size, 2);
            stage
        };
        let aborted = write();
        assert!(CACHE.probe(table.id, &name, size).is_none());
        let cost = decoded_cache_counters().charged;
        assert!(cost > 0);
        drop(aborted);
        assert_eq!(decoded_cache_counters().charged, 0);
        CACHE.resize(cost);
        write().commit();
        assert_eq!(decoded_cache_counters().fills, 1);
        assert!(
            table
                .decoded_subset_write(target, Tier::Small, size * 2)
                .observer()
                .is_none()
        );
        assert!(
            table
                .decoded_subset_write(target, Tier::Mid, size - 1)
                .observer()
                .is_none()
        );
        assert!(CACHE.probe(table.id, &name, size).is_some());
        assert_eq!(decoded_cache_counters().evictions, 0);
        table.retire([&path]);
        assert_eq!(decoded_cache_counters().charged, 0);
        assert_eq!(decoded_cache_counters().retires, 1);
    }
}
