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

//! In-memory CDC durability tier (`cdc_durability: memory`).
//!
//! On the inline CDC write path, memory mode appends each validated batch to
//! this RAM tier instead of persisting a per-batch durable metastore BLOB, and
//! defers the source slot ack until a periodic/cap-triggered checkpoint flushes
//! the tier to a durable Vortex file. The tier is held on the provider as a
//! sibling [`arc_swap::ArcSwap`] of the existing `inlined_cache`, so a write is
//! an O(1) `Arc` swap and reads union the tier under the listing fence with
//! zero copy.
//!
//! The tombstone maps are structurally-shared persistent maps ([`im::HashMap`],
//! HAMT) so an append shares structure with the prior tier instead of deep-copying
//! the accumulated corpus — the per-append cost is O(incoming · log tier), not
//! O(tier). Combined with the bounded fence section in `append_to_mem_tier`, the
//! whole append is therefore cheap regardless of tier size (the per-append clone
//! was the dominant write-phase cost before this change).
//!
//! Crash model: the tier is pure RAM and is DISCARDED on crash/restart. The
//! source slot is the single source of truth — it holds at most the
//! last-checkpointed LSN, so on restart the source re-streams every WAL record
//! past that point and the PK-idempotent CDC apply converges exactly-once. The
//! [`SlotAdvancer`] callback enforces the load-bearing invariant: the slot
//! advances ONLY after the covering checkpoint's Vortex+metastore writes are
//! durable.

use std::sync::Arc;
use std::time::Instant;

use arc_swap::ArcSwap;
use arrow::record_batch::RecordBatch;
use arrow_schema::Schema;
use async_trait::async_trait;
use datafusion_common::Statistics;
use hash_index::XxHash3BuildHasher;
use im::HashMap as PersistentHashMap;

/// One immutable run of a [`TombstoneRuns`]: key -> max delete sequence.
type TombstoneRun<K> = std::collections::HashMap<K, i64, XxHash3BuildHasher>;

/// Runs merged inline on append stay at or below this many keys; larger runs
/// are left as they are until a checkpoint rebuilds the tier.
const INLINE_MERGE_MAX_KEYS: usize = 2_000_000;

/// A tombstone map held as immutable runs, so a new tier version shares every
/// run of the previous one by `Arc` and an append never copies shared state.
///
/// A key's delete sequence is the maximum over every run that holds it, so
/// lookups do not depend on run order. An append pushes the segment's keys as
/// a new run and then folds the newest runs together while the older one is at
/// most twice the newer (size-tiered), keeping the run count logarithmic; the
/// fold copies only those small runs. Runs are never empty.
#[derive(Debug, Clone)]
pub(crate) struct TombstoneRuns<K> {
    runs: Vec<Arc<TombstoneRun<K>>>,
}

impl<K> Default for TombstoneRuns<K> {
    fn default() -> Self {
        Self { runs: Vec::new() }
    }
}

impl<K: std::hash::Hash + Eq + Clone> TombstoneRuns<K> {
    pub(crate) fn is_empty(&self) -> bool {
        self.runs.is_empty()
    }

    /// The key's delete sequence: the maximum over the runs that hold it.
    pub(crate) fn get<Q>(&self, key: &Q) -> Option<&i64>
    where
        K: std::borrow::Borrow<Q>,
        Q: std::hash::Hash + Eq + ?Sized,
    {
        let mut best: Option<&i64> = None;
        for run in &self.runs {
            if let Some(sequence) = run.get(key)
                && best.is_none_or(|current| sequence > current)
            {
                best = Some(sequence);
            }
        }
        best
    }

    #[cfg(test)]
    pub(crate) fn contains_key<Q>(&self, key: &Q) -> bool
    where
        K: std::borrow::Borrow<Q>,
        Q: std::hash::Hash + Eq + ?Sized,
    {
        self.runs.iter().any(|run| run.contains_key(key))
    }

    /// Every key of every run; a key held by several runs repeats.
    pub(crate) fn keys(&self) -> impl Iterator<Item = &K> + '_ {
        self.runs.iter().flat_map(|run| run.keys())
    }

    /// Every entry of every run; a key held by several runs repeats, each with
    /// its run's sequence. For consumers that fold with a per-key maximum.
    pub(crate) fn entries(&self) -> impl Iterator<Item = (&K, i64)> + '_ {
        self.runs
            .iter()
            .flat_map(|run| run.iter().map(|(key, &sequence)| (key, sequence)))
    }

    /// Every entry's sequence, including entries a newer run raised. A minimum
    /// over these is at or below the minimum over the per-key maxima.
    pub(crate) fn all_sequences(&self) -> impl Iterator<Item = i64> + '_ {
        self.runs.iter().flat_map(|run| run.values().copied())
    }

    /// Each key once with its delete sequence. Builds a fused copy when the
    /// map has more than one run.
    pub(crate) fn fused(&self) -> Vec<(&K, i64)> {
        if let [run] = self.runs.as_slice() {
            return run.iter().map(|(key, &sequence)| (key, sequence)).collect();
        }
        let mut fused: std::collections::HashMap<&K, i64, XxHash3BuildHasher> =
            std::collections::HashMap::with_hasher(XxHash3BuildHasher);
        for run in &self.runs {
            for (key, &sequence) in run.iter() {
                let entry = fused.entry(key).or_insert(sequence);
                if sequence > *entry {
                    *entry = sequence;
                }
            }
        }
        fused.into_iter().collect()
    }

    /// The number of distinct keys.
    #[cfg(test)]
    pub(crate) fn len(&self) -> usize {
        match self.runs.as_slice() {
            [] => 0,
            [run] => run.len(),
            _ => self.fused().len(),
        }
    }

    /// Raise `key` to at least `sequence`. Writes the newest run in place when
    /// this map owns it alone, as a map being built does; otherwise pushes a
    /// one-key run through the size-tiered fold, so the run count stays
    /// logarithmic even when every insert lands on a shared map.
    pub(crate) fn insert_max(&mut self, key: K, sequence: i64) {
        if let Some(run) = self.runs.last_mut().and_then(Arc::get_mut) {
            let entry = run.entry(key).or_insert(sequence);
            if sequence > *entry {
                *entry = sequence;
            }
            return;
        }
        let mut run = TombstoneRun::with_hasher(XxHash3BuildHasher);
        run.insert(key, sequence);
        self.push_run(run);
    }

    fn push_run(&mut self, run: TombstoneRun<K>) {
        if run.is_empty() {
            return;
        }
        let mut newest = run;
        while let Some(previous) = self.runs.last() {
            if previous.len() > newest.len().saturating_mul(2)
                || previous.len().saturating_add(newest.len()) > INLINE_MERGE_MAX_KEYS
            {
                break;
            }
            let Some(previous) = self.runs.pop() else {
                break;
            };
            newest = Self::merge_runs(previous, newest);
        }
        self.runs.push(Arc::new(newest));
    }

    fn merge_runs(previous: Arc<TombstoneRun<K>>, newest: TombstoneRun<K>) -> TombstoneRun<K> {
        let mut merged = Arc::try_unwrap(previous).unwrap_or_else(|shared| (*shared).clone());
        merged.reserve(newest.len());
        for (key, sequence) in newest {
            let entry = merged.entry(key).or_insert(sequence);
            if sequence > *entry {
                *entry = sequence;
            }
        }
        merged
    }

    fn append_runs(&mut self, other: &Self) {
        self.runs.extend(other.runs.iter().cloned());
    }

    #[cfg(test)]
    pub(crate) fn run_count(&self) -> usize {
        self.runs.len()
    }

    #[cfg(test)]
    pub(crate) fn shares_runs_with(&self, other: &Self) -> bool {
        self.runs
            .iter()
            .any(|run| other.runs.iter().any(|theirs| Arc::ptr_eq(run, theirs)))
    }
}

/// In-RAM tombstones for one mem tier, mirroring the strategy split that
/// `load_inlined_deletion_maps` produces for the durable inline path. Each map
/// records the highest delete sequence seen per key (the same merge-on-read
/// semantics: a scanned data row at `data_sequence` is hidden iff some tombstone
/// for its key has `delete_sequence >= data_sequence`).
///
/// Both maps are [`TombstoneRuns`]: immutable runs shared by `Arc`, so cloning
/// the aggregate for a new tier version or a scan view copies only the run list,
/// an append adds a run instead of copying shared nodes, and dropping an old
/// version frees only the runs no newer version kept.
///
/// The authoritative `superseded` row-delta count is carried separately on the
/// tier (NOT recomputed from these maps): the i64 and byte-key encodings of the
/// same `Int64Pk` deletion would double-count, and position deletes are not
/// represented here (memory mode runs only for the key-based merge-on-read
/// shape; partitioned/position tables stay on the durable path).
#[derive(Debug, Clone, Default)]
pub(crate) struct InMemTombstones {
    /// `Int64Pk` strategy: PK value -> max delete sequence.
    pub(crate) int64_pk: TombstoneRuns<i64>,
    /// `RowConverterBased` strategy: committed row-key bytes -> max delete sequence.
    pub(crate) row_keys: TombstoneRuns<Box<[u8]>>,
}

impl InMemTombstones {
    /// Closed `[min,max]` of all deleted `Int64Pk` keys, or `None` when no
    /// `Int64Pk` tombstone is present. A sound superset of the keys the filter
    /// could remove (mirrors `DeletionIndex::deleted_key_range`). The scan-side
    /// disjoint gate calls this on the `InlinedDeletionMaps` view (an alias of
    /// this type) — one implementation, no parity to track by hand.
    pub(crate) fn int64_deleted_key_range(&self) -> Option<(i64, i64)> {
        let mut iter = self.int64_pk.keys().copied();
        let first = iter.next()?;
        let mut lo = first;
        let mut hi = first;
        for k in iter {
            lo = lo.min(k);
            hi = hi.max(k);
        }
        Some((lo, hi))
    }

    /// The SMALLEST delete sequence among the still-pending (un-checkpointed)
    /// tombstones in this tier aggregate, across both strategies, or `None` when
    /// there are none.
    ///
    /// This is the floor a protected-snapshot compaction fence MUST stay strictly
    /// below. A later apply's delete can fold into the DURABLE deletion index
    /// ahead of an earlier apply's (off-fence / cross-shard commit reorder — the
    /// anti-pattern `table.rs`'s checkpoint-threshold comment documents), so the
    /// durable max can sit ABOVE a delete that is still pending here and NOT baked
    /// into a merged snapshot's files. Fencing at/above such a pending delete tags
    /// the merged snapshot as having applied it, so the scan skips it forever
    /// (`delete_seq <= threshold`) and resurrects the deleted row — a durable
    /// over-count. Read over every run's entries, so a sequence a newer run raised
    /// still counts: the result is at or below the smallest per-key maximum,
    /// which only holds the fence lower.
    pub(crate) fn min_delete_sequence(&self) -> Option<i64> {
        self.int64_pk
            .all_sequences()
            .chain(self.row_keys.all_sequences())
            .min()
    }

    /// Merge `other`'s tombstones into `self`, keeping the max delete sequence
    /// per key: `other`'s runs are shared, not copied, and a lookup takes the
    /// maximum over all runs. It is the cross-shard union step
    /// (`ShardedMemTier::union_tombstones`), where each shard owns a disjoint
    /// key set.
    pub(crate) fn merge_from(&mut self, other: &InMemTombstones) {
        self.int64_pk.append_runs(&other.int64_pk);
        self.row_keys.append_runs(&other.row_keys);
    }

    /// Fold one segment's tombstones into `self`, keeping the per-key max delete
    /// sequence. Every key in `seg` was deleted at the SAME `seg.delete_sequence`
    /// (a segment is one CDC apply, which reserved one delete sequence), so the
    /// segment becomes one run at that sequence.
    pub(crate) fn merge_segment(&mut self, seg: &SegmentTombstones) {
        let seq = seg.delete_sequence;
        if !seg.int64_pk.is_empty() {
            let mut run =
                TombstoneRun::with_capacity_and_hasher(seg.int64_pk.len(), XxHash3BuildHasher);
            run.extend(seg.int64_pk.keys().map(|&pk| (pk, seq)));
            self.int64_pk.push_run(run);
        }
        if !seg.row_keys.is_empty() {
            let mut run =
                TombstoneRun::with_capacity_and_hasher(seg.row_keys.len(), XxHash3BuildHasher);
            run.extend(seg.row_keys.keys().map(|key| (key.clone(), seq)));
            self.row_keys.push_run(run);
        }
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.int64_pk.is_empty() && self.row_keys.is_empty()
    }
}

/// ONE CDC apply's tombstones, split into the part that is derivable from the
/// incoming batch alone (the deduplicated deleted-key SETS) and the part that is
/// reserved under the publish lock (the single `delete_sequence`).
///
/// Every superseded key in one apply is hidden at the SAME reserved
/// `delete_sequence` (the apply reserves exactly one delete sequence, strictly
/// below its data sequence so the fresh rows survive their own tombstones), so a
/// segment's tombstones are a *uniform* `delete_sequence` over a key set — there
/// is no per-key sequence variation within a segment. Storing the key sets
/// separately from the scalar is what lets the expensive O(batch) HAMT BUILD of
/// the key sets run OFF the `mem_tier_publish_lock`
/// ([`crate::provider::CayenneTableProvider::prepare_segment_tombstones`]), with
/// only the cheap [`Self::stamp`] of the reserved sequence happening under the
/// lock. The keys carry `()` values (a set, not a map) so the placeholder/late
/// sequence can never be misread as a real delete sequence; the authoritative
/// sequence is always the explicit `delete_sequence` field.
///
/// The tier-level aggregate stays an [`InMemTombstones`] (a real per-key
/// max-sequence map, folded via [`InMemTombstones::merge_segment`]), so every
/// scan-side consumer is byte-for-byte unchanged — only the per-segment delta
/// representation differs.
#[derive(Debug, Clone)]
pub(crate) struct SegmentTombstones {
    /// `Int64Pk` strategy: the set of deleted PK values (built off-lock).
    int64_pk: PersistentHashMap<i64, (), XxHash3BuildHasher>,
    /// `RowConverterBased` strategy: the set of deleted row-key bytes (off-lock).
    row_keys: PersistentHashMap<Box<[u8]>, (), XxHash3BuildHasher>,
    /// The single reserved delete sequence applied to EVERY key above. Set to a
    /// placeholder by the off-lock builder and overwritten by [`Self::stamp`]
    /// under the publish lock once the real sequence is reserved.
    delete_sequence: i64,
}

impl Default for SegmentTombstones {
    fn default() -> Self {
        Self {
            int64_pk: PersistentHashMap::with_hasher(XxHash3BuildHasher),
            row_keys: PersistentHashMap::with_hasher(XxHash3BuildHasher),
            // No keys yet, so the sequence is irrelevant until `stamp`.
            delete_sequence: 0,
        }
    }
}

impl SegmentTombstones {
    /// Build the deleted-key SETS from one apply's `Int64Pk` keys (off-lock). The
    /// `delete_sequence` stays at the placeholder until [`Self::stamp`]; the set
    /// values are `()`, so the placeholder is structurally unobservable.
    pub(crate) fn from_int64_keys(keys: impl IntoIterator<Item = i64>) -> Self {
        let mut int64_pk = PersistentHashMap::with_hasher(XxHash3BuildHasher);
        for pk in keys {
            int64_pk.insert(pk, ());
        }
        Self {
            int64_pk,
            row_keys: PersistentHashMap::with_hasher(XxHash3BuildHasher),
            delete_sequence: 0,
        }
    }

    /// Build the deleted-key SETS from one apply's row keys (off-lock). Takes
    /// owned `Box<[u8]>` keys so the byte allocation happens off the publish lock.
    pub(crate) fn from_row_keys(keys: impl IntoIterator<Item = Box<[u8]>>) -> Self {
        let mut row_keys = PersistentHashMap::with_hasher(XxHash3BuildHasher);
        for key in keys {
            row_keys.insert(key, ());
        }
        Self {
            int64_pk: PersistentHashMap::with_hasher(XxHash3BuildHasher),
            row_keys,
            delete_sequence: 0,
        }
    }

    /// Late-bind the reserved `delete_sequence` under the publish lock. O(1): the
    /// key sets were already built off-lock; this only records the scalar that
    /// [`InMemTombstones::merge_segment`] applies to every key.
    pub(crate) fn stamp(&mut self, delete_sequence: i64) {
        self.delete_sequence = delete_sequence;
    }

    /// The deleted `Int64Pk` keys in this segment (empty for the row-key strategy).
    /// A scan-view build hides exactly these keys in the segments it reuses from
    /// its previous build.
    pub(crate) fn int64_keys(&self) -> impl Iterator<Item = i64> + '_ {
        self.int64_pk.keys().copied()
    }

    /// The deleted row keys in this segment, in the encoding the visibility
    /// filter compares (empty for the `Int64Pk` strategy).
    pub(crate) fn row_keys(&self) -> impl Iterator<Item = &[u8]> + '_ {
        self.row_keys.keys().map(AsRef::as_ref)
    }

    /// The delete sequence stamped on every key of this segment. Meaningful only
    /// when the segment carries keys (an empty set is never stamped).
    pub(crate) fn delete_sequence(&self) -> i64 {
        self.delete_sequence
    }

    /// Whether this segment carries no `Int64Pk` tombstone keys.
    pub(crate) fn is_int64_empty(&self) -> bool {
        self.int64_pk.is_empty()
    }

    /// Whether this segment carries no row-key tombstone keys.
    pub(crate) fn is_row_keys_empty(&self) -> bool {
        self.row_keys.is_empty()
    }

    /// Whether `other` is this same set of tombstones: a clone of it, sharing its
    /// key sets, at the same delete sequence. Two equal sets built separately are
    /// not the same.
    fn is_same(&self, other: &Self) -> bool {
        self.delete_sequence == other.delete_sequence
            && self.int64_pk.ptr_eq(&other.int64_pk)
            && self.row_keys.ptr_eq(&other.row_keys)
    }
}

/// One appended segment: the batches written by a single CDC apply, retained by
/// `Arc` pointer (never deep-copied — the [`MemTier::append_segment`] swap clones
/// only the outer `Vec` of `Arc`s, the O(N)-clone lesson).
#[derive(Debug, Clone)]
pub(crate) struct MemSegment {
    pub(crate) batches: Arc<Vec<RecordBatch>>,
    /// The inline data sequence assigned to this segment's rows (the visibility
    /// watermark used by the merge-on-read deletion filter).
    pub(crate) data_sequence: i64,
    /// Exact min/max over this segment's batches for predicate-based pruning.
    pub(crate) statistics: Arc<Statistics>,
    /// This segment's OWN tombstone delta (the on-conflict deletions of the batch
    /// that produced it), kept per-segment — not just folded into the tier-level
    /// aggregate — so a partial checkpoint ([`MemTier::retain_after`]) can rebuild
    /// the survivors' aggregate tombstones without re-flushing the durable prefix.
    /// Carried as a [`SegmentTombstones`] (deleted-key SET + the apply's single
    /// reserved `delete_sequence`) rather than a per-key map: a segment is one
    /// CDC apply whose keys all share one delete sequence, and keeping the key
    /// set separate from the scalar lets the key SET be built off the publish
    /// lock. Cheap to carry: the sets are `im::HashMap` (O(1) structural clone).
    pub(crate) tombstones: SegmentTombstones,
    /// This segment's resident byte cost ([`RetainedBytes`]), for budget release
    /// accounting on a partial clear.
    ///
    /// [`RetainedBytes`]: arrow_tools::batch_bytes::RetainedBytes
    pub(crate) bytes: u64,
    /// This segment's row count.
    pub(crate) rows: u64,
    /// Rows this segment's upsert superseded (carried, not recomputed).
    pub(crate) superseded: u64,
    /// The SHARED, per-APPLY slot-ack epoch this segment belongs to — the single
    /// epoch axis across all N shards (§3.4 Fix 1). One CDC apply fans into N
    /// shard appends; every one of them stamps the SAME `source_position`, so the
    /// checkpoint can reconcile durable coverage across shards on one commensurable
    /// quantity (the runtime's slot deferral keys on it). `None` at N==1 (the
    /// single-shard path keeps using `MemTier::epoch` as the slot-ack currency, so
    /// behavior is byte-identical) and for the position-based / non-sharded append.
    pub(crate) source_position: Option<u64>,
    /// The segment's secondary indexes, one per batch, when the table declares
    /// `indexes` in memory mode. Carried with the segment into every tier version
    /// that keeps it, so a scan's captured tier always has the index matching
    /// its batches.
    pub(crate) index: Option<Arc<crate::provider::mem_tier_index::SegmentIndex>>,
}

/// Exact per-column min/max over a segment's batches, for predicate pruning.
/// An empty batch list has nothing to describe, so it reports unknown.
fn segment_statistics(batches: &[RecordBatch]) -> Arc<Statistics> {
    batches.first().map_or_else(
        || Arc::new(Statistics::new_unknown(&Schema::empty())),
        |first| {
            Arc::new(
                crate::provider::file_pruning::statistics_from_record_batches(
                    first.schema_ref(),
                    batches,
                ),
            )
        },
    )
}

impl MemSegment {
    /// Whether `other` is this same segment — a clone of it, as every tier
    /// version an append builds carries — rather than one rebuilt from it.
    fn is_same(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.batches, &other.batches)
            && self.data_sequence == other.data_sequence
            && self.tombstones.is_same(&other.tombstones)
    }
}

/// A checkpoint's fold of its survivors' tombstones, built ahead of the
/// listing fence by [`MemTier::prepare_retain`].
pub(crate) struct PreparedRetain {
    /// The tier version the fold was built from.
    base: Arc<MemTier>,
    flushed_segment_count: usize,
    /// `base.segments[flushed_segment_count..]` folded.
    tombstones: InMemTombstones,
}

impl PreparedRetain {
    /// Whether `tier` is this fold's base plus segments appended since, for a
    /// checkpoint that flushed `flushed_segment_count` segments: the fold then
    /// covers exactly `tier`'s survivors up to the base's length.
    fn extends_to(&self, tier: &MemTier, flushed_segment_count: usize) -> bool {
        let covered = self.base.segments.len();
        self.flushed_segment_count == flushed_segment_count
            && flushed_segment_count <= covered
            && covered <= tier.segments.len()
            && self.base.segments[flushed_segment_count..]
                .iter()
                .zip(&tier.segments[flushed_segment_count..covered])
                .all(|(folded, live)| folded.is_same(live))
    }
}

/// The in-memory CDC tier for one table. Immutable once constructed: every
/// mutation produces a new `Arc<MemTier>` that is stored into the provider's
/// `ArcSwap`, so concurrent readers always observe a consistent snapshot and a
/// writer's swap is O(1).
#[derive(Debug, Clone)]
pub(crate) struct MemTier {
    /// Append-log of segments. `Arc<Vec<MemSegment>>` so a swap rebuilds only
    /// the outer Vec (cloning `Arc<Vec<RecordBatch>>` element pointers), never
    /// the batch data.
    pub(crate) segments: Arc<Vec<MemSegment>>,
    /// In-RAM tombstones accumulated across this tier's segments. Held as
    /// structurally-shared persistent maps ([`InMemTombstones`] over
    /// [`im::HashMap`]), so [`MemTier::append_segment`]'s clone of this field is
    /// an O(1) `Arc` bump of the HAMT root — the accumulated corpus is never
    /// deep-copied per append (the prior O(tier) write tax).
    pub(crate) tombstones: InMemTombstones,
    /// Sum of the segments' resident bytes ([`MemSegment::bytes`]) — the cap
    /// dimension checked against the per-table + global byte budget.
    pub(crate) bytes: u64,
    /// Total retained rows (observability + the row cap).
    pub(crate) rows: u64,
    /// Authoritative superseded-row count carried across appends (NOT recomputed
    /// from `tombstones`, which would double-count the two `Int64Pk` encodings).
    pub(crate) superseded: u64,
    /// Monotonic mem-tier epoch. Each append advances the live tier; a checkpoint
    /// flushes every segment up to and including the snapshotted epoch and fires
    /// [`SlotAdvancer::on_checkpoint_durable`] with that epoch only after the
    /// durable fence. NOT a content version — a checkpoint clear changes the
    /// tier's contents while PRESERVING this epoch; cache keys use [`Self::version`].
    pub(crate) epoch: u64,
    /// Wall-clock instant the OLDEST un-checkpointed segment was appended, used
    /// by the age cap to bound the crash-replay window for cold tables. `None`
    /// when the tier is empty.
    pub(crate) oldest_append: Option<Instant>,
    /// Monotonic CONTENT version: bumped on every construction that changes the
    /// tier's contents (append AND the post-checkpoint retain), unlike `epoch`
    /// which is preserved across a clear. Cache keys that must distinguish "same
    /// epoch, different tombstones" (the merged-scan-deletions memo) key on this.
    pub(crate) version: u64,
    /// The ingestion/immutable split point: `segments[0..sealed_segments]` are the
    /// IMMUTABLE piece — already durably shadowed by a **seal**
    /// ([`crate::provider::CayenneTableProvider::seal_mem_tier_durable`]) into the
    /// unpublished inline corpus, so the source slot has been (or may be) advanced
    /// past them. `segments[sealed_segments..]` are the ACTIVE ingestion piece —
    /// appended since the last seal and NOT yet durable, so a crash re-streams them
    /// from the source. Reads union BOTH halves identically (the split is invisible
    /// to the scan path); it only governs which segments a seal still needs to
    /// persist and lets a checkpoint reason about what is already durable. Appends
    /// only ever push to the end (never sealed), so `sealed_segments <=
    /// segments.len()` always; a checkpoint's [`Self::retain_after`] drops the
    /// flushed prefix and lowers this by the flushed count.
    pub(crate) sealed_segments: usize,
}

impl MemTier {
    /// An empty tier at epoch 0 (the provider's initial state in every mode;
    /// only ever appended to when `cdc_durability: memory`).
    pub(crate) fn empty() -> Self {
        Self {
            segments: Arc::new(Vec::new()),
            tombstones: InMemTombstones::default(),
            bytes: 0,
            rows: 0,
            superseded: 0,
            epoch: 0,
            oldest_append: None,
            version: 0,
            sealed_segments: 0,
        }
    }

    #[must_use]
    pub(crate) fn is_empty(&self) -> bool {
        self.segments.is_empty() && self.tombstones.is_empty()
    }

    /// Produce a new tier with one segment + its tombstones appended, advancing
    /// the epoch. Clones only the outer `Vec<MemSegment>` (Arc-pointer copies) and
    /// the persistent tombstone maps' HAMT roots (O(1) `Arc` bumps) — never the
    /// batch data and never the accumulated tombstone corpus.
    /// `incoming_bytes`/`incoming_rows`/`superseded` are the caller's measured
    /// deltas for this batch. `tombstones` is this apply's [`SegmentTombstones`]
    /// (key set built off the publish lock, sequence already stamped); it is moved
    /// into the new segment after its keys are folded into the tier aggregate.
    /// Test-only convenience: append a segment with no shared per-apply
    /// `source_position` (the production path uses
    /// [`Self::append_segment_with_source_position`] directly).
    #[cfg(test)]
    #[must_use]
    pub(crate) fn append_segment(
        &self,
        batches: Arc<Vec<RecordBatch>>,
        data_sequence: i64,
        tombstones: SegmentTombstones,
        incoming_bytes: u64,
        incoming_rows: u64,
        superseded: u64,
    ) -> Self {
        self.append_segment_with_source_position(
            batches,
            data_sequence,
            tombstones,
            incoming_bytes,
            incoming_rows,
            superseded,
            None,
            None,
        )
    }

    /// `append_segment`, additionally stamping the shared per-apply slot-ack epoch
    /// (`source_position`) on the new segment (§3.4 Fix 1). At N==1 callers pass
    /// `None` (the single-shard path keeps `MemTier::epoch` as the slot-ack axis,
    /// byte-identical). At N>1 every shard append of one apply passes the SAME
    /// value so the checkpoint reconciles cross-shard durable coverage on one axis.
    /// `index` is the new segment's secondary index, built off the publish lock.
    #[must_use]
    #[expect(clippy::too_many_arguments)]
    pub(crate) fn append_segment_with_source_position(
        &self,
        batches: Arc<Vec<RecordBatch>>,
        data_sequence: i64,
        tombstones: SegmentTombstones,
        incoming_bytes: u64,
        incoming_rows: u64,
        superseded: u64,
        source_position: Option<u64>,
        index: Option<Arc<crate::provider::mem_tier_index::SegmentIndex>>,
    ) -> Self {
        let statistics = segment_statistics(batches.as_ref());

        // O(1): clones the persistent maps' HAMT roots (Arc bumps), NOT the
        // accumulated corpus. `merge_segment` then applies only the incoming
        // segment's keys (at its single stamped sequence) against the
        // structurally-shared base. Fold BEFORE moving `tombstones` into the
        // segment below.
        let mut merged_tombstones = self.tombstones.clone();
        merged_tombstones.merge_segment(&tombstones);

        let mut segments = Vec::with_capacity(self.segments.len() + 1);
        segments.extend(self.segments.iter().cloned());
        segments.push(MemSegment {
            batches,
            data_sequence,
            statistics,
            tombstones,
            bytes: incoming_bytes,
            rows: incoming_rows,
            superseded,
            source_position,
            index,
        });

        Self {
            segments: Arc::new(segments),
            tombstones: merged_tombstones,
            bytes: self.bytes.saturating_add(incoming_bytes),
            rows: self.rows.saturating_add(incoming_rows),
            superseded: self.superseded.saturating_add(superseded),
            epoch: self.epoch + 1,
            oldest_append: self.oldest_append.or_else(|| Some(Instant::now())),
            version: self.version + 1,
            // The appended segment is the newest, so it joins the ACTIVE ingestion
            // piece (never retroactively sealed): the seal boundary is unchanged.
            sealed_segments: self.sealed_segments,
        }
    }

    /// Rebuild this tier keeping, per batch, only the rows `keep_batch` returns —
    /// the in-RAM equivalent of a deletion vector for a `mode: memory` table,
    /// where the mem-tier is the permanent store and there is no durable tier for
    /// a deletion sink to write into (#12008).
    ///
    /// Returns the rebuilt tier and the number of RAW rows it dropped — a physical
    /// figure. A caller reporting `rows affected` to a user must resolve visibility
    /// itself, which is why the closure is handed the segment's `data_sequence`:
    /// that is the watermark a tombstone is compared against, so it is what lets a
    /// caller ask which of the rows it is about to drop a scan would have served.
    /// See `delete_mem_tier_rows_matching`, which does exactly that.
    ///
    /// EVERY SEGMENT IS PRESERVED, even one whose rows are all removed, so the
    /// per-segment tombstones stay consistent with the tier-level aggregate carried
    /// over below. Scans do not read the per-segment copies — `mem_tier_deletion_maps`
    /// serves the aggregate — so dropping an emptied segment would not change what a
    /// query returns today. What it would corrupt is any consumer that RE-FOLDS the
    /// aggregate from the segments: `retain_after` and `unsealed_view` both rebuild
    /// it that way, and a tombstone missing from that fold stops hiding the older
    /// version it was written for. Neither runs in memory mode, which is the only
    /// caller today — this keeps the two representations in agreement rather than
    /// relying on that staying true.
    ///
    /// A segment left with no batches is skipped by the scan
    /// (`visible_mem_tier_segments_unpruned` pushes only non-empty batch lists), so
    /// keeping it costs one empty `Vec` and no data. The tier-level `tombstones`
    /// aggregate is carried over untouched rather than re-folded for the same
    /// reason the segments are kept: its inputs are exactly the per-segment
    /// tombstones, and this rebuild changes none of them.
    ///
    /// `superseded` is likewise carried per segment: it counts rows this segment's
    /// upsert superseded in OLDER segments, which removing this segment's own rows
    /// does not change.
    ///
    /// A segment that loses no row keeps its `Arc`s verbatim — no statistics
    /// recompute and no batch copy — so a predicate matching a few segments costs
    /// nothing on the rest. Within a segment that does, a batch that loses no row
    /// keeps its secondary index, and `reindex` indexes each batch that does.
    ///
    /// A segment that does lose rows has its statistics RECOMPUTED rather than
    /// inherited, and neither way of inheriting them works. Kept `Exact`, an
    /// inherited min/max advertises a bound no surviving row satisfies, and these
    /// statistics answer `MIN`/`MAX` as well as pruning. Downgraded to `Inexact`,
    /// it stops pruning altogether — `DataFusion`'s `PrunableStatistics` reads only
    /// `Exact` bounds and treats anything else as unknown — so the segments a
    /// delete touched would be the ones that lost their pruning.
    ///
    /// `epoch` is preserved (a content change, not a checkpoint) and `version` is
    /// bumped so every scan-view cache keyed on it re-keys.
    pub(crate) fn retain_rows(
        &self,
        mut keep_batch: impl FnMut(&RecordBatch, i64) -> datafusion_common::Result<RecordBatch>,
        mut reindex: impl FnMut(
            &RecordBatch,
        ) -> Option<Arc<crate::provider::mem_tier_index::BatchIndex>>,
    ) -> datafusion_common::Result<(Self, u64)> {
        let mut segments: Vec<MemSegment> = Vec::with_capacity(self.segments.len());
        let mut removed_rows: u64 = 0;
        let mut bytes = 0u64;
        let mut rows = 0u64;

        for segment in self.segments.iter() {
            let mut kept: Vec<RecordBatch> = Vec::with_capacity(segment.batches.len());
            let mut kept_indexes = Vec::with_capacity(segment.batches.len());
            let mut segment_removed = 0u64;
            for (position, batch) in segment.batches.iter().enumerate() {
                let before = batch.num_rows() as u64;
                let batch = keep_batch(batch, segment.data_sequence)?;
                let batch_removed = before - batch.num_rows() as u64;
                segment_removed = segment_removed.saturating_add(batch_removed);
                if batch.num_rows() > 0 {
                    if let Some(index) = &segment.index {
                        kept_indexes.push(if batch_removed == 0 {
                            index.batch(position)
                        } else {
                            reindex(&batch)
                        });
                    }
                    kept.push(batch);
                }
            }

            if segment_removed == 0 {
                // Untouched: reuse the segment wholesale, statistics included.
                bytes = bytes.saturating_add(segment.bytes);
                rows = rows.saturating_add(segment.rows);
                segments.push(segment.clone());
                continue;
            }

            removed_rows = removed_rows.saturating_add(segment_removed);
            let segment_bytes = arrow_tools::batch_bytes::RetainedBytes::of(&kept);
            let segment_rows: u64 = kept
                .iter()
                .map(|b| b.num_rows() as u64)
                .fold(0, u64::saturating_add);
            let statistics = segment_statistics(&kept);
            bytes = bytes.saturating_add(segment_bytes);
            rows = rows.saturating_add(segment_rows);
            segments.push(MemSegment {
                batches: Arc::new(kept),
                data_sequence: segment.data_sequence,
                statistics,
                tombstones: segment.tombstones.clone(),
                bytes: segment_bytes,
                rows: segment_rows,
                superseded: segment.superseded,
                source_position: segment.source_position,
                index: segment.index.as_ref().map(|_| {
                    Arc::new(crate::provider::mem_tier_index::SegmentIndex::from_batches(
                        kept_indexes,
                    ))
                }),
            });
        }

        Ok((
            Self {
                segments: Arc::new(segments),
                tombstones: self.tombstones.clone(),
                bytes,
                rows,
                superseded: self.superseded,
                epoch: self.epoch,
                oldest_append: self.oldest_append,
                version: self.version + 1,
                sealed_segments: self.sealed_segments,
            },
            removed_rows,
        ))
    }

    /// The tier that REMAINS after a checkpoint durably flushed the first
    /// `flushed_segment_count` segments (an append-ordered prefix — appends only
    /// ever push to the end, so the flushed snapshot is always a prefix of the
    /// live tier). Survivor segments (appended after the flushed snapshot, e.g.
    /// while the off-fence encode/commit ran) are re-folded onto an empty tier so
    /// the aggregate tombstones / bytes / rows / superseded reflect ONLY the
    /// survivors. This is what prevents a double-count: keeping the whole tier
    /// would re-flush the already-durable prefix into a second file on the next
    /// checkpoint. The monotone `epoch` is preserved so a later append never
    /// reuses a flushed epoch.
    #[must_use]
    pub(crate) fn retain_after(&self, flushed_segment_count: usize) -> Self {
        if flushed_segment_count >= self.segments.len() {
            // Nothing newer survived — empty tier, epoch preserved. No segments
            // remain, so the seal boundary resets to 0.
            let mut empty = Self::empty();
            empty.epoch = self.epoch;
            empty.version = self.version + 1;
            return empty;
        }
        // Rebuild the survivor aggregate by folding each survivor's per-segment
        // tombstones (key set + its own stamped delete sequence) onto an empty
        // aggregate map. Each survivor folds at its OWN `delete_sequence`
        // (segments do not share a sequence), preserving per-key max-sequence
        // semantics exactly. A checkpoint folds most of them ahead of its listing
        // fence instead ([`Self::prepare_retain`]).
        let mut tombstones = InMemTombstones::default();
        for segment in &self.segments[flushed_segment_count..] {
            tombstones.merge_segment(&segment.tombstones);
        }
        self.retain_with(flushed_segment_count, tombstones)
    }

    /// Fold the tombstones of the segments a checkpoint of the first
    /// `flushed_segment_count` segments leaves behind, ahead of the swap that
    /// drops the rest. The fold is the costly part of [`Self::retain_after`] — it
    /// grows with every segment appended while the checkpoint encoded and
    /// committed — and the swap runs under the listing fence, so a checkpoint
    /// builds it first and [`Self::retain_after_prepared`] folds only the segments
    /// appended in between.
    #[must_use]
    pub(crate) fn prepare_retain(self: Arc<Self>, flushed_segment_count: usize) -> PreparedRetain {
        let mut tombstones = InMemTombstones::default();
        for segment in self.segments.iter().skip(flushed_segment_count) {
            tombstones.merge_segment(&segment.tombstones);
        }
        PreparedRetain {
            base: self,
            flushed_segment_count,
            tombstones,
        }
    }

    /// [`Self::retain_after`], reusing the fold `prepared` built when this tier is
    /// that fold's base plus segments appended since: every survivor the fold
    /// covered is still here at its index, the same segment. Only the appended
    /// segments are folded then. Otherwise — no preparation, a different flushed
    /// count, or a tier that changed in any way but appends — every survivor is
    /// folded, as `retain_after` does.
    #[must_use]
    pub(crate) fn retain_after_prepared(
        &self,
        flushed_segment_count: usize,
        prepared: Option<PreparedRetain>,
    ) -> Self {
        let Some(prepared) = prepared.filter(|prepared| {
            flushed_segment_count < self.segments.len()
                && prepared.extends_to(self, flushed_segment_count)
        }) else {
            return self.retain_after(flushed_segment_count);
        };
        let covered = prepared.base.segments.len();
        let mut tombstones = prepared.tombstones;
        for segment in &self.segments[covered..] {
            tombstones.merge_segment(&segment.tombstones);
        }
        self.retain_with(flushed_segment_count, tombstones)
    }

    /// The tier left after dropping the first `flushed_segment_count` segments,
    /// with `tombstones` as the survivors' fold. `flushed_segment_count` must be
    /// below the segment count.
    fn retain_with(&self, flushed_segment_count: usize, tombstones: InMemTombstones) -> Self {
        let survivors: Vec<MemSegment> = self.segments[flushed_segment_count..].to_vec();
        let mut bytes = 0u64;
        let mut rows = 0u64;
        let mut superseded = 0u64;
        for segment in &survivors {
            bytes = bytes.saturating_add(segment.bytes);
            rows = rows.saturating_add(segment.rows);
            superseded = superseded.saturating_add(segment.superseded);
        }
        Self {
            segments: Arc::new(survivors),
            tombstones,
            bytes,
            rows,
            superseded,
            epoch: self.epoch,
            // Reset the age clock: the flushed segments are gone, so the survivor
            // age is measured from now (the next age-cap window starts here).
            oldest_append: Some(Instant::now()),
            version: self.version + 1,
            // The flushed prefix dropped `flushed_segment_count` leading segments;
            // any of them that were sealed are gone, so the seal boundary shifts
            // down by that many (saturating at 0 when the whole sealed prefix was
            // flushed). The survivors keep their relative sealed/active split.
            sealed_segments: self.sealed_segments.saturating_sub(flushed_segment_count),
        }
    }

    /// The maximum shared per-apply slot-ack epoch (`source_position`) over the
    /// first `flushed_segment_count` segments — the prefix a checkpoint is about
    /// to make durable. Returns `None` when no segment in the prefix carries a
    /// `source_position` (N==1, or an empty/position-based prefix), so the
    /// checkpoint falls back to the single-shard `epoch` axis. Used by the
    /// all-shards-atomic checkpoint to compute the cross-shard durable watermark
    /// as the **MAX** over shards of this value (§3.4 Fix 1) — NOT the min. MAX is
    /// safe *because* every checkpoint is all-shards-atomic over each shard's FULL
    /// segment prefix (§3.4 Fix 2/3): there is no partial-coverage state, so every
    /// epoch `<=` the cross-shard max is durable in some shard's prefix. A MIN
    /// would UNDER-ack — an apply stamps its epoch only on the shards it touched,
    /// so a cold shard pins the min low and the source slot never advances (WAL
    /// never drains). LOAD-BEARING: MAX correctness depends on no single-shard /
    /// partial-prefix checkpoint ever existing; a min would be required the moment
    /// that invariant is broken.
    #[must_use]
    pub(crate) fn max_source_position_in_prefix(
        &self,
        flushed_segment_count: usize,
    ) -> Option<u64> {
        let end = flushed_segment_count.min(self.segments.len());
        self.segments[..end]
            .iter()
            .filter_map(|s| s.source_position)
            .max()
    }

    /// The ACTIVE ingestion piece: the segments appended since the last seal
    /// (`segments[sealed_segments..]`). These are the not-yet-durable rows a
    /// [`crate::provider::CayenneTableProvider::seal_mem_tier_durable`] still needs
    /// to shadow into the durable inline corpus before the slot may advance past
    /// them. Empty immediately after a seal (or on an empty tier).
    #[must_use]
    pub(crate) fn unsealed_segments(&self) -> &[MemSegment] {
        // `sealed_segments <= segments.len()` is a construction invariant, but a
        // capture/append race could in principle observe a stale pair; clamp so a
        // slice-out-of-bounds can never occur.
        let start = self.sealed_segments.min(self.segments.len());
        &self.segments[start..]
    }

    /// Whether the ACTIVE ingestion piece holds any not-yet-sealed segment — i.e.
    /// a seal would have work to do. Cheap (index compare); does not walk segments.
    #[must_use]
    pub(crate) fn has_unsealed_segments(&self) -> bool {
        self.sealed_segments < self.segments.len()
    }

    /// Produce a new tier identical to `self` but with the seal boundary advanced
    /// to `sealed_through` — recording that `segments[0..sealed_through]` are now
    /// durably shadowed. Monotone and clamped: never lowers the boundary and never
    /// exceeds `segments.len()` (a concurrent append only grows the tail, so the
    /// captured `sealed_through` stays valid). Preserves `version`: the
    /// sealed/active split is read-transparent, so seals must not invalidate
    /// version-keyed merge-on-read memos. O(1): clones only the `Arc`
    /// segment/tombstone pointers, never the payload.
    #[must_use]
    pub(crate) fn mark_sealed_through(&self, sealed_through: usize) -> Self {
        let sealed_segments = sealed_through
            .max(self.sealed_segments)
            .min(self.segments.len());
        Self {
            segments: Arc::clone(&self.segments),
            tombstones: self.tombstones.clone(),
            bytes: self.bytes,
            rows: self.rows,
            superseded: self.superseded,
            epoch: self.epoch,
            oldest_append: self.oldest_append,
            version: self.version,
            sealed_segments,
        }
    }

    /// A synthetic single-tier VIEW over ONLY the ACTIVE ingestion piece
    /// (`segments[sealed_segments..]`) with the tombstone/byte/row aggregates
    /// REBUILT from just those segments — the delta a **seal** must durably shadow.
    /// Structurally the same rebuild as [`Self::retain_after`] (fold each survivor
    /// segment's own [`SegmentTombstones`] at its own `delete_sequence`), so the
    /// aggregate tombstone map is exactly the delta's — NOT the whole tier's (whose
    /// sealed prefix was already persisted by earlier seals; re-persisting it would
    /// be redundant, though idempotent). `sealed_segments` is 0 (the view is all
    /// active). Cheap: clones only `Arc`/`im::HashMap` roots, never batch payload.
    ///
    /// Correctness of applying only the delta's tombstones to the delta's rows: a
    /// tombstone hides only rows at a `data_sequence <= delete_sequence`, and the
    /// active rows are the NEWEST (highest sequences), so a sealed (older, lower
    /// `delete_sequence`) tombstone can never hide an active row — the delta's own
    /// tombstones are the complete set that governs its visible rows.
    #[must_use]
    pub(crate) fn unsealed_view(&self) -> Self {
        let unsealed: Vec<MemSegment> = self.unsealed_segments().to_vec();
        let mut tombstones = InMemTombstones::default();
        let mut bytes = 0u64;
        let mut rows = 0u64;
        let mut superseded = 0u64;
        for segment in &unsealed {
            tombstones.merge_segment(&segment.tombstones);
            bytes = bytes.saturating_add(segment.bytes);
            rows = rows.saturating_add(segment.rows);
            superseded = superseded.saturating_add(segment.superseded);
        }
        Self {
            segments: Arc::new(unsealed),
            tombstones,
            bytes,
            rows,
            superseded,
            epoch: self.epoch,
            oldest_append: self.oldest_append,
            version: self.version,
            sealed_segments: 0,
        }
    }
}

/// A fixed fan-out of independent [`MemTier`] shards, each its own `ArcSwap` so
/// a single shard's append/checkpoint swap is O(1) and lock-free for readers.
///
/// The fan-out N is set per table by `cdc_mem_tier_shards` (default 1) and is
/// fixed for the table's lifetime. At N=1 it is byte-for-byte identical to the
/// prior single `ArcSwap<MemTier>` field — the sharded append/validation/read/
/// checkpoint paths all collapse to the single-shard case. At N>1 one CDC apply
/// is fanned across the shards, which validate + append concurrently.
///
/// Shard assignment is by the PK `OwnedRow` bytes (see
/// `table::shard_of_pk`), NOT the derived big-endian-i64 encoding — sharding a
/// derived artifact would split a key's history across shards and break
/// last-writer-wins. The byte/age caps and checkpoints are **whole-tier**
/// (summed/earliest across shards), never per-shard, so a single hot shard
/// cannot pin the source watermark and starve WAL drain (parallelism-plan
/// correctness fix #2).
#[derive(Debug)]
pub(crate) struct ShardedMemTier {
    /// One independent `ArcSwap<MemTier>` per shard. `Box<[_]>` (not `Vec`) pins
    /// the fan-out immutable after construction — a live provider never resizes.
    shards: Box<[ArcSwap<MemTier>]>,
}

impl ShardedMemTier {
    /// `n` empty shards (`n` is clamped to `>= 1`). Phase 2 always passes `1`;
    /// the multi-shard path is exercised only once Phase 3 sizes the fan-out.
    #[must_use]
    pub(crate) fn empty(n: usize) -> Self {
        let shards: Box<[ArcSwap<MemTier>]> = (0..n.max(1))
            .map(|_| ArcSwap::from_pointee(MemTier::empty()))
            .collect();
        Self { shards }
    }

    /// The number of shards (always `>= 1`).
    #[must_use]
    #[inline]
    pub(crate) fn shard_count(&self) -> usize {
        self.shards.len()
    }

    /// Test-only convenience accessor for the single backing tier at N==1.
    /// Production code uses `shard(i)` / `shards()` directly; this exists so unit
    /// tests can assert on the lone shard. The `debug_assert!` pins the N==1
    /// assumption (a test that builds N>1 and calls this is the bug).
    #[cfg(test)]
    #[must_use]
    #[inline]
    pub(crate) fn tier(&self) -> &ArcSwap<MemTier> {
        debug_assert_eq!(
            self.shards.len(),
            1,
            "ShardedMemTier::tier() is the N==1 compatibility shim; this site must \
             be migrated to per-shard routing before the fan-out exceeds 1 (Phase 3)"
        );
        &self.shards[0]
    }

    /// The `i`-th shard's `ArcSwap` (Phase 3 per-shard append/validation/checkpoint).
    #[must_use]
    #[inline]
    pub(crate) fn shard(&self, i: usize) -> &ArcSwap<MemTier> {
        &self.shards[i]
    }

    /// All shards, for cross-shard reads/aggregation (Phase 3+).
    #[must_use]
    #[inline]
    pub(crate) fn shards(&self) -> &[ArcSwap<MemTier>] {
        &self.shards
    }

    /// True only when **every** shard is empty.
    #[must_use]
    pub(crate) fn is_empty(&self) -> bool {
        self.shards.iter().all(|s| s.load().is_empty())
    }

    /// Sum of retained bytes across all shards — the whole-tier byte trigger.
    #[must_use]
    pub(crate) fn total_bytes(&self) -> u64 {
        self.shards
            .iter()
            .map(|s| s.load().bytes)
            .fold(0u64, u64::saturating_add)
    }

    /// Sum of retained rows across all shards.
    #[must_use]
    pub(crate) fn total_rows(&self) -> u64 {
        self.shards
            .iter()
            .map(|s| s.load().rows)
            .fold(0u64, u64::saturating_add)
    }

    /// The oldest un-checkpointed append across all shards — the age cap is
    /// whole-tier (the crash-replay window is bounded by the EARLIEST shard).
    #[must_use]
    pub(crate) fn oldest_append(&self) -> Option<Instant> {
        self.shards
            .iter()
            .filter_map(|s| s.load().oldest_append)
            .min()
    }

    /// True if ANY shard carries tombstones. Used by the read path to decide
    /// whether the merge-on-read deletion view is the identity (skip the union).
    /// At N==1 this is exactly `mem_tier_has_tombstones(shard 0)`.
    #[must_use]
    pub(crate) fn any_tombstones(&self) -> bool {
        self.shards.iter().any(|s| {
            let t = s.load();
            !t.tombstones.int64_pk.is_empty() || !t.tombstones.row_keys.is_empty()
        })
    }

    /// The whole-tier tombstone view over a set of CAPTURED shard snapshots —
    /// the union of every shard's `InMemTombstones`. Because each shard owns a
    /// disjoint key set (a key always hashes to one shard), the union is a plain
    /// concatenation: no cross-shard key ever collides, so the per-key `max` in
    /// [`InMemTombstones::merge_from`] only ever sees a single value.
    ///
    /// Hot-path identity preserved: with exactly ONE non-empty shard the result
    /// is that shard's `tombstones.clone()` (the O(1) HAMT-root clone the
    /// single-tier `mem_tier_deletion_maps` returned) — at N==1 this is
    /// byte-identical to the pre-shard path with zero extra allocation.
    #[must_use]
    pub(crate) fn union_tombstones(shards: &[Arc<MemTier>]) -> InMemTombstones {
        // Find the non-empty shards; reuse the first as the base (O(1) clone),
        // then fold the rest in. With 0 or 1 non-empty shard this is `default()`
        // or a single O(1) clone — no per-key rebuild.
        let mut nonempty = shards.iter().filter(|s| !s.tombstones.is_empty());
        let Some(base) = nonempty.next() else {
            return InMemTombstones::default();
        };
        let mut merged = base.tombstones.clone();
        for shard in nonempty {
            merged.merge_from(&shard.tombstones);
        }
        merged
    }

    /// Build a synthetic single-tier VIEW over a set of CAPTURED shard snapshots
    /// for the all-shards-atomic checkpoint's metadata/encode path (§3.4 Fix 2/3).
    /// The `tombstones` are the cross-shard UNION (disjoint keys ⇒ a plain
    /// concatenation, no per-key collision); `bytes`/`rows`/`superseded` are summed;
    /// `epoch` is the supplied cross-shard durable watermark; `version` is the
    /// `version_hash`. `segments` is EMPTY — the per-shard flushed prefixes and the
    /// per-shard `retain_after` clears operate on the real shard tiers, not this
    /// view; the view exists only so the checkpoint's metadata commit
    /// (`commit_mem_tier_checkpoint_metadata`, which reads `tombstones`) and the
    /// `mem_tier_has_tombstones` / inline-removal-map paths see the whole-tier
    /// tombstone union. At N==1 callers pass shard 0's snapshot directly instead
    /// (this view is only built at N>1), so the single-shard checkpoint is
    /// byte-identical.
    #[must_use]
    pub(crate) fn union_snapshot_view(shards: &[Arc<MemTier>], durable_epoch: u64) -> MemTier {
        let tombstones = Self::union_tombstones(shards);
        let mut bytes = 0u64;
        let mut rows = 0u64;
        let mut superseded = 0u64;
        let mut oldest_append: Option<Instant> = None;
        for s in shards {
            bytes = bytes.saturating_add(s.bytes);
            rows = rows.saturating_add(s.rows);
            superseded = superseded.saturating_add(s.superseded);
            if let Some(t) = s.oldest_append {
                oldest_append = Some(oldest_append.map_or(t, |cur: Instant| cur.min(t)));
            }
        }
        MemTier {
            segments: Arc::new(Vec::new()),
            tombstones,
            bytes,
            rows,
            superseded,
            epoch: durable_epoch,
            oldest_append,
            version: Self::version_hash_of(shards),
            // Synthetic union view carries no segments (rows are iterated per
            // shard), so the seal boundary is vacuously 0.
            sealed_segments: 0,
        }
    }

    /// A cheap order-insensitive combination of a set of CAPTURED shard snapshots'
    /// which already pinned `Vec<Arc<MemTier>>`). Identical semantics: N==1
    /// returns shard 0's raw `version` (byte-identical memo key); N>1 hashes the
    /// version vector.
    #[must_use]
    pub(crate) fn version_hash_of(shards: &[Arc<MemTier>]) -> u64 {
        if shards.len() == 1 {
            return shards[0].version;
        }
        // A position-sensitive hash of the per-shard version VECTOR. It changes
        // when ANY shard's version moves (an append/clear on that shard), so the
        // memo invalidates on any shard mutation — exactly the single-tier
        // `version`'s role, generalized to the vector.
        let mut acc: u64 = 0;
        for (i, s) in shards.iter().enumerate() {
            let v = s.version;
            // Splitmix-style avalanche of (version, shard index) so distinct
            // vectors don't collide on a plain XOR (e.g. [v,v] vs [0,0]).
            let mut x = v
                .wrapping_mul(0x9E37_79B9_7F4A_7C15)
                .wrapping_add(i as u64 + 1);
            x = (x ^ (x >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
            x = (x ^ (x >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
            x ^= x >> 31;
            acc ^= x;
        }
        acc
    }
}

/// Cross-layer handle the runtime installs on a memory-mode provider so the
/// cayenne checkpoint can advance the source slot — WITHOUT cayenne depending on
/// the replication connector crate. Defined here (cayenne side) and implemented
/// in the runtime over the source's `confirmed_flush` atomic / deferred-commit
/// queue.
///
/// Correctness contract: [`Self::on_checkpoint_durable`] is invoked by
/// `checkpoint_mem_tier` STRICTLY AFTER the checkpoint's Vortex file and
/// metastore snapshot pointer are durable (after the same listing-fence section
/// that makes file-mode publishes durable). The runtime impl then advances the
/// slot to cover every CDC batch whose mem-tier epoch is `<= durable_epoch`.
/// A checkpoint that FAILS must NOT call this, so the slot never advances past
/// un-checkpointed RAM (correctness item #4).
#[async_trait]
pub trait SlotAdvancer: Send + Sync {
    /// Signal that the mem tier has been durably checkpointed up to and
    /// including `durable_epoch`. The runtime drains and runs every deferred
    /// source committer whose batch epoch is `<= durable_epoch`, in order,
    /// advancing the source slot. Errors are the runtime's to log/surface; this
    /// returns nothing so a slow source ack cannot block the write path's fence.
    async fn on_checkpoint_durable(&self, durable_epoch: u64);

    /// Write the source position `durable_epoch` covers to the dataset's position
    /// store without acknowledging the source, so a metastore that commits it in
    /// the checkpoint's own record holds the position with the data it covers.
    /// Called before [`Self::on_checkpoint_durable`]; an error acknowledges
    /// nothing. Forward it in every wrapper.
    async fn record_position(&self, durable_epoch: u64) -> std::result::Result<(), String> {
        let _ = durable_epoch;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicU64, Ordering};

    use arrow::array::Int64Array;
    use arrow::datatypes::{DataType, Field, Schema};

    use super::*;

    fn batch(values: &[i64]) -> RecordBatch {
        let schema = Arc::new(Schema::new(vec![Field::new("pk", DataType::Int64, false)]));
        RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from(values.to_vec()))])
            .expect("batch")
    }

    /// Appending shares the underlying `RecordBatch` `Arc` rather than deep
    /// copying — guards the O(N)-clone regression.
    #[test]
    fn append_shares_batch_arc_no_deep_copy() {
        let tier = MemTier::empty();
        let batches = Arc::new(vec![batch(&[1, 2, 3])]);
        let arc_ptr = Arc::as_ptr(&batches);

        let next = tier.append_segment(
            Arc::clone(&batches),
            1,
            SegmentTombstones::default(),
            64,
            3,
            0,
        );
        assert_eq!(next.segments.len(), 1);
        assert_eq!(next.rows, 3);
        assert_eq!(next.epoch, 1);
        // The segment retains the SAME Arc<Vec<RecordBatch>> we passed in.
        assert!(std::ptr::eq(
            Arc::as_ptr(&next.segments[0].batches),
            arc_ptr
        ));
        // The original tier is unchanged (immutable swap semantics).
        assert!(tier.is_empty());
    }

    /// Appending shares the accumulated TOMBSTONE map's HAMT root rather than
    /// deep-copying it — the missing guard for the root-cause O(tier)-per-append
    /// clone. Mirrors `append_shares_batch_arc_no_deep_copy` for the tombstone
    /// corpus (which was the actually-expensive clone, unlike the batch `Arc`).
    #[test]
    fn append_shares_tombstone_map_no_deep_copy() {
        // Seed a tier carrying a non-trivial Int64 tombstone corpus (one segment,
        // 1000 keys, all at the segment's single delete sequence 1).
        let mut seed = SegmentTombstones::from_int64_keys(0..1_000_i64);
        seed.stamp(1);
        let base = MemTier::empty().append_segment(Arc::new(vec![batch(&[1])]), 2, seed, 16, 1, 0);

        // A fresh clone of the base's tombstone map shares its root (O(1) clone,
        // no deep copy) — this is the property `append_segment` relies on.
        let base_clone = base.tombstones.int64_pk.clone();
        assert!(
            base.tombstones.int64_pk.shares_runs_with(&base_clone),
            "cloning the tombstone map shares its runs (no deep copy)"
        );

        // Append one new tombstone key. The NEW tier reflects it; the prior tier
        // is untouched and still shares its original root with the earlier clone.
        let mut one = SegmentTombstones::from_int64_keys([10_000]);
        one.stamp(3);
        let next = base.append_segment(Arc::new(vec![batch(&[2])]), 4, one, 16, 1, 0);

        assert_eq!(
            next.tombstones.int64_pk.get(&10_000),
            Some(&3),
            "the appended tombstone is visible in the new tier"
        );
        assert_eq!(
            next.tombstones.int64_pk.len(),
            1_001,
            "the new tier merged exactly one incoming key onto the shared base"
        );
        assert!(
            base.tombstones.int64_pk.get(&10_000).is_none(),
            "the prior tier is immutable — the append did not mutate it in place"
        );
        assert!(
            base.tombstones.int64_pk.shares_runs_with(&base_clone)
                && base.tombstones.int64_pk.len() == 1_000,
            "the prior tier still holds its original runs, unchanged"
        );
    }

    /// B-T3 — bounded-tier / no-O(N²) check. Appending many segments must keep
    /// each new tier structurally sharing the prior tier's accumulated tombstone
    /// corpus (an O(1) HAMT-root clone per append), NOT deep-copying it — which is
    /// what turned the per-append cost from O(tier) into O(incoming·log tier) and
    /// the cumulative cost from O(K²) into O(K log K). Proven by structural
    /// identity rather than wall-clock timing (deterministic, non-flaky): after
    /// each append, the keys carried by the PREVIOUS tier still resolve in the new
    /// tier (the base was shared, not rebuilt), and the previous tier is never
    /// mutated in place.
    #[test]
    fn append_bounded_tier_shares_corpus_no_quadratic_copy() {
        // Each segment supersedes a fresh window of keys; the tombstone corpus
        // grows by one key per append so the accumulated map is non-trivial.
        const APPENDS: usize = 256;
        let mut tier = MemTier::empty();
        for i in 0..APPENDS {
            let key = i64::try_from(i).expect("loop index fits i64");
            // Snapshot the prior corpus root + a sentinel key it must still carry.
            let prior_root = tier.tombstones.int64_pk.clone();
            let prior_len = tier.tombstones.int64_pk.len();
            let sentinel = key - 1; // present once i > 0

            let mut incoming = SegmentTombstones::from_int64_keys([key]);
            incoming.stamp(1);
            let next =
                tier.append_segment(Arc::new(vec![batch(&[key])]), key + 1, incoming, 16, 1, 0);

            // The new tier carries exactly one more key than the prior tier — the
            // base was structurally shared and extended, not rebuilt from scratch.
            assert_eq!(
                next.tombstones.int64_pk.len(),
                prior_len + 1,
                "append {i}: corpus grew by exactly the one incoming key"
            );
            if i > 0 {
                assert!(
                    next.tombstones.int64_pk.get(&sentinel).is_some(),
                    "append {i}: a key from the prior corpus survives (base was shared, not dropped)"
                );
            }
            // The prior tier's root is immutable — the append never deep-copied or
            // mutated it (the O(1)-share invariant that avoids the O(N²) blow-up).
            assert!(
                (i == 0 || tier.tombstones.int64_pk.shares_runs_with(&prior_root))
                    && tier.tombstones.int64_pk.len() == prior_len,
                "append {i}: the prior tier still holds its original runs, unchanged"
            );
            // Size-tiered folding keeps the run count logarithmic in the key count.
            let bound = 2 * (i + 1).bit_width() as usize + 2;
            assert!(
                next.tombstones.int64_pk.run_count() <= bound,
                "append {i}: {} runs exceeds the logarithmic bound {bound}",
                next.tombstones.int64_pk.run_count()
            );

            tier = next;
        }
        assert_eq!(
            tier.tombstones.int64_pk.len(),
            APPENDS,
            "every appended key accumulated into the final shared corpus"
        );
    }

    /// The pending-delete FLOOR (`min_delete_sequence`) is the smallest per-key
    /// delete sequence across BOTH strategies — the value a protected-snapshot
    /// compaction fence must stay strictly below so a delete still pending in the
    /// mem tier is never tagged as already-baked (which resurrects the row).
    #[test]
    fn min_delete_sequence_is_the_pending_floor() {
        let mut ts = InMemTombstones::default();
        assert_eq!(ts.min_delete_sequence(), None, "empty tier has no floor");

        // Fold three int64 segments at out-of-order sequences; the floor is the min.
        for (key, seq) in [(10_i64, 40_i64), (20, 25), (30, 60)] {
            let mut seg = SegmentTombstones::from_int64_keys([key]);
            seg.stamp(seq);
            ts.merge_segment(&seg);
        }
        assert_eq!(
            ts.min_delete_sequence(),
            Some(25),
            "floor is the smallest per-key delete sequence, not the last folded"
        );

        // A row-key tombstone at an even lower sequence lowers the floor: the
        // floor spans both strategies.
        let mut row_seg = SegmentTombstones::from_row_keys([Box::from(&b"k"[..])]);
        row_seg.stamp(12);
        ts.merge_segment(&row_seg);
        assert_eq!(
            ts.min_delete_sequence(),
            Some(12),
            "floor spans int64 and row-key tombstones"
        );
    }

    /// Tombstones merge with max-sequence-per-key semantics; the deleted-key
    /// range is the closed [min,max] used by the disjoint gate.
    #[test]
    fn tombstone_merge_keeps_max_sequence_and_range() {
        let mut a = InMemTombstones::default();
        a.int64_pk.insert_max(10, 5);
        a.int64_pk.insert_max(20, 7);
        let mut b = InMemTombstones::default();
        b.int64_pk.insert_max(20, 9); // higher seq for 20
        b.int64_pk.insert_max(30, 4);
        a.merge_from(&b);
        assert_eq!(a.int64_pk.get(&20), Some(&9));
        assert_eq!(a.int64_deleted_key_range(), Some((10, 30)));
    }

    /// `merge_segment` (key SET folded at one uniform sequence — the off-lock
    /// representation) is byte-for-byte equivalent to folding the same keys as a
    /// per-key map via `merge_from`. This is the invariant the publish-lock split
    /// rests on: building the key set off-lock and stamping the reserved sequence
    /// must produce the SAME aggregate as the old `build_mem_tombstones` +
    /// `merge_from`. Folds two segments at DIFFERENT sequences and asserts the
    /// per-key max matches the equivalent per-key-map fold.
    #[test]
    fn merge_segment_equivalent_to_per_key_map_fold() {
        // Two CDC applies: seg1 deletes {1,2,3} at seq 5, seg2 deletes {3,4} at
        // seq 9 (key 3 re-deleted at a higher seq). Row-key side mirrors it.
        let mut seg1 = SegmentTombstones::from_int64_keys([1, 2, 3]);
        seg1.stamp(5);
        let mut seg2 = SegmentTombstones::from_int64_keys([3, 4]);
        seg2.stamp(9);
        let key = |b: u8| -> Box<[u8]> { Box::from([b]) };
        let mut seg1k = SegmentTombstones::from_row_keys([key(1), key(2), key(3)]);
        seg1k.stamp(5);
        let mut seg2k = SegmentTombstones::from_row_keys([key(3), key(4)]);
        seg2k.stamp(9);

        // Fold via the segment representation (the new path).
        let mut via_segment = InMemTombstones::default();
        via_segment.merge_segment(&seg1);
        via_segment.merge_segment(&seg2);
        via_segment.merge_segment(&seg1k);
        via_segment.merge_segment(&seg2k);

        // Fold the identical keys/sequences via the per-key map path (the old
        // build_mem_tombstones + merge_from equivalent).
        let mut via_map = InMemTombstones::default();
        let mut m1 = InMemTombstones::default();
        for pk in [1, 2, 3] {
            m1.int64_pk.insert_max(pk, 5);
        }
        for b in [1u8, 2, 3] {
            m1.row_keys.insert_max(key(b), 5);
        }
        let mut m2 = InMemTombstones::default();
        for pk in [3, 4] {
            m2.int64_pk.insert_max(pk, 9);
        }
        for b in [3u8, 4] {
            m2.row_keys.insert_max(key(b), 9);
        }
        via_map.merge_from(&m1);
        via_map.merge_from(&m2);

        // Identical aggregate: same keys, same per-key MAX sequence.
        assert_eq!(via_segment.int64_pk.get(&1), Some(&5));
        assert_eq!(
            via_segment.int64_pk.get(&3),
            Some(&9),
            "key 3 takes the max seq 9"
        );
        assert_eq!(via_segment.int64_pk.get(&4), Some(&9));
        assert_eq!(via_segment.int64_pk.len(), via_map.int64_pk.len());
        assert_eq!(via_segment.row_keys.len(), via_map.row_keys.len());
        for (k, v) in via_map.int64_pk.fused() {
            assert_eq!(
                via_segment.int64_pk.get(k),
                Some(&v),
                "int64 key {k} matches map fold"
            );
        }
        for (k, v) in via_map.row_keys.fused() {
            assert_eq!(
                via_segment.row_keys.get(k),
                Some(&v),
                "row key {k:?} matches map fold"
            );
        }
    }

    /// The superseded count is carried, not derived from the tombstone maps.
    #[test]
    fn superseded_is_carried_not_recomputed() {
        let tier = MemTier::empty();
        // Two encodings of the SAME deletion would double-count if summed.
        let mut tomb = SegmentTombstones::from_int64_keys([1]);
        tomb.stamp(1);
        let next = tier.append_segment(Arc::new(vec![batch(&[2])]), 2, tomb, 16, 1, 1);
        // Authoritative superseded is exactly the passed value (1), not 2.
        assert_eq!(next.superseded, 1);
    }

    /// A trivial `SlotAdvancer` records the highest durable epoch — the shape the
    /// runtime impl plugs into.
    #[tokio::test]
    async fn slot_advancer_receives_durable_epoch() {
        struct Recorder(Arc<AtomicU64>);
        #[async_trait]
        impl SlotAdvancer for Recorder {
            async fn on_checkpoint_durable(&self, durable_epoch: u64) {
                self.0.store(durable_epoch, Ordering::SeqCst);
            }
        }
        let seen = Arc::new(AtomicU64::new(0));
        let advancer: Arc<dyn SlotAdvancer> = Arc::new(Recorder(Arc::clone(&seen)));
        advancer.on_checkpoint_durable(42).await;
        assert_eq!(seen.load(Ordering::SeqCst), 42);
    }

    /// A fresh tier has no sealed segments; every append lands in the ACTIVE
    /// ingestion piece (the seal boundary never moves on append), so the whole
    /// tier is unsealed until a seal runs.
    #[test]
    fn append_leaves_new_segments_unsealed() {
        let mut tier = MemTier::empty();
        assert_eq!(tier.sealed_segments, 0);
        assert!(
            !tier.has_unsealed_segments(),
            "empty tier has no active piece"
        );
        for i in 0..3 {
            tier = tier.append_segment(
                Arc::new(vec![batch(&[i])]),
                i + 1,
                SegmentTombstones::default(),
                16,
                1,
                0,
            );
        }
        assert_eq!(tier.segments.len(), 3);
        assert_eq!(tier.sealed_segments, 0, "appends never seal");
        assert_eq!(
            tier.unsealed_segments().len(),
            3,
            "all 3 segments are active"
        );
        assert!(tier.has_unsealed_segments());
    }

    /// `mark_sealed_through` advances the ingestion/immutable split, is monotone
    /// (never lowers it), and clamps to `segments.len()`. After sealing, only the
    /// segments appended AFTER the seal are the active piece.
    #[test]
    fn mark_sealed_through_advances_split_monotone_and_clamped() {
        let mut tier = MemTier::empty();
        for i in 0..2 {
            tier = tier.append_segment(
                Arc::new(vec![batch(&[i])]),
                i + 1,
                SegmentTombstones::default(),
                16,
                1,
                0,
            );
        }
        // Seal through both existing segments.
        let sealed = tier.mark_sealed_through(2);
        assert_eq!(sealed.sealed_segments, 2);
        assert!(
            !sealed.has_unsealed_segments(),
            "nothing active after full seal"
        );
        assert_eq!(sealed.unsealed_segments().len(), 0);
        // Segment payloads and aggregates are untouched by a seal (O(1) rebrand).
        assert_eq!(sealed.segments.len(), 2);
        assert_eq!(sealed.rows, tier.rows);
        assert_eq!(
            sealed.version, tier.version,
            "seal preserves the content version"
        );

        let other_shard = Arc::new(MemTier::empty().append_segment(
            Arc::new(vec![batch(&[42])]),
            1,
            SegmentTombstones::default(),
            16,
            1,
            0,
        ));
        let before_hash =
            ShardedMemTier::version_hash_of(&[Arc::new(tier), Arc::clone(&other_shard)]);
        let after_hash =
            ShardedMemTier::version_hash_of(&[Arc::new(sealed.clone()), Arc::clone(&other_shard)]);
        assert_eq!(
            after_hash, before_hash,
            "seal is transparent to the version-keyed scan memo"
        );

        // A later append is active again (boundary unchanged by the append).
        let grown = sealed.append_segment(
            Arc::new(vec![batch(&[9])]),
            3,
            SegmentTombstones::default(),
            16,
            1,
            0,
        );
        assert_eq!(grown.sealed_segments, 2);
        assert_eq!(
            grown.unsealed_segments().len(),
            1,
            "only the new segment is active"
        );

        // Monotone: sealing through a LOWER count never lowers the boundary.
        let not_lowered = grown.mark_sealed_through(1);
        assert_eq!(
            not_lowered.sealed_segments, 2,
            "seal boundary never regresses"
        );
        // Clamp: sealing past the end pins at segments.len().
        let clamped = grown.mark_sealed_through(999);
        assert_eq!(clamped.sealed_segments, grown.segments.len());
        assert!(!clamped.has_unsealed_segments());
    }

    /// A segment deleting `keys` at `sequence`.
    fn deleting(
        tier: &MemTier,
        value: i64,
        keys: &[i64],
        sequence: i64,
        superseded: u64,
    ) -> MemTier {
        let mut tombstones = SegmentTombstones::from_int64_keys(keys.iter().copied());
        tombstones.stamp(sequence);
        tier.append_segment(
            Arc::new(vec![batch(&[value])]),
            sequence + 1,
            tombstones,
            16,
            1,
            superseded,
        )
    }

    fn deleted(tier: &MemTier) -> std::collections::BTreeMap<i64, i64> {
        tier.tombstones
            .int64_pk
            .fused()
            .into_iter()
            .map(|(&key, sequence)| (key, sequence))
            .collect()
    }

    /// The fold a checkpoint builds before its listing fence, extended by the
    /// segments appended before its swap, is the fold `retain_after` computes in
    /// the swap: over seeded histories whose segments delete overlapping keys at
    /// rising sequences, for every flushed count.
    #[test]
    fn a_prepared_retain_matches_retain_after_over_random_appends() {
        let mut extended = 0;
        for seed in 0..300_u64 {
            let mut state = seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1;
            let mut next = |bound: u64| {
                state ^= state << 13;
                state ^= state >> 7;
                state ^= state << 17;
                state % bound
            };
            let mut sequence = 0_i64;
            let mut append = |tier: &MemTier, next: &mut dyn FnMut(u64) -> u64| {
                sequence += 2;
                let keys: Vec<i64> = (0..next(12))
                    .map(|_| i64::try_from(next(40)).expect("key"))
                    .collect();
                deleting(tier, sequence, &keys, sequence, next(3))
            };
            let mut tier = MemTier::empty();
            let before = 1 + next(10);
            for _ in 0..before {
                tier = append(&tier, &mut next);
            }
            let flushed = usize::try_from(next(before + 1)).expect("count");
            let tier = Arc::new(tier);
            let prepared = Arc::clone(&tier).prepare_retain(flushed);
            let mut live = (*tier).clone();
            let after = next(6);
            for _ in 0..after {
                live = append(&live, &mut next);
            }
            assert!(
                prepared.extends_to(&live, flushed),
                "seed {seed}: appends keep the preparation usable"
            );
            if after > 0 && flushed < usize::try_from(before).expect("count") {
                extended += 1;
            }
            let expected = live.retain_after(flushed);
            let got = live.retain_after_prepared(flushed, Some(prepared));
            assert_eq!(deleted(&got), deleted(&expected), "seed {seed}");
            assert_eq!(
                (
                    got.segments.len(),
                    got.bytes,
                    got.rows,
                    got.superseded,
                    got.epoch,
                    got.sealed_segments
                ),
                (
                    expected.segments.len(),
                    expected.bytes,
                    expected.rows,
                    expected.superseded,
                    expected.epoch,
                    expected.sealed_segments
                ),
                "seed {seed}"
            );
        }
        assert!(
            extended >= 100,
            "most histories must fold appended segments onto a prepared survivor fold: {extended}"
        );
    }

    /// A tier that changed other than by appends since the fold was prepared — a
    /// survivor rebuilt, a different flushed count — must not reuse the fold,
    /// which no longer describes its survivors.
    #[test]
    fn a_prepared_retain_is_not_reused_once_a_survivor_changed() {
        let mut tier = MemTier::empty();
        tier = deleting(&tier, 0, &[1, 2], 2, 0);
        tier = deleting(&tier, 1, &[3], 4, 0);
        tier = deleting(&tier, 2, &[4], 6, 0);
        let tier = Arc::new(tier);
        let stale = deleted(&tier.retain_after(1));

        // The middle survivor rebuilt with different deletes.
        let mut rebuilt_tombstones = SegmentTombstones::from_int64_keys([5]);
        rebuilt_tombstones.stamp(4);
        let mut segments: Vec<MemSegment> = tier.segments.as_ref().clone();
        segments[1] = MemSegment {
            tombstones: rebuilt_tombstones,
            ..segments[1].clone()
        };
        let changed = MemTier {
            segments: Arc::new(segments),
            ..(*tier).clone()
        };
        let prepared = Arc::clone(&tier).prepare_retain(1);
        assert!(!prepared.extends_to(&changed, 1));
        let got = changed.retain_after_prepared(1, Some(prepared));
        assert_eq!(deleted(&got), deleted(&changed.retain_after(1)));
        assert_ne!(
            deleted(&got),
            stale,
            "the prepared fold would have kept the rebuilt segment's old deletes"
        );

        // A different flushed count describes different survivors.
        let prepared = Arc::clone(&tier).prepare_retain(0);
        assert!(!prepared.extends_to(&tier, 1));
        assert_eq!(
            deleted(&tier.retain_after_prepared(1, Some(prepared))),
            stale
        );
    }

    /// A checkpoint's `retain_after` drops the flushed prefix and lowers the seal
    /// boundary by exactly the flushed count (saturating at 0), so the survivors
    /// keep the correct sealed/active split. Covers flushed<sealed and
    /// flushed>=sealed.
    #[test]
    fn retain_after_shifts_seal_boundary_down() {
        let mut tier = MemTier::empty();
        for i in 0..4 {
            tier = tier.append_segment(
                Arc::new(vec![batch(&[i])]),
                i + 1,
                SegmentTombstones::default(),
                16,
                1,
                0,
            );
        }
        // Seal the first 3 of 4 segments (segment 3 is active).
        let tier = tier.mark_sealed_through(3);
        assert_eq!(tier.sealed_segments, 3);

        // Flush the first 2 (< sealed): boundary drops to 1, one sealed + one
        // active survive.
        let after_partial = tier.retain_after(2);
        assert_eq!(after_partial.segments.len(), 2);
        assert_eq!(
            after_partial.sealed_segments, 1,
            "3 - 2 = 1 sealed survives"
        );
        assert_eq!(after_partial.unsealed_segments().len(), 1);

        // Flush the first 3 (== sealed) from the ORIGINAL: boundary saturates to 0,
        // only the active segment survives.
        let after_all_sealed = tier.retain_after(3);
        assert_eq!(after_all_sealed.segments.len(), 1);
        assert_eq!(
            after_all_sealed.sealed_segments, 0,
            "the whole sealed prefix was flushed"
        );
        assert_eq!(after_all_sealed.unsealed_segments().len(), 1);

        // Flush everything: empty tier, boundary 0.
        let after_full = tier.retain_after(4);
        assert!(after_full.segments.is_empty());
        assert_eq!(after_full.sealed_segments, 0);
    }

    /// `unsealed_view` builds a delta snapshot over ONLY the active piece, with
    /// tombstone/byte/row aggregates rebuilt from just those segments — the exact
    /// input a seal shadows. Sealed segments and their tombstones are excluded.
    #[test]
    fn unsealed_view_covers_active_piece_with_rebuilt_aggregates() {
        let mut tier = MemTier::empty();
        // Sealed segment: 1 row, deletes key 100 (a durable-hiding tombstone).
        let mut t0 = SegmentTombstones::from_int64_keys([100]);
        t0.stamp(1);
        tier = tier.append_segment(Arc::new(vec![batch(&[1])]), 2, t0, 16, 1, 0);
        tier = tier.mark_sealed_through(1);
        // Active segment: 2 rows, deletes key 200.
        let mut t1 = SegmentTombstones::from_int64_keys([200]);
        t1.stamp(3);
        tier = tier.append_segment(Arc::new(vec![batch(&[2, 3])]), 4, t1, 32, 2, 0);

        let view = tier.unsealed_view();
        assert_eq!(view.segments.len(), 1, "only the active segment");
        assert_eq!(
            view.rows, 2,
            "row aggregate rebuilt from the active piece only"
        );
        assert_eq!(view.sealed_segments, 0, "the view is entirely active");
        // The delta's tombstones are ONLY the active segment's (key 200), NOT the
        // sealed segment's (key 100) — the sealed tombstone was already shadowed.
        assert!(
            view.tombstones.int64_pk.contains_key(&200),
            "active tombstone present"
        );
        assert!(
            !view.tombstones.int64_pk.contains_key(&100),
            "sealed tombstone excluded from the delta view"
        );
    }

    /// `SplitMix64`: replayable from its seed, no external dependency.
    fn split_mix(state: &mut u64) -> u64 {
        *state = state.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = *state;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    fn below(state: &mut u64, bound: u64) -> u64 {
        split_mix(state) % bound
    }

    fn row_key(pk: i64) -> Box<[u8]> {
        Box::from(pk.to_be_bytes())
    }

    /// The oracle: one plain map per strategy holding each key's maximum delete
    /// sequence, folded key by key. It shares nothing with `TombstoneRuns`.
    #[derive(Clone, Default)]
    struct MaxFold {
        int64_pk: std::collections::BTreeMap<i64, i64>,
        row_keys: std::collections::BTreeMap<Box<[u8]>, i64>,
        sequences: Vec<i64>,
    }

    impl MaxFold {
        fn raise(&mut self, pk: i64, sequence: i64, row_key_side: bool) {
            if row_key_side {
                let entry = self.row_keys.entry(row_key(pk)).or_insert(sequence);
                *entry = (*entry).max(sequence);
            } else {
                let entry = self.int64_pk.entry(pk).or_insert(sequence);
                *entry = (*entry).max(sequence);
            }
            self.sequences.push(sequence);
        }
    }

    const KEY_DOMAIN: u64 = 256;

    /// Every read `InMemTombstones` serves, checked against the oracle over the
    /// whole key domain.
    fn assert_matches(tombstones: &InMemTombstones, oracle: &MaxFold, context: &str) {
        for raw in 0..KEY_DOMAIN {
            let pk = i64::try_from(raw).expect("domain fits i64");
            assert_eq!(
                tombstones.int64_pk.get(&pk).copied(),
                oracle.int64_pk.get(&pk).copied(),
                "{context}: int64 get({pk})"
            );
            assert_eq!(
                tombstones.row_keys.get(row_key(pk).as_ref()).copied(),
                oracle.row_keys.get(&row_key(pk)).copied(),
                "{context}: row-key get({pk})"
            );
        }

        let mut fused: Vec<(i64, i64)> = tombstones
            .int64_pk
            .fused()
            .into_iter()
            .map(|(&pk, sequence)| (pk, sequence))
            .collect();
        fused.sort_unstable();
        let expected: Vec<(i64, i64)> = oracle.int64_pk.iter().map(|(&k, &s)| (k, s)).collect();
        assert_eq!(
            fused, expected,
            "{context}: int64 fused() yields each key once at its max"
        );

        let mut fused_rows: Vec<(Box<[u8]>, i64)> = tombstones
            .row_keys
            .fused()
            .into_iter()
            .map(|(key, sequence)| (key.clone(), sequence))
            .collect();
        fused_rows.sort_unstable();
        let expected_rows: Vec<(Box<[u8]>, i64)> = oracle
            .row_keys
            .iter()
            .map(|(key, &sequence)| (key.clone(), sequence))
            .collect();
        assert_eq!(fused_rows, expected_rows, "{context}: row-key fused()");

        // `entries()` may repeat a key; folded with a per-key max it is the oracle.
        let mut folded = std::collections::BTreeMap::new();
        for (&pk, sequence) in tombstones.int64_pk.entries() {
            let entry = folded.entry(pk).or_insert(sequence);
            *entry = (*entry).max(sequence);
        }
        assert_eq!(folded, oracle.int64_pk, "{context}: entries() max-folded");

        let mut keys: Vec<i64> = tombstones.int64_pk.keys().copied().collect();
        keys.sort_unstable();
        keys.dedup();
        let expected_keys: Vec<i64> = oracle.int64_pk.keys().copied().collect();
        assert_eq!(keys, expected_keys, "{context}: keys() as a set");

        assert_eq!(
            tombstones.is_empty(),
            oracle.int64_pk.is_empty() && oracle.row_keys.is_empty(),
            "{context}: is_empty"
        );
        assert_eq!(
            tombstones.int64_deleted_key_range(),
            oracle
                .int64_pk
                .keys()
                .next()
                .copied()
                .zip(oracle.int64_pk.keys().next_back().copied()),
            "{context}: int64_deleted_key_range"
        );

        // The fence floor may sit below the smallest per-key maximum (a run can
        // still hold a sequence a newer run raised), never above it, and never
        // below a sequence that was actually recorded.
        let smallest_max = oracle
            .int64_pk
            .values()
            .chain(oracle.row_keys.values())
            .copied()
            .min();
        let floor = tombstones.min_delete_sequence();
        assert_eq!(
            floor.is_some(),
            smallest_max.is_some(),
            "{context}: floor presence"
        );
        if let (Some(floor), Some(smallest_max)) = (floor, smallest_max) {
            assert!(
                floor <= smallest_max,
                "{context}: floor {floor} above {smallest_max}"
            );
            let smallest_recorded = oracle.sequences.iter().copied().min().expect("recorded");
            assert!(
                floor >= smallest_recorded,
                "{context}: floor {floor} below every recorded sequence"
            );
        }
    }

    /// Differential: tombstones built through any mix of segment appends,
    /// cross-shard unions and point inserts answer every read like a per-key
    /// maximum fold, and a clone taken before a write keeps answering for the
    /// state it was taken at (scan views and older tier versions hold clones).
    #[test]
    fn tombstone_runs_match_a_per_key_max_fold() {
        for seed in 0..48_u64 {
            let mut rng = seed;
            let mut tombstones = InMemTombstones::default();
            let mut oracle = MaxFold::default();
            for step in 0..160 {
                let context = format!("seed {seed} step {step}");
                let before = tombstones.clone();
                let before_oracle = oracle.clone();
                // Sequences are drawn out of order so a newer write can carry a
                // lower sequence than an older one: the max must still win.
                let sequence = i64::try_from(1 + below(&mut rng, 1_000)).expect("fits i64");
                match below(&mut rng, 4) {
                    0 | 1 => {
                        let row_key_side = below(&mut rng, 2) == 1;
                        let count = below(&mut rng, 96);
                        let keys: Vec<i64> = (0..count)
                            .map(|_| i64::try_from(below(&mut rng, KEY_DOMAIN)).expect("fits"))
                            .collect();
                        let mut segment = if row_key_side {
                            SegmentTombstones::from_row_keys(keys.iter().map(|&pk| row_key(pk)))
                        } else {
                            SegmentTombstones::from_int64_keys(keys.iter().copied())
                        };
                        segment.stamp(sequence);
                        tombstones.merge_segment(&segment);
                        for &pk in &keys {
                            oracle.raise(pk, sequence, row_key_side);
                        }
                    }
                    2 => {
                        // Another shard's aggregate, unioned in.
                        let mut shard = InMemTombstones::default();
                        for _ in 0..=below(&mut rng, 3) {
                            let shard_sequence =
                                i64::try_from(1 + below(&mut rng, 1_000)).expect("fits i64");
                            let keys: Vec<i64> = (0..below(&mut rng, 32))
                                .map(|_| i64::try_from(below(&mut rng, KEY_DOMAIN)).expect("fits"))
                                .collect();
                            let mut segment =
                                SegmentTombstones::from_int64_keys(keys.iter().copied());
                            segment.stamp(shard_sequence);
                            shard.merge_segment(&segment);
                            for &pk in &keys {
                                oracle.raise(pk, shard_sequence, false);
                            }
                        }
                        tombstones.merge_from(&shard);
                    }
                    _ => {
                        let pk = i64::try_from(below(&mut rng, KEY_DOMAIN)).expect("fits");
                        if below(&mut rng, 2) == 1 {
                            tombstones.row_keys.insert_max(row_key(pk), sequence);
                            oracle.raise(pk, sequence, true);
                        } else {
                            tombstones.int64_pk.insert_max(pk, sequence);
                            oracle.raise(pk, sequence, false);
                        }
                    }
                }
                assert_matches(&tombstones, &oracle, &context);
                assert_matches(
                    &before,
                    &before_oracle,
                    &format!("{context} (earlier clone)"),
                );
            }
        }
    }
}
