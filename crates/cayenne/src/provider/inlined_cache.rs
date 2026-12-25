/*
Copyright 2025-2026 The Spice.ai OSS Authors
Licensed under the Apache License, Version 2.0 (the "License");
You may obtain a copy of the License at

     https://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

//! Decoded-state types for the in-memory inlined-data cache.
//!
//! These are the cached representations of metastore inline-data rows that the
//! provider materializes, filters through the deletion map, and serves from the
//! scan path. The cache-maintenance logic that builds and invalidates them lives
//! on `CayenneTableProvider`.

use crate::json_shred::KeptJsonKeys;
use crate::metadata::{InlinedData, InlinedDataStats};
use arrow::array::BooleanArray;
use arrow::record_batch::RecordBatch;
use arrow_tools::batch_bytes::RetainedBytes;
use datafusion::execution::memory_pool::MemoryReservation;
use datafusion_common::Statistics;
use std::sync::Arc;
use std::sync::atomic::{AtomicI64, Ordering};

/// Per-entry decoded view of one metastore inline-data row.
///
/// Pairs the original [`InlinedData`] envelope (needed to build rewrites
/// without a second metastore round-trip) with the pre-decoded,
/// deletion-filtered `RecordBatch`es for that entry.
///
/// Stored in [`InlinedCache::view`] as `Arc<InlinedViewEntry>`, not by value:
/// `batches: Vec<RecordBatch>` is a real per-entry allocation (one `Vec` plus
/// one `RecordBatch` clone per element), so cloning an *entry* is not free the
/// way cloning one already-Arc'd `RecordBatch` is. The append-only inline-cache
/// delta path (`CayenneTableProvider::extend_inlined_cache_delta`) extends the
/// base view on every scan that observes a new write, so entry-level `Clone`
/// cost is paid once per entry per scan — sharing entries via `Arc` turns that
/// into a refcount bump instead.
#[derive(Clone)]
pub(crate) struct InlinedViewEntry {
    /// Original metastore envelope; provides `inlined_id`, `sequence_number`,
    /// and other fields required to reconstruct a rewrite.
    ///
    /// `Arc<InlinedData>`, not by value: the envelope carries the entry's
    /// serialized IPC payload, and the scan path clones an entry per visible
    /// entry per scan (`CayenneTableProvider::pruned_inlined_batches_with_removal`
    /// and `apply_tombstone_removal_to_entry`), so an envelope clone is a
    /// refcount bump instead of a copy of that payload. The metastore keeps its
    /// owned `Vec<u8>` representation; the `Arc` is added here, on cache entry.
    pub(crate) envelope: Arc<InlinedData>,
    /// Batches already decoded from IPC and filtered through the deletion map.
    /// Empty when all rows in this entry were removed by the deletion filter.
    pub(crate) batches: Vec<RecordBatch>,
    /// The JSON key columns scans have read from each of `batches`, in the same
    /// order. Shared by every copy of this entry and dropped with the last one.
    pub(crate) json_keys: Vec<Arc<KeptJsonKeys>>,
    /// Conservative min/max over the decoded IPC batches (pre-tombstone filter).
    pub(crate) statistics: Arc<Statistics>,
    /// The entry's charge in the query memory pool: its decoded `batches` and
    /// the stored payload `envelope` keeps ([`DecodedInlinedEntry::bytes`]).
    /// It lives as long as the entry does, so every view, extension, flush
    /// capture and scan that shares the entry keeps its bytes counted, and
    /// the last one to drop it returns them.
    pub(crate) memory: Arc<MemoryReservation>,
}

/// An inline entry decoded and filtered, before the query memory pool counts
/// it: [`Self::charged`] makes it an [`InlinedViewEntry`] once its
/// [`Self::bytes`] are reserved.
pub(crate) struct DecodedInlinedEntry {
    /// See [`InlinedViewEntry::envelope`].
    pub(crate) envelope: Arc<InlinedData>,
    /// See [`InlinedViewEntry::batches`].
    pub(crate) batches: Vec<RecordBatch>,
    /// See [`InlinedViewEntry::json_keys`].
    pub(crate) json_keys: Vec<Arc<KeptJsonKeys>>,
    /// See [`InlinedViewEntry::statistics`].
    pub(crate) statistics: Arc<Statistics>,
}

impl DecodedInlinedEntry {
    /// The memory the entry holds ([`inline_entry_bytes`]).
    pub(crate) fn bytes(&self) -> usize {
        inline_entry_bytes(&self.batches, &self.envelope, &self.statistics)
    }

    /// The view entry, holding `memory` as its charge.
    pub(crate) fn charged(self, memory: MemoryReservation) -> InlinedViewEntry {
        InlinedViewEntry {
            envelope: self.envelope,
            batches: self.batches,
            json_keys: self.json_keys,
            statistics: self.statistics,
            memory: Arc::new(memory),
        }
    }
}

/// Rows of one inline entry that a scan may return: all of one of the entry's
/// batches, or the rows of it that the scan's tombstones leave.
pub(crate) struct VisibleInlineRows {
    /// The visible rows.
    pub(crate) rows: RecordBatch,
    /// The whole batch, and which of its rows are visible, when not all are.
    pub(crate) selected_from: Option<(RecordBatch, BooleanArray)>,
    /// The JSON key columns kept for the whole batch.
    pub(crate) json_keys: Arc<KeptJsonKeys>,
}

/// Cached result of [`CayenneTableProvider::read_inlined_batches`] and
/// [`CayenneTableProvider::cached_inlined_view`].
///
/// The cache is keyed by an `inlined_generation` counter that is incremented
/// (with `Release` ordering) by every inline mutation publication and every
/// inline checkpoint's publish. A cache entry is valid only
/// when its stored `generation` equals the live counter — guaranteeing that any
/// write or checkpoint immediately invalidates the cache without a lock.
///
/// # Incremental maintenance contract
///
/// On a miss, the cache is **not** always rebuilt from the whole corpus. The
/// `structural_epoch` records the value of `inlined_structural_epoch` this view
/// was built at. That epoch is bumped ONLY by mutations that can retroactively
/// change an already-materialized entry — an inline rewrite/removal
/// (`removed_rows > 0`), a newly published tombstone, a checkpoint clear, an
/// overwrite, or open-time recovery. A pure append (new rows at a sequence above
/// every existing entry, with no rewrite and no new tombstone) bumps only the
/// generation. So when a miss observes the SAME structural epoch as the cached
/// view, the only changes since were appends, and
/// `CayenneTableProvider::populate_inlined_cache` takes the cheap delta path:
/// it fetches just the entries with `sequence_number >
/// materialized_through_sequence`, decodes+filters those, and merges them onto
/// the structurally-shared existing `view` — never re-reading or re-decoding the
/// corpus. Any other miss
/// (structural-epoch mismatch, sentinel/first touch) falls back to a full
/// rebuild. See [`CayenneTableProvider::populate_inlined_cache`].
pub(crate) struct InlinedCache {
    /// Generation at the time this entry was built.
    pub(crate) generation: u64,
    /// `inlined_structural_epoch` at the time this entry was built. A miss whose
    /// live structural epoch still matches this value proves every change since
    /// was append-only and the entry can be extended with the delta instead of
    /// rebuilt. See the type-level "Incremental maintenance contract".
    pub(crate) structural_epoch: u64,
    /// The visibility watermark (`published_inlined_seq`) at the time this view
    /// was built: the view materialized exactly the entries with
    /// `sequence_number <= materialized_through_sequence`. The append-only delta
    /// path queries `sequence_number > materialized_through_sequence` to fetch
    /// precisely the entries that have become eligible since — both rows appended
    /// above the old watermark AND rows that were durably committed but held back
    /// by the old watermark and are now published. This boundary (not the corpus
    /// max) is what makes the delta both gap-free (a watermark advance re-fetches
    /// the now-visible held-back rows) and duplicate-free (already-materialized
    /// rows have `seq <= this` and are excluded). `i64::MIN` for the empty
    /// sentinel so the first real read fetches everything.
    pub(crate) materialized_through_sequence: i64,
    /// Highest `PendingTombstoneDeltas::seq` whose removal this view has applied
    /// (cycle-5 TASK 1). A published tombstone now enqueues a removal delta and
    /// bumps ONLY the generation (not the structural epoch), so the delta path
    /// applies exactly the deltas with `seq > this` to the structurally-shared
    /// base entries — re-filtering them against just the newly-deleted keys
    /// instead of full-rebuilding from the corpus. A full rebuild stamps this
    /// with the queue's current seq (it captured every tombstone via
    /// `load_inlined_deletion_maps`). `0` for the empty sentinel.
    pub(crate) tombstone_delta_seq: u64,
    /// The visible inline rows, one element per metastore entry, in sequence
    /// order. Scans, the upsert-rewrite path and [`Self::batches`] all read
    /// this one structure.
    ///
    /// `Arc<InlinedViewEntry>` per element, not by value: extending this cache
    /// with new entries (`CayenneTableProvider::extend_inlined_cache_delta`, and
    /// each inline append's own publish) clones the outer `Vec`, and an element
    /// clone that is itself a refcount bump is what keeps that an
    /// O(entries)-pointers operation instead of O(entries)-allocations.
    ///
    /// The cache keeps no flattened copy of the entries' batches beside it:
    /// building one is a `RecordBatch` clone (an allocation and a refcount bump
    /// per column) for every batch in the cache, and an append's publish would
    /// pay that for the whole cache on the write path. A caller that needs one
    /// flat list builds it with [`Self::batches`].
    pub(crate) view: Arc<Vec<Arc<InlinedViewEntry>>>,
}

/// The memory an inline view entry holds: its decoded `batches`, the stored
/// payload its `envelope` keeps, and the values its `statistics` copy (a
/// string column's bounds are copies of its smallest and largest strings).
pub(crate) fn inline_entry_bytes(
    batches: &[RecordBatch],
    envelope: &InlinedData,
    statistics: &Statistics,
) -> usize {
    let bounds = statistics
        .column_statistics
        .iter()
        .flat_map(|column| [&column.min_value, &column.max_value, &column.sum_value])
        .filter_map(|value| value.get_value())
        .map(datafusion_common::ScalarValue::size)
        .fold(0_usize, usize::saturating_add);
    resident_bytes(batches, [])
        .saturating_add(envelope.data_ipc.len())
        .saturating_add(bounds)
}

impl InlinedCache {
    /// Every cached batch, entry by entry, in sequence order.
    pub(crate) fn batches(&self) -> impl Iterator<Item = &RecordBatch> {
        self.view.iter().flat_map(|entry| entry.batches.iter())
    }

    /// The JSON key columns kept for each cached batch.
    pub(crate) fn json_keys(&self) -> impl Iterator<Item = &KeptJsonKeys> {
        self.view
            .iter()
            .flat_map(|entry| entry.json_keys.iter().map(Arc::as_ref))
    }
}

/// Outcome of a durable inlined-data commit that has not yet been published to the in-memory caches.
///
/// Returned by [`CayenneTableProvider::commit_inlined_data_durable`] and
/// consumed by [`CayenneTableProvider::publish_inlined_mutation`] under
/// `scan_state_lock.write()`.
pub(crate) struct InlinedDurableCommit {
    /// Number of rows removed by the rewrite (superseded inlined copies).
    pub(crate) removed_rows: i64,
    /// Sequence assigned to newly appended inlined rows, or `None` when the
    /// commit only rewrote/removed existing entries. When `Some`, publishing
    /// advances `published_inlined_seq` to this value to make the appended rows
    /// visible.
    pub(crate) published_seq: Option<i64>,
    /// The entries and stored bytes the commit added, less those its rewrite
    /// removed.
    pub(crate) stored: InlineStoredDelta,
}

/// A change to the entries `cayenne_inlined_data` holds for a table and to
/// the bytes of their stored payloads, as the catalog's statistics count them
/// ([`InlinedDataStats::entry_count`] and [`InlinedDataStats::ipc_bytes`]):
/// what a durable commit added, less what it removed.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct InlineStoredDelta {
    pub(crate) entries: i64,
    pub(crate) bytes: i64,
}

impl InlineStoredDelta {
    /// One entry added, whose stored payload is `stored_bytes` long.
    #[must_use]
    pub(crate) fn appended(stored_bytes: usize) -> Self {
        Self {
            entries: 1,
            bytes: i64::try_from(stored_bytes).unwrap_or(i64::MAX),
        }
    }

    /// Every entry of `data` added.
    #[must_use]
    pub(crate) fn appended_entries(data: &[InlinedData]) -> Self {
        data.iter().fold(Self::default(), |sum, entry| {
            sum.plus(Self::appended(entry.data_ipc.len()))
        })
    }

    /// `entries` entries removed, whose stored payloads were `stored_bytes`
    /// long together.
    #[must_use]
    pub(crate) fn removed(entries: usize, stored_bytes: i64) -> Self {
        Self {
            entries: i64::try_from(entries).unwrap_or(i64::MAX).saturating_neg(),
            bytes: stored_bytes.saturating_neg(),
        }
    }

    /// A rewrite: `deleted` entries removed, and the payloads of the entries
    /// it replaced, `replaced_bytes` long together, stored again in
    /// `kept_bytes`. The change in bytes is signed and can be an increase: a
    /// replaced payload may be stored compressed, and the rows kept of it are
    /// stored as a raw stream.
    #[must_use]
    pub(crate) fn rewritten(deleted: usize, replaced_bytes: i64, kept_bytes: i64) -> Self {
        Self {
            entries: i64::try_from(deleted).unwrap_or(i64::MAX).saturating_neg(),
            bytes: kept_bytes.saturating_sub(replaced_bytes),
        }
    }

    #[must_use]
    pub(crate) fn plus(self, other: Self) -> Self {
        Self {
            entries: self.entries.saturating_add(other.entries),
            bytes: self.bytes.saturating_add(other.bytes),
        }
    }
}

/// The entries of a table's durable inline corpus and the bytes of their
/// stored payloads, as this process counts them: set to what the catalog
/// holds at open and at every read of its statistics under the write lock,
/// and moved between those reads by every durable inline publish and every
/// flush. It tells, without a catalog read, whether the write buffer is behind
/// its flushes on its entries or its bytes, as the row count does for rows.
#[derive(Debug, Default)]
pub(crate) struct InlineStoredCount {
    entries: AtomicI64,
    bytes: AtomicI64,
}

impl InlineStoredCount {
    /// The count of a corpus the catalog reports as `stats`.
    #[must_use]
    pub(crate) fn of(stats: &InlinedDataStats) -> Self {
        Self {
            entries: AtomicI64::new(stats.entry_count),
            bytes: AtomicI64::new(stats.ipc_bytes),
        }
    }

    #[must_use]
    pub(crate) fn entries(&self) -> i64 {
        self.entries.load(Ordering::Relaxed)
    }

    #[must_use]
    pub(crate) fn bytes(&self) -> i64 {
        self.bytes.load(Ordering::Relaxed)
    }

    /// Set the count to what the catalog holds, read just now.
    pub(crate) fn set(&self, stats: &InlinedDataStats) {
        self.entries.store(stats.entry_count, Ordering::Relaxed);
        self.bytes.store(stats.ipc_bytes, Ordering::Relaxed);
    }

    /// The corpus is one entry whose stored payload is `stored_bytes` long.
    pub(crate) fn set_one_entry(&self, stored_bytes: usize) {
        let one = InlineStoredDelta::appended(stored_bytes);
        self.entries.store(one.entries, Ordering::Relaxed);
        self.bytes.store(one.bytes, Ordering::Relaxed);
    }

    /// The corpus is empty.
    pub(crate) fn clear(&self) {
        self.entries.store(0, Ordering::Relaxed);
        self.bytes.store(0, Ordering::Relaxed);
    }

    /// Count at least one entry whose stored payload is `stored_bytes` long.
    /// Never lowers the count.
    pub(crate) fn raise_to_one_entry(&self, stored_bytes: usize) {
        let one = InlineStoredDelta::appended(stored_bytes);
        self.entries.fetch_max(one.entries, Ordering::Relaxed);
        self.bytes.fetch_max(one.bytes, Ordering::Relaxed);
    }

    /// Move the count by `delta`, never below zero.
    pub(crate) fn add(&self, delta: InlineStoredDelta) {
        let moved = |count: &AtomicI64, by: i64| {
            let _ = count.try_update(Ordering::Relaxed, Ordering::Relaxed, |current| {
                Some(current.saturating_add(by).max(0))
            });
        };
        moved(&self.entries, delta.entries);
        moved(&self.bytes, delta.bytes);
    }
}

/// Resident Arrow bytes of `batches` and of the columns kept for them
/// (`json_keys`), counting each physical allocation once.
///
/// [`RecordBatch::get_array_memory_size`] cannot be used for this: the batches
/// in this cache come out of the IPC reader, which points every buffer of an
/// entry at one body allocation, and that sum bills the allocation once per
/// buffer. On a table whose entries carry 19 buffers it reported 554 MB for a
/// cache holding 28.7 MB. See [`RetainedBytes`] for the dedupe.
///
/// Counts buffer capacity only. The Arrow bookkeeping structs are a real cost —
/// on a cache of one-row batches they rival the values themselves — and the
/// mem-tier limit counts them, but they are an estimate rather than a
/// measurement, and a gauge that was disbelieved for over-reporting does not get
/// to carry one. `cayenne_inline_cache_batches` beside it is what that cost
/// tracks: bytes far below what the batch count implies is a cache paying per
/// batch rather than per row.
pub(crate) fn resident_bytes<'a>(
    batches: impl IntoIterator<Item = &'a RecordBatch>,
    json_keys: impl IntoIterator<Item = &'a KeptJsonKeys>,
) -> usize {
    let mut bytes = RetainedBytes::new();
    for batch in batches {
        bytes.add(batch);
    }
    for kept in json_keys {
        kept.add_bytes_to(&mut bytes);
    }
    bytes.buffer_bytes()
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{Int64Array, StringArray};
    use arrow::datatypes::{DataType, Field, Schema};

    #[test]
    fn an_entrys_bytes_count_the_large_values_its_statistics_copy() {
        const VALUE_BYTES: usize = 1024 * 1024;
        let schema = Arc::new(Schema::new(vec![Field::new(
            "payload",
            DataType::Utf8,
            false,
        )]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(StringArray::from(vec![
                "a".repeat(VALUE_BYTES),
                "b".repeat(VALUE_BYTES),
            ]))],
        )
        .expect("batch");
        let statistics = crate::provider::file_pruning::statistics_from_record_batches(
            &schema,
            std::slice::from_ref(&batch),
        );
        let envelope = InlinedData {
            inlined_id: "entry".to_string(),
            table_id: "table".to_string(),
            partition_key: None,
            data_ipc: vec![0; 100],
            encoding: crate::inline_payload::Encoding::ArrowIpc,
            record_count: 2,
            sequence_number: 1,
            created_at: String::new(),
        };
        let rows_and_payload = resident_bytes(std::slice::from_ref(&batch), []) + 100;
        // The minimum and the maximum are each a copy of one of the two
        // values, a megabyte apiece.
        let bytes = inline_entry_bytes(&[batch], &envelope, &statistics);
        assert!(
            bytes >= rows_and_payload + 2 * VALUE_BYTES,
            "the bounds' copies are counted: {bytes} bytes, rows and payload {rows_and_payload}"
        );
        assert!(
            bytes < rows_and_payload + 3 * VALUE_BYTES,
            "each value is counted once per copy: {bytes} bytes"
        );
    }

    /// Two columns and eight rows: enough buffers that a per-reference sum and a
    /// per-allocation sum are far apart, small enough to reason about by hand.
    fn fixture() -> RecordBatch {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("name", DataType::Utf8, false),
        ]));
        let ids: Vec<i64> = (0..8).collect();
        let names: Vec<String> = ids.iter().map(|id| format!("name-{id}")).collect();
        RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int64Array::from(ids)),
                Arc::new(StringArray::from(names)),
            ],
        )
        .expect("the fixture batch should build")
    }

    fn per_reference_sum(batches: &[RecordBatch]) -> usize {
        batches
            .iter()
            .map(RecordBatch::get_array_memory_size)
            .fold(0, usize::saturating_add)
    }

    /// The cache's own shape: one row group per metastore entry, decoded from
    /// IPC, so every column and child buffer is a slice of the one allocation
    /// the message body was read into.
    ///
    /// The bound is the serialized stream itself — the body allocation cannot
    /// exceed the bytes it was read from — which is external to how the size is
    /// computed. `get_array_memory_size` is ~3x past it on this two-column
    /// fixture and ~19x on a real table's schema.
    #[test]
    fn an_ipc_decoded_batch_cannot_exceed_the_bytes_it_was_decoded_from() {
        let batch = fixture();
        let mut ipc = Vec::new();
        {
            let mut writer = arrow::ipc::writer::StreamWriter::try_new(&mut ipc, &batch.schema())
                .expect("the IPC writer should build");
            writer.write(&batch).expect("the batch should serialize");
            writer.finish().expect("the stream should finish");
        }

        let decoded: Vec<RecordBatch> =
            arrow::ipc::reader::StreamReader::try_new(std::io::Cursor::new(&ipc), None)
                .expect("the IPC reader should build")
                .collect::<Result<_, _>>()
                .expect("the stream should decode");

        let reported = resident_bytes(&decoded, []);
        assert!(
            reported <= ipc.len(),
            "the decoded batch is reported at {reported} B, more than the {} B of IPC it was \
             decoded from — the reader gave every buffer a slice of one body allocation, so the \
             sum is billing that allocation once per buffer",
            ipc.len()
        );
        assert!(
            per_reference_sum(&decoded) > reported,
            "the fixture no longer shares an allocation across its buffers, so this test has \
             stopped covering the over-report it exists for"
        );
    }

    /// Many one-row batches sliced from one parent — what the scan path leaves
    /// in the cache — hold exactly the parent's allocations and nothing more.
    #[test]
    fn slices_of_one_batch_are_counted_once_across_all_of_them() {
        let parent = fixture();
        let slices: Vec<RecordBatch> = (0..parent.num_rows())
            .map(|row| parent.slice(row, 1))
            .collect();

        let parent_bytes = resident_bytes(std::slice::from_ref(&parent), []);
        let slice_bytes = resident_bytes(&slices, []);
        assert_eq!(
            slice_bytes,
            parent_bytes,
            "{} slices of one batch are reported at {slice_bytes} B against the parent's \
             {parent_bytes} B; they share the parent's allocations and add none of their own",
            slices.len()
        );
        assert!(
            per_reference_sum(&slices) >= parent_bytes * slices.len(),
            "the per-reference sum should bill the parent once per slice, which is the \
             over-report this counts each allocation once to avoid"
        );
    }

    /// Nothing is shared here, so the count must not fall below the payload the
    /// batch demonstrably holds — a dedupe that over-matched would under-report
    /// and be just as wrong in the other direction.
    #[test]
    fn independently_allocated_columns_are_all_counted() {
        let batch = fixture();
        let reported = resident_bytes(std::slice::from_ref(&batch), []);

        // 8 i64 values, plus 9 i32 offsets, plus the "name-N" bytes.
        let payload = 8 * 8 + 9 * 4 + 8 * "name-0".len();
        assert!(
            reported >= payload,
            "an unshared batch holding at least {payload} B of values is reported at \
             {reported} B"
        );
        assert!(
            reported <= per_reference_sum(std::slice::from_ref(&batch)),
            "counting each allocation once must never exceed the per-reference sum"
        );
    }

    #[test]
    fn an_empty_cache_is_zero() {
        assert_eq!(resident_bytes(&[], []), 0);
    }
}
