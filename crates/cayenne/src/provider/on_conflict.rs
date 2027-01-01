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

//! On-conflict (upsert / do-nothing) write-path machinery.
//!
//! Holds the per-batch primary-key validation pipeline
//! ([`OnConflictValidationStream`], [`OnConflictContext`]), the prepared
//! deletion/update publishes ([`OnConflictDeletions`], [`OnConflictUpdate`],
//! [`PreparedOnConflictDeletionPublish`]), the inline-cache tombstone deltas
//! ([`TombstoneDelta`], [`PendingTombstoneDeltas`]), and the protected-snapshot
//! scan/update plumbing. The provider drives these from its insert/delete path.

use super::delete::CayenneDeletionSink;
use super::inlined_cache::InlineStoredDelta;
use super::pk_index::{
    CachedPkIndex, CheckedOutShardedPkIndex, PendingPkExistence, PkCheckoutGuard, PkDigestSet,
    PkExistenceRef,
};
use super::pk_validation::null_primary_key_message;
use super::table::DeletionRequestSource;
use super::table::indexed_upsert::PreparedIndexedBatch;
use crate::metadata::InlinedData;

use arrow::record_batch::RecordBatch;
use arrow_schema::SchemaRef;

use crate::row_converter::RowConverter;
use async_trait::async_trait;
use data_components::delete::DeletionSink;
use datafusion::execution::TaskContext;
use datafusion_catalog::Session;
use datafusion_expr::Expr;
use datafusion_physical_plan::{RecordBatchStream, SendableRecordBatchStream};
use datafusion_table_providers::util::on_conflict::OnConflict;
use hash_index::PrehashedBuildHasher;
use parking_lot::Mutex as ParkingMutex;
use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::task::{Context, Poll};
use std::time::Instant;

use super::deletion_index::{DeletionIndex, KeyDeletionIndex};
use super::deletion_strategy::PkDeletionStrategyWithCache;
use super::table::{
    CayenneTableProvider, InlinedDeletionMaps, OnConflictExt, UpsertOptions,
    record_cayenne_write_phase,
};

/// Counts of a table's staged inline tombstones.
#[derive(Default)]
pub(crate) struct StagedInlineTombstones {
    /// Those not yet published.
    pub(crate) pending: AtomicU64,
    /// Those of `pending` that no write will publish: each one's upsert ended
    /// after its commit and before its publish. Opening the table again, or a
    /// recovery in this process, publishes them.
    pub(crate) abandoned: AtomicU64,
}

/// The key-delete sequences of a table's staged upserts that the deletion index does
/// not hold yet, and whether each is known to have committed. A merge keeps its delete
/// fence below them (#18647).
#[derive(Default)]
pub(crate) struct StagedKeyDeletes(ParkingMutex<BTreeMap<i64, bool>>);

impl StagedKeyDeletes {
    pub(crate) fn oldest(&self) -> Option<i64> {
        self.0.lock().keys().next().copied()
    }

    /// The committed ones, which a load of the catalog that starts now holds.
    pub(crate) fn committed(&self) -> Vec<i64> {
        let held = self.0.lock();
        held.iter()
            .filter_map(|(sequence, committed)| committed.then_some(*sequence))
            .collect()
    }

    /// Lets go of `loaded`, which the deletion index now holds from the catalog.
    pub(crate) fn release_loaded(&self, loaded: &[i64]) {
        self.0
            .lock()
            .retain(|sequence, _| !loaded.contains(sequence));
    }

    pub(crate) fn hold(self: &Arc<Self>, sequence: i64) -> StagedKeyDelete {
        self.0.lock().insert(sequence, false);
        StagedKeyDelete {
            deletes: Arc::clone(self),
            sequence,
            may_have_committed: false,
        }
    }
}

/// One sequence in [`StagedKeyDeletes`], until this drops. One that may have committed
/// without its publish stays until the deletes are loaded from the catalog again.
pub(crate) struct StagedKeyDelete {
    deletes: Arc<StagedKeyDeletes>,
    sequence: i64,
    may_have_committed: bool,
}

impl StagedKeyDelete {
    /// Keeps the sequence should this drop: its catalog commit may have landed.
    pub(crate) fn hold_until_publish(&mut self) {
        self.may_have_committed = true;
    }

    pub(crate) fn committed(&mut self) {
        self.may_have_committed = true;
        if let Some(committed) = self.deletes.0.lock().get_mut(&self.sequence) {
            *committed = true;
        }
    }

    fn published(mut self) {
        self.may_have_committed = false;
    }
}

impl Drop for StagedKeyDelete {
    fn drop(&mut self) {
        if !self.may_have_committed {
            self.deletes.0.lock().remove(&self.sequence);
        }
    }
}

/// Prepared deletion metadata and process-local visibility state for a staged upsert.
pub struct PreparedOnConflictDeletionPublish {
    pub(crate) durable_payload: Option<PreparedOnConflictDurablePayload>,
    pub(crate) cleanup_armed: bool,
    pub(crate) pending_inline_tombstone_owned: bool,
    /// The counts that hold this value's inline tombstone as pending, from its
    /// staging until the publish or a rollback, which lower them.
    pub(crate) counted_in: Option<Arc<StagedInlineTombstones>>,
    /// Holds merges' delete fences below this value's key deletes until its publish.
    pub(crate) staged_key_delete: Option<StagedKeyDelete>,
    pub(crate) table: CayenneTableProvider,
    pub(crate) publish_as_protected_snapshot: bool,
    pub(crate) target_snapshot_id: String,
    pub(crate) snapshot_sequence: i64,
    pub(crate) delete_sequence: Option<i64>,
    pub(crate) insert_sequence: Option<i64>,
    pub(crate) deleted_pk_i64: Vec<i64>,
    pub(crate) deleted_row_keys: Vec<Box<[u8]>>,
    /// PKs whose prior copy was INLINE (the ones the inline tombstone hides),
    /// kept separate from the file-deletion `deleted_pk_i64`/`deleted_row_keys`
    /// above (cycle-5 TASK 1). At finalize these — at `delete_sequence` — are the
    /// removal applied to the inline-cache base via `pending_tombstone_deltas`, so
    /// they MUST be the inline keys (the tombstone's keys), NOT the file keys: a
    /// file-conflict deletion never matches a cached inline row, so using the file
    /// keys would fail to hide the old inline copy (a transient duplicate). Empty
    /// when the batch replaced no inline rows (then `inlined_delete_id` is `None`
    /// and no removal is enqueued). One of the two is always empty per PK strategy.
    pub(crate) deleted_inlined_pk_i64: Vec<i64>,
    pub(crate) deleted_inlined_row_keys: Vec<Box<[u8]>>,
    pub(crate) position_deletions: HashMap<String, Vec<u32>>,
    /// `inlined_id` of the inline tombstone this staged upsert wrote with
    /// `published = false` (Option D), or `None` when the batch replaced no
    /// inlined rows. At finalize (`publish_prepared_on_conflict_deletions`, under
    /// the listing fence, after the replacement files are moved into the snapshot)
    /// the tombstone is activated IN MEMORY (recorded in
    /// `inlined_locally_published` so the read filter applies it immediately) and
    /// its durable `published = 1` flip is DEFERRED into
    /// `pending_durable_tombstone_flips` — the cycle-4 b1★ Stage-B-writer-free
    /// path. `pending_inline_tombstones` is decremented there. Carrying the exact
    /// id (rather than re-deriving from keys) makes both the in-memory activation
    /// and the later durable flip target precisely THIS tombstone — never a
    /// later-staged tombstone for the same PK.
    pub(crate) inlined_delete_id: Option<String>,
    /// How the inline tombstone, if any, becomes active.
    pub(crate) tombstone_activation: TombstoneActivation,
    /// Count of existing rows superseded by this upsert, captured from
    /// [`OnConflictDeletions::total_superseded`] at validation time. This is the
    /// authoritative live-row-delta input: it must NOT be recomputed from the
    /// fields above, because `deleted_pk_i64` and `deleted_row_keys` carry the
    /// SAME `Int64Pk` deletions in two encodings (i64 + committed byte keys), so
    /// summing their lengths double-counts, and neither captures `position_deletions`.
    pub(crate) superseded: usize,
}

/// How a staged upsert's inline tombstone becomes active.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum TombstoneActivation {
    /// It commits inactive; the publish activates it in memory and queues its
    /// durable flip.
    AtPublish,
    /// It commits active, in the record that makes the replacement live, and
    /// the publish neither activates it in memory nor queues a flip. Its id is
    /// in the table's `inlined_tombstones_awaiting_publish` from before the
    /// commit until the publish, which removes it; a write that did not commit
    /// removes it too, and one whose outcome is unknown keeps it.
    Committed,
}

pub(crate) struct PreparedOnConflictDurablePayload {
    pub(crate) table_id: String,
    pub(crate) delete_files: Vec<crate::metadata::DeleteFile>,
    pub(crate) insert_pk_bytes: Vec<Vec<u8>>,
    pub(crate) inline_tombstone: Option<crate::metadata::InlinedDelete>,
    pub(crate) pending_durable_flips: Vec<String>,
}

impl PreparedOnConflictDeletionPublish {
    pub(crate) fn catalog_publication(&self) -> Option<crate::catalog::CatalogPublication<'_>> {
        self.durable_payload
            .as_ref()
            .map(|payload| crate::catalog::CatalogPublication {
                table_id: &payload.table_id,
                snapshot_id: &self.target_snapshot_id,
                snapshot_sequence: self.snapshot_sequence,
                insert_sequence: self.insert_sequence,
                delete_files: &payload.delete_files,
                insert_pk_bytes: &payload.insert_pk_bytes,
                inline_tombstone: payload.inline_tombstone.as_ref(),
                pending_durable_flips: &payload.pending_durable_flips,
                dirty_pk_bytes: std::borrow::Cow::Borrowed(&[]),
                files: &[],
                joins_current_snapshot: false,
                full_text_runs: &[],
                lookup_runs: &[],
            })
    }

    /// The commit sequence this staged upsert publishes under. An on-conflict
    /// append carries no `append_sequence`, so this is the value its validated
    /// primary keys must be stamped with for per-key optimistic concurrency.
    #[must_use]
    pub fn snapshot_sequence(&self) -> i64 {
        self.snapshot_sequence
    }

    /// Return the exact deletion-vector paths owned by abort cleanup.
    pub fn cleanup_paths(&self) -> Vec<std::path::PathBuf> {
        self.durable_payload
            .as_ref()
            .map_or_else(Vec::new, |payload| {
                payload
                    .delete_files
                    .iter()
                    .map(|file| std::path::PathBuf::from(&file.path))
                    .collect()
            })
    }

    /// Mark the durable metadata committed and disarm destructive abort cleanup.
    pub fn mark_catalog_committed(&mut self) {
        self.cleanup_armed = false;
        self.pending_inline_tombstone_owned = false;
        if let Some(staged) = &mut self.staged_key_delete {
            staged.committed();
        }
    }

    /// Lets merges count the key deletes as published. The caller holds the listing
    /// fence it published them under.
    pub(crate) fn release_staged_key_delete(&mut self) -> bool {
        let staged = self.staged_key_delete.take();
        let held = staged.is_some();
        if let Some(staged) = staged {
            staged.published();
        }
        held
    }

    /// Relinquish process-local bookkeeping without deleting physical files.
    ///
    /// Used when a shared transaction's durable outcome is mixed or cannot be
    /// read. The top-level WAL remains authoritative for restart recovery, so
    /// deleting staged vectors would be unsafe, but counters and deferred flips
    /// owned by this process must still be restored before the value is dropped.
    pub fn retain_files_for_wal_recovery(&mut self) {
        self.roll_back_bookkeeping();
        self.cleanup_armed = false;
        if let Some(staged) = &mut self.staged_key_delete {
            staged.hold_until_publish();
        }
    }

    fn roll_back_bookkeeping(&mut self) {
        if std::mem::take(&mut self.pending_inline_tombstone_owned)
            && let Some(counts) = self.counted_in.take()
        {
            self.table.release_pending_inline_tombstone(&counts);
        }
        if let Some(payload) = self.durable_payload.as_mut() {
            self.table
                .restore_aborted_tombstone_flips(&mut payload.pending_durable_flips);
        }
    }

    /// Disarm abort cleanup when recovery proves that an ambiguously completed
    /// shared transaction committed this payload. Exact path matching is used:
    /// an unrelated later catalog row must never retain this batch's files.
    pub(crate) fn mark_catalog_committed_if_paths_match(
        &mut self,
        committed_paths: &std::collections::HashSet<String>,
    ) -> bool {
        let Some(payload) = self.durable_payload.as_ref() else {
            return true;
        };
        if payload
            .delete_files
            .iter()
            .all(|file| committed_paths.contains(&file.path))
        {
            self.mark_catalog_committed();
            true
        } else {
            false
        }
    }
}

impl Drop for PreparedOnConflictDeletionPublish {
    fn drop(&mut self) {
        if self.cleanup_armed {
            self.roll_back_bookkeeping();
            if self.staged_key_delete.take().is_some() {
                self.table.pending_delete_left();
            }
        }
        if let Some(counts) = self.counted_in.take() {
            counts.abandoned.fetch_add(1, Ordering::Release);
        }
        if !self.cleanup_armed {
            return;
        }
        let paths = self.cleanup_paths();
        if paths.is_empty() {
            return;
        }
        let storage = self.table.dataset_storage().cloned();
        if let Ok(runtime) = tokio::runtime::Handle::try_current() {
            runtime.spawn(async move {
                super::delete::cleanup_uncommitted_delete_paths(&paths, storage.as_deref()).await;
            });
        } else {
            std::thread::spawn(move || {
                for path in paths {
                    // Object-store files are removed through the store, never as
                    // a local path; without a runtime they are left for the sweep.
                    if crate::is_object_store_path(&path.to_string_lossy()) {
                        continue;
                    }
                    match std::fs::remove_file(path) {
                        Ok(()) => {}
                        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                        Err(error) => tracing::warn!(
                            %error,
                            "Failed to clean uncommitted deletion-vector file"
                        ),
                    }
                }
            });
        }
    }
}

/// One published inline tombstone's removal effect, recorded so the inline-cache
/// delta path can apply it to the structurally-shared base entries WITHOUT a
/// structural epoch bump + full corpus re-read (cycle-5 TASK 1).
///
/// A published tombstone only ever REMOVES rows from the cached view — it hides
/// the prior inline copy of an upserted PK whose entry `sequence_number <=
/// delete_sequence`. Removal can never invalidate a *retained* entry (the same
/// soundness as pruning-under-deletes), so re-filtering the base entries against
/// just these keys is sound. The keys are exactly the ones in hand at publish
/// (`PreparedOnConflictDeletionPublish::deleted_pk_i64` / `deleted_row_keys`), so
/// no metastore read is needed to build the removal.
pub(crate) struct TombstoneDelta {
    /// Monotonic queue sequence (`tombstone_delta_seq` at publish). Globally
    /// unique and never reset, so an `InlinedCache` records the highest delta it
    /// has applied (`tombstone_delta_seq`) and the delta path applies exactly the
    /// deltas with `seq > base.tombstone_delta_seq`.
    pub(crate) seq: u64,
    /// The tombstone's `delete_sequence`. An entry's row is removed iff its PK is
    /// in this delta AND the entry `sequence_number <= delete_sequence` (mirrors
    /// `filter_inlined_batch_for_deletions`: keep iff `data_sequence > delete_sequence`).
    pub(crate) delete_sequence: i64,
    /// Deleted Int64 PKs (for `Int64Pk` tables). Empty for composite-key tables.
    pub(crate) int64_pk: Vec<i64>,
    /// Deleted encoded row-keys (for `RowConverterBased` tables). Empty for
    /// `Int64Pk` tables.
    pub(crate) row_keys: Vec<Box<[u8]>>,
}

impl TombstoneDelta {
    /// Approximate heap footprint, used to bound the pending-delta queue.
    fn approx_keys(&self) -> usize {
        self.int64_pk.len() + self.row_keys.len()
    }
}

/// Cap on the pending tombstone-delta queue (cycle-5 TASK 1). When EITHER the
/// number of queued deltas OR the total queued keys exceeds these, the next
/// inline-cache miss falls back to a FULL rebuild (which reads the whole corpus
/// plus the full deletion maps, so it captures every tombstone) and resets the
/// queue baseline. This bounds both the queue's memory and the per-miss
/// re-filter work between checkpoints, while keeping the delta path on the
/// common per-batch single-tombstone case. A checkpoint clears the queue
/// entirely, so in steady state it stays far below these caps.
const MAX_PENDING_TOMBSTONE_DELTAS: usize = 256;
const MAX_PENDING_TOMBSTONE_DELTA_KEYS: usize = 1_000_000;

/// Queue of published-but-not-yet-baked tombstone removals plus the live
/// monotonic sequence counter (cycle-5 TASK 1). Guarded by a single
/// `ParkingMutex` shared across writer clones; mutated only under that lock so
/// the `seq` and the `deltas` stay consistent.
#[derive(Default)]
pub(crate) struct PendingTombstoneDeltas {
    /// Monotonic sequence; the value of the most recently enqueued delta. A new
    /// delta is assigned `seq + 1`. Never reset (so seqs are globally unique even
    /// across a queue drain).
    pub(crate) seq: u64,
    /// Deltas pending application to the inline-cache base, ordered by `seq`
    /// ascending. Drained from the front once a stored cache has baked them in.
    deltas: VecDeque<TombstoneDelta>,
    /// Running sum of `deltas[..].approx_keys()` for the O(1) cap check.
    total_keys: usize,
}

impl PendingTombstoneDeltas {
    /// Enqueue a published tombstone's removal and return its assigned sequence.
    pub(crate) fn push(
        &mut self,
        delete_sequence: i64,
        int64_pk: Vec<i64>,
        row_keys: Vec<Box<[u8]>>,
    ) -> u64 {
        self.seq += 1;
        let delta = TombstoneDelta {
            seq: self.seq,
            delete_sequence,
            int64_pk,
            row_keys,
        };
        self.total_keys += delta.approx_keys();
        self.deltas.push_back(delta);
        self.seq
    }

    /// `true` when the queue has outgrown either cap and the next miss should
    /// full-rebuild instead of delta-extend.
    pub(crate) fn over_cap(&self) -> bool {
        self.deltas.len() > MAX_PENDING_TOMBSTONE_DELTAS
            || self.total_keys > MAX_PENDING_TOMBSTONE_DELTA_KEYS
    }

    /// Drop deltas with `seq <= applied_through` from the front — they are
    /// provably baked into a cache stored with `tombstone_delta_seq >=
    /// applied_through`, which is the base every future miss extends. Safe under
    /// concurrent populates because the queue is monotonic and a stale store only
    /// triggers a (correct) miss-and-recompute, and any delta above
    /// `applied_through` is retained.
    pub(crate) fn drain_through(&mut self, applied_through: u64) {
        while let Some(front) = self.deltas.front() {
            if front.seq <= applied_through {
                self.total_keys = self.total_keys.saturating_sub(front.approx_keys());
                self.deltas.pop_front();
            } else {
                break;
            }
        }
    }

    /// Snapshot the deltas with `seq > base_seq` into a single
    /// [`InlinedDeletionMaps`] (the merged removal to apply to the base entries),
    /// returning `(removal_map, max_seq_in_queue)`. The max seq is the queue's
    /// current `seq` (even when no new delta exists), so a cache built from this
    /// records that it is current through the whole queue.
    pub(crate) fn removal_above(&self, base_seq: u64) -> (InlinedDeletionMaps, u64) {
        let mut maps = InlinedDeletionMaps::default();
        // Deltas are stored seq-ascending (monotonic `push_back`), so the ones
        // with `seq > base_seq` are a suffix at the back — iterate from the back
        // and stop at the first `seq <= base_seq` so this is O(new deltas).
        for delta in self.deltas.iter().rev() {
            if delta.seq <= base_seq {
                break;
            }
            for &pk in &delta.int64_pk {
                maps.int64_pk
                    .entry(pk)
                    .and_modify(|seq| *seq = (*seq).max(delta.delete_sequence))
                    .or_insert(delta.delete_sequence);
            }
            for key in &delta.row_keys {
                maps.row_keys
                    .entry(key.clone())
                    .and_modify(|seq| *seq = (*seq).max(delta.delete_sequence))
                    .or_insert(delta.delete_sequence);
            }
        }
        (maps, self.seq)
    }
}

#[derive(Default)]
pub(crate) struct ExtractedPrimaryKeys {
    pub(crate) int64_pk: Vec<i64>,
    pub(crate) row_keys: Vec<Box<[u8]>>,
}

#[derive(Default)]
pub(crate) struct InlinedDataRewrite {
    pub(crate) updated_data: Vec<InlinedData>,
    pub(crate) deleted_inlined_ids: Vec<String>,
    pub(crate) removed_rows: usize,
    /// The entries `updated_data` and `deleted_inlined_ids` replace, as readers
    /// see them until the rewrite is published.
    pub(crate) replaced: Vec<Arc<InlinedData>>,
}

impl InlinedDataRewrite {
    #[must_use]
    pub(crate) fn is_empty(&self) -> bool {
        self.updated_data.is_empty() && self.deleted_inlined_ids.is_empty()
    }

    /// How the rewrite moves the stored entries: the entries it deletes, and
    /// the payload bytes of the entries it stores less those of every entry
    /// it replaces. The bytes can grow: a replaced entry may be stored
    /// compressed ([`crate::inline_payload`]), and the rows kept of it are
    /// stored as a raw stream.
    #[must_use]
    pub(crate) fn stored_delta(&self) -> InlineStoredDelta {
        let stored = |entries: &mut dyn Iterator<Item = usize>| {
            entries.fold(0_i64, |sum, bytes| {
                sum.saturating_add(i64::try_from(bytes).unwrap_or(i64::MAX))
            })
        };
        let replaced = stored(&mut self.replaced.iter().map(|entry| entry.data_ipc.len()));
        let kept = stored(&mut self.updated_data.iter().map(|entry| entry.data_ipc.len()));
        InlineStoredDelta::rewritten(self.deleted_inlined_ids.len(), replaced, kept)
    }
}

/// Where [`InlineAwareDeletionSink`] gets the deletion-vector sink it publishes
/// through. Not itself a sink — see [`super::delete::sink::file_based`] for the
/// file-based delete route, which is a different delete strategy entirely.
///
/// A [`CayenneDeletionSink`] captures the tiers it will scan when it is BUILT and
/// re-reads only the main listing at execution, so every other source — the
/// protected snapshots a mem-tier checkpoint publishes into, the cold tier — is
/// frozen at build time. How far that freeze can drift from the delete depends on
/// who builds the sink and when.
pub(crate) enum DeletionSinkSource {
    /// Built by the caller immediately before it drives the sink itself.
    /// Prefer [`Self::BuildAtExecution`] for any path that can interleave a
    /// writer between construction and `delete_from`.
    #[expect(
        dead_code,
        reason = "kept so a caller that already holds a built sink can still drive it; user DELETE and CDC fast now use BuildAtExecution"
    )]
    Prebuilt(Box<CayenneDeletionSink>),
    /// Built inside the execution-time `write_lock` hold, after the in-memory CDC
    /// tier is checkpointed in that same hold.
    ///
    /// `TableProvider::delete_from` builds a plan and executes it as two separate
    /// steps, so building here left the delete judging the table by a capture taken
    /// before any apply that landed in between: a row that arrived after it is in no
    /// scan source, so a predicate naming it deletes nothing, and — worse — an upsert
    /// that superseded a durable row leaves the scan matching the SUPERSEDED version,
    /// so the key tombstone hides the KEY and takes the live replacement with it
    /// (#13828, the lost-update shape #13574 closed one tier over).
    ///
    /// This closes that gap, not every drift: a mem-tier checkpoint publishes its
    /// snapshot under `listing_fence` rather than `write_lock`, so one can still
    /// appear mid-delete — the residual race `CayenneDeletionSink::live_main_insert_records`
    /// documents and downgrades for.
    BuildAtExecution(DeletionRequestSource),
}

pub(crate) struct InlineAwareDeletionSink {
    pub(crate) table: CayenneTableProvider,
    pub(crate) file_sink: DeletionSinkSource,
    pub(crate) filters: Vec<Expr>,
}

/// `true` when the delete targets every row — an empty filter list, or every
/// filter being the always-true literal `true` (a TRUNCATE / `DELETE … WHERE
/// TRUE`, which the CDC truncate path emits as `vec![lit(true)]`).
pub(crate) fn is_delete_all(filters: &[Expr]) -> bool {
    filters.iter().all(|filter| {
        matches!(
            filter,
            Expr::Literal(datafusion_common::ScalarValue::Boolean(Some(true)), _)
        )
    })
}

/// Taints the maintained live row count's exactness around a user `DELETE`.
///
/// A delete tombstones rows the persisted `num_rows` still counts, and nothing
/// re-derives that count — `cached_table_statistics_for_optimizer` only *masks*
/// the drift while `has_pending_deletions()` holds. Any path that folds the
/// tombstone (compaction, overwrite, datalake promotion, the seq-prefix bake)
/// drops that mask, and one that does not also re-baseline the count with
/// [`RowCountUpdate::Set`] leaves it served `Exact` over a stale value — which a
/// distributed `COUNT(*)` can substitute into its result. Tainting exactness at
/// delete time makes the mask no longer the only thing standing between a stale
/// count and an `Exact` answer, for every fold path at once.
///
/// The count itself is deliberately left alone rather than decremented: the
/// deleted total spans tiers the persisted count does not uniformly include (a
/// delete-all also purges the mem tier), so subtracting it can under-count. An
/// over-count served `Inexact` is a planner estimate; an under-count that a later
/// `Set` has not yet corrected would be a wrong answer.
///
/// [`RowCountUpdate::Set`]: super::column_stats::RowCountUpdate::Set
pub(crate) struct RowCountExactnessTaintingDeletionSink {
    pub(crate) table: CayenneTableProvider,
    pub(crate) inner: Arc<dyn DeletionSink>,
}

/// The outermost sink of a user `DELETE`: it admits the delete as one write
/// (`super::hand_over`) and runs the sinks it wraps within it, so what they
/// change before the inner delete (the row count's exactness) and after it
/// (the in-memory tier) is part of the write a take-over waits for.
pub(crate) struct AdmittedDeletionSink {
    pub(crate) table: CayenneTableProvider,
    pub(crate) inner: Arc<dyn DeletionSink>,
}

#[async_trait]
impl DeletionSink for AdmittedDeletionSink {
    async fn delete_from(
        &self,
        context: Arc<TaskContext>,
    ) -> std::result::Result<u64, Box<dyn std::error::Error + Send + Sync>> {
        let permit = self.table.admit_write()?;
        permit.within(self.inner.delete_from(context)).await
    }
}

#[async_trait]
impl DeletionSink for RowCountExactnessTaintingDeletionSink {
    async fn delete_from(
        &self,
        context: Arc<TaskContext>,
    ) -> std::result::Result<u64, Box<dyn std::error::Error + Send + Sync>> {
        // Taint BEFORE the inner delete, which publishes durably and cannot be
        // undone. Taint-then-delete can only leave the count conservative (a
        // delete that removes nothing, errors, or is cancelled costs the metadata
        // `COUNT(*)` fast path until the next full rewrite); delete-then-taint
        // leaves the *unsafe* residue — a cancellation, crash, or failed
        // statistics write between the two, after which the tombstone is durable
        // while `num_rows_exact` still claims the stale count is the live one, and
        // a later fold un-masks it as `Exact`. This mirrors
        // `PkKeysetInvalidatingDeletionSink`'s unconditional pre-delete
        // `mark_pk_keyset_occ_degraded`, and for the same reason: on this path the
        // conservative direction is free and the optimistic one is a wrong answer.
        self.table.taint_persisted_row_count_exactness().await;
        self.inner.delete_from(context).await
    }
}

pub(crate) struct PkKeysetInvalidatingDeletionSink {
    pub(crate) table: CayenneTableProvider,
    pub(crate) inner: Arc<dyn DeletionSink>,
    /// The delete request's filters, needed to recognize a delete-all so the
    /// mem-tier can be purged alongside the inner sink's file-side work.
    pub(crate) filters: Vec<Expr>,
}

#[async_trait]
impl DeletionSink for PkKeysetInvalidatingDeletionSink {
    async fn delete_from(
        &self,
        context: Arc<TaskContext>,
    ) -> std::result::Result<u64, Box<dyn std::error::Error + Send + Sync>> {
        self.table.mark_maintained_aggregates_stale();
        // Degrade per-key OCC BEFORE the inner delete runs. `self.inner.delete_from`
        // draws the delete sequence and (for an upsert table) leaves the deleted
        // keys stale-present in the Exact keyset with their pre-delete stamps, and
        // it acquires + releases the table `write_lock` INTERNALLY. If the flag were
        // set only afterward, a transaction commit could acquire `write_lock` in the
        // window between the inner delete releasing it and this flag write, run
        // `transaction_has_conflict` against a non-degraded keyset, trust a
        // stale-present stamp, and resurrect a just-deleted key (a missed conflict).
        // Setting the flag first (a `Release` store) orders it ahead of any commit
        // that can observe the delete's effects. It is set unconditionally here
        // (before we know the deleted count): degrading on a zero-row delete only
        // costs a conservative per-table fallback until the next rebuild, never a
        // missed conflict. A `DoNothing` table's post-delete `clear_cached_pk_keyset`
        // below resets the flag and rebuilds exact; an upsert table keeps the
        // stale-superset keyset and stays degraded until its next rebuild.
        self.table.mark_pk_keyset_occ_degraded();
        let mut deleted = self.inner.delete_from(context).await?;

        // The mem-tier is a tier this sink cannot see: it records `(file,
        // file-local position)` deletes, and rows resident in RAM live in no file.
        // A table with no primary key reaches this sink for EVERY delete
        // (`pk_deletion_strategy` is `PositionBased` exactly then), so without this
        // a `mode: memory` table could neither be emptied nor filtered.
        //
        // `apply_mem_tier_delete` needs the table `write_lock`. The inner sink
        // takes and releases it internally, so this is a new acquire — unless
        // autocommit UPDATE already holds the same non-reentrant mutex across
        // rematerialize + delete + insert (`write_lock_held`). Nesting then
        // deadlocks after the files are already unlinked.
        {
            let _guard = if super::write_lock_held::is_held() {
                None
            } else {
                Some(self.table.write_lock.lock().await)
            };
            deleted = deleted.saturating_add(
                apply_mem_tier_delete(&self.table, &self.filters)
                    .await
                    .map_err(|error| Box::new(error) as Box<dyn std::error::Error + Send + Sync>)?,
            );
        }

        if deleted > 0 {
            // Keyset clear-on-delete avoidance (cycle-4 incremental lever).
            //
            // This is a FILTER-based DELETE (`DELETE … WHERE <predicate>`), so
            // the deleted PK set is NOT enumerable at this call site — only the
            // count is. We therefore cannot surgically `remove` keys from the
            // Exact keyset here. But for an `Upsert` table we do not need to:
            // leaving a deleted key STALE-PRESENT in the existence index only
            // ever produces a redundant key-based delete tombstone on a later
            // re-insert of that PK, which masks no prior version (none exists)
            // and is harmless — exactly the false-positive invariant documented
            // on `PkBloom` (see `provider::pk_index::PkBloom`) and exercised on the upsert
            // existence path in `apply_on_conflict_to_batch` (both the Exact arm
            // at ~6106 and the Bloom arm at ~6159 keep the row and emit at most a
            // no-op delete). So for upsert tables we SKIP the clear entirely and
            // keep the stale-superset index — eliminating the O(live-rows)
            // `load_existing_pk_index` cold rebuild the next CDC insert batch would
            // otherwise pay (measured 277 ms × 244 = 68 s/600 s on `new_order`).
            //
            // `DoNothing` tables need an EXACT answer (a stale-present entry would
            // wrongly DROP a genuinely new row at `apply_on_conflict_to_batch`
            // ~6105), and their keys are not enumerable on this filter path, so
            // they keep the conservative full clear and rebuild next batch.
            // `upsert_bloom_eligible()` is precisely "is this an `Upsert` table".
            // Upsert tables keep the stale-superset keyset (already degraded before
            // the delete above, so its stale stamps are never trusted until the
            // next rebuild); `DoNothing` tables need exactness, so clear and rebuild
            // next batch (which also resets the degraded flag).
            if !self.table.upsert_bloom_eligible() {
                self.table.clear_cached_pk_keyset();
            }
        }
        Ok(deleted)
    }
}

/// The mem-tier arm of a `DELETE`, shared by both deletion sinks.
///
/// Neither sink can see the in-memory tier: one addresses `(file, file-local
/// position)` pairs and the other durable-file plus catalog-inlined rows, and a
/// RAM-resident row is in none of those. Under `mode: memory` the tier is the
/// PERMANENT store, so what the sinks miss is the whole table.
///
/// The background retention pass deliberately does NOT come through here: it calls
/// `delete_mem_tier_rows_matching` directly, because the delete-all branch below releases
/// the discarded bytes against the process-global mem-tier budget, which a
/// memory-resident write never reserved. See `CayenneTableProvider::apply_retention_filters`.
///
/// Delete-all discards the tier wholesale (#11987, #12072). A filtered delete
/// evaluates the predicate against the tier and rebuilds it without the matching
/// rows (#12008), for memory-resident tables only — see
/// `delete_mem_tier_rows_matching` for why the other memory profile is excluded.
///
/// The two arms are not symmetric: the delete-all branch applies to every mode
/// and carries slot-advancer and budget bookkeeping, while the filtered branch
/// self-gates on memory residency and carries neither.
///
/// Rebuilding is the general mechanism rather than landing an in-RAM tombstone per
/// matched key. A tombstone is keyed by primary key and hides every row at or
/// below its sequence, so a key whose live version an upsert wrote after this
/// delete read the tier would be taken with it — the lost-update shape #13574
/// closed one tier over. Doing it by key WOULD let the predicate pass run off-lock
/// (the split `SegmentTombstones` already exists for the CDC delete path, and
/// `transaction_has_conflict` is the footprint check that would make it safe), and
/// is the optimization to reach for if this hold ever measures as a problem — but
/// it cannot serve a table with no primary key, which is exactly the table that
/// reaches the position-based sink.
///
/// The caller must hold the table `write_lock`.
async fn apply_mem_tier_delete(
    table: &CayenneTableProvider,
    filters: &[Expr],
) -> crate::provider::Result<u64> {
    super::finish_when_dropped::commit_may_start();
    if is_delete_all(filters) {
        table.purge_mem_tier_all().await
    } else {
        table
            .delete_mem_tier_rows_matching(filters)
            .await
            .map_err(|error| crate::provider::Error::DataFusion { source: error })
    }
}

#[async_trait]
impl DeletionSink for InlineAwareDeletionSink {
    async fn delete_from(
        &self,
        _context: Arc<TaskContext>,
    ) -> std::result::Result<u64, Box<dyn std::error::Error + Send + Sync>> {
        let position_based = self.table.pk_deletion_strategy.is_position_based();
        // A key delete of an upserting table is ordered after the appends staged
        // before it (`key_tombstones_wait_for_staged_appends`).
        let _write_guard = if super::write_lock_held::is_held() {
            None
        } else if self.table.key_tombstones_wait_for_staged_appends() {
            Some(
                self.table
                    .lock_write_after_staged_appends("the delete or update")
                    .await?,
            )
        } else {
            Some(self.table.write_lock_arc().lock_owned().await)
        };
        self.table.ensure_publication_outcome_known()?;
        // The delete runs until this drops (`super::hand_over`).
        let _permit = self.table.admit_write()?;
        self.table.mark_maintained_aggregates_stale();
        if position_based {
            // As `PkKeysetInvalidatingDeletionSink` does before a delete it cannot
            // enumerate by key: a filter delete leaves no per-key stamps to trust.
            self.table.mark_pk_keyset_occ_degraded();
        }

        // Make the in-memory CDC tier durable and capture the scan sources inside
        // THIS hold, so no apply lands between the capture and the delete it is
        // judged by (#13828). The two are not separable: a checkpoint publishes its
        // rows as a protected snapshot, and the sink freezes the protected set it
        // will scan. See [`DeletionSinkSource`].
        let built_at_execution;
        let file_sink = match &self.file_sink {
            DeletionSinkSource::Prebuilt(sink) => sink.as_ref(),
            DeletionSinkSource::BuildAtExecution(source) => {
                // A no-op in `mode: memory`, which has no Vortex tier to checkpoint
                // into — there the tier is reconciled below by
                // `apply_mem_tier_delete`.
                self.table.checkpoint_mem_tier_for_delete().await?;
                built_at_execution = self
                    .table
                    .build_deletion_vector_sink(&self.filters, None, *source)
                    .await?;
                &built_at_execution
            }
        };

        let mut prepared_file_delete = file_sink.prepare_delete().await?;
        // A delete whose key vectors name every key its filter names hides the
        // inline rows of those keys through the vectors, so it leaves the inline
        // entries as they are instead of rewriting each one that holds a deleted
        // row: the rewrite copies those entries whole into the commit record. The
        // publish below takes the rows out of the cached inline view
        // (`hide_inline_rows_of_key_delete`). Its count is not exact, which only
        // a filter that was not a key list needs. Kept for an `on_conflict: do
        // nothing` table, whose key set must stay exact (a stale key would drop a
        // later insert of it), and which a rewrite's row count clears.
        let key_vectors_hide_inline_rows = !position_based
            && self.table.upsert_bloom_eligible()
            && prepared_file_delete
                .as_ref()
                .is_some_and(|prepared| prepared.inline_removal().is_some());
        let (inline_rewrite, inlined_deleted) = if key_vectors_hide_inline_rows {
            (InlinedDataRewrite::default(), 0)
        } else {
            self.table
                .prepare_inlined_rows_matching_filters(&self.filters)
                .await?
        };
        let file_deleted = prepared_file_delete
            .as_ref()
            .map_or(0, super::delete::PreparedDeletionPublish::deleted_count);
        // A table with no primary key writes each touched file's whole deletion
        // vector, which replaces the file's earlier ones in the same commit.
        let replaced_vectors = match &prepared_file_delete {
            Some(prepared) if prepared.replaces_earlier_deletion_vectors() => {
                file_sink
                    .position_deletion_vectors_replaced_by(prepared)
                    .await?
            }
            _ => Vec::new(),
        };

        if !inline_rewrite.is_empty() || prepared_file_delete.is_some() {
            match &prepared_file_delete {
                Some(prepared) if inline_rewrite.is_empty() => {
                    self.table.note_tombstoned_keys(prepared)?;
                }
                // The keys of rewritten inline rows are not known.
                _ => {
                    self.table.left_keys().note_unknown();
                }
            }
            let delete_files = prepared_file_delete
                .as_ref()
                .map_or_else(Vec::new, |prepared| prepared.delete_files().to_vec());
            let removed_files = prepared_file_delete
                .as_ref()
                .map_or_default(|prepared| prepared.removed_data_files().clone());
            // Held from before the commit through the publish when the delete takes
            // data files out of the snapshot (see `lock_delete_publish`). Inside a
            // scope whose owner commits the record, the call below only adds the
            // removal to that record; the owner takes the fences before its commit
            // and runs this delete's publish under them (`removable_manifest`).
            let removal_fences =
                if removed_files.is_empty() || crate::catalog::commit_left_to_scope_owner() {
                    None
                } else {
                    Some(self.table.lock_delete_publish().await)
                };
            super::finish_when_dropped::commit_may_start();
            // The catalog serves the rewrite from when it is applied; readers
            // keep the entries it replaces as they were until the publish.
            let awaiting_publish = self
                .table
                .hold_replaced_inlined_entries(&inline_rewrite.replaced);
            if let Some(prepared) = &mut prepared_file_delete {
                prepared.catalog_commit_started(
                    self.table.metadata_catalog(),
                    self.table.table_id(),
                    Some(self.table.publication_outcome_flag()),
                );
            }
            crate::provider::update_exec::hold_update_for_test("before_delete_commit").await;
            let commit = self
                .table
                .metadata_catalog()
                .commit_delete_files_with_inlined_rewrite(
                    delete_files,
                    self.table.table_id(),
                    inline_rewrite.updated_data.clone(),
                    inline_rewrite.deleted_inlined_ids.clone(),
                    replaced_vectors
                        .iter()
                        .map(|row| row.delete_file_id.clone())
                        .collect(),
                    removed_files,
                );
            // Declared after the fences, so it drops before them.
            let committed: std::result::Result<_, Box<dyn std::error::Error + Send + Sync>> =
                match &removal_fences {
                    Some(fences) => self
                        .table
                        .commit_file_removing_delete(fences, commit)
                        .await
                        .map(Some)
                        .map_err(|error| match error {
                            super::Error::Catalog { source } => Box::new(source) as _,
                            error => Box::new(error) as _,
                        }),
                    None => commit
                        .await
                        .map(|()| None)
                        .map_err(|error| Box::new(error) as _),
                };
            let outcome = match committed {
                Ok(outcome) => outcome,
                Err(error) => {
                    if let Some(prepared) = &mut prepared_file_delete {
                        prepared.catalog_commit_returned_error();
                    }
                    awaiting_publish.release();
                    return Err(error);
                }
            };
            if let Some(prepared) = &mut prepared_file_delete {
                prepared.mark_catalog_committed();
            }
            #[cfg(test)]
            self.table.run_test_after_delete_commit_hook().await;
            if crate::catalog::commit_left_to_scope_owner() {
                // Buffered: the scope's owner commits the record, then runs this
                // publish, so no reader sees the delete before it is durable.
                // The vectors it replaces go only after that commit. Until the
                // publish, a later upsert treats the deleted keys as tombstoned.
                let table = self.table.clone_for_write();
                let unpublished_deletes = prepared_file_delete.as_ref().and_then(|prepared| {
                    self.table
                        .hold_unpublished_key_deletes(prepared.tombstoned_keys())
                });
                self.table
                    .publish_when_committed(async move {
                        table
                            .publish_delete(
                                prepared_file_delete,
                                &inline_rewrite,
                                &awaiting_publish,
                            )
                            .await;
                        drop(unpublished_deletes);
                        table.remove_dropped_deletion_vector_files(replaced_vectors);
                    })
                    .await;
            } else if let Some(fences) = removal_fences {
                self.table.publish_delete_under_fences(
                    &fences,
                    prepared_file_delete,
                    &inline_rewrite,
                    &awaiting_publish,
                );
                if let Some(outcome) = outcome {
                    outcome.disarm();
                }
                drop(fences);
                file_sink.remove_replaced_deletion_vector_files(replaced_vectors);
            } else {
                if let Some(prepared) = prepared_file_delete {
                    let inline_removal = prepared.inline_removal();
                    prepared.publish()?;
                    if let Some(removal) = inline_removal {
                        self.table.hide_inline_rows_of_key_delete(removal);
                    }
                }
                awaiting_publish.release();
                if !inline_rewrite.is_empty() {
                    self.table.publish_inlined_rewrite(&inline_rewrite);
                }
                file_sink.remove_replaced_deletion_vector_files(replaced_vectors);
            }
        }

        let mut deleted = inlined_deleted.checked_add(file_deleted).ok_or_else(|| {
            Box::new(datafusion_common::DataFusionError::Execution(
                "Deleted row count overflowed u64".to_string(),
            )) as Box<dyn std::error::Error + Send + Sync>
        })?;

        // The mem-tier is a tier this sink cannot see: the file/inline sink above
        // tombstones durable file rows and catalog-inlined data only, so rows
        // resident in RAM survive it. Runs under the `write_lock` held above, so
        // no concurrent apply mutates the tier between the decision and the swap.
        deleted = deleted.saturating_add(
            apply_mem_tier_delete(&self.table, &self.filters)
                .await
                .map_err(|error| Box::new(error) as Box<dyn std::error::Error + Send + Sync>)?,
        );

        // Rows the key vectors hid from the inline tier are deleted rows the
        // count does not include.
        if deleted > 0 || key_vectors_hide_inline_rows {
            // Keyset clear-on-delete avoidance (cycle-4 incremental lever) — see
            // the detailed rationale on `PkKeysetInvalidatingDeletionSink::delete_from`.
            // This is a FILTER-based DELETE, so the deleted PK set is not in hand
            // here. For an `Upsert` table a stale-present existence entry only
            // yields a harmless redundant delete on a later re-insert (the
            // `PkBloom` false-positive invariant, see `provider::pk_index::PkBloom`), so we SKIP
            // the clear and avoid the O(live-rows) `load_existing_pk_index` rebuild
            // the next insert batch would pay. `DoNothing` tables need exactness
            // (a stale entry would wrongly drop a new row) and keep the full clear.
            // A transaction does not need it either: it learns of the delete from
            // `LeftKeys`.
            if !self.table.upsert_bloom_eligible() {
                self.table.clear_cached_pk_keyset();
            }
        }

        Ok(deleted)
    }
}

pub(crate) struct BatchValidationResult {
    pub(crate) filtered_batch: Option<RecordBatch>,
    /// Per-file position deletes for located conflict rows: file path -> deleted
    /// file-local row positions. Empty unless `deletion_mode: position`.
    pub(crate) delete_specs: Vec<(Arc<str>, Vec<u64>)>,
    pub(crate) kept_keys: PkDigestSet,
    /// File-backed Int64 PK values being deleted (for `Int64Pk` strategy).
    pub(crate) deleted_pk_i64: Vec<i64>,
    /// File-backed row key bytes being deleted (for `RowConverterBased` strategy).
    pub(crate) deleted_row_keys: Vec<Box<[u8]>>,
    /// Inlined Int64 PK values being deleted.
    pub(crate) deleted_inlined_pk_i64: Vec<i64>,
    /// Inlined row key bytes being deleted.
    pub(crate) deleted_inlined_row_keys: Vec<Box<[u8]>>,
    /// Count of reinsert-over-tombstone resurrections among the keys above; see
    /// [`OnConflictDeletions::reinserted_over_tombstone`].
    pub(crate) reinserted_over_tombstone: usize,
    /// See [`OnConflictDeletions::superseded_in_both_lists`].
    pub(crate) superseded_in_both_lists: usize,
}

pub(crate) struct PreparedInsertStream {
    pub(crate) stream: SendableRecordBatchStream,
    post_validation: Arc<ParkingMutex<Option<PostValidationState>>>,
    may_have_on_conflict_deletions: bool,
}

/// Stream wrapper that enforces the non-null primary-key invariant without
/// performing conflict detection. `pk_conflict_detection: none` disables only
/// the existence lookup; it must not make invalid rows writable.
pub(crate) struct PrimaryKeyValidationStream {
    inner: SendableRecordBatchStream,
    schema: SchemaRef,
    pk_indices: Vec<usize>,
    table_name: String,
}

impl PrimaryKeyValidationStream {
    pub(crate) fn new(
        inner: SendableRecordBatchStream,
        pk_indices: Vec<usize>,
        table_name: String,
    ) -> Self {
        let schema = inner.schema();
        Self {
            inner,
            schema,
            pk_indices,
            table_name,
        }
    }
}

impl futures::Stream for PrimaryKeyValidationStream {
    type Item = datafusion_common::Result<RecordBatch>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();
        match this.inner.as_mut().poll_next(cx) {
            Poll::Ready(Some(Ok(batch))) => {
                if this
                    .pk_indices
                    .iter()
                    .any(|&index| batch.column(index).null_count() > 0)
                {
                    Poll::Ready(Some(Err(datafusion_common::DataFusionError::Execution(
                        format!(
                            "Data validation failed for table '{}': {}",
                            this.table_name,
                            null_primary_key_message(&batch, &this.pk_indices)
                        ),
                    ))))
                } else {
                    Poll::Ready(Some(Ok(batch)))
                }
            }
            other => other,
        }
    }
}

impl RecordBatchStream for PrimaryKeyValidationStream {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }
}

impl PreparedInsertStream {
    pub(crate) fn immediate(stream: SendableRecordBatchStream) -> Self {
        Self {
            stream,
            post_validation: Arc::new(ParkingMutex::new(Some(PostValidationState::default()))),
            may_have_on_conflict_deletions: false,
        }
    }

    pub(crate) fn deferred(
        stream: SendableRecordBatchStream,
        post_validation: Arc<ParkingMutex<Option<PostValidationState>>>,
        may_have_on_conflict_deletions: bool,
    ) -> Self {
        Self {
            stream,
            post_validation,
            may_have_on_conflict_deletions,
        }
    }

    pub(crate) fn post_validation(&self) -> Arc<ParkingMutex<Option<PostValidationState>>> {
        Arc::clone(&self.post_validation)
    }

    #[must_use]
    pub(crate) const fn may_have_on_conflict_deletions(&self) -> bool {
        self.may_have_on_conflict_deletions
    }
}

/// Prepared sharded insert (the N>1 in-memory CDC path, §2.3c/§5 Phase 3).
///
/// Unlike [`PreparedInsertStream`], the stream is the RAW decoded upstream — NOT
/// wrapped in an [`OnConflictValidationStream`] — because the sharded path runs
/// the on-conflict validation PER SHARD after splitting each batch by
/// `shard_of_pk`. The pre-apply existence snapshot is carried as a
/// [`CheckedOutShardedPkIndex`] (one existence view per shard, plus the checkout
/// window opened over the cache gap), so a shard validates only against its own
/// keys (a key's whole history is confined to one shard, §3.1).
///
/// The single-shard (`n == 1`) path never uses this — it takes the existing
/// `prepare_stream_for_insert` flow unchanged, keeping N=1 byte-identical.
pub(crate) struct PreparedShardedInsertStream {
    /// Raw decoded upstream stream (no validation wrapper).
    pub(crate) stream: SendableRecordBatchStream,
    /// PK column indices (in the stream's schema) for the shard split + validate.
    pub(crate) pk_indices: Vec<usize>,
    /// The PK existence converter, reused across the apply's batches. An `Arc`
    /// so it can be the table's cached `pk_row_converter` (zero per-apply rebuild)
    /// for composite PKs, or a freshly built one for `Int64` PKs (no cache).
    pub(crate) converter: Arc<RowConverter>,
    /// Pre-apply per-shard existence snapshot, paired with the checkout window it
    /// was taken under. `None` when conflict detection is off
    /// (`pk_conflict_detection: none`) or the source trusts uniqueness — the drain
    /// then appends every row with no validation, mirroring the immediate path, and
    /// no window was opened.
    pub(crate) sharded_index: Option<CheckedOutShardedPkIndex>,
    /// The resolved on-conflict behavior for this table.
    pub(crate) on_conflict: OnConflict,
}

#[derive(Default)]
pub(crate) struct OnConflictDeletions {
    /// Per-file position deletes: file path -> deleted file-local row positions.
    /// Routed to the position-vector write path; empty unless `deletion_mode: position`.
    pub(crate) delete_specs: HashMap<Arc<str>, Vec<u64>>,
    /// Deleted file-backed Int64 PK values (for `Int64Pk` strategy).
    pub(crate) deleted_pk_i64: Vec<i64>,
    /// Deleted file-backed row keys (for `RowConverterBased` strategy).
    pub(crate) deleted_row_keys: Vec<Box<[u8]>>,
    /// Deleted inlined Int64 PK values.
    pub(crate) deleted_inlined_pk_i64: Vec<i64>,
    /// Deleted inlined row keys.
    pub(crate) deleted_inlined_row_keys: Vec<Box<[u8]>>,
    /// How many of the keys in the lists above are reinsert-over-tombstone
    /// resurrections (a key ABSENT from the visible existence index that still
    /// carried a pending DELETE tombstone) rather than supersedes of a live row.
    /// These are pushed to the key-lists ONLY to drive the reinsert-marker
    /// machinery (reserve an `insert_sequence`, write the insert-record); they
    /// replace no live row, so `total_superseded` excludes them from the
    /// live-row delta. Counted ONCE per resurrected key even though the key is
    /// pushed to both a file and an inline list. See `apply_on_conflict_to_batch`.
    pub(crate) reinserted_over_tombstone: usize,
    /// How many keys are in both a file and an inline list above for the one row
    /// they replace ([`super::pk_index::RowLocation::FileOrInlined`]).
    pub(crate) superseded_in_both_lists: usize,
}

impl OnConflictDeletions {
    /// Whether the write supersedes no row, so applying these changes nothing.
    pub(crate) fn is_empty(&self) -> bool {
        self.delete_specs.is_empty()
            && self.deleted_pk_i64.is_empty()
            && self.deleted_row_keys.is_empty()
            && self.deleted_inlined_pk_i64.is_empty()
            && self.deleted_inlined_row_keys.is_empty()
    }

    /// Total number of existing rows superseded (deleted) by this upsert across
    /// all strategies, each superseded row counted exactly ONCE. Used to net the
    /// live row count: an upsert that replaces N existing rows adds
    /// `inserted - N` live rows, not `inserted`.
    ///
    /// Counting a row once requires accounting for the deliberate dual encoding
    /// of `FilePositioned` conflicts under the `Int64Pk`/`RowConverterBased`
    /// strategies: `apply_on_conflict_to_batch` pushes BOTH a per-file position
    /// delete (`delete_specs`, masked inside the Vortex scan) AND a key-based
    /// twin (`deleted_pk_i64`/`deleted_row_keys`) covering the paths position
    /// vectors never reach (e.g. the in-memory CDC tier's merge-on-read
    /// tombstones, built from the key lists only — see `build_mem_tombstones`).
    /// Summing all five collections would count those rows twice. The key-based
    /// total already counts every dual-encoded row once, so position deletes
    /// contribute only the EXCESS beyond the key-based total — exactly the
    /// conflicts with no key twin (the `PositionBased` strategy, whose key
    /// lists stay empty).
    ///
    /// Reinsert-over-tombstone resurrections (`reinserted_over_tombstone`) are
    /// subtracted from BOTH the file-key and inline-key totals: a resurrected
    /// key sits in both a file and an inline list (to drive the reinsert marker)
    /// but supersedes no live row, so it must not inflate the live-row delta. A
    /// table uses a single PK strategy, so the count's keys live in exactly one
    /// of the `i64`/row-key list pairs and `saturating_sub` never underflows.
    pub(crate) fn total_superseded(&self) -> usize {
        let position_deletes = self.delete_specs.values().map(Vec::len).sum::<usize>();
        let reinserts = self.reinserted_over_tombstone;
        let file_key_deletes =
            (self.deleted_pk_i64.len() + self.deleted_row_keys.len()).saturating_sub(reinserts);
        let inline_key_deletes = (self.deleted_inlined_pk_i64.len()
            + self.deleted_inlined_row_keys.len())
        .saturating_sub(reinserts)
        .saturating_sub(self.superseded_in_both_lists);
        file_key_deletes + position_deletes.saturating_sub(file_key_deletes) + inline_key_deletes
    }
}

/// `apply_on_conflict_deletions` performs all durable deletion-vector and
/// inlined-data rewrite I/O but returns the computed in-memory visibility
/// updates instead of storing them, so the stores can be committed
/// synchronously — together with the protected snapshot publish — under a
/// single `scan_state_lock.write()`. This keeps the scan-excluding guard held
/// for microseconds rather than across durable writes.
pub(crate) struct OnConflictUpdate {
    pub(crate) deletion_update: OnConflictDeletionUpdate,
    /// Set when `apply_on_conflict_deletions` durably wrote an inline tombstone
    /// (via `add_inlined_delete`) to hide the prior inline copy of an upserted
    /// PK. Publishing must then bump `inlined_generation` (under
    /// `scan_state_lock`) so the next scan rebuilds the inline view and observes
    /// the tombstone atomically with the deletion-cache + protected-snapshot
    /// flips. A tombstone only adds a hide-marker — it appends no inline DATA
    /// rows and changes no row count — so unlike the previous inline-rewrite
    /// path there is no visibility watermark to advance.
    pub(crate) inlined_tombstone_written: bool,
}

impl OnConflictUpdate {
    pub(crate) fn none() -> Self {
        Self {
            deletion_update: OnConflictDeletionUpdate::None,
            inlined_tombstone_written: false,
        }
    }

    pub(crate) fn from_deletion_update(deletion_update: OnConflictDeletionUpdate) -> Self {
        Self {
            deletion_update,
            inlined_tombstone_written: false,
        }
    }

    pub(crate) fn with_inlined_tombstone_written(mut self, written: bool) -> Self {
        self.inlined_tombstone_written = written;
        self
    }

    pub(crate) fn is_empty(&self) -> bool {
        matches!(self.deletion_update, OnConflictDeletionUpdate::None)
            && !self.inlined_tombstone_written
    }
}

/// A replayable deletion-index delta, folded into the LIVE index under `rcu`
/// at publish time.
///
/// Carrying the operations — rather than a snapshot prebuilt from a `load` at
/// prepare time — is what makes the on-conflict publish lost-update-safe:
/// `commit_on_conflict_deletion_update` re-applies the delta against whatever
/// index is live when it commits, so a concurrent compaction prune or
/// delete-sink add (which serialize on a DIFFERENT lock than the on-conflict
/// finalize) can never be clobbered by storing a snapshot built off a stale
/// load. The `extend_max_*` folds are per-key max, so replaying the delta over
/// concurrent changes is order-independent.
pub(crate) struct Int64DeletionDelta {
    /// `(delete_sequence, pks)` groups folded via `extend_max_deletes`.
    pub(crate) pure: Vec<Int64DeleteGroup>,
    /// `(delete_sequence, pks, insert_sequence)` groups folded via `extend_max_conflicts`.
    pub(crate) reinsert: Vec<Int64ReinsertGroup>,
}

/// One `extend_max_deletes` group: a delete sequence and the int64 PKs deleted at it.
type Int64DeleteGroup = (i64, Vec<i64>);
/// One `extend_max_conflicts` group: delete sequence, int64 PKs, and the re-insert sequence.
type Int64ReinsertGroup = (i64, Vec<i64>, i64);
/// Key-based counterpart of [`Int64DeleteGroup`].
type RowKeyDeleteGroup = (i64, Vec<Box<[u8]>>);
/// Key-based counterpart of [`Int64ReinsertGroup`].
type RowKeyReinsertGroup = (i64, Vec<Box<[u8]>>, i64);

/// Key-based counterpart to [`Int64DeletionDelta`].
pub(crate) struct RowKeyDeletionDelta {
    /// `(delete_sequence, keys)` groups folded via `extend_max_deletes`.
    pub(crate) pure: Vec<RowKeyDeleteGroup>,
    /// `(delete_sequence, keys, insert_sequence)` groups folded via `extend_max_conflicts`.
    pub(crate) reinsert: Vec<RowKeyReinsertGroup>,
}

pub(crate) enum OnConflictDeletionUpdate {
    /// No key-based deletion-cache change (pure position deletes or no deletes).
    None,
    /// `Int64Pk` deletion delta to fold into the live index.
    Int64Pk(Int64DeletionDelta),
    /// `RowConverterBased` deletion delta to fold into the live index.
    RowConverter(RowKeyDeletionDelta),
}

#[derive(Clone)]
pub(crate) enum PkDeletionSnapshot {
    PositionBased,
    Int64Pk { tombstones: Arc<DeletionIndex> },
    RowConverterBased { tombstones: Arc<KeyDeletionIndex> },
}

/// PK membership of a mem-tier checkpoint's flushed corpus (the visible inline +
/// tier rows being encoded into the new snapshot), keyed by deletion strategy.
/// Splits the tier's tombstones at durable-commit time: a tombstoned key WITH a
/// corpus row was re-inserted after its delete and must carry the reinsert
/// marker so the flushed row stays visible; a tombstoned key WITHOUT one is a
/// pure delete and must be committed delete-only (a phantom reinsert marker
/// would resurrect older durable copies on the main scan path). See
/// `commit_mem_tier_checkpoint_metadata`.
///
/// Row keys are held as their [`hash_index::hash_key_128`] digests, the key
/// identity the deletion index already uses, so the set costs no allocation per
/// flushed row.
pub(crate) enum CheckpointCorpusKeys {
    Int64(HashSet<i64>),
    RowKeys(HashSet<u128, PrehashedBuildHasher>),
    None,
}

impl CheckpointCorpusKeys {
    pub(crate) fn contains_i64(&self, pk: i64) -> bool {
        matches!(self, Self::Int64(keys) if keys.contains(&pk))
    }

    pub(crate) fn contains_row_key(&self, key: &[u8]) -> bool {
        matches!(self, Self::RowKeys(keys) if keys.contains(&hash_index::hash_key_128(key)))
    }
}

impl PkDeletionSnapshot {
    /// Identity of the inner index allocation, for the merged-scan memo key.
    /// `None` for `PositionBased` (no index; the merge is a no-op there anyway).
    pub(crate) fn index_ptr(&self) -> Option<usize> {
        match self {
            Self::PositionBased => None,
            Self::Int64Pk { tombstones } => Some(Arc::as_ptr(tombstones) as usize),
            Self::RowConverterBased { tombstones } => Some(Arc::as_ptr(tombstones) as usize),
        }
    }

    pub(crate) fn has_deletions(&self) -> bool {
        match self {
            Self::PositionBased => false,
            Self::Int64Pk { tombstones } => tombstones.has_deletions(),
            Self::RowConverterBased { tombstones } => tombstones.has_deletions(),
        }
    }

    /// Count of keys with a live deletion in this snapshot — the per-query
    /// merge-on-read probe scales with this, so the seq-prefix bake is triggered
    /// on it (see `BAKE_DELETION_INDEX_TRIGGER`). `0` for `PositionBased` (those
    /// tombstones are file-scoped, never seq-tagged, and are out of the bake's
    /// scope).
    pub(crate) fn delete_len(&self) -> usize {
        match self {
            Self::PositionBased => 0,
            Self::Int64Pk { tombstones } => tombstones.delete_len(),
            Self::RowConverterBased { tombstones } => tombstones.delete_len(),
        }
    }

    /// Whether this snapshot may hold a deletion at or below sequence `seq`,
    /// erring toward `true` (see `DeletionIndex::holds_delete_at_or_below`).
    /// `false` for `PositionBased`, matching `delete_len`.
    pub(crate) fn holds_delete_at_or_below(&self, seq: i64) -> bool {
        match self {
            Self::PositionBased => false,
            Self::Int64Pk { tombstones } => tombstones.holds_delete_at_or_below(seq),
            Self::RowConverterBased { tombstones } => tombstones.holds_delete_at_or_below(seq),
        }
    }

    /// Count of re-insert records in this snapshot — keys whose tombstone is
    /// superseded by a later insert.
    ///
    /// Its ratio to [`Self::delete_len`] is how much of the index is dead
    /// weight: in an upsert workload most tombstones are immediately superseded,
    /// so a high ratio means the index's size is carrying history the probe no
    /// longer needs. `0` for `PositionBased`, matching `delete_len`.
    pub(crate) fn insert_len(&self) -> usize {
        match self {
            Self::PositionBased => 0,
            Self::Int64Pk { tombstones } => tombstones.insert_len(),
            Self::RowConverterBased { tombstones } => tombstones.insert_len(),
        }
    }

    /// Merge a mem-tier tombstone map into this file-side snapshot — the scan
    /// path passes the cross-shard UNION (`ShardedMemTier::union_tombstones`). At
    /// N==1 the union is shard 0's tombstone map.
    pub(crate) fn with_mem_tier_tombstones_map(
        &self,
        tombstones: &crate::provider::mem_tier::InMemTombstones,
    ) -> Self {
        match self {
            Self::PositionBased => Self::PositionBased,
            Self::Int64Pk { tombstones: file } => {
                if tombstones.int64_pk.is_empty() {
                    return self.clone();
                }

                let updated = file.extend_max_deletes(
                    tombstones
                        .int64_pk
                        .iter()
                        .map(|(&pk, &delete_sequence)| (pk, delete_sequence)),
                );
                Self::Int64Pk {
                    tombstones: Arc::new(updated),
                }
            }
            Self::RowConverterBased { tombstones: file } => {
                if tombstones.row_keys.is_empty() {
                    return self.clone();
                }

                let updated = file.extend_max_deletes(
                    tombstones
                        .row_keys
                        .iter()
                        .map(|(key, &delete_sequence)| (key.as_ref(), delete_sequence)),
                );
                Self::RowConverterBased {
                    tombstones: Arc::new(updated),
                }
            }
        }
    }

    /// Whether it may hold a delete above `after` and at or below `through`:
    /// `false` only when it holds none.
    pub(crate) fn holds_delete_between(&self, after: i64, through: i64) -> bool {
        match self {
            Self::PositionBased => false,
            Self::Int64Pk { tombstones } => tombstones.holds_delete_between(after, through),
            Self::RowConverterBased { tombstones } => {
                tombstones.holds_delete_between(after, through)
            }
        }
    }

    /// The highest delete sequence reflected in THIS coherent snapshot.
    ///
    /// Because every deletion update builds an extended index followed by a single
    /// atomic `deletion_snapshot.store(...)`, a snapshot obtained from one load
    /// reflects all deletions up to this value. Deriving the compaction fence
    /// from the same snapshot (rather than a second, independent
    /// `get_max_delete_sequence()` load) is required for correctness — see
    /// `compact_protected_snapshots_subset`.
    pub(crate) fn max_sequence_number(&self) -> Option<i64> {
        match self {
            Self::PositionBased => None,
            Self::Int64Pk { tombstones } => tombstones.max_sequence_number(),
            Self::RowConverterBased { tombstones } => tombstones.max_sequence_number(),
        }
    }
}

pub(crate) fn pk_deletion_snapshot_for_strategy(
    strategy: &PkDeletionStrategyWithCache,
) -> PkDeletionSnapshot {
    match strategy {
        PkDeletionStrategyWithCache::PositionBased { .. } => PkDeletionSnapshot::PositionBased,
        PkDeletionStrategyWithCache::Int64Pk {
            deletion_snapshot, ..
        } => {
            let snapshot = deletion_snapshot.load_full();
            PkDeletionSnapshot::Int64Pk {
                tombstones: Arc::clone(&snapshot.tombstones),
            }
        }
        PkDeletionStrategyWithCache::RowConverterBased {
            deletion_snapshot, ..
        } => {
            let snapshot = deletion_snapshot.load_full();
            PkDeletionSnapshot::RowConverterBased {
                tombstones: Arc::clone(&snapshot.tombstones),
            }
        }
    }
}

pub(crate) struct ProtectedSnapshotScan<'a> {
    pub(crate) state: &'a dyn Session,
    pub(crate) projection: Option<&'a [usize]>,
    pub(crate) filters: &'a [Expr],
    pub(crate) limit: Option<usize>,
    pub(crate) pk_indices_in_projection: &'a [usize],
    pub(crate) protected_snapshots: Arc<HashMap<String, i64>>,
    /// Each protected snapshot's files, captured with `protected_snapshots`
    /// under the scan's listing fence.
    pub(crate) protected_files: Arc<HashMap<String, super::table::CapturedSnapshotFiles>>,
    pub(crate) deletion_snapshot: &'a PkDeletionSnapshot,
    /// View-typed read schema so protected-snapshot scans match the main file
    /// scan in the union (see `viewify_read_schema`).
    pub(crate) read_schema: SchemaRef,
    /// Canonical stored schema captured with the main scan.
    pub(crate) file_statistics_schema: SchemaRef,
    /// The main scan's secondary index selection and pinned view, applied to
    /// each protected snapshot's files as to the current snapshot's.
    pub(crate) lookup_selection: Option<super::lookup_index::LookupSelection>,
    pub(crate) pinned_lookup_index: Option<Arc<super::lookup_index::LookupIndexView>>,
    /// JSON key columns each protected snapshot's scan appends after `projection`.
    pub(crate) json_keys: &'a [crate::json_shred::JsonKeyColumn],
    /// The query's predicate cache view, shared with its main branch.
    pub(crate) predicate_scan: Option<&'a Arc<super::predicate_cache::PredicateCacheScan>>,
    /// The order each protected snapshot's files are read in.
    pub(crate) sorted_ordering: super::sorted_runs::SortedScanOrdering,
}

pub(crate) struct PreparedProtectedSnapshotUpdate {
    pub(crate) expected: Arc<HashMap<String, i64>>,
    pub(crate) updated: Arc<HashMap<String, i64>>,
}

#[derive(Default)]
pub(crate) struct PostValidationState {
    pub(crate) on_conflict_deletions: OnConflictDeletions,
    pub(crate) validated_keys: PkDigestSet,
}

/// One apply's raw batches split by PK shard
/// ([`CayenneTableProvider::split_apply_by_pk_shard`]), with the resident bytes
/// each shard's sub-batches hold.
pub(crate) struct ShardedApplyBatches {
    /// Shard s's non-empty sub-batches, in apply order.
    pub(crate) per_shard_batches: Vec<Vec<RecordBatch>>,
    /// Shard s's resident bytes, each Arrow allocation counted once.
    pub(crate) per_shard_bytes: Vec<u64>,
}

impl ShardedApplyBatches {
    /// The whole apply's resident bytes: the figure to budget and reserve.
    pub(crate) fn total_bytes(&self) -> u64 {
        self.per_shard_bytes
            .iter()
            .fold(0, |total, bytes| total.saturating_add(*bytes))
    }
}

/// Aggregate result of one sharded in-memory CDC apply
/// ([`CayenneTableProvider::validate_and_append_sharded`]).
pub(crate) struct ShardedApplyResult {
    /// The single shared per-apply epoch (§3.4 Fix 1), stamped IDENTICALLY on
    /// every shard's segment this apply — NOT a max across shards. Used for the
    /// slot-deferral receipt; the all-shards-atomic Phase 5 checkpoint reconciles
    /// durable coverage on this one axis.
    pub(crate) epoch: u64,
    /// Existing rows superseded across all shards (each counted once), for the
    /// live-row-count net.
    pub(crate) superseded: u64,
    /// Union of every shard's on-conflict deletions (keys disjoint across shards).
    pub(crate) on_conflict_deletions: OnConflictDeletions,
    /// Union of every shard's validated (kept) keys.
    pub(crate) validated_keys: PkDigestSet,
}

pub(crate) struct OnConflictContext<'a> {
    pub(crate) pk_indices: &'a [usize],
    pub(crate) converter: &'a RowConverter,
    pub(crate) on_conflict: &'a OnConflict,
    pub(crate) upsert_options: &'a UpsertOptions,
    pub(crate) existing: PkExistenceRef<'a>,
    /// Keys committed by other writers since `existing` was checked out of its
    /// cache, which `existing` therefore cannot know about (see
    /// [`PendingPkKeys`](super::pk_index::PendingPkKeys)).
    /// Consulted on an `existing` miss so a key committed mid-validation is not
    /// classified as a new primary key. `None` when nothing was committed during
    /// this checkout — the common case.
    pub(crate) pending: Option<&'a PendingPkExistence>,
    pub(crate) incoming_keys: &'a HashSet<u128, PrehashedBuildHasher>,
    /// Whether a key the write repeats across record batches is left for the
    /// write to resolve after it is written (see
    /// [`super::overwrite_postpass`]) rather than rejected. Every copy is then
    /// kept here; only the first records the stored copy it supersedes.
    pub(crate) repeats_resolved_after_write: bool,
}

pub(crate) enum ValidationIndex {
    Cached(CachedPkIndex),
    Indexed(Arc<super::table::indexed_upsert::IndexedUpsertValidation>),
}

pub(crate) struct OnConflictValidationStream {
    pub(crate) table: CayenneTableProvider,
    pub(crate) inner: SendableRecordBatchStream,
    schema: SchemaRef,
    pub(crate) pk_indices: Vec<usize>,
    pub(crate) converter: Arc<RowConverter>,
    pub(crate) on_conflict: OnConflict,
    pub(crate) upsert_options: UpsertOptions,
    existing_keys: Option<ValidationIndex>,
    pending_probe: Option<
        futures::future::BoxFuture<'static, datafusion_common::Result<PreparedIndexedBatch>>,
    >,
    pub(crate) incoming_keys: HashSet<u128, PrehashedBuildHasher>,
    pub(crate) kept_keys: PkDigestSet,
    pub(crate) delete_specs: HashMap<Arc<str>, Vec<u64>>,
    pub(crate) deleted_pk_i64: Vec<i64>,
    pub(crate) deleted_row_keys: Vec<Box<[u8]>>,
    pub(crate) deleted_inlined_pk_i64: Vec<i64>,
    pub(crate) deleted_inlined_row_keys: Vec<Box<[u8]>>,
    reinserted_over_tombstone: usize,
    superseded_in_both_lists: usize,
    post_validation: Arc<ParkingMutex<Option<PostValidationState>>>,
    /// The checkout window `existing_keys` was taken under, held for the whole
    /// (lazily consumed) stream and closed by the restore that stores the keyset
    /// back. Holding it here is what closes the window when the stream is dropped
    /// or cancelled part-way, rather than only when it finishes (see
    /// [`PkCheckoutGuard`]).
    ///
    /// `None` for off-lock conditional-commit staging, which validates against a
    /// **private** keyset built without holding `write_lock` and so never opened a
    /// window: storing that keyset back would clobber a concurrent ordinary
    /// writer's cache update and drop committed keys. The window itself is what
    /// records that distinction, so there is no separate flag to fall out of step
    /// with it.
    pk_checkout: Option<PkCheckoutGuard>,
    /// See [`OnConflictContext::repeats_resolved_after_write`].
    repeats_resolved_after_write: bool,
    /// The table's Bloom filter, checked out with `pk_checkout` and set aside while
    /// the primary-key index answers. It answers if the index stops.
    unused_bloom: Option<CachedPkIndex>,
    finalized: bool,
}

impl OnConflictValidationStream {
    #[expect(
        clippy::too_many_arguments,
        reason = "distinct stream-construction inputs; grouping them into a struct would not aid clarity"
    )]
    pub(crate) fn new(
        table: CayenneTableProvider,
        inner: SendableRecordBatchStream,
        pk_indices: Vec<usize>,
        converter: RowConverter,
        existing_keys: ValidationIndex,
        on_conflict: OnConflict,
        post_validation: Arc<ParkingMutex<Option<PostValidationState>>>,
        pk_checkout: Option<PkCheckoutGuard>,
    ) -> Self {
        let schema = inner.schema();
        let upsert_options = on_conflict.get_upsert_options();
        Self {
            table,
            inner,
            schema,
            pk_indices,
            converter: Arc::new(converter),
            on_conflict,
            upsert_options,
            pending_probe: None,
            existing_keys: Some(existing_keys),
            incoming_keys: HashSet::with_capacity_and_hasher(1024, PrehashedBuildHasher),
            kept_keys: PkDigestSet::with_capacity(1024),
            delete_specs: HashMap::new(),
            deleted_pk_i64: Vec::new(),
            deleted_row_keys: Vec::new(),
            deleted_inlined_pk_i64: Vec::new(),
            deleted_inlined_row_keys: Vec::new(),
            reinserted_over_tombstone: 0,
            superseded_in_both_lists: 0,
            post_validation,
            pk_checkout,
            repeats_resolved_after_write: false,
            unused_bloom: None,
            finalized: false,
        }
    }

    /// Keep the keys this write repeats across record batches for the write to
    /// resolve after it is written, instead of rejecting them.
    pub(crate) fn with_repeats_resolved_after_write(mut self) -> Self {
        self.repeats_resolved_after_write = true;
        self
    }

    /// Keep the table's checked-out Bloom filter for when the primary-key index
    /// stops answering.
    pub(crate) fn with_unused_bloom(mut self, bloom: Option<CachedPkIndex>) -> Self {
        self.unused_bloom = bloom;
        self
    }

    fn process_batch(
        &mut self,
        batch: RecordBatch,
        prepared: Option<&CachedPkIndex>,
    ) -> datafusion_common::Result<Option<RecordBatch>> {
        if batch.num_rows() == 0 {
            return Ok(None);
        }

        let existing_index = self.existing_keys.as_ref().ok_or_else(|| {
            datafusion_common::DataFusionError::Internal(format!(
                "On-conflict validation for table {} was polled after finalization",
                self.table.table_name()
            ))
        })?;
        let keys = match (prepared, existing_index) {
            (Some(keys), _) | (None, ValidationIndex::Cached(keys)) => keys,
            (None, ValidationIndex::Indexed(_)) => {
                return Err(datafusion_common::internal_datafusion_err!(
                    "Indexed validation batch was not prepared"
                ));
            }
        };
        let existing = match keys {
            CachedPkIndex::Exact(keys) => PkExistenceRef::Exact(keys),
            CachedPkIndex::Bloom(bloom) => PkExistenceRef::Bloom(bloom),
        };

        // Snapshot per batch, not per stream: `existing` was checked out before the
        // first batch, and this stream is consumed lazily as the encode runs, so a
        // concurrent writer can commit a key between two batches of it.
        let pending = if self.pk_checkout.is_some() {
            self.table.pending_pk_existence()
        } else {
            // Off-lock staging validates against the index or a private keyset it
            // just built — it holds no checkout, so the log is another writer's
            // business.
            None
        };

        let mut ctx = OnConflictContext {
            pk_indices: &self.pk_indices,
            converter: &self.converter,
            on_conflict: &self.on_conflict,
            upsert_options: &self.upsert_options,
            existing,
            pending: pending.as_ref(),
            incoming_keys: &self.incoming_keys,
            repeats_resolved_after_write: self.repeats_resolved_after_write,
        };

        let received = batch.num_rows();
        let validation_start = Instant::now();
        let validation_result = self.table.apply_on_conflict_to_batch(batch, &mut ctx);
        record_cayenne_write_phase(
            self.table.table_name(),
            "apply_on_conflict_validation",
            validation_start,
        );

        let BatchValidationResult {
            filtered_batch,
            delete_specs: batch_delete_specs,
            kept_keys,
            deleted_pk_i64,
            deleted_row_keys,
            deleted_inlined_pk_i64,
            deleted_inlined_row_keys,
            reinserted_over_tombstone,
            superseded_in_both_lists,
        } = validation_result.map_err(datafusion_common::DataFusionError::from)?;

        for (file_path, rows) in batch_delete_specs {
            self.delete_specs.entry(file_path).or_default().extend(rows);
        }

        self.deleted_pk_i64.extend(deleted_pk_i64);
        self.deleted_row_keys.extend(deleted_row_keys);
        self.deleted_inlined_pk_i64.extend(deleted_inlined_pk_i64);
        self.deleted_inlined_row_keys
            .extend(deleted_inlined_row_keys);
        self.reinserted_over_tombstone += reinserted_over_tombstone;
        self.superseded_in_both_lists += superseded_in_both_lists;

        self.incoming_keys.extend(kept_keys.digests());
        self.kept_keys.absorb(kept_keys);

        // A row validation drops is settled by arrival order: the stored row
        // under `drop`, or another copy in the same batch.
        self.table.count_superseded(
            util::session_state::SupersededReason::Arrival,
            received.saturating_sub(filtered_batch.as_ref().map_or(0, RecordBatch::num_rows))
                as u64,
        );

        Ok(filtered_batch)
    }

    /// Restores what was checked out of the shared cache. `succeeded` is whether the
    /// write's rows were all validated.
    fn store_existing_keyset(&mut self, succeeded: bool) {
        let existing_keys = self.existing_keys.take();
        let unused_bloom = self.unused_bloom.take();
        // Off-lock staging validates against a private keyset and must never publish
        // it to the shared cache (see `pk_checkout`). With no window there is nothing
        // to restore into and nothing to close — drop the keyset instead.
        let Some(checkout) = self.pk_checkout.take() else {
            return;
        };
        let restored = match existing_keys {
            Some(ValidationIndex::Cached(existing_keys)) => Some(existing_keys),
            // The index answered for every row, so the filter only repeats it, and
            // holds memory that indexes and other tables' keysets can use. While
            // memory is short the index may not answer the next write, and
            // rebuilding the filter reads the whole table, so it is kept.
            Some(ValidationIndex::Indexed(_))
                if succeeded && !self.table.lookup_index_refused_memory() =>
            {
                None
            }
            _ => unused_bloom,
        };
        // With nothing to restore, dropping the checkout closes its window.
        if let Some(restored) = restored {
            self.table.store_cached_pk_index(restored, checkout);
        }
    }

    fn finish_success(&mut self) {
        if self.finalized {
            return;
        }

        self.store_existing_keyset(true);
        let post_validation = PostValidationState {
            on_conflict_deletions: OnConflictDeletions {
                delete_specs: std::mem::take(&mut self.delete_specs),
                deleted_pk_i64: std::mem::take(&mut self.deleted_pk_i64),
                deleted_row_keys: std::mem::take(&mut self.deleted_row_keys),
                deleted_inlined_pk_i64: std::mem::take(&mut self.deleted_inlined_pk_i64),
                deleted_inlined_row_keys: std::mem::take(&mut self.deleted_inlined_row_keys),
                reinserted_over_tombstone: self.reinserted_over_tombstone,
                superseded_in_both_lists: self.superseded_in_both_lists,
            },
            validated_keys: std::mem::take(&mut self.kept_keys),
        };
        *self.post_validation.lock() = Some(post_validation);
        self.finalized = true;
    }

    fn finish_after_error(&mut self) {
        if self.finalized {
            return;
        }

        self.store_existing_keyset(false);
        self.finalized = true;
    }
}

impl Unpin for OnConflictValidationStream {}

impl futures::Stream for OnConflictValidationStream {
    type Item = datafusion_common::Result<RecordBatch>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();
        if this.finalized {
            return Poll::Ready(None);
        }

        loop {
            let processed = if let Some(probe) = this.pending_probe.as_mut() {
                let result = match probe.as_mut().poll(cx) {
                    Poll::Pending => return Poll::Pending,
                    Poll::Ready(result) => result,
                };
                this.pending_probe = None;
                match result {
                    Ok(PreparedIndexedBatch::Indexed {
                        batch,
                        keys,
                        reservation: _reservation,
                    }) => this.process_batch(batch, Some(&keys)),
                    // Resource pressure chooses the ordinary validator for the
                    // rest of this stream.
                    Ok(PreparedIndexedBatch::Declined { batch, rebuilt }) => {
                        this.existing_keys = rebuilt
                            .or_else(|| this.unused_bloom.take())
                            .map(ValidationIndex::Cached);
                        this.process_batch(batch, None)
                    }
                    Err(error) => Err(error),
                }
            } else {
                match this.inner.as_mut().poll_next(cx) {
                    Poll::Pending => return Poll::Pending,
                    Poll::Ready(None) => {
                        this.finish_success();
                        return Poll::Ready(None);
                    }
                    Poll::Ready(Some(Err(error))) => Err(error),
                    Poll::Ready(Some(Ok(batch))) => {
                        if batch.num_rows() != 0
                            && let Some(ValidationIndex::Indexed(index)) = &this.existing_keys
                        {
                            let index = Arc::clone(index);
                            let converter = Arc::clone(&this.converter);
                            let table = this.table.clone_for_write_operations();
                            let rebuild = this.unused_bloom.is_none();
                            this.pending_probe = Some(Box::pin(async move {
                                table
                                    .prepare_indexed_upsert_batch(index, batch, converter, rebuild)
                                    .await
                            }));
                            continue;
                        }
                        this.process_batch(batch, None)
                    }
                }
            };
            match processed {
                Ok(Some(batch)) => return Poll::Ready(Some(Ok(batch))),
                Ok(None) => {}
                Err(error) => {
                    this.finish_after_error();
                    return Poll::Ready(Some(Err(error)));
                }
            }
        }
    }
}

impl RecordBatchStream for OnConflictValidationStream {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }
}
