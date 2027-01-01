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

//! Automatic lookup-run reuse for staged upsert validation.
//! Candidates are resolved against one pinned snapshot before conflict classification.

use super::{CayenneTableProvider, RawScanInput};
use crate::provider::deletion_strategy::PositionDeletionVector;
use crate::provider::inlined_cache::InlinedViewEntry;
use crate::provider::lookup_index::{LookupIndexView, RUNTIME_INDEX_MAX_ROWS, file_name};
use crate::provider::lookup_index_pages::{PageLoadError, SHARED_LOOKUP_TIME};
use crate::provider::on_conflict::PkDeletionSnapshot;
use crate::provider::pk_index::{
    CachedPkIndex, CachedPkKeyset, PkDigestSet, RowLocation, pk_digest_bytes,
    pk_keyset_entry_overhead_bytes,
};
use crate::row_converter::{RowConverter, Rows};
use arrow::array::{Array, ArrayRef, AsArray, Int64Array};
use arrow::datatypes::UInt64Type;
use arrow::record_batch::RecordBatch;
use arrow_schema::{DataType, Field};
use datafusion::execution::memory_pool::{MemoryConsumer, MemoryLimit, MemoryReservation};
use datafusion_common::{DataFusionError, Result, internal_datafusion_err};
use datafusion_table_providers::util::on_conflict::OnConflict;
use futures::StreamExt;
use hash_index::PrehashedBuildHasher;
use key_index::tiered::LoadedPages;
use object_store::{ObjectMeta, ObjectStore};
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::sync::atomic::Ordering;
use std::sync::{Arc, LazyLock, Weak};
use vortex::VortexSessionDefault;
use vortex::array::VortexSessionExecute;
use vortex::arrow::ArrowSessionExt;
use vortex::buffer::Buffer;
use vortex::dtype::Nullability;
use vortex::expr::{get_item, pack, root};
use vortex::layout::layouts::row_idx::row_idx;
use vortex_session::VortexSession;

/// Reads candidate rows back; a session registers every encoding, so it is
/// built once rather than per validated batch.
static VERIFY_SESSION: LazyLock<VortexSession> = LazyLock::new(VortexSession::default);

/// How many times a write captures the index's inputs before it validates
/// through a keyset rebuild instead, when each capture races a publish.
const CAPTURE_ATTEMPTS: usize = 4;

/// Why inline rows holding a NULL key decline indexed validation: the only
/// reason [`CayenneTableProvider::inline_entry_keys`] gives that is not memory.
const NULL_INLINE_KEY: &str = "NULL inline key";

/// The share of the query memory pool one validation's working memory may take:
/// the captured files, the inline rows' digests, and a batch's keys and
/// candidates.
const VALIDATION_POOL_SHARE: usize = 8;

/// The most working memory one validation may take, whatever the pool's size,
/// and what it may take of a pool that states no limit.
const MAX_VALIDATION_BYTES: usize = 1024 * 1024 * 1024;

/// The primary-key digests of inline rows, each with the number of digested
/// entries that hold it, charged to the query memory pool for as long as any
/// validation reads them.
#[derive(Default)]
///
/// A digest whose entries all left the view keeps a count of zero rather than
/// being removed: a removal leaves a tombstone that hides how many buckets the
/// map holds and when it next grows, and the charge needs both.
pub(crate) struct InlineKeys {
    counts: HashMap<u128, u64, PrehashedBuildHasher>,
    /// The digests counted above zero.
    live: usize,
    charge: Option<MemoryReservation>,
}

impl InlineKeys {
    fn contains(&self, digest: &u128) -> bool {
        self.counts.get(digest).is_some_and(|count| *count > 0)
    }

    fn is_empty(&self) -> bool {
        self.live == 0
    }

    fn charged_bytes(&self) -> usize {
        self.charge.as_ref().map_or(0, MemoryReservation::size)
    }
}

/// The pool bytes a digest map sized for `keys` digests allocates: at least
/// four buckets, a power of two of which at most 7/8 are usable, each with a
/// control byte, and a group of trailing control bytes. Given the capacity of
/// a map no key was removed from, the bytes it holds.
fn digest_map_bytes(keys: usize) -> usize {
    let buckets = match keys {
        0 => return 0,
        1..4 => 4,
        4..8 => 8,
        _ => keys
            .saturating_mul(8)
            .div_ceil(7)
            .checked_next_power_of_two()
            .unwrap_or(usize::MAX),
    };
    buckets
        .saturating_mul(size_of::<(u128, u64)>() + 1)
        .saturating_add(DIGEST_MAP_TRAILING_BYTES)
}

/// The control bytes a digest map allocates past its buckets: one group,
/// whose width is at most 16 bytes on any target.
const DIGEST_MAP_TRAILING_BYTES: usize = 16;

/// The pool bytes each kept entry holds beyond its digests: its record in the
/// kept state and its digest slice's header.
const DIGESTED_ENTRY_BYTES: usize = 64;

/// The pool bytes each entry, kept or new, may take while a view is digested:
/// its slots in the lookups and lists that pair kept and new entries.
const DIGEST_ENTRY_SCRATCH_BYTES: usize = 128;

/// The pool bytes encoding a batch's key columns may take, beyond a fixed
/// per-row share: four times their buffers, and of the bytes their string
/// views expand to.
fn key_column_bytes(batch: &RecordBatch, columns: &[usize]) -> usize {
    columns.iter().fold(0_usize, |bytes, column| {
        let column = batch.column(*column);
        bytes
            .saturating_add(column.get_array_memory_size().saturating_mul(4))
            .saturating_add(expanded_view_bytes(column.as_ref()).saturating_mul(4))
    })
}

/// The per-row share of [`key_column_bytes`] for a digested batch: the
/// encoding's offsets and per-value framing.
const DIGEST_ROW_SCRATCH_BYTES: usize = 64;

/// The primary-key digests of the inline view's rows, kept by entry so a write
/// digests only the entries that are new to the view. An entry's rows never
/// change: a delete or an upsert that removes inline rows, and a checkpoint,
/// leave a view with new entries in place of the ones they change, whose
/// digests are then taken out.
#[derive(Default)]
pub(crate) struct InlineKeyDigests {
    state: parking_lot::Mutex<InlineDigestState>,
}

#[derive(Default)]
struct InlineDigestState {
    /// The entries `keys` counts the digests of, in view order.
    entries: Vec<DigestedEntry>,
    keys: Arc<InlineKeys>,
    /// The charge for the entries' digests in the query memory pool, for as
    /// long as they are kept. `keys` carries its own.
    reservation: Option<MemoryReservation>,
}

struct DigestedEntry {
    /// A `Weak` keeps its entry's allocation, so no later entry can share its
    /// address.
    entry: Weak<InlinedViewEntry>,
    digests: Arc<[u128]>,
}

impl InlineDigestState {
    fn holds(&self, entries: &[Arc<InlinedViewEntry>]) -> bool {
        self.entries.len() == entries.len()
            && self
                .entries
                .iter()
                .zip(entries)
                .all(|(digested, entry)| std::ptr::eq(digested.entry.as_ptr(), Arc::as_ptr(entry)))
    }

    fn digest_bytes(&self) -> usize {
        digested_bytes(&self.entries)
    }
}

/// The pool bytes `entries` hold: their digests and their records.
fn digested_bytes(entries: &[DigestedEntry]) -> usize {
    let digests: usize = entries.iter().map(|entry| entry.digests.len()).sum();
    digests
        .saturating_mul(size_of::<u128>())
        .saturating_add(entries.len().saturating_mul(DIGESTED_ENTRY_BYTES))
}

/// The primary-key digests of `entry`'s rows; `None` when a key is NULL.
fn digest_entry(
    entry: &InlinedViewEntry,
    columns: &[usize],
    converter: &RowConverter,
) -> crate::provider::Result<Option<Arc<[u128]>>> {
    let mut digests = Vec::with_capacity(entry.batches.iter().map(RecordBatch::num_rows).sum());
    for batch in &entry.batches {
        let key_columns: Vec<ArrayRef> = columns
            .iter()
            .map(|column| Arc::clone(batch.column(*column)))
            .collect();
        if key_columns.iter().any(|column| column.null_count() != 0) {
            return Ok(None);
        }
        let rows = converter.convert_columns(&key_columns)?;
        digests.extend((0..rows.num_rows()).map(|row| pk_digest_bytes(rows.row(row).data())));
    }
    Ok(Some(digests.into()))
}

/// The digests of `entries` by entry, reusing those `kept_entries` holds for
/// the same entries, and their counts: `kept_keys` changed in place when
/// given, otherwise counted from scratch. `None` when a new entry has a NULL
/// key. `charge` is the map's charge, sized to what it holds on return, or
/// `None` when it may hold more than admitted.
fn digest_view(
    entries: &[Arc<InlinedViewEntry>],
    columns: &[usize],
    converter: &RowConverter,
    kept_entries: &[DigestedEntry],
    kept_keys: Option<InlineKeys>,
    charge: MemoryReservation,
) -> crate::provider::Result<Option<(Vec<DigestedEntry>, InlineKeys)>> {
    let mut position: HashMap<*const InlinedViewEntry, usize> = kept_entries
        .iter()
        .enumerate()
        .map(|(index, digested)| (digested.entry.as_ptr(), index))
        .collect();
    let mut kept_digests: Vec<Option<Arc<[u128]>>> = kept_entries
        .iter()
        .map(|digested| Some(Arc::clone(&digested.digests)))
        .collect();
    let mut digested = Vec::with_capacity(entries.len());
    let mut added = Vec::new();
    for entry in entries {
        let reused = position
            .remove(&Arc::as_ptr(entry))
            .and_then(|index| kept_digests[index].take());
        let digests = if let Some(digests) = reused {
            digests
        } else {
            let Some(digests) = digest_entry(entry, columns, converter)? else {
                return Ok(None);
            };
            added.push(Arc::clone(&digests));
            digests
        };
        digested.push(DigestedEntry {
            entry: Arc::downgrade(entry),
            digests,
        });
    }
    // Take out the entries that left the view and add the new ones, or count
    // the whole view into a map sized for it at once. Counting grows the map
    // at most once, in `reserve`, never a key at a time.
    let (mut counts, mut live) = if let Some(keys) = kept_keys {
        (keys.counts, keys.live)
    } else {
        added = digested
            .iter()
            .map(|entry| Arc::clone(&entry.digests))
            .collect();
        kept_digests.clear();
        let total: usize = added.iter().map(|digests| digests.len()).sum();
        (
            HashMap::with_capacity_and_hasher(total, PrehashedBuildHasher),
            0,
        )
    };
    for digest in kept_digests
        .iter()
        .flatten()
        .flat_map(|digests| digests.iter())
    {
        if let Some(count) = counts.get_mut(digest)
            && *count > 0
        {
            *count -= 1;
            if *count == 0 {
                live -= 1;
            }
        }
    }
    // Room for the digests the map does not hold yet, live or at zero: a
    // replaced entry brings back mostly digests it already counts.
    counts.reserve(
        added
            .iter()
            .flat_map(|digests| digests.iter())
            .filter(|digest| !counts.contains_key(*digest))
            .count(),
    );
    for digest in added.iter().flat_map(|digests| digests.iter()) {
        let count = counts.entry(*digest).or_insert(0);
        if *count == 0 {
            live += 1;
        }
        *count += 1;
    }
    let held = digest_map_bytes(counts.capacity());
    let charge = (charge.try_resize(held).is_ok()).then_some(charge);
    Ok(Some((
        digested,
        InlineKeys {
            counts,
            live,
            charge,
        },
    )))
}

pub(crate) fn supported_primary_key(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Int64
            | DataType::UInt64
            | DataType::Int32
            | DataType::UInt32
            | DataType::Utf8
            | DataType::LargeUtf8
            | DataType::Utf8View
    )
}

// Views may share a long backing string across many rows. Row encoding expands
// those references, so buffer residency alone is not a sufficient reservation.
fn expanded_view_bytes(column: &dyn Array) -> usize {
    column.as_string_view_opt().map_or(0, |values| {
        values
            .iter()
            .flatten()
            .fold(0usize, |bytes, value| bytes.saturating_add(value.len()))
    })
}

struct LiveFile {
    object_meta: ObjectMeta,
    deletion_floor: Option<i64>,
    positions: Option<Arc<PositionDeletionVector>>,
}

pub(crate) struct IndexedUpsertValidation {
    // Pins the file set, deletion state, index generation and retention guards together.
    input: RawScanInput,
    files: HashMap<String, LiveFile>,
    shape: usize,
    exact: bool,
    /// The primary-key columns, in key order.
    columns: Vec<usize>,
    /// Digests of the keys of the inline rows a keyset rebuild would fold in,
    /// read under the fence the file set was checked under. Their rows are not
    /// indexed, so each probe checks them here.
    inline_keys: Arc<InlineKeys>,
    /// The keys of staged appends still in flight, captured under that fence.
    staged_keys: Vec<Arc<PkDigestSet>>,
    store: Arc<dyn ObjectStore>,
    /// The working memory left for a batch beside what the capture holds.
    batch_budget: usize,
    _reservation: MemoryReservation,
}

pub(crate) enum PreparedIndexedBatch {
    /// The index answered: `keys` are the batch's keys with a live stored row.
    Indexed {
        batch: RecordBatch,
        keys: CachedPkIndex,
        reservation: MemoryReservation,
    },
    /// The index could not answer within its memory. `rebuilt` is a keyset or Bloom
    /// filter read from the table, when the caller asked for one.
    Declined {
        batch: RecordBatch,
        rebuilt: Option<CachedPkIndex>,
    },
}

/// Candidate row positions of hashed key words, by data file name.
type HashedCandidates = BTreeMap<String, BTreeSet<u64>>;

fn external(error: impl std::error::Error + Send + Sync + 'static) -> DataFusionError {
    DataFusionError::External(Box::new(error))
}

impl IndexedUpsertValidation {
    fn live(&self, file: &LiveFile, position: u64, key: &[u8], int64: Option<i64>) -> bool {
        if file
            .positions
            .as_ref()
            .is_some_and(|deleted| u32::try_from(position).is_ok_and(|p| deleted.contains(p)))
        {
            return false;
        }
        // Re-insert markers are ignored, as the scan ignores them whenever a
        // protected snapshot exists: the replacement row is then in that snapshot,
        // and the main files hold only the version it superseded. With no
        // protected snapshot the scan honors them, so capture declines a table
        // that has any.
        let tombstone = match &self.input.deletion_snapshot {
            PkDeletionSnapshot::Int64Pk { tombstones } => int64.and_then(|key| tombstones.get(key)),
            PkDeletionSnapshot::RowConverterBased { tombstones } => tombstones.get(key),
            PkDeletionSnapshot::PositionBased => return false,
        };
        !tombstone.is_some_and(|deleted| {
            file.deletion_floor
                .is_none_or(|floor| deleted.delete_sequence > floor)
        })
    }

    fn index(&self) -> Result<&LookupIndexView> {
        self.input.lookup_index.as_deref().ok_or_else(|| {
            internal_datafusion_err!("Indexed validation lost its pinned lookup view")
        })
    }

    /// Reserves one input batch's probe memory: encoded rows, owned hit keys
    /// and variable-length input bytes. `None` past the validation budget.
    fn admit(
        &self,
        batch: &RecordBatch,
        table: &CayenneTableProvider,
    ) -> Option<MemoryReservation> {
        let reservation = MemoryConsumer::new("Cayenne indexed upsert batch")
            .register(&table.context.runtime_env().memory_pool);
        let bytes = batch
            .num_rows()
            .saturating_mul(pk_keyset_entry_overhead_bytes().saturating_add(128))
            .saturating_add(key_column_bytes(batch, &self.columns));
        (bytes <= self.batch_budget && reservation.try_grow(bytes).is_ok()).then_some(reservation)
    }

    /// Marks in `hits` the incoming keys with a live stored row, for exact
    /// words: a key's candidates are exactly its rows, so no stored value is
    /// read. `columns` are the keys of `rows` from `first` on. `false` when
    /// `pages` lacks some that the paged runs need, so a key not marked may have
    /// one.
    fn exact_hits(
        &self,
        columns: &[ArrayRef],
        rows: &Rows,
        first: usize,
        pages: &LoadedPages,
        hits: &mut [bool],
    ) -> Result<bool> {
        // Integer tombstones are keyed by the value of a single `Int64` key.
        let integers = match columns {
            [column] => column.as_any().downcast_ref::<Int64Array>(),
            _ => None,
        };
        self.index()?
            .upsert_candidates(self.shape, columns, pages, |row, name, position| {
                if !hits[first + row]
                    && let Some(file) = self.files.get(name)
                {
                    hits[first + row] = self.live(
                        file,
                        position,
                        rows.row(first + row).data(),
                        integers.map(|array| array.value(row)),
                    );
                }
                true
            })
    }

    /// The keys of `rows` that [`Self::exact_hits`] marked, and those of rows
    /// that are not indexed.
    fn hit_keyset(&self, hits: Vec<bool>, rows: &Rows) -> CachedPkKeyset {
        let mut keyset = CachedPkKeyset::with_capacity(hits.iter().filter(|hit| **hit).count());
        for (row, hit) in hits.into_iter().enumerate() {
            if hit {
                keyset.insert(rows.row(row).owned(), RowLocation::FileUnlocated);
            }
        }
        self.fold_unindexed_tiers(&mut keyset, rows);
        keyset
    }

    /// The captured files' candidate addresses of hashed words, or `None` once
    /// they pass the row bound or the budget, or `pages` lacks some that the
    /// paged runs need: a partial set cannot prove a key absent. CPU-bound, with no I/O.
    fn hashed_candidates(
        &self,
        columns: &[ArrayRef],
        pages: &LoadedPages,
        reservation: &MemoryReservation,
        budget: usize,
    ) -> Result<Option<HashedCandidates>> {
        let mut selected: BTreeMap<&str, BTreeSet<u64>> = BTreeMap::new();
        let mut visited = 0;
        let complete =
            self.index()?
                .upsert_candidates(self.shape, columns, pages, |_, name, position| {
                    if visited == RUNTIME_INDEX_MAX_ROWS {
                        return false;
                    }
                    visited += 1;
                    let Some((name, file)) = self.files.get_key_value(name) else {
                        return true;
                    };
                    if file.positions.as_ref().is_some_and(|deleted| {
                        u32::try_from(position).is_ok_and(|p| deleted.contains(p))
                    }) {
                        return true;
                    }
                    if selected
                        .get(name.as_str())
                        .is_some_and(|positions| positions.contains(&position))
                    {
                        return true;
                    }
                    // Reserve tree nodes and the selection/seen buffers before adding an address.
                    if reservation.size().saturating_add(256) > budget
                        || reservation.try_grow(256).is_err()
                    {
                        return false;
                    }
                    selected.entry(name).or_default().insert(position);
                    true
                })?;
        Ok(complete.then(|| {
            selected
                .into_iter()
                .map(|(name, positions)| (name.to_string(), positions))
                .collect()
        }))
    }

    /// Reads each hashed candidate's stored key and keeps the incoming keys
    /// whose stored row is live, or `None` when the stored keys pass the budget.
    ///
    /// A chunk is admitted by four times its encoded size before it decodes and
    /// by its decoded size after: an encoding that expands further overshoots
    /// the reservation by at most one decoded chunk, and the next chunk is
    /// refused. The scan selects only candidate rows: the indexed versions of
    /// the incoming keys and the rows whose keys share their hashes.
    async fn verify_candidates(
        &self,
        candidates: HashedCandidates,
        rows: &Rows,
        converter: &RowConverter,
        reservation: &MemoryReservation,
        table: &CayenneTableProvider,
    ) -> Result<Option<CachedPkKeyset>> {
        // New keys usually have no candidate: nothing to read back.
        if candidates.is_empty() {
            return Ok(Some(CachedPkKeyset::with_capacity(0)));
        }
        let budget = self.batch_budget;
        let pool = &table.context.runtime_env().memory_pool;
        let incoming = (0..rows.num_rows())
            .map(|row| rows.row(row).data())
            .collect::<HashSet<_>>();
        let key_columns = self.columns.len();
        // Use names of our own in the projection, whatever the key's columns are
        // called: a user's key column may be called `position`.
        let mut target_fields = Vec::with_capacity(key_columns + 1);
        let mut projected = Vec::with_capacity(key_columns + 1);
        for (ordinal, column) in self.columns.iter().enumerate() {
            let field = self.input.file_statistics_schema.field(*column);
            let name = format!("key{ordinal}");
            target_fields.push(Arc::new(Field::new(
                name.as_str(),
                field.data_type().clone(),
                false,
            )));
            projected.push((name, get_item(field.name().as_str(), root())));
        }
        target_fields.push(Arc::new(Field::new("position", DataType::UInt64, false)));
        projected.push(("position".to_string(), row_idx()));
        let target = Field::new_struct("", target_fields, false);
        let projection = pack(projected, Nullability::NonNullable);
        let session = &*VERIFY_SESSION;
        let mut keyset = CachedPkKeyset::with_capacity(incoming.len());
        for (name, positions) in candidates {
            let file = self.files.get(&name).ok_or_else(|| {
                internal_datafusion_err!("Indexed key verification selected an uncaptured file")
            })?;
            let vxf = vortex_datafusion::open_object_meta(session, &self.store, &file.object_meta)
                .await
                .map_err(external)?;
            let projection = projection.clone().bind(vxf.dtype()).map_err(external)?;
            let selection = vortex_datafusion::include_by_index(&Buffer::from(
                positions.iter().copied().collect::<Vec<_>>(),
            ));
            let mut pending = positions;
            let mut stream = vxf
                .scan()
                .map_err(external)?
                .with_projection(projection)
                .with_selection(selection)
                .into_stream()
                .map_err(external)?;
            while let Some(chunk) = stream.next().await {
                let chunk = chunk.map_err(external)?;
                // Admit the stored keys before decoding them, by their encoded
                // size, then by what decoding actually produced.
                let scratch =
                    MemoryConsumer::new("Cayenne indexed key verification").register(pool);
                let admit = |bytes: usize| {
                    reservation
                        .size()
                        .saturating_add(scratch.size())
                        .saturating_add(bytes)
                        <= budget
                        && scratch.try_grow(bytes).is_ok()
                };
                if !admit(
                    usize::try_from(chunk.nbytes())
                        .unwrap_or(usize::MAX)
                        .saturating_mul(4),
                ) {
                    return Ok(None);
                }
                let mut ctx = session.create_execution_ctx();
                let array = session
                    .arrow()
                    .execute_arrow(chunk, Some(&target), &mut ctx)
                    .map_err(external)?;
                let decoded = RecordBatch::from(array.as_struct_opt().ok_or_else(|| {
                    internal_datafusion_err!("Indexed key verification did not return a struct")
                })?);
                let decoded_bytes = decoded
                    .get_array_memory_size()
                    .saturating_mul(4)
                    .saturating_add(decoded.columns()[..key_columns].iter().fold(
                        0usize,
                        |bytes, column| {
                            bytes.saturating_add(
                                expanded_view_bytes(column.as_ref()).saturating_mul(4),
                            )
                        },
                    ));
                if !admit(decoded_bytes.saturating_sub(scratch.size())) {
                    return Ok(None);
                }
                let positions = decoded
                    .column(key_columns)
                    .as_primitive_opt::<UInt64Type>()
                    .ok_or_else(|| {
                        internal_datafusion_err!(
                            "Indexed key verification has invalid row coordinates"
                        )
                    })?;
                if positions.null_count() != 0
                    || decoded.columns()[..key_columns]
                        .iter()
                        .any(|column| column.null_count() != 0)
                {
                    return Err(internal_datafusion_err!(
                        "Indexed key verification returned NULL coordinates or keys"
                    ));
                }
                let verified = converter.convert_columns(&decoded.columns()[..key_columns])?;
                // Integer tombstones are keyed by the value of a single `Int64` key.
                let integers = match &decoded.columns()[..key_columns] {
                    [column] => column.as_any().downcast_ref::<Int64Array>(),
                    _ => None,
                };
                for row in 0..decoded.num_rows() {
                    let position = positions.value(row);
                    if !pending.remove(&position) {
                        return Err(internal_datafusion_err!(
                            "Indexed key verification returned an unexpected or repeated row coordinate"
                        ));
                    }
                    let key = verified.row(row);
                    if incoming.contains(key.data())
                        && self.live(
                            file,
                            position,
                            key.data(),
                            integers.map(|array| array.value(row)),
                        )
                    {
                        keyset.insert(key.owned(), RowLocation::FileUnlocated);
                    }
                }
            }
            if !pending.is_empty() {
                return Err(internal_datafusion_err!(
                    "Indexed key verification did not return every requested row"
                ));
            }
        }
        Ok(Some(keyset))
    }
}

impl IndexedUpsertValidation {
    /// Adds the incoming keys the index does not answer for, as a keyset
    /// rebuild folds them: a key with a live inline row is located there,
    /// whatever its files hold, an in-flight staged key counts as present, and a
    /// key that is both is located in both.
    fn fold_unindexed_tiers(&self, keyset: &mut CachedPkKeyset, rows: &Rows) {
        if self.inline_keys.is_empty() && self.staged_keys.is_empty() {
            return;
        }
        for row in 0..rows.num_rows() {
            let key = rows.row(row);
            let digest = pk_digest_bytes(key.data());
            let staged = self
                .staged_keys
                .iter()
                .any(|keys| keys.contains_digest(digest));
            if self.inline_keys.contains(&digest) {
                let location = if staged {
                    RowLocation::FileOrInlined
                } else {
                    RowLocation::Inlined
                };
                keyset.insert(key.owned(), location);
            } else if staged {
                keyset.insert_if_absent(key.owned(), RowLocation::FileUnlocated);
            }
        }
    }
}

/// Why the primary-key index did not answer an upsert's check.
enum Unanswered {
    Memory,
    /// Pages of it could not be read, now or at all.
    Unreadable,
}

/// The parts of a batch whose keys are looked up at once: halved while their
/// pages do not fit, and doubled again as they do.
struct Windows {
    first: usize,
    size: usize,
    total: usize,
}

impl Windows {
    fn of(total: usize) -> Self {
        Self {
            first: 0,
            size: total,
            total,
        }
    }

    /// The first row of the next part and its rows.
    fn next(&self) -> Option<(usize, usize)> {
        let count = self.size.min(self.total - self.first);
        (count > 0).then_some((self.first, count))
    }

    fn refused(&mut self) {
        self.size = (self.size.min(self.total - self.first) / 2).max(1);
    }

    fn done(&mut self) {
        self.first += self.size.min(self.total - self.first);
        self.size = self.size.saturating_mul(2).min(self.total);
    }
}

impl CayenneTableProvider {
    /// Enable indexed validation on a disabled developer comparison clone.
    #[doc(hidden)]
    #[must_use]
    pub fn with_indexed_upsert_validation(mut self) -> Self {
        self.indexed_upsert_validation = true;
        self
    }

    /// Disable automatic indexed validation in developer comparisons.
    #[doc(hidden)]
    #[must_use]
    pub fn without_indexed_upsert_validation(mut self) -> Self {
        self.indexed_upsert_validation = false;
        self
    }

    /// Input batches actually validated using the captured lookup index.
    #[doc(hidden)]
    #[must_use]
    pub fn indexed_upsert_batches(&self) -> u64 {
        self.indexed_upsert_batches.load(Ordering::Relaxed)
    }

    /// The working memory one indexed validation may take. It is temporary and
    /// charged to the query memory pool, so it is bounded by that pool and not
    /// by the keyset budget, which other tables' keysets can use up.
    fn indexed_validation_budget(&self) -> usize {
        match self.context.runtime_env().memory_pool.memory_limit() {
            MemoryLimit::Finite(bytes) => (bytes / VALIDATION_POOL_SHARE).min(MAX_VALIDATION_BYTES),
            MemoryLimit::Infinite | MemoryLimit::Unknown => MAX_VALIDATION_BYTES,
        }
    }

    pub(crate) async fn prepare_indexed_upsert_batch(
        &self,
        index: Arc<IndexedUpsertValidation>,
        batch: RecordBatch,
        converter: Arc<RowConverter>,
        load_fallback: bool,
    ) -> Result<PreparedIndexedBatch> {
        let checked = self.indexed_upsert_keyset(&index, &batch, &converter);
        let unanswered = match checked.await? {
            Ok((keys, reservation)) => {
                self.indexed_upsert_batches.fetch_add(1, Ordering::Relaxed);
                tracing::trace!(
                    "Dataset '{}': validated {} upsert keys through the primary-key index",
                    self.table_name(),
                    batch.num_rows()
                );
                return Ok(PreparedIndexedBatch::Indexed {
                    batch,
                    keys: CachedPkIndex::Exact(keys),
                    reservation,
                });
            }
            Err(unanswered) => unanswered,
        };
        match unanswered {
            Unanswered::Memory => {
                self.indexed_validation_refused("batch over budget");
            }
            Unanswered::Unreadable => {
                tracing::debug!(table = %self.table_name(), "Pages of the primary-key index could not be read, so a write was checked without it");
            }
        }
        let rebuilt = if load_fallback {
            Some(
                self.load_pk_index_for_validation(&index.columns, &converter)
                    .await?,
            )
        } else {
            None
        };
        Ok(PreparedIndexedBatch::Declined { batch, rebuilt })
    }

    /// The batch's keys that have a live stored row, or why the ordinary
    /// validator must answer instead.
    async fn indexed_upsert_keyset(
        &self,
        index: &Arc<IndexedUpsertValidation>,
        batch: &RecordBatch,
        converter: &Arc<RowConverter>,
    ) -> Result<std::result::Result<(CachedPkKeyset, MemoryReservation), Unanswered>> {
        let Some(reservation) = index.admit(batch, self) else {
            return Ok(Err(Unanswered::Memory));
        };
        let columns: Vec<ArrayRef> = index
            .columns
            .iter()
            .map(|column| Arc::clone(batch.column(*column)))
            .collect();
        if index.index()?.has_paged(index.shape) {
            return Box::pin(self.paged_upsert_keyset(index, columns, converter, reservation))
                .await;
        }
        if index.exact {
            // Walking every key's postings is CPU work the size of the batch,
            // so it leaves the async workers, as the hashed enumeration does.
            let (index, converter) = (Arc::clone(index), Arc::clone(converter));
            return tokio::task::spawn_blocking(move || -> Result<_> {
                let rows = converter.convert_columns(&columns)?;
                let mut hits = vec![false; rows.num_rows()];
                let none = LoadedPages::new();
                let complete = index.exact_hits(&columns, &rows, 0, &none, &mut hits)?;
                Ok(complete
                    .then(|| (index.hit_keyset(hits, &rows), reservation))
                    .ok_or(Unanswered::Memory))
            })
            .await
            .map_err(external)?;
        }
        let rows = converter.convert_columns(&columns)?;
        // Hashed candidates can number up to the row bound whatever the batch
        // size, so enumerating them leaves the async workers. Reading their
        // stored keys is async I/O and stays on this task: blocking a worker
        // on it could wait for the blocking pool the local store reads through.
        let budget = index.batch_budget;
        let (candidates, reservation) = {
            let index = Arc::clone(index);
            tokio::task::spawn_blocking(move || {
                let none = LoadedPages::new();
                let candidates = index.hashed_candidates(&columns, &none, &reservation, budget);
                (candidates, reservation)
            })
            .await
            .map_err(external)?
        };
        let Some(candidates) = candidates? else {
            return Ok(Err(Unanswered::Memory));
        };
        let Some(mut keyset) = index
            .verify_candidates(candidates, &rows, converter, &reservation, self)
            .await?
        else {
            return Ok(Err(Unanswered::Memory));
        };
        index.fold_unindexed_tiers(&mut keyset, &rows);
        Ok(Ok((keyset, reservation)))
    }

    /// [`Self::indexed_upsert_keyset`] when some of the index's runs are paged:
    /// looks the batch's keys up in as many windows as it takes for the pages of
    /// each to fit the budget. Declines when those of one key do not, or a page
    /// cannot be read.
    async fn paged_upsert_keyset(
        &self,
        index: &Arc<IndexedUpsertValidation>,
        columns: Vec<ArrayRef>,
        converter: &Arc<RowConverter>,
        reservation: MemoryReservation,
    ) -> Result<std::result::Result<(CachedPkKeyset, MemoryReservation), Unanswered>> {
        let Some(lookup) = &self.lookup_index else {
            return Ok(Err(Unanswered::Memory));
        };
        let (rows, columns) = {
            let converter = Arc::clone(converter);
            tokio::task::spawn_blocking(move || -> Result<_> {
                Ok((Arc::new(converter.convert_columns(&columns)?), columns))
            })
            .await
            .map_err(external)??
        };
        let total = rows.num_rows();
        let budget = index.batch_budget;
        let mut reservation = reservation;
        let mut hits = vec![false; if index.exact { total } else { 0 }];
        let mut candidates = HashedCandidates::new();
        let mut selected = 0_usize;
        let mut windows = Windows::of(total);
        let deadline = tokio::time::Instant::now() + SHARED_LOOKUP_TIME;
        while let Some((first, count)) = windows.next() {
            let columns: Vec<ArrayRef> = (columns.iter())
                .map(|column| column.slice(first, count))
                .collect();
            let (keys, columns) = {
                let index = Arc::clone(index);
                tokio::task::spawn_blocking(move || -> Result<_> {
                    let keys = index.index()?.upsert_keys(index.shape, &columns)?;
                    Ok((keys, columns))
                })
                .await
                .map_err(external)??
            };
            let Some(keys) = keys else {
                // The ordinary validator reports a NULL key.
                return Ok(Err(Unanswered::Memory));
            };
            let held = Arc::new(
                MemoryConsumer::new("Cayenne indexed upsert pages")
                    .register(&self.context.runtime_env().memory_pool),
            );
            let limit = budget.saturating_sub(reservation.size());
            let pages = match lookup
                .load_pages(index.index()?, index.shape, keys, &held, limit, deadline)
                .await
            {
                Ok(pages) => pages,
                Err(PageLoadError::Refused) if count > 1 => {
                    windows.refused();
                    continue;
                }
                Err(PageLoadError::Refused) => return Ok(Err(Unanswered::Memory)),
                Err(_) => return Ok(Err(Unanswered::Unreadable)),
            };
            let looked_up = {
                let (index, rows) = (Arc::clone(index), Arc::clone(&rows));
                tokio::task::spawn_blocking(move || -> Result<_> {
                    // Released with the pages, which go first.
                    let _held = held;
                    let pages = pages;
                    let found = if index.exact {
                        index
                            .exact_hits(&columns, &rows, first, &pages, &mut hits)?
                            .then(HashedCandidates::new)
                    } else {
                        index.hashed_candidates(&columns, &pages, &reservation, budget)?
                    };
                    Ok((found, hits, reservation))
                })
                .await
                .map_err(external)??
            };
            let found;
            (found, hits, reservation) = looked_up;
            let Some(found) = found else {
                return Ok(Err(Unanswered::Memory));
            };
            for (name, positions) in found {
                let all = candidates.entry(name).or_default();
                let before = all.len();
                all.extend(positions);
                selected += all.len() - before;
            }
            if selected > RUNTIME_INDEX_MAX_ROWS {
                return Ok(Err(Unanswered::Memory));
            }
            windows.done();
        }
        if index.exact {
            let index = Arc::clone(index);
            return tokio::task::spawn_blocking(move || {
                Ok((index.hit_keyset(hits, &rows), reservation))
            })
            .await
            .map_err(external);
        }
        let Some(mut keyset) = index
            .verify_candidates(candidates, &rows, converter, &reservation, self)
            .await?
        else {
            return Ok(Err(Unanswered::Memory));
        };
        index.fold_unindexed_tiers(&mut keyset, &rows);
        Ok(Ok((keyset, reservation)))
    }

    /// The pool bytes the kept inline digests hold beside their map.
    fn kept_inline_digest_bytes(&self) -> usize {
        self.indexed_inline_keys
            .state
            .lock()
            .reservation
            .as_ref()
            .map_or(0, MemoryReservation::size)
    }

    /// The key digests of `entries`' rows within `budget`, digesting only the entries the last
    /// call did not see, or why it cannot: a NULL inline key, or digests the
    /// memory pool refuses. The digesting runs on the blocking pool.
    async fn inline_entry_keys(
        &self,
        entries: &Arc<Vec<Arc<InlinedViewEntry>>>,
        columns: &[usize],
        budget: usize,
    ) -> crate::provider::Result<Result<Arc<InlineKeys>, &'static str>> {
        // Take the kept state, so its counts are changed in place when no
        // validation still reads them; one running meanwhile counts from
        // scratch.
        let kept = {
            let mut state = self.indexed_inline_keys.state.lock();
            if state.holds(entries) {
                let held = state
                    .keys
                    .charged_bytes()
                    .saturating_add(state.digest_bytes());
                return Ok(if held <= budget {
                    Ok(Arc::clone(&state.keys))
                } else {
                    Err("inline keys over budget")
                });
            }
            std::mem::take(&mut *state)
        };
        let InlineDigestState {
            entries: kept_entries,
            keys: kept_keys,
            reservation,
        } = kept;
        // Admit what the digesting may hold before it allocates: the kept
        // digests, which stay allocated until it ends; the new rows' digests;
        // one new entry's scratch at a time (its digest vector, copied once
        // into the kept slice, and its largest batch's key encoding); and a
        // digest map for every row, which is a second map while a validation
        // still reads the kept one.
        let mut total_rows = 0_usize;
        let mut new_rows = 0_usize;
        let mut scratch = 0_usize;
        let mut survivors = false;
        {
            let kept_pointers: HashSet<*const InlinedViewEntry> = kept_entries
                .iter()
                .map(|digested| digested.entry.as_ptr())
                .collect();
            for entry in entries.iter() {
                let entry_rows: usize = entry.batches.iter().map(RecordBatch::num_rows).sum();
                total_rows = total_rows.saturating_add(entry_rows);
                if kept_pointers.contains(&Arc::as_ptr(entry)) {
                    survivors = true;
                    continue;
                }
                new_rows = new_rows.saturating_add(entry_rows);
                let encoding = entry.batches.iter().fold(0_usize, |largest, batch| {
                    largest.max(
                        batch
                            .num_rows()
                            .saturating_mul(DIGEST_ROW_SCRATCH_BYTES)
                            .saturating_add(key_column_bytes(batch, columns)),
                    )
                });
                scratch = scratch.max(
                    entry_rows
                        .saturating_mul(size_of::<u128>())
                        .saturating_add(encoding),
                );
            }
        }
        let kept_digest_bytes = digested_bytes(&kept_entries);
        let pool = &self.context.runtime_env().memory_pool;
        let reservation = reservation
            .unwrap_or_else(|| MemoryConsumer::new("Cayenne inline key digests").register(pool));
        let digest_bytes = total_rows
            .saturating_mul(size_of::<u128>())
            .saturating_add(entries.len().saturating_mul(DIGESTED_ENTRY_BYTES));
        // The kept map is changed in place when no validation reads it, some
        // kept entry is still in the view, and its zero counts are no more
        // than the view's rows; otherwise it is dropped here (or left to the
        // validation reading it, with its charge) and the view is counted into
        // a map of its own. In place, it grows once, beside itself, when the
        // new rows may not fit; counting each new row as a new digest bounds
        // that growth, though rows whose digest it holds need no room.
        let (kept_keys, map_charge, map_charging) = match Arc::try_unwrap(kept_keys) {
            Ok(mut keys) if survivors && keys.counts.len() <= total_rows.saturating_mul(2) => {
                let charge = keys.charge.take().unwrap_or_else(|| {
                    MemoryConsumer::new("Cayenne inline key digest map").register(pool)
                });
                let capacity = keys.counts.capacity();
                let needed = keys.counts.len().saturating_add(new_rows);
                let held = charge.size();
                let charging = if needed > capacity {
                    held.saturating_add(digest_map_bytes(needed.max(capacity.saturating_add(1))))
                } else {
                    held
                };
                (Some(keys), charge, charging)
            }
            _ => {
                let map_bytes = digest_map_bytes(total_rows);
                let charge = MemoryConsumer::new("Cayenne inline key digest map").register(pool);
                (None, charge, map_bytes)
            }
        };
        // Shrinks to the view's digests only once the digesting has dropped
        // the kept ones.
        let digesting = kept_digest_bytes
            .saturating_add(new_rows.saturating_mul(size_of::<u128>()))
            .saturating_add(entries.len().saturating_mul(DIGESTED_ENTRY_BYTES))
            .saturating_add(
                kept_entries
                    .len()
                    .saturating_add(entries.len())
                    .saturating_mul(DIGEST_ENTRY_SCRATCH_BYTES),
            )
            .saturating_add(scratch);
        if digesting.max(digest_bytes).saturating_add(map_charging) > budget
            || reservation
                .try_resize(digesting.max(reservation.size()))
                .is_err()
            || map_charge.try_resize(map_charging).is_err()
        {
            return Ok(Err("inline keys over budget"));
        }
        let converter = self.build_pk_converter(columns)?;
        let (entries, columns) = (Arc::clone(entries), columns.to_vec());
        // The reservations go with the digesting, so a caller that stops
        // waiting leaves them charged until it stops allocating.
        let (built, reservation) = tokio::task::spawn_blocking(move || {
            let built = digest_view(
                &entries,
                &columns,
                &converter,
                &kept_entries,
                kept_keys,
                map_charge,
            );
            (built, reservation)
        })
        .await
        .map_err(external)?;
        let Some((entries, keys)) = built? else {
            // The rebuild reports this; let it.
            return Ok(Err(NULL_INLINE_KEY));
        };
        if keys.charge.is_none() {
            return Ok(Err("inline keys over budget"));
        }
        let state = InlineDigestState {
            entries,
            keys: Arc::new(keys),
            reservation: None,
        };
        if reservation.try_resize(state.digest_bytes()).is_err() {
            return Ok(Err("inline keys over budget"));
        }
        let keys = Arc::clone(&state.keys);
        *self.indexed_inline_keys.state.lock() = InlineDigestState {
            reservation: Some(reservation),
            ..state
        };
        Ok(Ok(keys))
    }

    /// Logs why a write validates without the primary-key index.
    fn indexed_validation_declined(&self, reason: &'static str) -> Option<IndexedUpsertValidation> {
        tracing::trace!(
            "Dataset '{}': validating upsert keys without the primary-key index ({reason})",
            self.table_name()
        );
        None
    }

    /// Whether memory was refused to this table's secondary index lately, so it may
    /// not answer the next write.
    pub(crate) fn lookup_index_refused_memory(&self) -> bool {
        self.lookup_index
            .as_ref()
            .is_some_and(|lookup| lookup.refused_memory())
    }

    /// Reports that memory kept the primary-key index from validating a write.
    fn indexed_validation_refused(&self, reason: &'static str) -> Option<IndexedUpsertValidation> {
        if let Some(lookup) = &self.lookup_index {
            lookup.check_refused();
            lookup.report_upsert_refusal(reason);
        }
        None
    }

    pub(super) async fn capture_indexed_upsert_validation(
        &self,
    ) -> crate::provider::Result<Option<IndexedUpsertValidation>> {
        if !matches!(self.table_metadata.on_conflict, Some(OnConflict::Upsert(_)))
            || self.pk_deletion_mode.uses_positions()
            || self.is_memory_resident_mode()
            || self.table_metadata.partition_column.is_some()
        {
            return Ok(self.indexed_validation_declined("table shape"));
        }
        let Some(columns) = self.primary_key_indices()? else {
            return Ok(self.indexed_validation_declined("no primary key"));
        };
        let schema = self.table_schema();
        let fields: Vec<&Field> = columns.iter().map(|column| schema.field(*column)).collect();
        if fields
            .iter()
            .any(|field| !supported_primary_key(field.data_type()) || field.is_nullable())
        {
            return Ok(self.indexed_validation_declined("key column type"));
        }
        // Without a configured index there is nothing to capture for.
        let Some(lookup) = &self.lookup_index else {
            return Ok(self.indexed_validation_declined("no lookup index"));
        };
        // Whatever can be told from memory is, before the capture below lists the
        // table's files: a table that always declines pays this on every write.
        // Both are checked again on the capture, which is what validation uses.
        let key: Vec<(&str, &DataType)> = fields
            .iter()
            .map(|field| (field.name().as_str(), field.data_type()))
            .collect();
        if lookup.published().upsert_primary_key_shape(&key).is_none() {
            return Ok(self.indexed_validation_declined("index shape"));
        }
        if !self.mem_tier.is_empty() {
            return Ok(self.indexed_validation_declined("in-memory rows"));
        }
        // A publish that lands between the capture and the fence (a checkpoint,
        // a compaction, another write's files) advances the version; capture
        // again rather than give this write to a keyset rebuild.
        let mut attempts = 0;
        let (input, _fence) = loop {
            let input = self.capture_raw_scan_input().await?;
            // Decode the inline rows off the fence, so the fenced read below is a
            // cache hit in the common case, as the keyset rebuild does.
            self.read_inlined_batches_if_present().await?;
            let fence = self.listing_fence.read().await;
            // A checkpoint that moves inline rows into files, or any other change
            // to what a scan sees, advances the version: the inline rows and
            // in-flight keys read under this fence then belong with the files
            // captured above.
            if self.scan_input_version.load(Ordering::Acquire) == input.scan_input_version {
                break (input, fence);
            }
            drop(fence);
            attempts += 1;
            if attempts == CAPTURE_ATTEMPTS {
                return Ok(self.indexed_validation_declined("scan input changed"));
            }
        };
        if columns
            .iter()
            .zip(&fields)
            .any(|(column, field)| input.file_statistics_schema.field(*column) != *field)
        {
            return Ok(self.indexed_validation_declined("key schema changed"));
        }
        if input.mem_tier_shards.iter().any(|shard| !shard.is_empty()) {
            return Ok(self.indexed_validation_declined("in-memory rows"));
        }
        if input
            .cold_files
            .as_ref()
            .is_some_and(|files| !files.is_empty())
        {
            return Ok(self.indexed_validation_declined("cold-tier files"));
        }
        if matches!(input.deletion_snapshot, PkDeletionSnapshot::PositionBased)
            || (input.protected_map.is_empty() && input.deletion_snapshot.insert_len() > 0)
            || input.protected_files.len() != input.protected_map.len()
        {
            return Ok(self.indexed_validation_declined("deletion state"));
        }
        let Some(index) = &input.lookup_index else {
            return Ok(self.indexed_validation_declined("no lookup index"));
        };
        let Some((shape, exact)) = index.upsert_primary_key_shape(&key) else {
            return Ok(self.indexed_validation_declined("index shape"));
        };
        // Read under the fence still held, with the captured snapshot.
        let staged_keys = self.snapshot_inflight_staged_pk_keys();
        let reservation = MemoryConsumer::new("Cayenne indexed upsert files")
            .register(&self.context.runtime_env().memory_pool);
        let budget = self.indexed_validation_budget();
        let mut files = HashMap::new();
        for (captured, id) in std::iter::once((&input.warm_files, None)).chain(
            input
                .protected_files
                .iter()
                .map(|(id, files)| (files, Some(id))),
        ) {
            let deletion_floor = match id {
                Some(id) => match input.protected_map.get(id) {
                    Some(floor) => Some(*floor),
                    None => return Ok(self.indexed_validation_declined("protected snapshot floor")),
                },
                None => None,
            };
            if !captured.whole_snapshot {
                return Ok(self.indexed_validation_declined("partial snapshot listing"));
            }
            for file in captured.files.iter() {
                let path = file.object_meta.location.as_ref();
                let name = file_name(path);
                if !index.upsert_covers(shape, path) {
                    self.shared_handle().request_runtime_lookup_index_build();
                    if lookup.refused_runs() {
                        lookup.report_upsert_refusal("file not indexed");
                    }
                    return Ok(self.indexed_validation_declined("file not indexed"));
                }
                if files.contains_key(name) {
                    return Ok(self.indexed_validation_declined("repeated file name"));
                }
                let file_bytes = name.len().saturating_add(path.len()).saturating_add(256);
                if reservation.size().saturating_add(file_bytes) > budget
                    || reservation.try_grow(file_bytes).is_err()
                {
                    return Ok(self.indexed_validation_refused("file set over budget"));
                }
                files.insert(
                    name.to_string(),
                    LiveFile {
                        object_meta: self.read_back_meta(&file.object_meta),
                        deletion_floor,
                        positions: captured.positions.get(path).map(Arc::clone),
                    },
                );
            }
        }
        // The inline rows a keyset rebuild folds in: while a write's inline rows
        // are not yet published, the writer's view, so they are checked too.
        let inlined = self.keyset_inlined_entries().await?;
        // The kept digest set carries its own charge (`inline_entry_keys`).
        let remaining = budget.saturating_sub(reservation.size());
        let inline_keys = match self
            .inline_entry_keys(&inlined, &columns, remaining)
            .await?
        {
            Ok(keys) => keys,
            Err(NULL_INLINE_KEY) => {
                return Ok(self.indexed_validation_declined(NULL_INLINE_KEY));
            }
            Err(reason) => return Ok(self.indexed_validation_refused(reason)),
        };
        let snapshot_url = Self::snapshot_dir_url(
            self.data_root(),
            &self.table_metadata.table_id,
            &input.current_snapshot_id,
        );
        let table_url = datafusion::datasource::listing::ListingTableUrl::parse(&snapshot_url)?;
        let store = self.context.runtime_env().object_store(&table_url)?;
        Ok(Some(IndexedUpsertValidation {
            input,
            files,
            shape,
            exact,
            columns,
            batch_budget: remaining
                .saturating_sub(inline_keys.charged_bytes())
                .saturating_sub(self.kept_inline_digest_bytes()),
            inline_keys,
            staged_keys,
            store,
            _reservation: reservation,
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::Windows;

    /// A shortage that passes does not leave the rest of a batch in small parts.
    #[test]
    fn the_parts_of_a_batch_grow_back() {
        let mut windows = Windows::of(1000);
        for _ in 0..20 {
            windows.refused();
        }
        assert_eq!(windows.next(), Some((0, 1)));
        let (mut rows, mut parts) = (0, 0);
        while let Some((first, count)) = windows.next() {
            assert_eq!(first, rows);
            rows += count;
            parts += 1;
            windows.done();
        }
        assert_eq!((rows, parts), (1000, 10));
        assert_eq!(Windows::of(0).next(), None);
    }
}
