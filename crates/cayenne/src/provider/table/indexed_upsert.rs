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
use crate::provider::lookup_index::{LookupIndexView, RUNTIME_INDEX_MAX_ROWS, file_name};
use crate::provider::on_conflict::PkDeletionSnapshot;
use crate::provider::pk_index::{
    CachedPkIndex, CachedPkKeyset, RowLocation, pk_keyset_entry_overhead_bytes,
};
use crate::row_converter::{RowConverter, Rows};
use arrow::array::{Array, ArrayRef, AsArray, Int64Array};
use arrow::datatypes::UInt64Type;
use arrow::record_batch::RecordBatch;
use arrow_schema::{DataType, Field};
use datafusion::execution::memory_pool::{MemoryConsumer, MemoryReservation};
use datafusion_common::{DataFusionError, Result, internal_datafusion_err};
use datafusion_table_providers::util::on_conflict::OnConflict;
use futures::StreamExt;
use object_store::ObjectStore;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::sync::Arc;
use std::sync::atomic::Ordering;
use vortex::VortexSessionDefault;
use vortex::array::VortexSessionExecute;
use vortex::arrow::ArrowSessionExt;
use vortex::buffer::Buffer;
use vortex::dtype::Nullability;
use vortex::expr::{get_item, pack, root};
use vortex::file::OpenOptionsSessionExt;
use vortex::layout::layouts::row_idx::row_idx;
use vortex_session::VortexSession;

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
    path: String,
    deletion_floor: Option<i64>,
    positions: Option<Arc<PositionDeletionVector>>,
}

pub(crate) struct IndexedUpsertValidation {
    // Pins the file set, deletion state, index generation and retention guards together.
    input: RawScanInput,
    files: HashMap<String, LiveFile>,
    shape: usize,
    exact: bool,
    column: usize,
    store: Arc<dyn ObjectStore>,
    _reservation: MemoryReservation,
}

pub(crate) type PreparedIndexedBatch = (RecordBatch, CachedPkIndex, Option<MemoryReservation>);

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
    /// and variable-length input bytes. `None` past the single-keyset budget.
    fn admit(
        &self,
        batch: &RecordBatch,
        table: &CayenneTableProvider,
    ) -> Option<MemoryReservation> {
        let reservation = MemoryConsumer::new("Cayenne indexed upsert batch")
            .register(&table.context.runtime_env().memory_pool);
        let column = batch.column(self.column);
        let bytes = batch
            .num_rows()
            .saturating_mul(pk_keyset_entry_overhead_bytes().saturating_add(128))
            .saturating_add(column.get_array_memory_size().saturating_mul(4))
            .saturating_add(expanded_view_bytes(column.as_ref()).saturating_mul(4));
        (bytes <= table.effective_single_keyset_budget() && reservation.try_grow(bytes).is_ok())
            .then_some(reservation)
    }

    /// The incoming keys with a live stored row, for exact words: a key's
    /// candidates are exactly its rows, so no stored value is read.
    fn exact_keyset(&self, column: &ArrayRef, rows: &Rows) -> Result<CachedPkKeyset> {
        let mut hits = vec![false; column.len()];
        let integers = column.as_any().downcast_ref::<Int64Array>();
        self.index()?
            .upsert_candidates(self.shape, column, |row, name, position| {
                if !hits[row]
                    && let Some(file) = self.files.get(name)
                {
                    hits[row] = self.live(
                        file,
                        position,
                        rows.row(row).data(),
                        integers.map(|array| array.value(row)),
                    );
                }
                true
            })?;
        let mut keyset = CachedPkKeyset::with_capacity(hits.iter().filter(|hit| **hit).count());
        for (row, hit) in hits.into_iter().enumerate() {
            if hit {
                keyset.insert(rows.row(row).owned(), RowLocation::FileUnlocated);
            }
        }
        Ok(keyset)
    }

    /// The captured files' candidate addresses of hashed words, or `None` once
    /// they pass the row bound or the budget: a partial set cannot prove a key
    /// absent. CPU-bound, with no I/O.
    fn hashed_candidates(
        &self,
        column: &ArrayRef,
        reservation: &MemoryReservation,
        budget: usize,
    ) -> Result<Option<HashedCandidates>> {
        let mut selected: BTreeMap<&str, BTreeSet<u64>> = BTreeMap::new();
        let mut visited = 0;
        let complete =
            self.index()?
                .upsert_candidates(self.shape, column, |_, name, position| {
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
        let budget = table.effective_single_keyset_budget();
        let pool = &table.context.runtime_env().memory_pool;
        let incoming = (0..rows.num_rows())
            .map(|row| rows.row(row).data())
            .collect::<HashSet<_>>();
        let field = self.input.file_statistics_schema.field(self.column);
        // Use different names in the projection even if the user's PK is called position.
        let target = Field::new_struct(
            "",
            vec![
                Arc::new(Field::new("key", field.data_type().clone(), false)),
                Arc::new(Field::new("position", DataType::UInt64, false)),
            ],
            false,
        );
        let projection = pack(
            [
                ("key", get_item(field.name().as_str(), root())),
                ("position", row_idx()),
            ],
            Nullability::NonNullable,
        );
        let session = VortexSession::default();
        let mut keyset = CachedPkKeyset::with_capacity(incoming.len());
        for (name, positions) in candidates {
            let file = self.files.get(&name).ok_or_else(|| {
                internal_datafusion_err!("Indexed key verification selected an uncaptured file")
            })?;
            let vxf = session
                .open_options()
                .open_object_store(
                    &self.store,
                    object_store::path::Path::from(file.path.as_str()),
                )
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
                    .saturating_add(
                        expanded_view_bytes(decoded.column(0).as_ref()).saturating_mul(4),
                    );
                if !admit(decoded_bytes.saturating_sub(scratch.size())) {
                    return Ok(None);
                }
                let positions = decoded
                    .column(1)
                    .as_primitive_opt::<UInt64Type>()
                    .ok_or_else(|| {
                        internal_datafusion_err!(
                            "Indexed key verification has invalid row coordinates"
                        )
                    })?;
                if positions.null_count() != 0 || decoded.column(0).null_count() != 0 {
                    return Err(internal_datafusion_err!(
                        "Indexed key verification returned NULL coordinates or keys"
                    ));
                }
                let verified = converter.convert_columns(&[Arc::clone(decoded.column(0))])?;
                for row in 0..decoded.num_rows() {
                    let position = positions.value(row);
                    if !pending.remove(&position) {
                        return Err(internal_datafusion_err!(
                            "Indexed key verification returned an unexpected or repeated row coordinate"
                        ));
                    }
                    let key = verified.row(row);
                    if incoming.contains(key.data()) && self.live(file, position, key.data(), None)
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

    pub(crate) async fn prepare_indexed_upsert_batch(
        &self,
        index: Arc<IndexedUpsertValidation>,
        batch: RecordBatch,
        converter: Arc<RowConverter>,
    ) -> Result<PreparedIndexedBatch> {
        if let Some((keys, reservation)) = self
            .indexed_upsert_keyset(&index, &batch, &converter)
            .await?
        {
            self.indexed_upsert_batches.fetch_add(1, Ordering::Relaxed);
            tracing::trace!(
                "Dataset '{}': validated {} staged upsert keys through the primary-key index",
                self.table_name(),
                batch.num_rows()
            );
            return Ok((batch, CachedPkIndex::Exact(keys), Some(reservation)));
        }
        let keys = self
            .load_pk_index_for_validation(&[index.column], &converter)
            .await?;
        Ok((batch, keys, None))
    }

    /// The batch's keys that have a live stored row, or `None` when the probe
    /// does not fit its budget and the ordinary validator must answer.
    async fn indexed_upsert_keyset(
        &self,
        index: &Arc<IndexedUpsertValidation>,
        batch: &RecordBatch,
        converter: &Arc<RowConverter>,
    ) -> Result<Option<(CachedPkKeyset, MemoryReservation)>> {
        let Some(reservation) = index.admit(batch, self) else {
            return Ok(None);
        };
        let column = Arc::clone(batch.column(index.column));
        if index.exact {
            // Walking every key's postings is CPU work the size of the batch,
            // so it leaves the async workers, as the hashed enumeration does.
            let (index, converter) = (Arc::clone(index), Arc::clone(converter));
            return tokio::task::spawn_blocking(move || -> Result<_> {
                let rows = converter.convert_columns(std::slice::from_ref(&column))?;
                Ok(Some((index.exact_keyset(&column, &rows)?, reservation)))
            })
            .await
            .map_err(external)?;
        }
        let rows = converter.convert_columns(std::slice::from_ref(&column))?;
        // Hashed candidates can number up to the row bound whatever the batch
        // size, so enumerating them leaves the async workers. Reading their
        // stored keys is async I/O and stays on this task: blocking a worker
        // on it could wait for the blocking pool the local store reads through.
        let budget = self.effective_single_keyset_budget();
        let (candidates, reservation) = {
            let index = Arc::clone(index);
            tokio::task::spawn_blocking(move || {
                let candidates = index.hashed_candidates(&column, &reservation, budget);
                (candidates, reservation)
            })
            .await
            .map_err(external)?
        };
        let Some(candidates) = candidates? else {
            return Ok(None);
        };
        Ok(index
            .verify_candidates(candidates, &rows, converter, &reservation, self)
            .await?
            .map(|keys| (keys, reservation)))
    }

    pub(super) async fn capture_indexed_upsert_validation(
        &self,
    ) -> crate::provider::Result<Option<IndexedUpsertValidation>> {
        if !matches!(self.table_metadata.on_conflict, Some(OnConflict::Upsert(_)))
            || self.pk_deletion_mode.uses_positions()
            || self.is_memory_resident_mode()
            || self.table_metadata.partition_column.is_some()
        {
            return Ok(None);
        }
        let Some(indices) = self.primary_key_indices()? else {
            return Ok(None);
        };
        let [column] = indices.as_slice() else {
            return Ok(None);
        };
        let schema = self.table_schema();
        let field = schema.field(*column);
        if !supported_primary_key(field.data_type()) || field.is_nullable() {
            return Ok(None);
        }
        let input = self.capture_raw_scan_input().await?;
        let _fence = self.listing_fence.read().await;
        if self.scan_input_version.load(Ordering::Acquire) != input.scan_input_version
            || input.file_statistics_schema.field(*column) != field
            || !self.snapshot_inflight_staged_pk_keys().is_empty()
            || input.mem_tier_shards.iter().any(|shard| !shard.is_empty())
            || !input.inlined_view.is_empty()
            || input
                .cold_files
                .as_ref()
                .is_some_and(|files| !files.is_empty())
        {
            return Ok(None);
        }
        if matches!(input.deletion_snapshot, PkDeletionSnapshot::PositionBased)
            || (input.protected_map.is_empty() && input.deletion_snapshot.insert_len() > 0)
            || input.protected_files.len() != input.protected_map.len()
        {
            return Ok(None);
        }
        let Some(index) = &input.lookup_index else {
            return Ok(None);
        };
        let Some((shape, exact)) = index.upsert_primary_key_shape(field.name(), field.data_type())
        else {
            return Ok(None);
        };
        let reservation = MemoryConsumer::new("Cayenne indexed upsert files")
            .register(&self.context.runtime_env().memory_pool);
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
                    None => return Ok(None),
                },
                None => None,
            };
            if !captured.whole_snapshot {
                return Ok(None);
            }
            for file in captured.files.iter() {
                let path = file.object_meta.location.as_ref();
                let name = file_name(path);
                if !index.upsert_covers(shape, path) {
                    self.shared_handle().request_runtime_lookup_index_build();
                    return Ok(None);
                }
                if files.contains_key(name) {
                    return Ok(None);
                }
                let file_bytes = name.len().saturating_add(path.len()).saturating_add(256);
                if reservation.size().saturating_add(file_bytes)
                    > self.effective_single_keyset_budget()
                    || reservation.try_grow(file_bytes).is_err()
                {
                    return Ok(None);
                }
                files.insert(
                    name.to_string(),
                    LiveFile {
                        path: path.to_string(),
                        deletion_floor,
                        positions: captured.positions.get(path).map(Arc::clone),
                    },
                );
            }
        }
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
            column: *column,
            store,
            _reservation: reservation,
        }))
    }
}
