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

//! Secondary index over a table's Vortex files, mapping an exact equality key
//! to the physical `(file, file-local row position)` addresses that hold it.
//!
//! Each key is a [`TieredIndex`] of immutable runs, and a run covers the files
//! it was built from. Every write builds a run from exactly the rows it writes,
//! as the Vortex sink reports them, and publishes it when the write returns,
//! just before the write becomes visible. That holds for every write: a CDC
//! append, a full-refresh overwrite, a compaction's rewrite, a memory-tier
//! checkpoint. So a file is indexed from the moment a scan can read it, and
//! nothing an append, a compaction or a refresh does leaves the index stale.
//! The one exception is an append of more than 2^20 rows,
//! which finishes its run in the background: its files are read in full until
//! the run publishes.
//! A file no run covers — written before a restart, or by a write whose run
//! could not be built — is read in full, and a lookup that meets one asks for
//! a background build that reads back only the files not yet covered, paced
//! so it takes a bounded share of a core. Each run also persists as a file
//! under the table's `_lookup_index` directory, registered in the metastore,
//! so a reopened table loads its runs instead of reading its files back.
//!
//! Declared with the acceleration's `indexes`, one key per entry:
//!
//! ```yaml
//! acceleration:
//!   engine: cayenne
//!   indexes:
//!     order_id: enabled
//!     '(tenant_id, service_id)': enabled
//! ```
//!
//! Eligible single nonnullable primary keys also receive an automatic index.
//! Without an explicit or automatic key the module is inert. The runs' resident bytes, and every
//! run's working memory while it is built, are reserved against the query
//! memory pool; when the pool cannot fit them the run is dropped and its files
//! are read in full. This index is always safe to go without, which is what
//! lets it degrade rather than fail.
//!
//! Footguns this code depends on:
//!
//! * A run is keyed by file NAME, not path: a write's files move between its
//!   staging directory and the snapshot directories, which changes their path
//!   but not their name or any row position. Cayenne names every data file
//!   after the write that produced it (a UUID v7) plus a partition and a
//!   sequence, so no two files a table writes share a name, and a name the
//!   index covers always refers to the rows it was built from.
//! * Coverage is judged per file, against the view a scan pinned in the same
//!   fenced instant as its file list. A covered file is read only at its
//!   candidate positions; an uncovered one is read in full. An incomplete
//!   index therefore narrows less but never answers with a false empty.
//! * The index answers `key -> candidate positions` only. Every original
//!   predicate still runs, so a candidate that fails `Active = 1` is discarded
//!   by the scan's own filter rather than by the index.
//! * A key is matched by its stored value. A predicate that casts the COLUMN can
//!   hold for stored values other than the literal (`CAST(score AS BIGINT) = 5`
//!   holds for 5.2), so such predicates must never reach [`LookupIndexState::probe`].
//! * A runtime key set is usable only after its dynamic filter is complete and
//!   only through conjunctions. A list nested under `OR` or `CASE` is not a
//!   complete necessary condition and must not become a row selection.
//! * A write's run is only as good as the positions the sink reports: batches
//!   land in a file in the order the sink reports them. A read-back build takes
//!   every position from Vortex's own `row_idx()` instead, and
//!   [`verify_against_read_back`] diffs the two.
//! * A selection of N row positions is not a promise of N decoded rows. Vortex
//!   reads whole encoded segments and dictionaries that cover those positions.

use tracing::Instrument;
use tracing::instrument::WithSubscriber;

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use super::lookup_index_pages::PagedRunFile;
use super::memory_account::{CayenneMemoryAccount, IndexBuildReservation, LookupIndexReservation};
use crate::catalog::{DataWriteGate, MetadataCatalog};
use crate::metadata::IndexRunRecord;
use arc_swap::ArcSwap;
use arrow::array::{Array, ArrayRef, AsArray};
use arrow::datatypes::UInt64Type;
use arrow::record_batch::RecordBatch;
use arrow_schema::{DataType, Field, FieldRef};
use async_trait::async_trait;
use bytes::Bytes;
use datafusion::execution::memory_pool::{MemoryConsumer, MemoryPool, MemoryReservation};
use datafusion_common::{ScalarValue, Statistics};
use datafusion_datasource::{PartitionedFile, file_groups::FileGroup};
use datafusion_physical_expr::expressions::{
    Column, DynamicFilterPhysicalExpr, InListExpr, Literal,
};
use datafusion_physical_expr::utils::split_conjunction;
use datafusion_physical_expr::{PhysicalExpr, ScalarFunctionExpr};
use futures::StreamExt;
use key_index::tiered::{
    Candidate, IndexRun, IndexView, LoadedPages, MergeBudget, PagedRun, Prefilled,
    PreparedFollowed, RunBuilder, TieredIndex,
};
use key_index::{KeyEncoder, KeyField};
use object_store::{ObjectMeta, ObjectStore, ObjectStoreExt, WriteMultipart};
use parking_lot::Mutex;
use vortex::VortexSessionDefault;
use vortex::array::VortexSessionExecute;
use vortex::arrow::ArrowSessionExt;
use vortex::buffer::Buffer;
use vortex::dtype::Nullability;
use vortex::layout::layouts::row_idx::row_idx;
use vortex_datafusion::{
    VortexAccessPlan, VortexAccessPlanProvider, VortexConjunctEvaluator,
    VortexRuntimeAccessPlanProvider, include_by_index,
};
use vortex_session::VortexSession;

mod paging;

use paging::Answer;
pub use paging::IndexPaging;
pub(crate) use paging::ProbePages;

/// Runtime index scans accept only small exact build-side key sets, and a
/// literal lookup at most this many key tuples.
pub(crate) const RUNTIME_INDEX_MAX_KEYS: usize = 2_048;
/// Candidate rows may scale with the table, but stay within a fixed memory bound.
const RUNTIME_INDEX_MIN_ROWS: usize = 2_048;
pub(super) const RUNTIME_INDEX_MAX_ROWS: usize = 1_000_000;

/// Runs a key holds before a background merge folds a size tier together: a
/// lookup probes every run, so their number bounds its cost.
const MERGE_ABOVE_RUNS: usize = 8;
/// Bytes of merged runs after which a chain of background merges publishes
/// what it has merged so far. The published view pins the runs a merge
/// replaced until it is pinned again, which takes the lock every write
/// publishes under: a chain of small merges takes it once, at its end, and a
/// chain of large ones never keeps more than this much replaced.
const MERGE_REPIN_BYTES: usize = 16 << 20;

/// Runs are merged only while they keep, between them, at most this fraction
/// of the query memory pool's limit. A merge builds its run beside the runs
/// it replaces, so without a bound the largest merge takes about as much
/// memory again as the largest tier holds, all at once, and the process
/// needs that room on top of the index for as long as the index grows. Runs
/// past the bound stay apart: a lookup probes each behind its own filter,
/// and the rows of their retired files are dropped by rewriting one run at
/// a time. A pool without a limit does not bound merges.
const MERGE_POOL_DIVISOR: usize = 16;
// Publication can duplicate the held runs' metadata and filters.
const PUBLISH_SCRATCH_FACTOR: usize = 8;

/// Name of the file-local row position column the read-back build projects.
const READ_BACK_POSITION_COLUMN: &str = "__cayenne_lookup_row_idx";

/// How much of what a lookup reads its index covers. `EXPLAIN` shows it as
/// counts (`uncovered_files` of `candidate_files`, or the batch counterparts
/// in memory mode); the table's counters keep it per lookup.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Coverage {
    /// No file (in memory mode, no batch) the lookup reads is indexed yet, so
    /// every one is read in full.
    Unindexed,
    /// Some are narrowed to their candidate rows by the index, and the rest
    /// are read in full.
    Partial,
    /// Every one the lookup reads is indexed.
    Full,
}

impl Coverage {
    /// The coverage of a read that included indexed parts (`indexed`) and
    /// unindexed ones (`unindexed`). A read of nothing is fully covered.
    pub(crate) const fn of(indexed: bool, unindexed: bool) -> Self {
        match (indexed, unindexed) {
            (false, true) => Self::Unindexed,
            (true, true) => Self::Partial,
            _ => Self::Full,
        }
    }
}

/// Whether an index served a lookup, and how much of what it read the index
/// covered. `EXPLAIN` names the index only when it served the lookup
/// ([`LookupIndexExplain::served_by`]). `NotApplicable` is a planning
/// decision, not a probe, so it is never counted as one.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum LookupIndexExplainOutcome {
    NotApplicable,
    Probed(Coverage),
}

/// Why a lookup on an indexed table scanned instead of using its index,
/// reported in `EXPLAIN` beside `lookup_index=none`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum LookupIndexScanReason {
    /// The filters give no indexed key a value for every one of its columns:
    /// an equality, an `IN` list, or an `OR` of equalities on each.
    NoKeyPinned,
    /// The columns' values combine into more key tuples than a lookup probes.
    TooManyKeys,
    /// The key tuples match more candidate rows than a lookup reads.
    TooManyCandidates,
    /// A value cannot be cast to its key column's type.
    ValueNotIndexable,
}

impl LookupIndexScanReason {
    pub(crate) const fn as_str(self) -> &'static str {
        match self {
            Self::NoKeyPinned => "no_key_pinned",
            Self::TooManyKeys => "too_many_keys",
            Self::TooManyCandidates => "too_many_candidates",
            Self::ValueNotIndexable => "value_not_indexable",
        }
    }
}

/// Stable, scan-local lookup-index evidence carried into `EXPLAIN`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct LookupIndexExplain {
    pub(crate) shape: Option<String>,
    pub(crate) outcome: LookupIndexExplainOutcome,
    pub(crate) candidate_files: Option<usize>,
    /// Files the scan reads in full because no run covers them yet, which are
    /// part of `candidate_files`: all of them when the index covers none of
    /// what the lookup reads, `0` when it covers all of it.
    pub(crate) uncovered_files: Option<usize>,
    /// Files the index answered for (file mode): read at their candidate
    /// rows, or skipped because none holds the key. Not shown in `EXPLAIN`;
    /// with `uncovered_files` it decides the coverage of a merged decision.
    pub(crate) indexed_files: Option<usize>,
    /// Memory mode's counterparts of `candidate_files` and `uncovered_files`,
    /// over the in-memory batches a lookup reads.
    pub(crate) candidate_batches: Option<usize>,
    pub(crate) uncovered_batches: Option<usize>,
    pub(crate) candidate_rows: Option<u64>,
    /// Why the lookup scanned, when an indexed table's lookup did.
    pub(crate) reason: Option<LookupIndexScanReason>,
}

impl LookupIndexExplain {
    /// One decision for a scan that read several snapshots, over all of their
    /// files: `none` when no file read was indexed, `full` when every one
    /// was, else `partial`, with their file counts summed. A snapshot that
    /// read no file, or that the index did not apply to, leaves the others'
    /// decision as it is.
    #[must_use]
    pub(crate) fn merge(self, other: Self) -> Self {
        use LookupIndexExplainOutcome::{NotApplicable, Probed};
        let sum = |a: Option<usize>, b: Option<usize>| match (a, b) {
            (None, None) => None,
            (a, b) => Some(a.unwrap_or(0) + b.unwrap_or(0)),
        };
        let sum_files = sum(self.candidate_files, other.candidate_files);
        let sum_uncovered = sum(self.uncovered_files, other.uncovered_files);
        let sum_indexed = sum(self.indexed_files, other.indexed_files);
        let (outcome, reason) = match (self.outcome, other.outcome) {
            (Probed(_), Probed(_)) => (
                Probed(Coverage::of(
                    sum_indexed.unwrap_or(0) > 0,
                    sum_uncovered.unwrap_or(0) > 0,
                )),
                None,
            ),
            (Probed(_), NotApplicable) => (self.outcome, None),
            (NotApplicable, Probed(_)) => (other.outcome, None),
            (NotApplicable, NotApplicable) => (NotApplicable, self.reason.or(other.reason)),
        };
        // Every snapshot reports the selection's candidate rows, not its own.
        let sum_rows = self.candidate_rows.max(other.candidate_rows);
        Self {
            shape: self.shape.or(other.shape),
            outcome,
            candidate_files: sum_files,
            uncovered_files: sum_uncovered,
            indexed_files: sum_indexed,
            candidate_batches: sum(self.candidate_batches, other.candidate_batches),
            uncovered_batches: sum(self.uncovered_batches, other.uncovered_batches),
            candidate_rows: sum_rows,
            reason,
        }
    }

    /// The key whose index served the lookup, or `None` when no index did:
    /// none matched, or the one that matched declined (see `reason`).
    pub(crate) fn served_by(&self) -> Option<&str> {
        match self.outcome {
            LookupIndexExplainOutcome::Probed(_) => self.shape.as_deref(),
            LookupIndexExplainOutcome::NotApplicable => None,
        }
    }

    pub(crate) fn not_applicable(shape: Option<String>) -> Self {
        Self {
            shape,
            outcome: LookupIndexExplainOutcome::NotApplicable,
            candidate_files: None,
            uncovered_files: None,
            indexed_files: None,
            candidate_batches: None,
            uncovered_batches: None,
            candidate_rows: None,
            reason: None,
        }
    }

    /// An indexed table's lookup that scanned, and why.
    pub(crate) fn scanned(shape: Option<String>, reason: LookupIndexScanReason) -> Self {
        Self {
            reason: Some(reason),
            ..Self::not_applicable(shape)
        }
    }

    pub(crate) fn selection(
        shape: String,
        outcome: LookupIndexExplainOutcome,
        candidate_files: Option<usize>,
        candidate_rows: u64,
    ) -> Self {
        Self {
            shape: Some(shape),
            outcome,
            candidate_files,
            uncovered_files: None,
            indexed_files: None,
            candidate_batches: None,
            uncovered_batches: None,
            candidate_rows: Some(candidate_rows),
            reason: None,
        }
    }
}

/// One key the table is indexed on: the columns of one `indexes` entry.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct KeySpec {
    columns: Vec<String>,
    /// `order_id` or `(tenant_id, service_id)` — the `shape` metric dimension.
    label: String,
}

impl KeySpec {
    /// The key over `columns`, or `None` for an entry that names no column.
    pub(crate) fn new(columns: Vec<String>) -> Option<Self> {
        let label = match columns.as_slice() {
            [] => return None,
            [column] => column.clone(),
            columns => format!("({})", columns.join(", ")),
        };
        Some(Self { columns, label })
    }

    /// One key per distinct column set, in the order first seen.
    pub(crate) fn from_indexes(indexes: &[Vec<String>]) -> Vec<Self> {
        let mut specs: Vec<Self> = Vec::new();
        for columns in indexes {
            if let Some(spec) = Self::new(columns.clone())
                && !specs
                    .iter()
                    .any(|existing| existing.columns == spec.columns)
            {
                specs.push(spec);
            }
        }
        specs
    }

    pub(crate) fn columns(&self) -> &[String] {
        &self.columns
    }

    /// This key over `columns`, the table's spelling of its columns, keeping
    /// the label `indexes` gave it.
    pub(crate) fn with_columns(self, columns: Vec<String>) -> Self {
        Self {
            columns,
            label: self.label,
        }
    }

    pub(crate) fn label(&self) -> &str {
        &self.label
    }
}

/// Which file set of a snapshot a listing saw: the table's directory generation
/// and listing-cache epoch, sampled before listing, and a digest of the
/// protected snapshots whose files are part of the set. One of them moves
/// whenever that set of files changes.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct FileSetVersion {
    pub(crate) dir_generation: u64,
    pub(crate) listing_epoch: u64,
    /// A digest of the protected snapshots whose files are part of the set.
    pub(crate) protected: u64,
}

/// One key column, resolved against the table schema.
#[derive(Clone, Debug)]
pub(crate) struct KeyColumn {
    /// The column's name in the table schema.
    pub(crate) name: String,
    /// The column's stored type. Build and probe both cast to it, so an encoding
    /// never depends on how a value reached the index.
    pub(crate) data_type: DataType,
    /// Whether the stored column admits nulls.
    nullable: bool,
}

impl KeyColumn {
    /// Resolves a configured key column: an exact name wins, then a unique
    /// case-insensitive match. Two case-insensitive candidates are an error
    /// rather than a guess, because building from one column and probing with
    /// the other would miss rows.
    pub(crate) fn resolve(schema: &arrow_schema::Schema, configured: &str) -> Result<Self, String> {
        let field = if let Ok(field) = schema.field_with_name(configured) {
            field
        } else {
            let mut candidates = schema
                .fields()
                .iter()
                .filter(|f| f.name().eq_ignore_ascii_case(configured));
            let field = candidates
                .next()
                .ok_or_else(|| format!("key column '{configured}' is not in the table schema"))?;
            if candidates.next().is_some() {
                return Err(format!(
                    "key column '{configured}' matches more than one table column when case is ignored"
                ));
            }
            field.as_ref()
        };
        Ok(Self {
            name: field.name().clone(),
            data_type: field.data_type().clone(),
            nullable: field.is_nullable(),
        })
    }

    /// The field of this column as a scan of the table's files returns it.
    fn stored_field(&self) -> FieldRef {
        Arc::new(Field::new(
            &self.name,
            self.data_type.clone(),
            self.nullable,
        ))
    }
}

/// Casts `array` to `data_type`, or returns it unchanged when it already matches.
pub(crate) fn cast_to(array: &ArrayRef, data_type: &DataType) -> Result<ArrayRef, String> {
    if array.data_type() == data_type {
        return Ok(Arc::clone(array));
    }
    arrow::compute::cast(array, data_type)
        .map_err(|e| format!("cast {} -> {data_type}: {e}", array.data_type()))
}

/// A data file's name: its identity across the moves and hardlinks between a
/// write's staging directory and the snapshot directories, which change its
/// path but not its name or any row position. See the module's note on file
/// names.
pub(crate) fn file_name(path: &str) -> &str {
    path.rsplit('/').next().unwrap_or(path)
}

/// The type a key column is encoded in: its stored type, or a dictionary's
/// value type (see [`key_index::key_type`]).
fn encoded_type(data_type: &DataType) -> DataType {
    key_index::key_type(data_type).clone()
}

/// Whether a column of `data_type` can be indexed. The index encodes a key
/// by its stored value, so every type it accepts must have a total,
/// value-preserving byte order; nested types do not.
pub(crate) fn supported_key_type(data_type: &DataType) -> Result<(), String> {
    KeyEncoder::new(vec![KeyField::new(encoded_type(data_type), true)])
        .map(|_| ())
        .map_err(|e| e.to_string())
}

/// Every key's shape, in spec order.
type Shapes = Arc<Vec<Arc<Shape>>>;

/// Every key's shape under a table schema, from
/// [`LookupIndexState::shapes_for`].
pub(crate) struct KeyShapes(Vec<Shape>);

/// One indexed key: its resolved columns and its tiered index, whose runs
/// cover the files the table's writes and read-back builds indexed.
struct Shape {
    label: String,
    columns: Vec<KeyColumn>,
    /// Per column, the type the key is encoded in.
    encoded_types: Vec<DataType>,
    encoder: KeyEncoder,
    /// Shared with the shape that replaces this one when a schema change
    /// leaves the key's encoding as it was (see
    /// [`LookupIndexState::adopt_shapes`]).
    index: Arc<TieredIndex>,
}

impl Shape {
    fn new(
        spec: &KeySpec,
        schema: &arrow_schema::Schema,
        word_bits: Option<u32>,
    ) -> Result<Self, String> {
        let columns = spec
            .columns()
            .iter()
            .map(|name| KeyColumn::resolve(schema, name))
            .collect::<Result<Vec<_>, _>>()?;
        let encoded_types: Vec<DataType> = columns
            .iter()
            .map(|column| encoded_type(&column.data_type))
            .collect();
        let encoder = KeyEncoder::new(
            columns
                .iter()
                .zip(&encoded_types)
                .map(|(column, data_type)| KeyField::new(data_type.clone(), column.nullable))
                .collect(),
        )
        .map_err(|e| format!("key {} cannot be indexed: {e}", spec.label()))?;
        let encoder = match word_bits {
            Some(bits) => encoder.with_word_bits(bits),
            None => encoder,
        };
        Ok(Self {
            label: spec.label().to_string(),
            columns,
            encoded_types,
            index: Arc::new(TieredIndex::new(encoder.clone())),
            encoder,
        })
    }

    /// Identifies this key's persisted runs: its resolved columns, the words its encoder
    /// gives keys (its encoded types, their nullability and how keys become
    /// words) and the persisted format. A reopened table therefore reads back
    /// only runs written by the same key, encoding and format, and deletes the
    /// rest: a key column relaxed to nullable in place changes every key's word.
    /// The hash is the identity, so it is 128 bits (see
    /// [`hash_index::hash_key_128`]).
    fn persisted_key(&self) -> u128 {
        let mut descriptor = Vec::new();
        descriptor.extend_from_slice(&key_index::persist::VERSION.to_le_bytes());
        descriptor.extend_from_slice(&self.encoder.word_identity().to_le_bytes());
        descriptor.extend_from_slice(&(self.columns.len() as u64).to_le_bytes());
        for column in &self.columns {
            descriptor.extend_from_slice(&(column.name.len() as u64).to_le_bytes());
            descriptor.extend_from_slice(column.name.as_bytes());
        }
        hash_index::hash_key_128(&descriptor)
    }

    /// The directory this key's persisted runs live in.
    fn persisted_dir(&self) -> String {
        format!("{:032x}", self.persisted_key())
    }

    /// A builder for one run of this key.
    fn run_builder(&self) -> RunBuilder {
        RunBuilder::new(self.encoder.clone())
    }

    /// The key columns of a written or read-back batch, in the encoded types.
    fn key_columns(&self, batch: &RecordBatch) -> Result<Vec<ArrayRef>, String> {
        self.cast_key_columns(&self.raw_key_columns(batch)?)
    }

    /// The key columns of a batch as written, before any cast: a reference
    /// to each column, not a copy.
    fn raw_key_columns(&self, batch: &RecordBatch) -> Result<Vec<ArrayRef>, String> {
        self.columns
            .iter()
            .map(|column| {
                batch
                    .column_by_name(&column.name)
                    .map(Arc::clone)
                    .ok_or_else(|| format!("key column '{}' is not in the batch", column.name))
            })
            .collect()
    }

    /// [`Self::raw_key_columns`] cast to the encoded types.
    fn cast_key_columns(&self, raw: &[ArrayRef]) -> Result<Vec<ArrayRef>, String> {
        raw.iter()
            .zip(&self.encoded_types)
            .map(|(array, data_type)| cast_to(array, data_type))
            .collect()
    }

    /// The encoded keys of scalar tuples, one per tuple in `columns` order:
    /// `None` for a tuple with a NULL value, which no equality predicate
    /// matches. `Err` when a value does not cast exactly to its column's
    /// stored type, so the index cannot answer and the scan must run.
    fn encode_keys(&self, keys: &[Vec<ScalarValue>]) -> Result<Vec<Option<Vec<u8>>>, String> {
        let mut columns: Vec<Vec<ScalarValue>> = (0..self.columns.len())
            .map(|_| Vec::with_capacity(keys.len()))
            .collect();
        for key in keys {
            if key.len() != self.columns.len() {
                return Err(format!(
                    "a key of {} values for {} key columns",
                    key.len(),
                    self.columns.len()
                ));
            }
            for (at, (value, column)) in key.iter().zip(&self.columns).enumerate() {
                // As a write does: to the stored type, strictly.
                let value = value
                    .cast_to(&column.data_type)
                    .map_err(|e| format!("cast {value} to {}: {e}", column.data_type))?;
                columns[at].push(value);
            }
        }
        if keys.is_empty() {
            return Ok(Vec::new());
        }
        let arrays = columns
            .into_iter()
            .zip(&self.encoded_types)
            .map(|(values, data_type)| {
                let array = ScalarValue::iter_to_array(values).map_err(|e| e.to_string())?;
                cast_to(&array, data_type)
            })
            .collect::<Result<Vec<_>, _>>()?;
        let bound = self.encoder.bind(&arrays).map_err(|e| e.to_string())?;
        Ok((0..keys.len())
            .map(|row| {
                (!bound.has_null(row)).then(|| {
                    let mut key = Vec::new();
                    bound.encode_row(row, &mut key);
                    key
                })
            })
            .collect())
    }
}

/// What a scan pins: every key's view, taken together at one instant.
///
/// A view answers only for the files it covers; a file it does not cover
/// must be read in full. That per-file rule is what keeps the index usable
/// while files come and go.
pub(crate) struct LookupIndexView {
    /// The keys the views were taken of. A probe encodes its keys with these,
    /// never with the table's current shapes, so a key's encoding and the
    /// runs it is looked up in always agree.
    shapes: Shapes,
    views: Vec<IndexView>,
    /// Rows the runs hold, for the runtime probe's row bound.
    rows: usize,
}

impl LookupIndexView {
    /// The shape indexing exactly `columns` (name and type, in key order, none
    /// nullable), and whether its words are the keys themselves. Hashed words
    /// need each candidate's stored key read back before a conflict is decided.
    pub(crate) fn upsert_primary_key_shape(
        &self,
        columns: &[(&str, &DataType)],
    ) -> Option<(usize, bool)> {
        self.shapes.iter().enumerate().find_map(|(index, shape)| {
            let matches = shape.columns.len() == columns.len()
                && shape
                    .columns
                    .iter()
                    .zip(columns)
                    .all(|(key, (name, data_type))| {
                        key.name == *name && &key.data_type == *data_type && !key.nullable
                    });
            matches.then(|| (index, shape.encoder.exact_words()))
        })
    }

    /// Whether the key's runs, resident or paged, hold the file `path` names. A
    /// caller that finds no page of a paged run has no answer.
    pub(crate) fn upsert_covers(&self, shape: usize, path: &str) -> bool {
        let name = file_name(path);
        self.views[shape].covers(name) || self.views[shape].covers_paged(name)
    }

    /// Whether every key's view covers `path`, ignoring the key on exactly
    /// `columns`: an automatic primary-key shape added to an existing table.
    pub(crate) fn covers_ignoring_key(&self, path: &str, columns: &[String]) -> bool {
        let name = file_name(path);
        self.shapes.iter().zip(&self.views).all(|(shape, view)| {
            (shape.columns.len() == columns.len()
                && shape
                    .columns
                    .iter()
                    .zip(columns)
                    .all(|(key, column)| &key.name == column))
                || view.covers(name)
                || view.covers_paged(name)
        })
    }

    /// The encoded key of each row of `columns`, or `None` when one is NULL.
    pub(crate) fn upsert_keys(
        &self,
        shape: usize,
        columns: &[ArrayRef],
    ) -> datafusion_common::Result<Option<Vec<Vec<u8>>>> {
        if columns.iter().any(|column| column.null_count() != 0) {
            return Ok(None);
        }
        let bound = self.shapes[shape].encoder.bind(columns).map_err(|error| {
            datafusion_common::exec_datafusion_err!("Indexed upsert key: {error}")
        })?;
        let rows = columns.first().map_or(0, arrow::array::Array::len);
        let key = |row| {
            let mut key = Vec::new();
            bound.encode_row(row, &mut key);
            key
        };
        Ok(Some((0..rows).map(key).collect()))
    }

    /// Visits candidate addresses of each row's key over `columns`, in key
    /// order. Hashed words require stored-value verification. `false` when the
    /// visitor stopped, or `pages` lacks a page of a paged run: the candidates
    /// visited are then not all of them.
    pub(crate) fn upsert_candidates(
        &self,
        shape: usize,
        columns: &[ArrayRef],
        pages: &LoadedPages,
        mut visit: impl FnMut(usize, &str, u64) -> bool,
    ) -> datafusion_common::Result<bool> {
        // The ordinary classifier supplies the existing NULL-key error.
        if columns.iter().any(|column| column.null_count() != 0) {
            return Ok(true);
        }
        let Some(rows) = columns.first().map(arrow::array::Array::len) else {
            return Ok(true);
        };
        let bound = self.shapes[shape].encoder.bind(columns).map_err(|error| {
            datafusion_common::exec_datafusion_err!("Indexed upsert key: {error}")
        })?;
        let mut encoded = Vec::new();
        for row in 0..rows {
            encoded.clear();
            bound.encode_row(row, &mut encoded);
            let mut visit = |candidate: Candidate<'_>| {
                if visit(row, candidate.file, candidate.position) {
                    std::ops::ControlFlow::Continue(())
                } else {
                    std::ops::ControlFlow::Break(())
                }
            };
            let view = &self.views[shape];
            if view.try_candidates(&encoded, &mut visit).is_break() {
                return Ok(false);
            }
            let answered = view.try_paged_candidates(&encoded, pages, &mut visit);
            if !answered.is_ok_and(|flow| flow.is_continue()) {
                return Ok(false);
            }
        }
        Ok(true)
    }

    /// Every key's current view of `shapes`, taken together.
    fn of(shapes: Shapes) -> Self {
        let views: Vec<IndexView> = shapes.iter().map(|shape| shape.index.view()).collect();
        let rows = views.first().map_or(0, |view| {
            let resident: usize = view.run_list().iter().map(|run| run.len()).sum();
            resident + view.paged_runs().map(|run| run.len()).sum::<usize>()
        });
        Self {
            shapes,
            views,
            rows,
        }
    }

    /// Every key's view, each with the directory its runs persist in.
    fn persisted_views(&self) -> Vec<(String, IndexView)> {
        self.shapes
            .iter()
            .map(|shape| shape.persisted_dir())
            .zip(self.views.iter().cloned())
            .collect()
    }

    fn held_runs(&self) -> HashSet<RunId> {
        self.persisted_views()
            .into_iter()
            .flat_map(|(key, view)| {
                let paged = paging::registered_ids(&key, view.paged_runs());
                let resident = view.run_list().into_iter();
                resident
                    .map(move |run| (key.clone(), run_file_name(&run)))
                    .chain(paged)
                    .collect::<Vec<_>>()
            })
            .collect()
    }

    /// Whether every key's resident runs hold the file `path` names.
    #[cfg(test)]
    pub(crate) fn covers(&self, path: &str) -> bool {
        let name = file_name(path);
        self.views.iter().all(|view| view.covers(name))
    }

    /// Candidates of `keys` (encoded; `None` matches nothing) under key
    /// `shape`, grouped by file name, each file's positions sorted and
    /// distinct; only those in the files `only` names, when it is given.
    /// `None` when more than `max_rows` would be selected: callers never use
    /// a partial answer. Paged runs are looked up in `pages`; without the pages
    /// that takes, the hit says that it has no answer for their files.
    fn probe_keys(
        &self,
        shape: usize,
        keys: &[Option<Vec<u8>>],
        max_rows: Option<usize>,
        only: Option<&HashSet<&str>>,
        pages: Option<&LoadedPages>,
    ) -> Option<ProbeHit> {
        let present: Vec<&[u8]> = keys.iter().flatten().map(Vec::as_slice).collect();
        let mut by_file: HashMap<String, Vec<u64>> = HashMap::new();
        let mut selected = 0_usize;
        let mut over = false;
        let mut select = |Candidate { file, position }: Candidate<'_>| {
            if only.is_some_and(|only| !only.contains(file)) {
                return;
            }
            selected += 1;
            over |= max_rows.is_some_and(|limit| selected > limit);
            if !over {
                by_file.entry(file.to_string()).or_default().push(position);
            }
        };
        let view = &self.views[shape];
        view.candidates_batch(&present, |_, candidate| select(candidate));
        let answered = pages.is_some_and(|pages| {
            present.iter().all(|key| {
                view.try_paged_candidates(key, pages, |candidate| {
                    select(candidate);
                    std::ops::ControlFlow::Continue(())
                })
                .is_ok()
            })
        });
        if over {
            return None;
        }
        let mut rows = 0;
        for positions in by_file.values_mut() {
            positions.sort_unstable();
            positions.dedup();
            rows += positions.len();
        }
        Some(ProbeHit {
            shape: self.shapes[shape].label.clone(),
            per_file: by_file,
            rows,
            paged: answered,
        })
    }
}

struct ProbeHit {
    shape: String,
    /// Candidate positions by file name.
    per_file: HashMap<String, Vec<u64>>,
    rows: usize,
    /// Whether the candidates include those of every paged run.
    paged: bool,
}

/// A resolved row selection awaiting the scan's own file list. Nothing is
/// applied until [`Self::restrict`] sees that list. Cloned for each snapshot
/// a scan reads: it names files, so each clone narrows only its own.
#[derive(Clone)]
pub(crate) struct LookupSelection {
    state: Arc<LookupIndexState>,
    answer: Answer,
    shape: String,
    per_file: HashMap<String, Vec<u64>>,
    rows: usize,
}

/// The keys a scan's filters pin, encoded.
pub(crate) struct PinnedKeys {
    pub(crate) shape: usize,
    pub(crate) encoded: Vec<Option<Vec<u8>>>,
}

/// The result of probing a fully pinned lookup-index key.
pub(crate) enum LookupProbe {
    Selection(LookupSelection),
    Fallback(LookupIndexExplain),
}

impl LookupSelection {
    /// The label of the key it probed.
    pub(crate) fn shape(&self) -> &str {
        &self.shape
    }

    /// Narrows a scan's file groups and returns the access-plan provider that
    /// carries the candidate positions into the Vortex scan, and the decision
    /// for `EXPLAIN`, which the caller merges over every snapshot the scan
    /// reads and records once (see [`LookupIndexState::record_lookup`]).
    ///
    /// Each file is judged on its own. A file the pinned view covers is kept
    /// only when it holds a candidate, and then read at those positions. A
    /// file it does not cover is kept and read in full. `table_plans` is the
    /// provider the scan would otherwise attach, which carries the table's
    /// position-delete vectors. Also returns whether any scan file is not
    /// indexed, so the caller can have it indexed.
    pub(crate) fn restrict(
        self,
        file_groups: Vec<FileGroup>,
        table_plans: Arc<dyn VortexAccessPlanProvider>,
    ) -> (
        Vec<FileGroup>,
        Option<Arc<dyn VortexAccessPlanProvider>>,
        LookupIndexExplain,
        bool,
    ) {
        let mut uncovered = 0_usize;
        let mut covered = 0_usize;
        let mut unindexed = false;
        let file_groups: Vec<FileGroup> = file_groups
            .into_iter()
            .filter_map(|group| {
                let files: Vec<PartitionedFile> = group
                    .into_inner()
                    .into_iter()
                    .filter(|file| {
                        let path: &str = file.object_meta.location.as_ref();
                        if self.answer.covers(path) {
                            covered += 1;
                            self.per_file.contains_key(file_name(path))
                        } else {
                            uncovered += 1;
                            unindexed |= !self.answer.index.indexes(path);
                            true
                        }
                    })
                    .collect();
                (!files.is_empty()).then(|| FileGroup::new(files))
            })
            .collect();
        let coverage = Coverage::of(covered > 0, uncovered > 0);
        let candidate_files: usize = file_groups.iter().map(FileGroup::len).sum();
        let candidate_rows = match coverage {
            Coverage::Unindexed => None,
            // Every file is indexed and none holds the key: nothing is read.
            _ if candidate_files == 0 => Some(0),
            _ => Some(u64::try_from(self.rows).unwrap_or(u64::MAX)),
        };
        let explain = LookupIndexExplain {
            shape: Some(self.shape),
            outcome: LookupIndexExplainOutcome::Probed(coverage),
            candidate_files: Some(candidate_files),
            uncovered_files: Some(uncovered),
            indexed_files: Some(covered),
            candidate_batches: None,
            uncovered_batches: None,
            candidate_rows,
            reason: None,
        };
        // Nothing to narrow when no file read is indexed, or none is left.
        if covered == 0 || candidate_files == 0 {
            return (file_groups, None, explain, unindexed);
        }
        let provider = LookupAccessPlanProvider {
            state: self.state,
            answer: self.answer,
            selections: self.per_file,
            table: table_plans,
        };
        (file_groups, Some(Arc::new(provider)), explain, unindexed)
    }
}

/// Per-file row selections handed to the Vortex scan, composed with the
/// table's own per-file access plans.
///
/// A file carries exactly one access plan, and position-delete vectors travel
/// in it. So the lookup's candidate positions are intersected with whatever
/// the table's provider would have attached — a deleted candidate is never
/// selected — instead of replacing it.
struct LookupAccessPlanProvider {
    state: Arc<LookupIndexState>,
    answer: Answer,
    /// Candidate positions by file name.
    selections: HashMap<String, Vec<u64>>,
    table: Arc<dyn VortexAccessPlanProvider>,
}

/// Runtime row selection derived from a completed hash-join dynamic filter.
pub(crate) struct RuntimeLookupSelection {
    answer: Answer,
    /// The ready-made plan for each covered file holding a candidate row, by
    /// file name, so a file open shares it instead of copying the positions.
    plans: HashMap<String, Arc<VortexAccessPlan>>,
    /// The plan for a covered file that holds no candidate row.
    empty: Arc<VortexAccessPlan>,
}

impl RuntimeLookupSelection {
    /// Whether the file `path` names may hold a row of the selection: a file
    /// the index does not cover is read as planned, and a covered one only
    /// when it holds a candidate.
    pub(crate) fn may_hold(&self, path: &str) -> bool {
        !self.answer.covers(path) || self.plans.contains_key(file_name(path))
    }

    fn new(answer: Answer, per_file: HashMap<String, Vec<u64>>) -> Self {
        let plans = per_file
            .into_iter()
            .map(|(name, positions)| {
                let plan = VortexAccessPlan::default()
                    .with_selection(include_by_index(&Buffer::from(positions)));
                (name, Arc::new(plan))
            })
            .collect();
        Self {
            answer,
            plans,
            empty: Arc::new(
                VortexAccessPlan::default().with_selection(include_by_index(&Buffer::empty())),
            ),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct RuntimeLookupFilterIdentity {
    expression_id: u64,
    generation: u64,
    spec: usize,
}

/// What a runtime probe decided.
enum RuntimeProbe {
    /// A selection for the covered files. `uncovered` when some scan file is
    /// not indexed, and should be.
    Selection {
        selection: RuntimeLookupSelection,
        uncovered: bool,
    },
    /// The index cannot answer these keys within its bounds.
    Declined,
    /// No run covers any of the scan's files; a build may make the next
    /// lookup usable.
    IndexUnusable,
}

/// The runtime selection for one filter identity. The first file opener
/// resolves the cell; the others await it rather than probing again.
type RuntimeLookupCell = Arc<tokio::sync::OnceCell<Option<Arc<RuntimeLookupSelection>>>>;

/// Adds exact dynamic-filter keys to the table's ordinary per-file access plan.
///
/// The provider is installed while the physical scan is built, but probes the
/// lookup index only when Vortex opens a file. At that point a collect-left hash
/// join may have populated its `DynamicFilterPhysicalExpr` with an exact `IN`
/// list. The expression generation prevents an early, unresolved filter from
/// becoming a permanent decision for later file openers.
///
/// The index is the view the scan pinned, captured in the same fenced instant
/// as its files. A join can run long after it was planned, and later writes may
/// publish newer runs meanwhile; the scan still probes the view that matches
/// what it reads.
pub(crate) struct DynamicLookupAccessPlanProvider {
    state: Arc<LookupIndexState>,
    /// The view the scan pinned.
    index: Arc<LookupIndexView>,
    /// Every file the scan reads, so the probe's outcome is decided once,
    /// before any file opens.
    scan_files: Arc<[ObjectMeta]>,
    request_build: Option<Arc<dyn Fn() + Send + Sync>>,
    selection: Mutex<Option<(RuntimeLookupFilterIdentity, RuntimeLookupCell)>>,
}

impl DynamicLookupAccessPlanProvider {
    pub(crate) fn new(
        state: Arc<LookupIndexState>,
        index: Arc<LookupIndexView>,
        scan_files: Arc<[ObjectMeta]>,
        request_build: Option<Arc<dyn Fn() + Send + Sync>>,
    ) -> Self {
        Self {
            state,
            index,
            scan_files,
            request_build,
            selection: Mutex::default(),
        }
    }

    /// The selection a completed dynamic filter in `predicate` resolves to,
    /// or `None` when no index can answer it.
    pub(crate) async fn selection(
        &self,
        predicate: Option<&Arc<dyn PhysicalExpr>>,
    ) -> Option<Arc<RuntimeLookupSelection>> {
        self.resolve(predicate).await
    }

    /// The selection for the scan's completed dynamic filter, probed at most
    /// once per filter generation.
    ///
    /// Every file open calls this, so the cache is keyed on the filter's identity
    /// alone and checked before any key is read. The lock is held only to find
    /// or install the cell; the probe itself runs on the blocking pool.
    async fn resolve(
        &self,
        predicate: Option<&Arc<dyn PhysicalExpr>>,
    ) -> Option<Arc<RuntimeLookupSelection>> {
        let predicate = predicate?;
        let (spec, dynamic) = self
            .state
            .specs
            .iter()
            .enumerate()
            .find_map(|(spec, key)| {
                dynamic_in_list_expr(predicate, &key.columns).map(|dynamic| (spec, dynamic))
            })?;
        dynamic.wait_complete().await;
        let identity = RuntimeLookupFilterIdentity {
            expression_id: dynamic.expression_id()?,
            generation: dynamic.snapshot_generation(),
            spec,
        };
        let cell = {
            let mut cache = self.selection.lock();
            match cache.as_ref() {
                Some((cached, cell)) if *cached == identity => Arc::clone(cell),
                _ => {
                    let cell = RuntimeLookupCell::default();
                    *cache = Some((identity, Arc::clone(&cell)));
                    cell
                }
            }
        };
        cell.get_or_init(|| self.probe(dynamic, identity))
            .await
            .clone()
    }

    async fn probe(
        &self,
        dynamic: &DynamicFilterPhysicalExpr,
        identity: RuntimeLookupFilterIdentity,
    ) -> Option<Arc<RuntimeLookupSelection>> {
        let current = dynamic.current().ok()?;
        // Keys read from a newer generation than the identity would be cached
        // under the wrong one.
        if dynamic.snapshot_generation() != identity.generation {
            return None;
        }
        let pages = if self.index.has_paged(identity.spec) {
            Box::pin(self.load_pages(&current, identity.spec)).await
        } else {
            None
        };
        let state = Arc::clone(&self.state);
        let index = Arc::clone(&self.index);
        let scan_files = Arc::clone(&self.scan_files);
        let probed = tokio::task::spawn_blocking(move || {
            let spec = &state.specs[identity.spec];
            let Some(keys) = in_list_keys(&current, &spec.columns) else {
                // Non-literal or more than `RUNTIME_INDEX_MAX_KEYS` keys: no
                // index could answer it.
                state.record_runtime_fallback();
                return RuntimeProbe::Declined;
            };
            let pages = pages.as_ref().map(ProbePages::pages);
            state.probe_runtime_filter(identity.spec, &index, &scan_files, &keys, pages)
        })
        .await;
        match probed {
            Ok(RuntimeProbe::Selection {
                selection,
                uncovered,
            }) => {
                if uncovered {
                    self.request_build();
                }
                Some(Arc::new(selection))
            }
            Ok(RuntimeProbe::Declined) => None,
            Ok(RuntimeProbe::IndexUnusable) => {
                self.request_build();
                None
            }
            Err(error) => {
                tracing::debug!(%error, "Runtime secondary index probe did not complete; scanning instead");
                None
            }
        }
    }

    /// The pages of paged runs that the keys of the completed filter `current`
    /// need.
    async fn load_pages(&self, current: &Arc<dyn PhysicalExpr>, spec: usize) -> Option<ProbePages> {
        let (state, index) = (Arc::clone(&self.state), Arc::clone(&self.index));
        let current = Arc::clone(current);
        let keys = tokio::task::spawn_blocking(move || {
            let keys = in_list_keys(&current, &state.specs[spec].columns)?;
            index.shapes[spec].encode_keys(&keys).ok()
        });
        let keys = keys.await.ok()??;
        self.state.probe_pages(&self.index, spec, &keys).await
    }

    fn request_build(&self) {
        if let Some(request_build) = &self.request_build {
            request_build();
        }
    }
}

impl std::fmt::Debug for DynamicLookupAccessPlanProvider {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DynamicLookupAccessPlanProvider")
            .field("files", &self.scan_files.len())
            .field("resolved", &self.selection.lock().is_some())
            .finish_non_exhaustive()
    }
}

impl std::fmt::Debug for LookupAccessPlanProvider {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LookupAccessPlanProvider")
            .field("files", &self.selections.len())
            .field("table", &self.table)
            .finish_non_exhaustive()
    }
}

/// Finds a dynamic filter with a matching `IN` shape without materializing keys.
/// Bounds and hash-membership expressions deliberately decline: only an
/// `InListExpr` is an enumerable key set for the lookup index. Traversal is
/// limited to conjunctions, where selecting candidates for one conjunct is
/// conservative; extracting a list from `OR`, `CASE`, or another expression
/// could omit rows.
///
/// `DataFusion` represents a multi-column join key as one `struct(...) IN`
/// expression. Extracting each struct literal preserves the build rows' tuple
/// correlation; independent per-column lists must never be combined here.
fn dynamic_in_list_expr<'a>(
    expr: &'a Arc<dyn PhysicalExpr>,
    columns: &[String],
) -> Option<&'a DynamicFilterPhysicalExpr> {
    split_conjunction(expr).into_iter().find_map(|conjunct| {
        let dynamic = conjunct.downcast_ref::<DynamicFilterPhysicalExpr>()?;
        let current = dynamic.current().ok()?;
        matching_in_list(&current, columns)?;
        Some(dynamic)
    })
}

fn matching_in_list<'a>(
    expr: &'a Arc<dyn PhysicalExpr>,
    columns: &[String],
) -> Option<&'a InListExpr> {
    split_conjunction(expr).into_iter().find_map(|conjunct| {
        conjunct
            .downcast_ref::<InListExpr>()
            .filter(|in_list| !in_list.negated() && in_list_matches_columns(in_list, columns))
    })
}

fn in_list_keys(expr: &Arc<dyn PhysicalExpr>, columns: &[String]) -> Option<Vec<Vec<ScalarValue>>> {
    let in_list = matching_in_list(expr, columns)?;
    collect_runtime_keys(in_list.list(), columns.len())
}

/// Retains only bounded distinct keys. An oversized list declines the entire
/// lookup without reading the remaining literals or exposing a partial selection.
fn collect_runtime_keys<'a>(
    values: impl IntoIterator<Item = &'a Arc<dyn PhysicalExpr>>,
    num_columns: usize,
) -> Option<Vec<Vec<ScalarValue>>> {
    let mut keys = HashSet::new();
    for value in values {
        let scalar = value.downcast_ref::<Literal>()?.value();
        let key = if num_columns == 1 {
            if scalar.is_null() {
                continue;
            }
            vec![scalar.clone()]
        } else {
            let ScalarValue::Struct(struct_array) = scalar else {
                return None;
            };
            if struct_array.len() != 1 || struct_array.num_columns() != num_columns {
                return None;
            }
            if struct_array.is_null(0) {
                continue;
            }
            let key = struct_array
                .columns()
                .iter()
                .map(|array| ScalarValue::try_from_array(array, 0).ok())
                .collect::<Option<Vec<_>>>()?;
            if key.iter().any(ScalarValue::is_null) {
                continue;
            }
            key
        };
        if keys.insert(key) && keys.len() > RUNTIME_INDEX_MAX_KEYS {
            return None;
        }
    }
    Some(keys.into_iter().collect())
}

fn in_list_matches_columns(in_list: &InListExpr, columns: &[String]) -> bool {
    match columns {
        [column] => in_list
            .expr()
            .downcast_ref::<Column>()
            .is_some_and(|candidate| candidate.name() == column),
        [] => false,
        columns => in_list
            .expr()
            .downcast_ref::<ScalarFunctionExpr>()
            .filter(|function| function.name().eq_ignore_ascii_case("struct"))
            .is_some_and(|function| {
                function.args().len() == columns.len()
                    && function.args().iter().zip(columns).all(|(arg, column)| {
                        arg.downcast_ref::<Column>()
                            .is_some_and(|candidate| candidate.name() == column)
                    })
            }),
    }
}

impl VortexAccessPlanProvider for LookupAccessPlanProvider {
    fn access_plan_for_file(&self, file: &PartitionedFile) -> Option<Arc<VortexAccessPlan>> {
        let path: &str = file.object_meta.location.as_ref();
        let table_plan = self.table.access_plan_for_file(file);
        if !self.answer.covers(path) {
            // A file the index does not cover is read exactly as the table
            // would read it.
            return table_plan;
        }
        // `restrict` kept a covered file only when it holds a candidate.
        let candidates = self
            .selections
            .get(file_name(path))
            .map_or(&[][..], Vec::as_slice);
        let selected = VortexAccessPlan::default()
            .with_selection(include_by_index(&Buffer::copy_from(candidates)));
        self.state
            .counters
            .access_plans_attached
            .fetch_add(1, Ordering::Relaxed);
        Some(Arc::new(match table_plan {
            Some(table_plan) => selected.intersect(&table_plan),
            None => selected,
        }))
    }

    fn adjust_statistics(&self, object: &ObjectMeta, statistics: Statistics) -> Statistics {
        self.table.adjust_statistics(object, statistics)
    }
}

#[async_trait]
impl VortexRuntimeAccessPlanProvider for DynamicLookupAccessPlanProvider {
    /// The opener intersects this with the file's planning-time plan, which
    /// carries its position-delete vectors, so a deleted row is never selected.
    async fn runtime_access_plan_for_file(
        &self,
        file: &PartitionedFile,
        predicate: Option<&Arc<dyn PhysicalExpr>>,
        _evaluator: &Arc<dyn VortexConjunctEvaluator>,
    ) -> Option<Arc<VortexAccessPlan>> {
        let selection = self.resolve(predicate).await?;
        let path: &str = file.object_meta.location.as_ref();
        // A file the pinned view does not cover is read as planned.
        if !selection.answer.covers(path) {
            return None;
        }
        self.state
            .counters
            .access_plans_attached
            .fetch_add(1, Ordering::Relaxed);
        Some(Arc::clone(
            selection
                .plans
                .get(file_name(path))
                .unwrap_or(&selection.empty),
        ))
    }
}

/// Probe and build accounting for one table. The probe outcomes also go to
/// OpenTelemetry; these process-local counters are what a correctness check can
/// assert on to prove a query really used row selection instead of silently
/// scanning.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct LookupIndexCounters {
    /// Probes where none of the files the scan reads is indexed yet (coverage
    /// `none`).
    pub none: u64,
    /// Probes where some files the scan reads are indexed and the rest are
    /// read in full (coverage `partial`).
    pub partial: u64,
    /// Probes where every file the scan reads is indexed (coverage `full`),
    /// including those whose key no file holds, which read nothing.
    pub full: u64,
    /// Runtime key sets declined because their shape or cost cannot be bounded.
    pub runtime_fallback: u64,
    /// Candidate files summed over probes that narrowed a scan.
    pub candidate_files: u64,
    /// Candidate row positions summed over probes that narrowed a scan.
    pub candidate_rows: u64,
    /// Files that were actually handed a Vortex row selection.
    pub access_plans_attached: u64,
    /// Resident bytes of the published index, as reserved against the table's
    /// `DataFusion` memory pool. Zero when nothing is published.
    pub index_bytes: u64,
    /// Background builds started from a lookup.
    pub builds_started: u64,
    /// Builds, background or write-time, whose index was published.
    pub builds_published: u64,
    /// Builds that ended without an index: refused by the memory pool, failed,
    /// or overtaken by a newer index.
    pub builds_unpublished: u64,
    /// Upserts that looked for existing primary keys without the index because
    /// memory kept it from answering.
    pub upserts_refused: u64,
}

/// A problem that keeps recurring is logged at `warn` the first time, then
/// at `debug` until [`Self::reset`], so a table that keeps hitting it does not
/// flood the log.
#[derive(Debug, Default)]
pub(crate) struct WarnOnce(AtomicBool);

impl WarnOnce {
    /// Logs `message` for `table`, at `warn` unless it already has since the
    /// last reset.
    pub(crate) fn report(&self, table: &str, message: &str) {
        if self.0.swap(true, Ordering::Relaxed) {
            tracing::debug!(table = %table, "{message}");
        } else {
            tracing::warn!(table = %table, "{message}");
        }
    }

    /// Whether it has warned since the last reset.
    #[cfg(test)]
    pub(crate) fn warned(&self) -> bool {
        self.0.load(Ordering::Relaxed)
    }

    /// The next report warns again.
    pub(crate) fn reset(&self) {
        self.0.store(false, Ordering::Relaxed);
    }
}

#[derive(Default)]
pub(crate) struct Counters {
    none: AtomicU64,
    partial: AtomicU64,
    full: AtomicU64,
    runtime_fallback: AtomicU64,
    candidate_files: AtomicU64,
    pub(crate) candidate_rows: AtomicU64,
    access_plans_attached: AtomicU64,
    builds_started: AtomicU64,
    pub(crate) builds_published: AtomicU64,
    pub(crate) builds_unpublished: AtomicU64,
    upserts_refused: AtomicU64,
}

impl Counters {
    pub(crate) fn snapshot(&self, index_bytes: u64) -> LookupIndexCounters {
        LookupIndexCounters {
            none: self.none.load(Ordering::Relaxed),
            partial: self.partial.load(Ordering::Relaxed),
            full: self.full.load(Ordering::Relaxed),
            runtime_fallback: self.runtime_fallback.load(Ordering::Relaxed),
            candidate_files: self.candidate_files.load(Ordering::Relaxed),
            candidate_rows: self.candidate_rows.load(Ordering::Relaxed),
            access_plans_attached: self.access_plans_attached.load(Ordering::Relaxed),
            index_bytes,
            builds_started: self.builds_started.load(Ordering::Relaxed),
            builds_published: self.builds_published.load(Ordering::Relaxed),
            builds_unpublished: self.builds_unpublished.load(Ordering::Relaxed),
            upserts_refused: self.upserts_refused.load(Ordering::Relaxed),
        }
    }

    fn record(&self, coverage: Coverage) {
        let counter = match coverage {
            Coverage::Unindexed => &self.none,
            Coverage::Partial => &self.partial,
            Coverage::Full => &self.full,
        };
        counter.fetch_add(1, Ordering::Relaxed);
    }
}

/// The shortest pause between the end of one background build and the start of
/// the next.
const MIN_BUILD_INTERVAL: Duration = Duration::from_secs(1);

/// A background build waits at least this many times as long as the previous one
/// took, so however often a table's files change, rebuilding its index takes a
/// bounded share of one core.
const BUILD_INTERVAL_MULTIPLE: u32 = 10;

/// The longest a table waits between background builds, however many in a row
/// ended without an index.
const MAX_BUILD_INTERVAL: Duration = Duration::from_hours(1);

/// How often a table may warn that memory keeps upserts from using its index.
const UPSERT_REFUSAL_WARN_INTERVAL: Duration = Duration::from_hours(1);

/// When a table's one background build may run.
#[derive(Debug, Default)]
struct BuildSchedule {
    in_flight: bool,
    /// No background build starts before this instant.
    not_before: Option<Instant>,
    /// Builds in a row that ended without publishing an index. Each one doubles
    /// the pause, so a table the pool cannot fit is not re-read on every lookup.
    unpublished: u32,
}

impl BuildSchedule {
    /// Whether a background build may start at `now`.
    fn can_start(&self, now: Instant) -> bool {
        !self.in_flight && self.not_before.is_none_or(|not_before| now >= not_before)
    }

    /// Records a build that ran for `took` and ended at `now`, and sets when the
    /// next may start.
    fn finished(&mut self, now: Instant, took: Duration, published: bool) {
        self.in_flight = false;
        self.unpublished = if published {
            0
        } else {
            self.unpublished.saturating_add(1)
        };
        let interval = MIN_BUILD_INTERVAL.max(took.saturating_mul(BUILD_INTERVAL_MULTIPLE));
        let backoff = interval
            .saturating_mul(1u32 << self.unpublished.min(16))
            .min(MAX_BUILD_INTERVAL.max(interval));
        self.not_before = Some(now + backoff);
    }
}

/// When memory was last refused to a table's index. Each counts for
/// [`MAX_BUILD_INTERVAL`], the longest wait between background builds.
#[derive(Default)]
struct MemoryRefusals {
    /// To a run, until a background build started later covers every file. A run
    /// that fits says nothing of the files refused before it, so unlike
    /// [`LookupIndexState::refusal`] this outlasts one.
    runs: Option<Instant>,
    /// To an upsert's check.
    check: Option<Instant>,
}

/// Whether a refusal `at` still counts.
fn still_counts(at: Instant) -> bool {
    at.elapsed() < MAX_BUILD_INTERVAL
}

/// A table's secondary indexes over its Vortex files: one tiered index per
/// key, the view scans pin, the reservation that holds the runs' bytes, and
/// the schedule of the one background build that indexes uncovered files.
pub(crate) struct LookupIndexState {
    table_name: String,
    specs: Vec<KeySpec>,
    /// One per spec, replaced together when a schema change alters a key's
    /// encoding ([`Self::adopt_shapes`]).
    shapes: ArcSwap<Vec<Arc<Shape>>>,
    word_bits: Option<u32>,
    /// The pool a build's working memory is reserved against.
    pool: Arc<dyn MemoryPool>,
    /// The table's account, which holds the runs' resident bytes.
    account: Arc<CayenneMemoryAccount>,
    /// Every key's current view, pinned together. Always set: an empty view
    /// covers no file, so a lookup reads everything and asks for a build.
    index: ArcSwap<LookupIndexView>,
    /// Serializes changing the runs, `index` and `reservation`, so the
    /// published view always matches the runs and their bytes are always
    /// charged. Probes never take it.
    publish_lock: Mutex<()>,
    /// The live runs' resident bytes, charged to the account.
    reservation: Mutex<Option<LookupIndexReservation>>,
    /// The snapshot and file set last reconciled against, so an unchanged one
    /// does no work and every reconcile sees a distinct file set.
    reconciled: Mutex<Option<(String, FileSetVersion)>>,
    /// The table's current data files as last reconciled, which coverage is
    /// reported against.
    live_files: Mutex<Option<Arc<HashSet<String>>>>,
    /// Whether a background merge is running.
    merging: AtomicBool,
    /// The bytes the pool last had no room for, when background work ended
    /// on a merge or rewrite it could not fit; zero otherwise. Work to try
    /// again once the pool has that room, since on a table nobody writes to
    /// nothing else would.
    merge_wanted: AtomicUsize,
    /// When paging runs out last failed, until it next succeeds.
    paging_failed: Mutex<Option<Instant>>,
    /// Whether a newer provider of the table took over its persisted runs.
    paging_replaced: AtomicBool,
    /// Whether a task waits to reconcile the runs of the latest writes.
    settling: AtomicBool,
    /// Whether a write finished since the last settling began.
    settle_again: AtomicBool,
    /// When runs were last paged out.
    paged_out: Mutex<Option<Instant>>,
    /// Large writes whose runs are being finished in the background.
    finishing: AtomicUsize,
    schedule: Mutex<BuildSchedule>,
    /// Whether runs have been published yet, so only the first is logged at
    /// `info`.
    published_once: AtomicBool,
    /// The pool's refusal of runs, reported once until runs fit again.
    refusal: WarnOnce,
    memory_refused: Mutex<MemoryRefusals>,
    /// When an upsert last warned that memory kept the index from answering it.
    upsert_refusal_warned: Mutex<Option<Instant>>,
    /// Where the runs persist, when they do.
    persisted_runs: std::sync::OnceLock<Arc<PersistedRuns>>,
    /// A write that could not be indexed, reported once until runs publish
    /// again.
    write_failure: WarnOnce,
    counters: Counters,
    /// The table's scan-input version. Scan views pin the published view, so
    /// every change to it must invalidate the cached views, or scans keep
    /// serving a view that pinned older runs.
    scan_input_version: Arc<AtomicU64>,
}

/// What one background merge holds of the memory pool while it runs.
///
/// A merge builds its run beside the runs it replaces, which stay until the
/// merged run is published. It is counted first, and takes exactly the
/// merged run's bytes from the pool before it allocates any of them. A merge
/// the pool cannot fit is not made: the runs stay as they are, and a lookup
/// probes each of them behind its own filter until a later merge fits. The
/// rewrite of one run without its retired files is held the same way. The
/// caller hands what is held to the runs' own charge when it publishes the
/// merged run ([`LookupIndexState::publish_merged`]).
struct MergeReservation<'a> {
    state: &'a LookupIndexState,
    held: Option<LookupIndexReservation>,
    /// The fewest bytes the pool could not fit, when it refused a merge or a
    /// rewrite, which may fit later.
    refused: Option<usize>,
}

impl<'a> MergeReservation<'a> {
    fn new(state: &'a LookupIndexState) -> Self {
        Self {
            state,
            held: None,
            refused: None,
        }
    }
}

impl MergeBudget for MergeReservation<'_> {
    fn largest(&self) -> usize {
        self.state.largest_merge()
    }

    fn reserve(&mut self, bytes: usize) -> bool {
        self.held = self.state.account.try_reserve_index_merge(bytes);
        if self.held.is_none() {
            self.refused = Some(self.refused.map_or(bytes, |fewest| fewest.min(bytes)));
        }
        self.held.is_some()
    }
}

impl LookupIndexState {
    /// The index state for `specs`, or `None` when the table declares no index.
    ///
    /// # Errors
    ///
    /// When a key column cannot be indexed. Configuration validation reports
    /// that before a table is created or opened.
    pub(crate) fn new(
        table_name: &str,
        specs: Vec<KeySpec>,
        schema: &arrow_schema::Schema,
        pool: Arc<dyn MemoryPool>,
        account: Arc<CayenneMemoryAccount>,
        scan_input_version: Arc<AtomicU64>,
        word_bits: Option<u32>,
    ) -> Result<Option<Arc<Self>>, String> {
        if specs.is_empty() {
            return Ok(None);
        }
        let shapes = specs
            .iter()
            .map(|spec| Shape::new(spec, schema, word_bits).map(Arc::new))
            .collect::<Result<Vec<_>, _>>()?;
        let labels: Vec<&str> = specs.iter().map(KeySpec::label).collect();
        tracing::info!(
            table = %table_name,
            "Dataset '{table_name}' (cayenne): maintaining secondary indexes on {}",
            labels.join(", ")
        );
        let shapes = Arc::new(shapes);
        let state = Arc::new(Self {
            index: ArcSwap::from_pointee(LookupIndexView::of(Arc::clone(&shapes))),
            table_name: table_name.to_string(),
            specs,
            shapes: ArcSwap::new(shapes),
            word_bits,
            pool,
            account,
            publish_lock: Mutex::new(()),
            reservation: Mutex::new(None),
            reconciled: Mutex::new(None),
            live_files: Mutex::new(None),
            merging: AtomicBool::new(false),
            merge_wanted: AtomicUsize::new(0),
            paging_failed: Mutex::new(None),
            paging_replaced: AtomicBool::new(false),
            settling: AtomicBool::new(false),
            settle_again: AtomicBool::new(false),
            paged_out: Mutex::new(None),
            finishing: AtomicUsize::new(0),
            schedule: Mutex::new(BuildSchedule::default()),
            published_once: AtomicBool::new(false),
            refusal: WarnOnce::default(),
            memory_refused: Mutex::default(),
            upsert_refusal_warned: Mutex::new(None),
            persisted_runs: std::sync::OnceLock::new(),
            write_failure: WarnOnce::default(),
            counters: Counters::default(),
            scan_input_version,
        });
        Ok(Some(state))
    }

    pub(crate) fn published(&self) -> Arc<LookupIndexView> {
        self.index.load_full()
    }

    /// Every key's shape under `schema`, the table's schema after a change,
    /// for [`Self::adopt_shapes`] to swap in once the change is committed.
    ///
    /// # Errors
    ///
    /// When a key column can no longer be indexed under `schema`, as opening
    /// the table with it would report.
    pub(crate) fn shapes_for(&self, schema: &arrow_schema::Schema) -> Result<KeyShapes, String> {
        self.specs
            .iter()
            .map(|spec| Shape::new(spec, schema, self.word_bits))
            .collect::<Result<Vec<_>, _>>()
            .map(KeyShapes)
    }

    /// Swaps in `shapes`, from [`Self::shapes_for`] under the table's new
    /// schema. A key whose encoding is unchanged keeps its index. A key whose
    /// encoding changed (a key column relaxed to nullable, or widened to
    /// another type) gets an empty index, as if none of the table's files had
    /// been indexed: its runs no longer match its keys, so they are dropped,
    /// every file reads as uncovered, and the next lookup
    /// rebuilds the index from the files. A run still being built under the old
    /// encoding is refused when it is published.
    pub(crate) fn adopt_shapes(self: &Arc<Self>, shapes: KeyShapes) {
        let mut rebuilt: Vec<String> = Vec::new();
        {
            let _publishing = self.publish_lock.lock();
            let current = self.shapes.load_full();
            let shapes: Vec<Arc<Shape>> = shapes
                .0
                .into_iter()
                .zip(current.iter())
                .map(|(mut shape, old)| {
                    if shape.encoder.word_identity() == old.encoder.word_identity() {
                        shape.index = Arc::clone(&old.index);
                    } else {
                        rebuilt.push(shape.label.clone());
                    }
                    Arc::new(shape)
                })
                .collect();
            self.shapes.store(Arc::new(shapes));
            self.charge_held();
            self.repin();
        }
        if rebuilt.is_empty() {
            return;
        }
        self.report_coverage();
        tracing::info!(
            table = %self.table_name,
            "{}",
            rebuilt_index_message(&self.table_name, &rebuilt)
        );
    }

    pub(crate) fn counters(&self) -> LookupIndexCounters {
        let index_bytes = self
            .reservation
            .lock()
            .as_ref()
            .map_or(0, LookupIndexReservation::bytes);
        self.counters
            .snapshot(u64::try_from(index_bytes).unwrap_or(u64::MAX))
    }

    /// Pins every key's current view as the published one. The caller holds
    /// `publish_lock`.
    fn repin(&self) {
        let view = LookupIndexView::of(self.shapes.load_full());
        let view = Arc::new(view);
        self.index.store(Arc::clone(&view));
        if let Some(persisted_runs) = self.persisted_runs.get() {
            persisted_runs.schedule(view.persisted_views());
        }
        self.scan_input_version.fetch_add(1, Ordering::Release);
    }

    pub(super) fn schedule_persistence(&self) {
        if let Some(persisted) = self.persisted_runs.get() {
            // Keep a concurrent publish from scheduling a newer view first.
            let _publishing = self.publish_lock.lock();
            persisted.schedule(self.published().persisted_views());
        }
    }

    /// Writes every published run to disk and registers it, then holds off
    /// further syncs until the returned hold drops, so an acceleration snapshot
    /// taken meanwhile archives runs that cover the files it archives: the
    /// runs of a write that just returned, which otherwise persist in the
    /// background, and no run file a later merge retires disappears from under
    /// the archive. A large append whose runs are still being finished in the
    /// background is not waited for: its files restore uncovered, and the
    /// restored table indexes them before it serves queries. `None` when the
    /// runs do not persist (memory mode, persistence off, or not loaded yet);
    /// an error when they could not all be written.
    pub(crate) async fn persist_for_snapshot(&self) -> Option<Result<PersistedRunsHold, String>> {
        let persisted_runs = Arc::clone(self.persisted_runs.get()?);
        if !persisted_runs.writes.allows() {
            return None;
        }
        Some(
            persisted_runs
                .flush(|| self.index.load().persisted_views())
                .await,
        )
    }

    /// Persists every key's runs as run files under `root`, registered in
    /// the table's metastore, and loads the registered ones, so a reopened
    /// table reads back only the files no persisted run covers. `live` lists the
    /// files a reader can see now. A persisted run that cannot be read is deleted
    /// and its files are indexed again.
    pub(crate) async fn open_persisted_runs(
        self: &Arc<Self>,
        store: Arc<dyn ObjectStore>,
        table: PersistedTable,
        location: &datafusion::datasource::listing::ListingTableUrl,
        live: Vec<String>,
        registered: Option<Vec<IndexRunRecord>>,
    ) {
        let coordinator = PersistenceCoordinator::for_location(location.to_string());
        let owner = Arc::new(());
        let generation = if table.writes.allows() {
            let mut generation = Arc::clone(&coordinator.owner).lock_owned().await;
            if table.writes.allows() {
                *generation = Arc::downgrade(&owner);
            }
            Some(generation)
        } else {
            None
        };
        let root = location.prefix().clone();
        let keys: Vec<String> = self
            .shapes
            .load()
            .iter()
            .map(|shape| shape.persisted_dir())
            .collect();
        if !distinct_dirs(keys.iter().map(String::as_str)) {
            tracing::debug!(table = %self.table_name, "Secondary index runs are not persisted: two keys share a run directory");
            return;
        }
        let persisted_runs = Arc::new(PersistedRuns::new(
            self.table_name.clone(),
            store,
            table,
            root,
            location.as_str(),
            keys,
            (coordinator, owner),
        ));
        if persisted_runs.paging.is_some() {
            self.account.pages_out(self);
        }
        let state = Arc::clone(self);
        // Cancellation while waiting does no work; after acquisition the worker
        // retains the operation lock until every mutation has completed.
        let result = tokio::spawn(
            async move {
                let _generation = generation;
                state
                    .open_persisted_runs_owned(persisted_runs, live, registered)
                    .await;
            }
            .instrument(tracing::Span::current())
            .with_current_subscriber(),
        )
        .await;
        if let Err(error) = result {
            tracing::debug!(table = %self.table_name, %error, "Persisted secondary index initialization did not complete");
        }
    }

    async fn open_persisted_runs_owned(
        self: &Arc<Self>,
        persisted_runs: Arc<PersistedRuns>,
        live: Vec<String>,
        registered: Option<Vec<IndexRunRecord>>,
    ) {
        if self
            .persisted_runs
            .set(Arc::clone(&persisted_runs))
            .is_err()
        {
            return;
        }
        // A failed load leaves syncing off for this open, as if the table did
        // not persist: its files are indexed in the background, and the runs
        // stay where they are for the next open.
        let live: HashSet<String> = live
            .iter()
            .map(|path| file_name(path).to_string())
            .collect();
        *self.live_files.lock() = Some(Arc::new(live.clone()));
        let loaded = if let Some(registered) = registered {
            persisted_runs
                .load_registered(
                    &persisted_runs.keys,
                    registered,
                    Some(&self.account),
                    &HashSet::new(),
                    None,
                )
                .await
        } else {
            persisted_runs.load(Some(&self.account)).await
        };
        let loaded = match loaded {
            Ok(loaded) => loaded,
            Err(error) => {
                if matches!(error, PersistedReadError::BudgetRefused) {
                    self.report_refusal();
                }
                self.report_coverage();
                tracing::debug!(table = %self.table_name, %error, "Secondary index runs were not loaded, and are not persisted until the table reopens");
                return;
            }
        };
        let bytes = loaded.bytes;
        let state = Arc::clone(self);
        let covered = tokio::task::spawn_blocking(move || {
            let files = live.len();
            let followed =
                persisted_runs.native_catalog().is_some() && !persisted_runs.writes.allows();
            if !state.publish_loaded(loaded, &live, followed) {
                return None;
            }
            let view = state.published();
            persisted_runs.loaded.store(true, Ordering::Release);
            persisted_runs.schedule(view.persisted_views());
            Some((files, live.iter().filter(|name| view.indexes(name)).count()))
        })
        .await;
        if self.paging_due() {
            self.maybe_merge();
        }
        if bytes > 0
            && let Ok(Some((files, covered))) = covered
        {
            tracing::info!(
                table = %self.table_name,
                "{}",
                persisted_runs_loaded_message(&self.table_name, bytes, covered, files)
            );
        }
    }

    /// Loads runs and prepares their filters against the target listing,
    /// without making new coverage visible.
    pub(crate) async fn load_followed(
        &self,
        FollowedRuns { load, registered }: FollowedRuns,
        live: HashSet<String>,
        schema: &arrow_schema::Schema,
    ) -> Result<Option<PreparedFollowedRuns>, PersistedReadError> {
        let persisted = self.persisted_runs.get().ok_or_else(|| {
            PersistedReadError::unreadable("Persisted lookup index is unavailable")
        })?;
        let before = self.published();
        let shapes = self
            .shapes_for(schema)
            .map_err(PersistedReadError::unreadable)?;
        let shapes = Arc::new(
            shapes
                .0
                .into_iter()
                .map(|mut shape| {
                    if let Some(existing) = before.shapes.iter().find(|old| {
                        old.persisted_dir() == shape.persisted_dir()
                            && old.encoder.word_identity() == shape.encoder.word_identity()
                    }) {
                        shape.index = Arc::clone(&existing.index);
                    }
                    Arc::new(shape)
                })
                .collect(),
        );
        let view = LookupIndexView::of(shapes);
        let keys: Vec<_> = view
            .shapes
            .iter()
            .map(|shape| shape.persisted_dir())
            .collect();
        let mut loaded = persisted
            .load_registered(
                &keys,
                load,
                Some(&self.account),
                &view.held_runs(),
                Some(&Followed {
                    view: &view,
                    live: &live,
                    paged: view.paged_files(&registered),
                }),
            )
            .await?;
        if loaded.refused {
            self.report_refusal();
        }
        if loaded.runs.iter().all(Vec::is_empty) && loaded.paged.iter().all(Vec::is_empty) {
            return Ok(None);
        }
        tokio::task::spawn_blocking(move || {
            let live_names: HashSet<_> = live.iter().map(String::as_str).collect();
            let runs = std::mem::take(&mut loaded.runs)
                .into_iter()
                .zip(view.shapes.iter())
                .map(|(runs, shape)| {
                    (!runs.is_empty()).then(|| shape.index.prepare_followed(runs, &live_names))
                })
                .collect();
            Some(PreparedFollowedRuns {
                keys,
                live: Arc::new(live),
                runs,
                paged: loaded.paged,
                reservation: loaded.reservation,
            })
        })
        .await
        .map_err(|error| PersistedReadError::Interrupted {
            message: error.to_string(),
        })
    }

    pub(crate) fn follows_persisted_runs(&self) -> bool {
        self.persisted_runs.get().is_some()
    }

    pub(crate) fn followed_runs_to_load(
        &self,
        mut registered: Vec<IndexRunRecord>,
        schema: Option<&arrow_schema::Schema>,
    ) -> FollowedRuns {
        let Some(persisted) = self.persisted_runs.get() else {
            return FollowedRuns::default();
        };
        let before = self.published();
        let held = before.held_runs();
        let keys = if let Some(schema) = schema {
            let Ok(shapes) = self.shapes_for(schema) else {
                return FollowedRuns::default();
            };
            shapes
                .0
                .iter()
                .map(Shape::persisted_dir)
                .collect::<HashSet<_>>()
        } else {
            before
                .shapes
                .iter()
                .map(|shape| shape.persisted_dir())
                .collect()
        };
        persisted.prune_followed_runs(&registered);
        let ids = registered_ids(&registered);
        let paged = before.paged_files(&ids);
        let skipped = persisted.skipped.lock();
        let damaged = persisted.damaged.lock();
        registered.retain(|run| {
            let key = paging::resident_dir(&run.index_key);
            if !keys.contains(key) {
                return false;
            }
            let id = (run.index_key.clone(), run.run_name.clone());
            !held.contains(&id)
                && !damaged.contains(&id)
                && skipped.get(&id).is_none_or(|files| {
                    !before.shapes.iter().zip(&before.views).zip(&paged).any(
                        |((shape, view), paged)| {
                            shape.persisted_dir() == key
                                && files
                                    .iter()
                                    .all(|file| view.covers(file) || paged.contains(&**file))
                        },
                    )
                })
        });
        drop((skipped, damaged));
        FollowedRuns {
            load: registered,
            registered: ids,
        }
    }

    pub(crate) fn adopt_followed(
        self: &Arc<Self>,
        prepared: Option<PreparedFollowedRuns>,
        registered: &HashSet<RunId>,
        cancel: &tokio_util::sync::CancellationToken,
    ) {
        let publishing = self.publish_lock.lock();
        if cancel.is_cancelled() {
            return;
        }
        let Some(mut prepared) = prepared else {
            self.retain_registered(registered);
            return;
        };
        let resident = prepared.runs.iter().any(Option::is_some);
        if !self.reserve_loaded_publication(prepared.reservation.take(), resident) {
            self.retain_registered(registered);
            drop(publishing);
            self.report_refusal();
            return;
        }
        let live_names: HashSet<_> = prepared.live.iter().map(String::as_str).collect();
        *self.live_files.lock() = Some(Arc::clone(&prepared.live));
        let shapes = self.shapes.load_full();
        for (((key, runs), paged), shape) in prepared
            .keys
            .into_iter()
            .zip(prepared.runs)
            .zip(prepared.paged)
            .zip(shapes.iter())
        {
            shape.index.reconcile_followed(&live_names);
            let paged = if shape.persisted_dir() == key {
                paged
            } else {
                Vec::new()
            };
            self.follow_paged(shape, paged, registered, &live_names);
            if shape.persisted_dir() == key
                && let Some(runs) = runs
            {
                shape.index.publish_prepared_followed(runs, &live_names);
            }
        }
        // Pin the live layers, including runtime builds published during the
        // load. A scan visits only the immutable files in its own listing.
        self.index.store(Arc::new(LookupIndexView::of(shapes)));
        self.scan_input_version.fetch_add(1, Ordering::Release);
        self.charge_held();
        drop(publishing);
        self.report_coverage();
        self.maybe_merge();
    }

    /// The caller holds the publication lock. The decoded runs already pay
    /// for their own publication. Budget for duplicated metadata of runs
    /// already held before modifying any of the layers.
    fn reserve_loaded_publication(
        &self,
        reservation: Option<LookupIndexReservation>,
        resident: bool,
    ) -> bool {
        let Some(mut reservation) = reservation else {
            return false;
        };
        // Publishing paged runs alone copies nothing of the resident ones.
        let copied = if resident { self.run_bytes() } else { 0 };
        let Some(scratch) = copied
            .checked_mul(PUBLISH_SCRATCH_FACTOR)
            .and_then(|scratch| reservation.scratch().checked_add(scratch))
        else {
            return false;
        };
        if !reservation.try_resize_with_scratch(reservation.resident(), scratch) {
            return false;
        }
        let mut held = self.reservation.lock();
        if let Some(held) = held.as_mut() {
            if let Err(reservation) = held.absorb(reservation) {
                drop(reservation);
                return false;
            }
        } else {
            *held = Some(reservation);
        }
        true
    }

    fn publish_loaded(
        &self,
        mut loaded: LoadedRuns,
        live: &HashSet<String>,
        followed: bool,
    ) -> bool {
        let publishing = self.publish_lock.lock();
        let live_names: HashSet<&str> = live.iter().map(String::as_str).collect();
        *self.live_files.lock() = Some(Arc::new(live.clone()));
        if !self.reserve_loaded_publication(loaded.reservation.take(), true) {
            self.report_refusal();
            return false;
        }
        let refused = loaded.refused;
        for ((shape, runs), paged) in (self.shapes.load().iter())
            .zip(loaded.runs)
            .zip(loaded.paged)
        {
            // First, so that a run paged out before a crash keeps its files
            // from the resident run it was written from.
            if followed {
                let registered = paged.iter().filter_map(|run| {
                    let file = PagedRunFile::of(run)?;
                    Some((
                        paging::paged_dir(&shape.persisted_dir()),
                        file.name().to_string(),
                    ))
                });
                let registered = registered.collect();
                self.follow_paged(shape, paged, &registered, &live_names);
                shape.index.reconcile(&live_names);
                shape.index.publish_followed(runs, &live_names);
            } else {
                shape.index.publish_paged(paged, &live_names);
                shape.index.publish_visible(runs, &live_names);
            }
        }
        self.repin();
        self.charge_held();
        drop(publishing);
        self.report_coverage();
        if refused {
            self.report_refusal();
        }
        true
    }

    /// Reports, per key, how many of the table's current data files its runs
    /// cover and how many they do not yet, on `cayenne_lookup_index_files`.
    /// Nothing is reported until the table's files are known: at open, when
    /// it loads persisted runs, or else at the first scan.
    fn report_coverage(&self) {
        for (label, covered, uncovered) in self.coverage().unwrap_or_default() {
            for (coverage, files) in [("covered", covered), ("uncovered", uncovered)] {
                telemetry::cayenne::track_lookup_index_files(
                    u64::try_from(files).unwrap_or(u64::MAX),
                    &[
                        telemetry::KeyValue::new("table", self.table_name.clone()),
                        telemetry::KeyValue::new("shape", label.clone()),
                        telemetry::KeyValue::new("coverage", coverage),
                    ],
                );
            }
        }
    }

    /// Per key, its label and how many of the table's current data files its
    /// runs cover and do not cover; `None` before a scan has listed them.
    fn coverage(&self) -> Option<Vec<(String, usize, usize)>> {
        let live = self.live_files.lock().clone()?;
        Some(
            self.shapes
                .load()
                .iter()
                .map(|shape| {
                    let view = shape.index.view();
                    let covered = (live.iter())
                        .filter(|file| view.covers(file) || view.covers_paged(file))
                        .count();
                    (shape.label.clone(), covered, live.len() - covered)
                })
                .collect(),
        )
    }

    /// Resident bytes of every key's runs.
    fn run_bytes(&self) -> usize {
        self.shapes
            .load()
            .iter()
            .map(|shape| shape.index.view().run_heap_bytes())
            .sum()
    }

    /// Charges `bytes` for the runs, replacing the previous charge. `false`,
    /// keeping the previous charge, when the pool cannot fit the growth. The
    /// caller holds `publish_lock`.
    fn charge(&self, bytes: usize) -> bool {
        let mut reservation = self.reservation.lock();
        if let Some(reservation) = reservation.as_mut() {
            return reservation.try_resize(bytes);
        }
        match self.account.try_reserve_lookup_index(bytes) {
            Some(charged) => {
                *reservation = Some(charged);
                true
            }
            None => false,
        }
    }

    /// [`Self::charge`] for runs that replace files the index still covers. The runs
    /// of those files are retired once the rewrite is visible, so what does not fit
    /// the indexes' share until then is charged to the builds' share.
    fn charge_overlapping(&self, bytes: usize) -> bool {
        self.charge(bytes)
            || self
                .reservation
                .lock()
                .as_mut()
                .is_some_and(|reservation| reservation.try_resize_overlapping(bytes))
    }

    /// Charges the runs held now, which are no more than was admitted when they were
    /// published. What does not fit the indexes' share stays charged to the builds'
    /// share.
    fn charge_held(&self) {
        self.charge_overlapping(self.run_bytes());
    }

    /// Whether memory was refused to the index lately, so it may not answer the
    /// next write.
    pub(crate) fn refused_memory(&self) -> bool {
        self.refused_runs() || self.memory_refused.lock().check.is_some_and(still_counts)
    }

    /// Whether memory was refused to a run lately and no background build has
    /// covered every file since, so a file without a run is not merely waiting for
    /// its build.
    pub(crate) fn refused_runs(&self) -> bool {
        let refused = self.memory_refused.lock().runs;
        // Until the next build may start, nothing covers the files refused.
        refused
            .is_some_and(|at| still_counts(at) || !self.schedule.lock().can_start(Instant::now()))
    }

    /// Records that memory was refused to an upsert's check, whatever the index
    /// covers: a build does not make room for the next one.
    pub(crate) fn check_refused(&self) {
        self.memory_refused.lock().check = Some(Instant::now());
    }

    /// Reports an upsert that memory kept from using the index: at `warn` at most
    /// once every [`UPSERT_REFUSAL_WARN_INTERVAL`], at `debug` otherwise. Writes
    /// can alternate between fitting and not, so a success does not re-arm it.
    pub(crate) fn report_upsert_refusal(&self, reason: &str) {
        self.counters
            .upserts_refused
            .fetch_add(1, Ordering::Relaxed);
        let message = format!(
            "Dataset '{}' (cayenne): its primary-key index could not check a write for existing keys because of memory ({reason}), so the write used the primary-key cache instead. Writes may slow down, and rows that replace nothing may add delete records. Raise `runtime.query.memory_limit`. See: https://spiceai.org/docs/components/data-accelerators/cayenne",
            self.table_name
        );
        let warn = {
            let mut warned = self.upsert_refusal_warned.lock();
            let due = warned.is_none_or(|at| at.elapsed() >= UPSERT_REFUSAL_WARN_INTERVAL);
            if due {
                *warned = Some(Instant::now());
            }
            due
        };
        if warn {
            tracing::warn!(table = %self.table_name, "{message}");
        } else {
            tracing::debug!(table = %self.table_name, "{message}");
        }
    }

    /// Reports that the pool refused a run, once until runs fit again.
    fn report_refusal(&self) {
        self.memory_refused.lock().runs = Some(Instant::now());
        self.account.page_out_others();
        self.counters
            .builds_unpublished
            .fetch_add(1, Ordering::Relaxed);
        self.refusal
            .report(&self.table_name, &refused_build_message(&self.table_name));
    }

    /// Publishes one run per key over the same files, and pins the new view.
    /// `live`, when given, is the complete file set a reader can see now: the
    /// runs' files are then marked seen (a read-back of visible files).
    /// Without it the runs are for a write that is about to become visible.
    /// The runs are dropped, leaving their files uncovered, when the pool
    /// cannot fit them; `replaces` says that they are a rewrite's, whose replaced
    /// files the index covers until it is visible. Returns whether they were
    /// published.
    fn publish_runs(
        self: &Arc<Self>,
        runs: Vec<IndexRun>,
        live: Option<&HashSet<&str>>,
        replaces: bool,
        held: Option<IndexBuildReservation>,
        remember: impl FnOnce(Vec<WriteLookupRun>),
    ) -> bool {
        if runs.is_empty() {
            return false;
        }
        let rows = runs.first().map_or(0, IndexRun::len);
        let files = runs.first().map_or(0, |run| run.files().len());
        let added: usize = runs.iter().map(IndexRun::published_heap_bytes).sum();
        // The runs' keys go into each key's filter before `publish_lock` is
        // taken: a compaction's run covers millions of keys, and inserting them
        // under the lock held every other write's publication, and every scan
        // that reconciles under the listing fence, for as long.
        let prefilled: Vec<Prefilled> = self
            .shapes
            .load()
            .iter()
            .zip(&runs)
            .map(|(shape, run)| shape.index.prefill(std::slice::from_ref(run)))
            .collect();
        let mut writes = Vec::new();
        {
            let publishing = self.publish_lock.lock();
            let bytes = self.run_bytes().saturating_add(added);
            drop(held);
            let fits = if replaces {
                self.charge_overlapping(bytes)
            } else {
                self.charge(bytes)
            };
            if !fits {
                drop(publishing);
                self.report_refusal();
                // Paging runs out may make the room.
                self.maybe_merge();
                return false;
            }
            let shapes = self.shapes.load();
            for ((shape, run), prefilled) in shapes.iter().zip(runs).zip(&prefilled) {
                if let Some(live) = live {
                    shape
                        .index
                        .publish_visible_prefilled(vec![run], live, prefilled);
                } else {
                    let run = Arc::new(run);
                    if run.encoding() == shape.index.encoder().word_identity() {
                        writes.push(WriteLookupRun {
                            key: shape.persisted_dir(),
                            run: Arc::clone(&run),
                        });
                    }
                    shape
                        .index
                        .publish_shared_prefilled(vec![run], &[], prefilled);
                }
            }
            // A run over files that already left the set was dropped, as is a
            // run built under a key's previous encoding, so charge what is
            // actually held.
            self.charge_held();
            self.repin();
        }
        self.refusal.reset();
        self.write_failure.reset();
        remember(writes);
        self.report_coverage();
        self.counters
            .builds_published
            .fetch_add(1, Ordering::Relaxed);
        let message = format!(
            "Dataset '{}' (cayenne): indexed {rows} rows in {files} files for its secondary index",
            self.table_name
        );
        if self.published_once.swap(true, Ordering::Relaxed) {
            tracing::trace!(table = %self.table_name, "{message}");
        } else {
            tracing::info!(table = %self.table_name, "{message}");
        }
        self.maybe_merge();
        true
    }

    /// Folds runs together in the background once a key holds more than
    /// [`MERGE_ABOVE_RUNS`], while the runs to fold are within
    /// [`Self::largest_merge`], so a lookup's cost stays bounded as writes
    /// add runs; rewrites alone a run at least a quarter of whose rows are of
    /// retired files, so those rows do not stay in memory until a merge
    /// happens to take their run; and rebuilds a key's filter once it is overfull (a
    /// publish never rebuilds it, so no write waits for that). One at a time,
    /// and each merge or rewrite only within its [`MergeReservation`].
    /// Returns whether it started the work.
    pub(super) fn maybe_merge(self: &Arc<Self>) -> bool {
        let busy = self.shapes.load().iter().any(|shape| {
            self.merge_due(&shape.index)
                || shape.index.filter_overfull()
                || shape.index.rewrite_due()
        }) || self.paging_due();
        if !busy {
            self.merge_wanted.store(0, Ordering::Release);
            return false;
        }
        if self.merging.swap(true, Ordering::AcqRel) {
            return false;
        }
        let Ok(runtime) = tokio::runtime::Handle::try_current() else {
            self.merging.store(false, Ordering::Release);
            return false;
        };
        let state = Arc::clone(self);
        let merging = paging::Merging(Arc::clone(self));
        let tasks = runtime.clone();
        // Merging decodes and re-encodes runs: CPU work for the blocking pool.
        runtime.spawn_blocking(move || {
            let wanted = state.merge_shapes();
            state
                .merge_wanted
                .store(wanted.unwrap_or(0), Ordering::Release);
            if !state.paging_due() {
                drop(merging);
                return;
            }
            tasks.spawn(async move {
                state.page_runs().await;
                drop(merging);
                // Work that came due meanwhile found this running.
                state.maybe_merge();
            });
        });
        true
    }

    /// The most bytes of the run one merge may make: [`MERGE_POOL_DIVISOR`]
    /// of the query memory pool's limit. The runs a key holds therefore
    /// grow with the index's size and not with the number of writes: the
    /// smallest four runs of a tier merge while their run is within the
    /// bound, so all but three of the runs that no longer merge hold more
    /// than a quarter of it, and an index that fills the pool holds about
    /// four times [`MERGE_POOL_DIVISOR`] of them.
    fn largest_merge(&self) -> usize {
        self.account
            .pool_limit()
            .map_or(usize::MAX, |limit| limit / MERGE_POOL_DIVISOR)
    }

    /// Whether `index` holds more runs than [`MERGE_ABOVE_RUNS`] and has
    /// runs to merge that are within [`Self::largest_merge`].
    fn merge_due(&self, index: &TieredIndex) -> bool {
        index.view().runs() > MERGE_ABOVE_RUNS && index.merge_due(self.largest_merge())
    }

    /// The background work of [`Self::maybe_merge`], on the calling thread.
    /// Returns the fewest bytes the pool could not fit, when a key's work
    /// ended on a merge or rewrite the pool had no room for.
    fn merge_shapes(&self) -> Option<usize> {
        let mut wanted: Option<usize> = None;
        // Whether the published view no longer shows the runs and filters as
        // they are. Work that changed nothing publishes nothing: publishing
        // takes the lock writes publish under and makes every scan build its
        // view again.
        let mut changed = false;
        // What the merges made since the view was last published hold of
        // the pool. The published view still pins the runs they replaced,
        // whose bytes the runs' charge still holds, so each merged run's
        // bytes stay reserved beside it until the view is published again.
        let mut unpublished: Vec<LookupIndexReservation> = Vec::new();
        for shape in self.shapes.load_full().iter() {
            changed |= shape.index.rebuild_overfull_filter();
            loop {
                let merge_due = self.merge_due(&shape.index);
                if !merge_due && !shape.index.rewrite_due() {
                    break;
                }
                let mut budget = MergeReservation::new(self);
                // A merge step rewrites a run itself when it makes no
                // merge; with no merge due, only the rewrite is.
                let step = if merge_due {
                    shape.index.merge_step_within(&mut budget)
                } else {
                    shape.index.rewrite_step_within(&mut budget)
                };
                match step {
                    Ok(true) => {
                        changed = true;
                        unpublished.extend(budget.held.take());
                        let bytes: usize =
                            unpublished.iter().map(LookupIndexReservation::bytes).sum();
                        // A rewrite made because the pool had no room for
                        // a merge is published at once: the run it replaced
                        // is only let go then, and what that returns may be
                        // the room the merge needs.
                        if bytes >= MERGE_REPIN_BYTES || budget.refused.is_some() {
                            self.publish_merged(&mut unpublished);
                        }
                    }
                    Ok(false) => {
                        if let Some(bytes) = budget.refused {
                            wanted = Some(wanted.map_or(bytes, |fewest| fewest.min(bytes)));
                        }
                        break;
                    }
                    Err(error) => {
                        tracing::debug!(table = %self.table_name, %error, "Secondary index runs could not be merged or rewritten; lookups probe more runs until a later merge");
                        break;
                    }
                }
            }
        }
        if changed {
            self.publish_merged(&mut unpublished);
        }
        wanted
    }

    /// Starts the background work again when it last ended on a merge or
    /// rewrite the pool had no room for and the pool now has that room.
    /// Returns whether it started it. Called for a table that did not
    /// change, where nothing else would try the merge again; the pool is
    /// asked first because this runs on every scan, and work that would be
    /// refused again is not worth a task.
    fn retry_refused_merge(self: &Arc<Self>) -> bool {
        let wanted = self.merge_wanted.load(Ordering::Acquire);
        if wanted == 0 {
            return false;
        }
        // Taken and returned at once: the merge takes its own.
        if self.account.try_reserve_index_merge(wanted).is_none() {
            return false;
        }
        self.maybe_merge()
    }

    /// Publishes the view over the runs as merges left them, which releases
    /// the runs they replaced, and charges what is then held. `merged` is
    /// what those merges reserved for their runs: it joins the runs' charge
    /// first, without passing through the pool, so the charge already covers
    /// both the merged runs and the ones they replaced and only ever shrinks
    /// here. A merged run can be larger than the runs it replaced (a row's
    /// posting takes more bytes in a run of more files), and a charge that
    /// had to grow at this point could be refused for a run already built.
    fn publish_merged(&self, merged: &mut Vec<LookupIndexReservation>) {
        let _publishing = self.publish_lock.lock();
        {
            let mut charged = self.reservation.lock();
            for held in merged.drain(..) {
                match charged.as_mut() {
                    Some(charge) => {
                        // Both are of this table's account, so nothing is
                        // handed back.
                        if let Err(held) = charge.absorb(held) {
                            drop(held);
                        }
                    }
                    None => *charged = Some(held),
                }
            }
        }
        self.repin();
        self.charge_held();
    }

    /// Retires the files that have left the table's current file set
    /// (compacted away, replaced by a refresh, moved to the cold tier), once
    /// per distinct snapshot and file set. `live` is every warm file of
    /// `snapshot_id` at `file_set`.
    pub(crate) fn reconcile<'a>(
        self: &Arc<Self>,
        snapshot_id: &str,
        file_set: FileSetVersion,
        live: impl Iterator<Item = &'a str>,
    ) {
        {
            let mut reconciled = self.reconciled.lock();
            if reconciled
                .as_ref()
                .is_some_and(|(snapshot, set)| snapshot == snapshot_id && *set == file_set)
            {
                drop(reconciled);
                self.settle_seen(live);
                // Nothing retired, but a merge the pool had no room for may
                // fit now.
                if self.paging_due() {
                    self.maybe_merge();
                } else {
                    self.retry_refused_merge();
                }
                return;
            }
            *reconciled = Some((snapshot_id.to_string(), file_set));
        }
        let live: HashSet<&str> = live.map(file_name).collect();
        *self.live_files.lock() = Some(Arc::new(
            live.iter().map(|&name| name.to_string()).collect(),
        ));
        let persisted = self.persisted_runs.get();
        if let Some(persisted) = persisted {
            persisted.forget_refused_files(|file| live.contains(file));
        }
        let followed =
            persisted.is_some_and(|runs| runs.native_catalog().is_some() && !runs.writes.allows());
        let publishing = self.publish_lock.lock();
        let mut changed = false;
        for shape in self.shapes.load().iter() {
            changed |= if followed {
                shape.index.reconcile_followed(&live)
            } else {
                shape.index.reconcile(&live) > 0
            };
        }
        if changed {
            self.charge_held();
            self.repin();
        }
        drop(publishing);
        self.report_coverage();
        // The runs a rewrite replaced have retired: now an overfull filter
        // is rebuilt over only the keys still live.
        self.maybe_merge();
    }

    /// An observer for one write: it builds a run per key from exactly the
    /// rows written, and [`Self::finish_write`] publishes them when the write
    /// returns. Whether the write `replaces` files decides what happens when
    /// indexing falls behind the write; see [`RunObserver`].
    pub(crate) fn write_observer(self: &Arc<Self>, replaces: bool) -> Arc<RunObserver> {
        self.write_observer_with(replaces, QUEUED_BYTES, None)
    }

    /// [`Self::write_observer`] with a queue of up to `capacity` bytes, whose
    /// thread starts indexing only once `gate` (when given) receives, so a
    /// test can fill the queue.
    fn write_observer_with(
        self: &Arc<Self>,
        replaces: bool,
        capacity: usize,
        gate: Option<std::sync::mpsc::Receiver<()>>,
    ) -> Arc<RunObserver> {
        let shapes = self.shapes.load_full();
        let shared = Arc::new(ObserverShared {
            state: Arc::clone(self),
            builders: Mutex::new(Some(
                shapes.iter().map(|shape| shape.run_builder()).collect(),
            )),
            shapes,
            reservation: Mutex::new(self.build_reservation()),
            failure: Mutex::new(None),
            lock_wait_ns: AtomicU64::new(0),
            encode_ns: AtomicU64::new(0),
            inline_batches: AtomicU64::new(0),
            queued_bytes: AtomicUsize::new(0),
            queue_limit: capacity,
        });
        let (sender, receiver) = std::sync::mpsc::channel::<IndexJob>();
        let (drained_tx, drained_rx) = tokio::sync::oneshot::channel();
        let indexer = Arc::clone(&shared);
        let spawned = std::thread::Builder::new()
            .name("cayenne-index-write".to_string())
            .spawn(move || {
                if let Some(gate) = gate {
                    let _ = gate.recv();
                }
                for job in receiver {
                    indexer.index(&job);
                    indexer.queued_bytes.fetch_sub(job.bytes, Ordering::AcqRel);
                }
                // The observer may be gone already (its write failed).
                let _ = drained_tx.send(());
            });
        let queue = match spawned {
            Ok(_) => Queue::Open(sender),
            // No thread: the writer indexes every batch itself.
            Err(_) => Queue::Inline,
        };
        Arc::new(RunObserver {
            shared,
            replaces,
            queue: Mutex::new(queue),
            drained: Mutex::new(Some(drained_rx)),
        })
    }

    /// Finish a write's runs for publication. Pass its key when its data
    /// commit can carry the runs. An incomplete build leaves its files
    /// uncovered and available for a read-back build.
    pub(crate) async fn finish_write(
        self: &Arc<Self>,
        observer: &RunObserver,
        write_key: Option<&str>,
    ) {
        observer.drain().await;
        let replaces = observer.replaces;
        let persisted_write = self
            .persisted_runs
            .get()
            .filter(|persisted| persisted.native_catalog().is_some())
            .zip(write_key);
        let observer = &*observer.shared;
        let builders = observer.builders.lock().take();
        let failure = observer.failure.lock().take();
        let runs = match (failure, builders) {
            (Some(ObserverFailure::Refused), _) => {
                self.report_refusal();
                Vec::new()
            }
            (Some(ObserverFailure::Failed(cause)), _) => {
                self.write_unindexed(&cause);
                Vec::new()
            }
            (Some(ObserverFailure::Behind), _) => {
                self.counters
                    .builds_unpublished
                    .fetch_add(1, Ordering::Relaxed);
                tracing::debug!(table = %self.table_name, "An append outpaced its secondary index, so its files are read in full until they are indexed in the background");
                Vec::new()
            }
            (None, Some(builders))
                if builders
                    .first()
                    .is_some_and(|builder| !builder.files().is_empty()) =>
            {
                let rows = builders.first().map_or(0, RunBuilder::rows);
                if !replaces && persisted_write.is_none() && rows > DEFER_FINISH_ROWS {
                    self.finish_in_background(builders, observer.reservation.lock().take());
                    return;
                }
                let finishing = Instant::now();
                let finished = finish_runs(builders).await;
                super::table::record_cayenne_write_phase(
                    &self.table_name,
                    "lookup_index",
                    finishing,
                );
                tracing::debug!(
                    table = %self.table_name,
                    rows,
                    encode_ms = observer.encode_ns.load(Ordering::Relaxed) / 1_000_000,
                    lock_wait_ms = observer.lock_wait_ns.load(Ordering::Relaxed) / 1_000_000,
                    inline_batches = observer.inline_batches.load(Ordering::Relaxed),
                    finish_ms = finishing.elapsed().as_millis(),
                    "Built a write's secondary index runs"
                );
                match finished {
                    Ok(runs) => runs,
                    Err(cause) => {
                        self.write_unindexed(&cause);
                        Vec::new()
                    }
                }
            }
            (None, _) => Vec::new(),
        };
        let remembered = |runs: Vec<WriteLookupRun>| {
            if let Some((persisted, write_key)) = persisted_write {
                persisted.in_flight.note_lookup_runs(
                    write_key,
                    WriteLookupRuns {
                        runs,
                        state: Arc::downgrade(self),
                    },
                );
            }
        };
        let held = held_until_published(&runs, observer.reservation.lock().take());
        self.publish_runs(runs, None, replaces, Some(held), remembered);
    }

    /// Keep the working memory reserved through sorting, and the runs through
    /// publication.
    fn finish_in_background(
        self: &Arc<Self>,
        builders: Vec<RunBuilder>,
        reservation: IndexBuildReservation,
    ) {
        let Ok(runtime) = tokio::runtime::Handle::try_current() else {
            return;
        };
        let state = Arc::clone(self);
        let finishing_runs = paging::Finishing::of(self);
        runtime.spawn(async move {
            let _finishing = finishing_runs;
            let rows = builders.first().map_or(0, RunBuilder::rows);
            let finishing = Instant::now();
            match finish_runs(builders).await {
                Ok(runs) => {
                    let held = held_until_published(&runs, reservation);
                    state.publish_runs(runs, None, false, Some(held), |_| {});
                }
                Err(cause) => state.write_unindexed(&cause),
            }
            tracing::debug!(
                table = %state.table_name,
                rows,
                finish_ms = finishing.elapsed().as_millis(),
                "Built a large write's secondary index runs in the background"
            );
        });
    }

    /// Files whose native write already finished and published its observed runs.
    /// Detached run builds have no completed group in the publication ledger.
    pub(crate) fn completed_write_files(
        &self,
        write_key: &str,
        names: &HashSet<&str>,
    ) -> HashSet<String> {
        let Some(persisted) = self
            .persisted_runs
            .get()
            .filter(|runs| runs.native_catalog().is_some())
        else {
            return HashSet::new();
        };
        persisted
            .in_flight
            .lookup_runs(write_key, names)
            .iter()
            .flat_map(|group| group.runs.iter())
            .flat_map(|run| run.run.files().iter())
            .filter(|name| names.contains(name.as_ref()))
            .map(ToString::to_string)
            .collect()
    }

    /// Retires `files`, by name, which a commit has just removed from the
    /// table without changing its snapshot (a compaction committed in place).
    /// A reconcile retires only files it has seen live, so the runs of files
    /// no reconcile has seen yet would otherwise stay until the grace runs
    /// out, which on a table no one scans is never.
    pub(crate) fn retire_files(&self, files: &[&str]) {
        self.uncover_write(files);
    }

    // Release coverage so the ordinary read-back path can rebuild this write.
    pub(crate) fn uncover_write(&self, files: &[&str]) {
        let _publishing = self.publish_lock.lock();
        for shape in self.shapes.load().iter() {
            shape.index.publish(Vec::new(), files);
        }
        self.charge_held();
        self.repin();
    }

    /// Write the observed runs over the files this commit will actually name.
    pub(crate) async fn stage_write_runs(
        &self,
        write_key: &str,
        files: &[(String, u64)],
    ) -> super::Result<Vec<IndexRunRecord>> {
        let Some(persisted) = self
            .persisted_runs
            .get()
            .filter(|p| p.native_catalog().is_some())
        else {
            return Ok(Vec::new());
        };
        let names: HashSet<_> = files.iter().map(|(name, _)| name.as_str()).collect();
        let indexed = persisted.in_flight.lookup_runs(write_key, &names);
        if indexed.is_empty() {
            return Ok(Vec::new());
        }
        let uncover = || {
            let files: Vec<&str> = names.iter().copied().collect();
            self.uncover_write(&files);
        };
        let mut owned = Vec::new();
        let mut records = Vec::new();
        for group in &indexed {
            for WriteLookupRun { key, run } in &group.runs {
                let trim = !run.files().iter().all(|name| names.contains(name.as_ref()));
                let mut scratch = self.build_reservation();
                let run_bytes = run.heap_bytes();
                if !scratch.try_resize(if trim {
                    run_bytes.saturating_mul(4)
                } else {
                    run_bytes.saturating_add(64)
                }) {
                    // The run is still useful to this writer. With no
                    // same-record registration, background sync can save it
                    // after the data commit releases its files.
                    let dropped_runs = indexed.iter().map(|group| group.runs.len()).sum::<usize>();
                    tracing::debug!(
                        table = %self.table_name,
                        dropped_runs,
                        "Memory was refused for {dropped_runs} secondary index runs for dataset '{}', so the writer registers them later",
                        self.table_name
                    );
                    return Ok(Vec::new());
                }
                let keep = trim.then(|| {
                    run.files()
                        .iter()
                        .filter(|name| names.contains(name.as_ref()))
                        .cloned()
                        .collect::<Vec<_>>()
                });
                let original = Arc::downgrade(run);
                let original_name = run_file_name(run);
                let run = Arc::clone(run);
                let encoded =
                    tokio::task::spawn_blocking(move || -> key_index::tiered::Result<_> {
                        let (name, rows, bytes) = if let Some(keep) = keep {
                            let keep = keep.iter().map(AsRef::as_ref).collect();
                            let restricted = run.restrict_to_files(&keep)?;
                            (
                                run_file_name(&restricted),
                                restricted.len(),
                                restricted.to_bytes(),
                            )
                        } else {
                            (run_file_name(&run), run.len(), run.to_bytes())
                        };
                        Ok((name, rows, charge_encoded_run(bytes, scratch)))
                    })
                    .await;
                let (run_name, rows, bytes) = match encoded {
                    Ok(Ok(encoded)) => encoded,
                    Ok(Err(cause)) => {
                        self.write_unindexed(&cause.to_string());
                        uncover();
                        return Ok(Vec::new());
                    }
                    Err(cause) => {
                        self.write_unindexed(&format!("index encoding task failed: {cause}"));
                        uncover();
                        return Ok(Vec::new());
                    }
                };
                let record = IndexRunRecord {
                    table_id: persisted.table_id.clone(),
                    index_key: key.clone(),
                    run_name,
                    row_count: rows as u64,
                    size_bytes: bytes.len() as u64,
                };
                let path = persisted.path(key, &record.run_name);
                persisted.upload_run(&path, bytes).await.map_err(|source| {
                    super::Error::ObjectStore {
                        operation: "write a lookup index run",
                        table: self.table_name.clone(),
                        source,
                    }
                })?;
                if trim {
                    owned.push((
                        (key.clone(), original_name),
                        std::sync::Weak::clone(&original),
                    ));
                }
                owned.push(((key.clone(), record.run_name.clone()), original));
                records.push(record);
            }
        }
        let mut write_runs = persisted.write_runs.lock();
        write_runs.retain(|_, run| run.strong_count() != 0);
        write_runs.extend(owned);
        Ok(records)
    }

    /// Reports a write whose rows could not be indexed: at `warn` once until
    /// runs publish again, then at `debug`.
    fn write_unindexed(&self, cause: &str) {
        self.counters
            .builds_unpublished
            .fetch_add(1, Ordering::Relaxed);
        let message = format!(
            "Dataset '{}' (cayenne): failed to index a write's rows for its secondary index, so lookups read that write's files in full until they are indexed in the background. Cause: {cause}",
            self.table_name
        );
        self.write_failure.report(&self.table_name, &message);
    }

    /// The right to index the table's uncovered files in the background, or
    /// `None` when a build is running or the schedule says not yet.
    pub(crate) fn claim_build(self: &Arc<Self>) -> Option<BuildClaim> {
        let now = Instant::now();
        {
            let mut schedule = self.schedule.lock();
            if !schedule.can_start(now) {
                return None;
            }
            schedule.in_flight = true;
        }
        self.counters.builds_started.fetch_add(1, Ordering::Relaxed);
        Some(BuildClaim {
            state: Arc::clone(self),
            claimed: now,
            started: now,
            settled: false,
        })
    }

    /// Working memory for one build, reserved against the query pool.
    fn build_reservation(&self) -> IndexBuildReservation {
        self.account
            .index_build_reservation(&self.table_name, &self.pool)
    }

    /// The index of the key these filters fully pin, if any. `values_for`
    /// gives a column's equality values: one for `=`, several for `IN`.
    fn matched_shape(
        &self,
        values_for: &dyn Fn(&str) -> Option<Vec<ScalarValue>>,
    ) -> Option<usize> {
        self.specs.iter().position(|spec| {
            spec.columns
                .iter()
                .all(|column| values_for(column).is_some())
        })
    }

    /// The label of key `shape`.
    fn shape_label(&self, shape: usize) -> &str {
        self.specs[shape].label()
    }

    /// The keys `values_for` pins (see [`Self::matched_shape`]), encoded for the
    /// view the scan pinned, or why it cannot be looked up, for `EXPLAIN`.
    ///
    /// `values_for` must only answer for predicates that compare the bare
    /// column with values: see the module's note on column-side casts. The
    /// keys are every combination of the columns' values, all probed in one
    /// batch; more than [`RUNTIME_INDEX_MAX_KEYS`] combinations, or more than
    /// [`RUNTIME_INDEX_MAX_ROWS`] candidates for several keys, decline.
    pub(crate) fn pinned_keys(
        &self,
        index: &LookupIndexView,
        values_for: &dyn Fn(&str) -> Option<Vec<ScalarValue>>,
    ) -> Result<PinnedKeys, Box<LookupIndexExplain>> {
        let Some(shape) = self.matched_shape(values_for) else {
            return Err(Box::new(LookupIndexExplain::scanned(
                None,
                LookupIndexScanReason::NoKeyPinned,
            )));
        };
        let scanned = |reason| {
            let label = Some(self.shape_label(shape).to_string());
            Box::new(LookupIndexExplain::scanned(label, reason))
        };
        // `matched_shape` found every column pinned, so a missing product is
        // one past the bound.
        let keys = key_tuples(&self.specs[shape].columns, values_for)
            .ok_or_else(|| scanned(LookupIndexScanReason::TooManyKeys))?;
        let encoded = index.shapes[shape]
            .encode_keys(&keys)
            .map_err(|_| scanned(LookupIndexScanReason::ValueNotIndexable))?;
        Ok(PinnedKeys { shape, encoded })
    }

    /// Resolves the candidate rows of `keys` in the view the scan pinned, with
    /// the pages loaded for them ([`Self::probe_pages`]). The caller records the
    /// final outcome once [`LookupSelection::restrict`] has seen its files.
    pub(crate) fn probe(
        self: &Arc<Self>,
        index: &Arc<LookupIndexView>,
        keys: &PinnedKeys,
        pages: Option<&ProbePages>,
    ) -> LookupProbe {
        // One key keeps every candidate, as an equality lookup always has;
        // several are bounded like a runtime key set.
        let max_rows = (keys.encoded.len() > 1).then_some(RUNTIME_INDEX_MAX_ROWS);
        let pages = pages.map(ProbePages::pages);
        let Some(hit) = index.probe_keys(keys.shape, &keys.encoded, max_rows, None, pages) else {
            return LookupProbe::Fallback(LookupIndexExplain::scanned(
                Some(self.shape_label(keys.shape).to_string()),
                LookupIndexScanReason::TooManyCandidates,
            ));
        };
        LookupProbe::Selection(LookupSelection {
            state: Arc::clone(self),
            answer: Answer {
                index: Arc::clone(index),
                shape: keys.shape,
                paged: hit.paged,
            },
            shape: hit.shape,
            per_file: hit.per_file,
            rows: hit.rows,
        })
    }

    /// Probes a completed hash-join dynamic filter's `keys` for key `spec` as
    /// one batched lookup, recording exactly one outcome.
    ///
    /// Single-column membership arrives as `column IN (...)`; composite
    /// membership arrives as `struct(columns...) IN (struct literals...)`, so
    /// tuple correlation is preserved without a Cartesian product. `index` is
    /// the view the scan pinned. It answers for the files it covers; files it
    /// does not cover are read as planned, and a build is requested for them.
    fn probe_runtime_filter(
        &self,
        spec: usize,
        index: &Arc<LookupIndexView>,
        scan_files: &[ObjectMeta],
        keys: &[Vec<ScalarValue>],
        pages: Option<&LoadedPages>,
    ) -> RuntimeProbe {
        let label = self.shape_label(spec);
        // The view spans every file of the table; this scan answers only for
        // its own, so only their candidates count, against the row bound too.
        let read: HashSet<&str> = scan_files
            .iter()
            .map(|file| file_name(file.location.as_ref()))
            .collect();
        let mut answer = Answer {
            index: Arc::clone(index),
            shape: spec,
            paged: pages.is_some(),
        };
        let unindexed = read.iter().any(|name| !index.indexes(name));
        if !read.iter().any(|name| answer.covers(name)) {
            self.record_probe(label, Coverage::Unindexed);
            return if unindexed || read.is_empty() {
                RuntimeProbe::IndexUnusable
            } else {
                RuntimeProbe::Declined
            };
        }
        let max_rows = RUNTIME_INDEX_MIN_ROWS
            .max(index.rows / 1_000)
            .min(RUNTIME_INDEX_MAX_ROWS);
        let hit = index.shapes[spec]
            .encode_keys(keys)
            .ok()
            .and_then(|encoded| {
                index.probe_keys(spec, &encoded, Some(max_rows), Some(&read), pages)
            });
        let Some(hit) = hit else {
            self.record_runtime_fallback();
            return RuntimeProbe::Declined;
        };
        // An uncovered file is read in full whatever the covered ones hold, so
        // a probe reads nothing only when every file the scan reads is covered.
        answer.paged = hit.paged;
        let covered = read.iter().filter(|name| answer.covers(name)).count();
        let uncovered = read.len() - covered;
        if hit.rows == 0 && uncovered == 0 {
            // Every file is indexed and none holds a key: nothing is read.
            self.record_probe(&hit.shape, Coverage::Full);
        } else {
            self.record_selection(
                &hit.shape,
                Coverage::of(true, uncovered > 0),
                (hit.per_file.len() + uncovered) as u64,
                hit.rows as u64,
            );
        }
        RuntimeProbe::Selection {
            selection: RuntimeLookupSelection::new(answer, hit.per_file),
            uncovered: unindexed,
        }
    }

    fn record_probe(&self, shape: &str, coverage: Coverage) {
        record_probe_outcome(&self.table_name, &self.counters, shape, coverage);
    }

    /// Records a file-mode lookup once, from the decision its scan reached
    /// over every snapshot it read.
    pub(crate) fn record_lookup(&self, explain: &LookupIndexExplain) {
        let (Some(shape), LookupIndexExplainOutcome::Probed(coverage)) =
            (&explain.shape, explain.outcome)
        else {
            return;
        };
        if coverage == Coverage::Unindexed {
            self.record_probe(shape, coverage);
        } else {
            self.record_selection(
                shape,
                coverage,
                explain.candidate_files.unwrap_or(0) as u64,
                explain.candidate_rows.unwrap_or(0),
            );
        }
    }

    fn record_selection(&self, shape: &str, coverage: Coverage, files: u64, rows: u64) {
        self.counters
            .candidate_files
            .fetch_add(files, Ordering::Relaxed);
        self.counters
            .candidate_rows
            .fetch_add(rows, Ordering::Relaxed);
        self.record_probe(shape, coverage);
    }

    fn record_runtime_fallback(&self) {
        self.counters
            .runtime_fallback
            .fetch_add(1, Ordering::Relaxed);
    }
}

/// Every key tuple the columns' equality values pin: their cartesian
/// product, `None` past [`RUNTIME_INDEX_MAX_KEYS`] tuples.
pub(crate) fn key_tuples(
    columns: &[String],
    values_for: &dyn Fn(&str) -> Option<Vec<ScalarValue>>,
) -> Option<Vec<Vec<ScalarValue>>> {
    let mut tuples: Vec<Vec<ScalarValue>> = vec![Vec::with_capacity(columns.len())];
    for column in columns {
        let values = values_for(column)?;
        if tuples.len().saturating_mul(values.len()) > RUNTIME_INDEX_MAX_KEYS {
            return None;
        }
        tuples = tuples
            .into_iter()
            .flat_map(|tuple| {
                values.iter().map(move |value| {
                    let mut tuple = tuple.clone();
                    tuple.push(value.clone());
                    tuple
                })
            })
            .collect();
    }
    Some(tuples)
}

/// Finishes one run per key. Sorting a large write's keys is CPU work, so it
/// runs on the blocking pool.
async fn finish_runs(builders: Vec<RunBuilder>) -> Result<Vec<IndexRun>, String> {
    tokio::task::spawn_blocking(move || {
        builders
            .into_iter()
            .map(RunBuilder::finish)
            .collect::<Result<Vec<_>, _>>()
            .map_err(|e| e.to_string())
    })
    .await
    .map_err(|e| format!("index build task failed: {e}"))?
}

/// Why a write's runs will not be published.
#[derive(Clone, Debug)]
enum ObserverFailure {
    /// The pool could not fit the runs' working memory.
    Refused,
    /// The rows could not be indexed.
    Failed(String),
    /// An append outpaced its indexing, which dropped the run rather than
    /// hold the write back.
    Behind,
}

/// Bytes of key columns a write may have queued for its indexing thread
/// before it is behind. A write arrives in bursts much faster than its keys
/// encode, so the bound is on memory, not batches: a 1.2M-row append queues
/// about 50 MB.
const QUEUED_BYTES: usize = 256 << 20;

/// One written batch's key columns, as written, for the indexing thread.
struct IndexJob {
    file: String,
    first_row_position: u64,
    /// Per key, its columns before any cast.
    columns: Vec<Vec<ArrayRef>>,
    /// The columns' memory, counted in [`ObserverShared::queued_bytes`].
    bytes: usize,
}

/// Where a write's batches go.
enum Queue {
    /// To the write's indexing thread.
    Open(std::sync::mpsc::Sender<IndexJob>),
    /// Nowhere else: the writer indexes each batch itself.
    Inline,
    /// Nowhere: the write's index is finished.
    Closed,
}

/// Builds one write's runs from the rows as they are written, from the file
/// and file-local position the Vortex sink reports for each batch.
///
/// The writer only queues each batch's key columns (references, not copies)
/// for a thread of the write's own that encodes them, so the write does not
/// wait while its keys are encoded and sorted. When the thread falls so far
/// behind that the queue holds [`QUEUED_BYTES`], the write never waits either:
/// - an additive write (an append) drops its run, and its files are indexed
///   in the background like any uncovered file;
/// - a replacing write (a compaction, an overwrite) indexes that batch
///   itself, so its files are still covered when it becomes visible.
pub(crate) struct RunObserver {
    shared: Arc<ObserverShared>,
    replaces: bool,
    queue: Mutex<Queue>,
    /// Fires once the indexing thread has indexed every queued batch.
    drained: Mutex<Option<tokio::sync::oneshot::Receiver<()>>>,
}

/// What a write's writer and its indexing thread share.
struct ObserverShared {
    state: Arc<LookupIndexState>,
    /// The keys the builders were made for.
    shapes: Shapes,
    /// One builder per key; `None` once taken, or dropped on a failure.
    builders: Mutex<Option<Vec<RunBuilder>>>,
    /// The builders' working memory.
    reservation: Mutex<IndexBuildReservation>,
    /// The first failure. The observer cannot return an error, and a run
    /// missing rows must never be published, so it is recorded and checked
    /// before publication.
    failure: Mutex<Option<ObserverFailure>>,
    /// Nanoseconds spent waiting for `builders`, and encoding keys into them,
    /// summed over every batch: how much the index cost, and how much of that
    /// is contention.
    lock_wait_ns: AtomicU64,
    encode_ns: AtomicU64,
    /// Batches a replacing write indexed itself because the queue was full.
    inline_batches: AtomicU64,
    /// Bytes of key columns queued and not yet indexed, and the most allowed.
    queued_bytes: AtomicUsize,
    queue_limit: usize,
}

impl std::fmt::Debug for RunObserver {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RunObserver")
            .field("table", &self.shared.state.table_name)
            .finish_non_exhaustive()
    }
}

impl RunObserver {
    /// Closes the queue and waits until every queued batch is indexed.
    async fn drain(&self) {
        *self.queue.lock() = Queue::Closed;
        let drained = self.drained.lock().take();
        if let Some(drained) = drained {
            // An error means the thread is gone, having indexed what it had.
            let _ = drained.await;
        }
    }
}

impl ObserverShared {
    fn fail(&self, failure: ObserverFailure) {
        // Free the builders' memory now: nothing will be published.
        *self.builders.lock() = None;
        self.reservation.lock().free();
        let mut slot = self.failure.lock();
        if slot.is_none() {
            *slot = Some(failure);
        }
    }

    /// Adds one batch's keys to the builders.
    fn index(&self, job: &IndexJob) {
        let waiting = Instant::now();
        let mut slot = self.builders.lock();
        let encoding = Instant::now();
        self.lock_wait_ns.fetch_add(
            u64::try_from((encoding - waiting).as_nanos()).unwrap_or(u64::MAX),
            Ordering::Relaxed,
        );
        // Failed already: the rest of the write goes unindexed.
        let Some(builders) = slot.as_mut() else {
            return;
        };
        let indexed = builders
            .iter_mut()
            .zip(self.shapes.iter())
            .zip(&job.columns)
            .try_for_each(|((builder, shape), raw)| {
                let columns = shape.cast_key_columns(raw)?;
                builder
                    .add_batch(&job.file, job.first_row_position, &columns)
                    .map_err(|e| e.to_string())
            });
        // Finishing a run needs about as much again while it sorts.
        let bytes = builders
            .iter()
            .map(RunBuilder::heap_bytes)
            .sum::<usize>()
            .saturating_mul(2);
        drop(slot);
        self.encode_ns.fetch_add(
            u64::try_from(encoding.elapsed().as_nanos()).unwrap_or(u64::MAX),
            Ordering::Relaxed,
        );
        if let Err(cause) = indexed {
            self.fail(ObserverFailure::Failed(cause));
        } else if !self.reservation.lock().try_resize(bytes) {
            self.fail(ObserverFailure::Refused);
        }
    }
}

impl vortex_datafusion::VortexWriteObserver for RunObserver {
    fn file_written(
        &self,
        _file_path: &object_store::path::Path,
        _size: u64,
        _footer: &vortex::file::Footer,
        _partition: Option<&[datafusion::scalar::ScalarValue]>,
        _digest: Option<u128>,
        _e_tag: Option<&str>,
    ) {
    }

    fn batch_written(
        &self,
        file_path: &object_store::path::Path,
        first_row_position: u64,
        batch: &RecordBatch,
    ) {
        let shared = &self.shared;
        let columns: Result<Vec<Vec<ArrayRef>>, String> = shared
            .shapes
            .iter()
            .map(|shape| shape.raw_key_columns(batch))
            .collect();
        let columns = match columns {
            Ok(columns) => columns,
            Err(cause) => {
                shared.fail(ObserverFailure::Failed(cause));
                return;
            }
        };
        let bytes = columns
            .iter()
            .flatten()
            .map(|array: &ArrayRef| array.get_array_memory_size())
            .sum();
        let job = IndexJob {
            file: file_name(file_path.as_ref()).to_string(),
            first_row_position,
            columns,
            bytes,
        };
        let queue = self.queue.lock();
        let job = match &*queue {
            Queue::Open(sender) => {
                let queued = shared.queued_bytes.fetch_add(bytes, Ordering::AcqRel);
                if queued.saturating_add(bytes) <= shared.queue_limit {
                    match sender.send(job) {
                        Ok(()) => return,
                        // The thread is gone: index here.
                        Err(std::sync::mpsc::SendError(job)) => {
                            shared.queued_bytes.fetch_sub(bytes, Ordering::AcqRel);
                            job
                        }
                    }
                } else {
                    shared.queued_bytes.fetch_sub(bytes, Ordering::AcqRel);
                    if !self.replaces {
                        drop(queue);
                        shared.fail(ObserverFailure::Behind);
                        return;
                    }
                    shared.inline_batches.fetch_add(1, Ordering::Relaxed);
                    job
                }
            }
            Queue::Inline => job,
            Queue::Closed => {
                drop(queue);
                // A late batch has nowhere to go, and a run missing it must
                // not be published.
                shared.fail(ObserverFailure::Failed(
                    "a batch was written after the write's index was finished".to_string(),
                ));
                return;
            }
        };
        drop(queue);
        shared.index(&job);
    }
}

/// Large appends that cannot register runs in their data commit defer sorting.
const DEFER_FINISH_ROWS: usize = 1 << 20;

/// Serializes persistence for one durable table location across provider opens.
/// The weak owner fences work queued by providers that have been replaced.
struct PersistenceCoordinator {
    owner: Arc<tokio::sync::Mutex<std::sync::Weak<()>>>,
}

impl PersistenceCoordinator {
    fn for_location(location: String) -> Arc<Self> {
        type Registry = HashMap<String, std::sync::Weak<PersistenceCoordinator>>;
        static REGISTRY: std::sync::OnceLock<Mutex<Registry>> = std::sync::OnceLock::new();
        let mut registry = REGISTRY.get_or_init(Mutex::default).lock();
        registry.retain(|_, coordinator| coordinator.strong_count() > 0);
        if let Some(coordinator) = registry.get(&location).and_then(std::sync::Weak::upgrade) {
            return coordinator;
        }
        let coordinator = Arc::new(Self {
            owner: Arc::new(tokio::sync::Mutex::new(std::sync::Weak::new())),
        });
        registry.insert(location, Arc::downgrade(&coordinator));
        coordinator
    }
}

#[derive(Debug)]
pub(crate) struct WriteLookupRuns {
    pub(crate) runs: Vec<WriteLookupRun>,
    state: std::sync::Weak<LookupIndexState>,
}

impl Drop for WriteLookupRuns {
    fn drop(&mut self) {
        // A sync may have deferred a merge while the writer held its files.
        // Schedule from a fresh view after the file-ledger lock is released.
        if let Some(state) = self.state.upgrade()
            && let Ok(runtime) = tokio::runtime::Handle::try_current()
        {
            runtime.spawn(async move {
                state.schedule_persistence();
            });
        }
    }
}

#[derive(Debug)]
pub(crate) struct WriteLookupRun {
    key: String,
    pub(crate) run: Arc<IndexRun>,
}

/// Keeps the table's persisted runs exactly as [`LookupIndexState::persist_for_snapshot`]
/// left them until dropped: no run is written, registered, or deleted meanwhile.
pub(crate) struct PersistedRunsHold {
    _owner: tokio::sync::OwnedMutexGuard<std::sync::Weak<()>>,
}

/// Every key's runs, persisted one file per run under the table's
/// `_lookup_index` directory, which snapshot cleanup never sweeps.
///
/// A persisted run is named after the run's content, so persisting is a stateless
/// sync of the directory against the live runs: write the missing, delete the
/// rest. It holds file names only, which the module's note on file names makes
/// safe to trust: at load a run covers only the files still live.
pub(crate) struct PersistedRuns {
    table_name: String,
    store: Arc<dyn ObjectStore>,
    /// Records which runs are persisted. A run is registered only once its
    /// file is written, and unregistered before its file is deleted, so every
    /// registered run has a complete file.
    catalog: Arc<dyn MetadataCatalog>,
    table_id: String,
    writes: DataWriteGate,
    paging: Option<IndexPaging>,
    admission: Option<Arc<super::hand_over::WriteAdmission>>,
    /// The directory every key's run directory sits in.
    root: object_store::path::Path,
    /// The same directory on the local disk, when that is where it is.
    local_root: Option<std::path::PathBuf>,
    /// Per key, the name of the directory its runs persist in.
    keys: Vec<String>,
    /// Whether the persisted runs have been loaded. Until then a sync would
    /// delete them.
    loaded: AtomicBool,
    /// The latest views to sync, each with its key's directory, taken by the
    /// running sync.
    pending: Mutex<Option<Vec<(String, IndexView)>>>,
    /// Whether a sync is running.
    syncing: AtomicBool,
    coordinator: Arc<PersistenceCoordinator>,
    owner: Arc<()>,
    /// The files this process's writes have uploaded and no commit names yet:
    /// a run over one is not over a gone file, since its commit may still
    /// name it.
    in_flight: Arc<super::uncommitted_files::UncommittedFiles>,
    /// In the object-native location: the data files covered by known runs,
    /// by `(key, run name)`. Lock before `kept` when holding both.
    covering: Mutex<HashMap<RunId, CoveredFiles>>,
    /// Runs handled by a data commit. A runtime build may later reuse a name.
    write_runs: Mutex<HashMap<RunId, std::sync::Weak<IndexRun>>>,
    skipped: Mutex<HashMap<RunId, CoveredFiles>>,
    /// Runs that memory was refused to when the table opened.
    refused: Mutex<HashMap<RunId, CoveredFiles>>,
    /// Paged runs a replica found unreadable, left alone for as long as they
    /// are registered.
    damaged: Mutex<HashSet<RunId>>,
    /// In the object-native location: run files kept unregistered because all
    /// the data files they cover can still be read, so the same run may be
    /// built again and register the same file. Each sync retires those whose
    /// files have gone since.
    kept: Mutex<HashSet<(String, String)>>,
}

/// A persisted run, by its key's directory and its name.
pub(crate) type RunId = (String, String);

/// The names of the data files a persisted run covers, shared between the
/// maps that track it.
type CoveredFiles = Arc<[String]>;

/// The table a [`PersistedRuns`] persists for: its metastore, id, and the
/// files its writes hold uncommitted.
pub(crate) struct PersistedTable {
    pub(crate) catalog: Arc<dyn MetadataCatalog>,
    pub(crate) table_id: String,
    pub(crate) in_flight: Arc<super::uncommitted_files::UncommittedFiles>,
    pub(crate) writes: DataWriteGate,
    /// Whether and when runs are paged out.
    pub(crate) paging: Option<IndexPaging>,
    /// Refuses this provider's changes once another replaced it.
    pub(crate) admission: Option<Arc<super::hand_over::WriteAdmission>>,
}

/// Field order keeps decoded runs and prepared filters charged until freed.
pub(crate) struct PreparedFollowedRuns {
    keys: Vec<String>,
    live: Arc<HashSet<String>>,
    runs: Vec<Option<PreparedFollowed>>,
    paged: Vec<Vec<PagedRun>>,
    reservation: Option<LookupIndexReservation>,
}

/// The registered runs of a head a replica follows: all of them, and those it
/// is to load.
#[derive(Default)]
pub(crate) struct FollowedRuns {
    pub(crate) load: Vec<IndexRunRecord>,
    registered: HashSet<RunId>,
}

pub(crate) fn registered_ids(registered: &[IndexRunRecord]) -> HashSet<RunId> {
    let ids = registered.iter();
    ids.map(|run| (run.index_key.clone(), run.run_name.clone()))
        .collect()
}

/// What a replica that loads runs for another version of its table holds.
struct Followed<'a> {
    view: &'a LookupIndexView,
    /// The files of the version followed.
    live: &'a HashSet<String>,
    /// Per key, [`LookupIndexView::paged_files`].
    paged: Vec<HashSet<Arc<str>>>,
}

struct LoadedRuns {
    runs: Vec<Vec<IndexRun>>,
    paged: Vec<Vec<PagedRun>>,
    bytes: u64,
    reservation: Option<LookupIndexReservation>,
    refused: bool,
}

/// Shared by the runs in a follow attempt. A slow transfer can continue
/// while it receives bytes or decodes runs.
#[derive(Clone)]
struct RunLoadProgress(Arc<Mutex<tokio::time::Instant>>);

impl RunLoadProgress {
    fn new() -> Self {
        Self(Arc::new(Mutex::new(tokio::time::Instant::now())))
    }

    fn record(&self) {
        *self.0.lock() = tokio::time::Instant::now();
    }

    fn received(&self, bytes: &[u8]) {
        if !bytes.is_empty() {
            self.record();
        }
    }

    async fn until_stalled<T>(
        &self,
        read: impl Future<Output = Result<T, PersistedReadError>>,
    ) -> Result<T, PersistedReadError> {
        tokio::pin!(read);
        loop {
            let deadline = *self.0.lock() + crate::metastore_layout::HEAD_CONFIRM_DEADLINE;
            if deadline <= tokio::time::Instant::now() {
                return Err(PersistedReadError::Interrupted {
                    message: "no download or decode progress before the deadline".to_string(),
                });
            }
            if let Ok(result) = tokio::time::timeout_at(deadline, read.as_mut()).await {
                return result;
            }
        }
    }
}

#[derive(Debug, snafu::Snafu)]
pub(crate) enum PersistedReadError {
    #[snafu(display("The query memory pool refused persisted secondary index runs"))]
    BudgetRefused,
    #[snafu(display("Persisted index loading stopped: {message}"))]
    Interrupted { message: String },
    #[snafu(display("{message}"))]
    Unreadable { message: String },
    #[snafu(display("Failed to read a persisted index run: {source}"))]
    Transport { source: object_store::Error },
}

impl PersistedReadError {
    fn store(source: object_store::Error) -> Self {
        if matches!(source, object_store::Error::NotFound { .. }) {
            Self::unreadable(source.to_string())
        } else {
            Self::Transport { source }
        }
    }

    fn unreadable(message: impl Into<String>) -> Self {
        Self::Unreadable {
            message: message.into(),
        }
    }
}

impl PersistedRuns {
    fn new(
        table_name: String,
        store: Arc<dyn ObjectStore>,
        table: PersistedTable,
        root: object_store::path::Path,
        location: &str,
        keys: Vec<String>,
        ownership: (Arc<PersistenceCoordinator>, Arc<()>),
    ) -> Self {
        let PersistedTable {
            catalog,
            table_id,
            in_flight,
            writes,
            paging,
            admission,
        } = table;
        Self {
            in_flight,
            coordinator: ownership.0,
            owner: ownership.1,
            table_name,
            store,
            catalog,
            table_id,
            writes,
            paging,
            admission,
            root,
            local_root: (url::Url::parse(location).ok())
                .filter(|location| location.scheme() == "file")
                .and_then(|location| location.to_file_path().ok()),
            keys,
            loaded: AtomicBool::new(false),
            pending: Mutex::new(None),
            syncing: AtomicBool::new(false),
            covering: Mutex::new(HashMap::new()),
            write_runs: Mutex::new(HashMap::new()),
            skipped: Mutex::new(HashMap::new()),
            refused: Mutex::new(HashMap::new()),
            damaged: Mutex::new(HashSet::new()),
            kept: Mutex::new(HashSet::new()),
        }
    }

    /// Removes every registered and orphan run when the table has no file-backed indexes.
    /// Loading with no configured keys applies the same cleanup as removing
    /// individual keys, without reading any run into memory.
    pub(crate) async fn remove_all(
        table_name: String,
        store: Arc<dyn ObjectStore>,
        table: PersistedTable,
        root: object_store::path::Path,
        location: String,
    ) {
        let coordinator = PersistenceCoordinator::for_location(location.clone());
        let mut generation = Arc::clone(&coordinator.owner).lock_owned().await;
        if !table.writes.allows() {
            return;
        }
        let owner = Arc::new(());
        *generation = Arc::downgrade(&owner);
        let runs = Self::new(
            table_name.clone(),
            store,
            table,
            root,
            &location,
            Vec::new(),
            (coordinator, owner),
        );
        let result = tokio::spawn(async move {
            let _generation = generation;
            if let Err(error) = runs.load(None).await {
                tracing::debug!(table = %runs.table_name, %error, "Persisted secondary index runs of removed indexes were not deleted; the next open retries");
            }
        }.instrument(tracing::Span::current()).with_current_subscriber()).await;
        if let Err(error) = result {
            tracing::debug!(table = %table_name, %error, "Persisted secondary index removal did not complete");
        }
    }

    /// Stops replaced providers from persisting when persistence is disabled.
    pub(crate) async fn fence(location: String) {
        let coordinator = PersistenceCoordinator::for_location(location);
        *coordinator.owner.lock().await = std::sync::Weak::new();
    }

    /// Persists `views`' runs in the background, coalescing with any sync
    /// already running.
    fn schedule(self: &Arc<Self>, views: Vec<(String, IndexView)>) {
        if !self.writes.allows()
            || !self.loaded.load(Ordering::Acquire)
            || !distinct_dirs(views.iter().map(|(dir, _)| dir.as_str()))
        {
            return;
        }
        *self.pending.lock() = Some(views);
        if self.syncing.swap(true, Ordering::AcqRel) {
            return;
        }
        let Ok(runtime) = tokio::runtime::Handle::try_current() else {
            self.syncing.store(false, Ordering::Release);
            return;
        };
        let persisted_runs = Arc::clone(self);
        runtime.spawn(async move { persisted_runs.sync().await });
    }

    async fn sync(&self) {
        loop {
            let generation = self.coordinator.owner.lock().await;
            if !std::sync::Weak::ptr_eq(&generation, &Arc::downgrade(&self.owner)) {
                self.pending.lock().take();
                self.syncing.store(false, Ordering::Release);
                return;
            }
            let views = self.pending.lock().take();
            let Some(views) = views else {
                self.syncing.store(false, Ordering::Release);
                // Views scheduled after the take above found a sync running.
                if self.pending.lock().is_some() && !self.syncing.swap(true, Ordering::AcqRel) {
                    continue;
                }
                return;
            };
            if let Err(error) = self.sync_views(&views).await {
                tracing::debug!(table = %self.table_name, %error, "Persisted secondary index runs were not synced; the next change retries");
            }
        }
    }

    /// Syncs the views `views` returns, taken once no other sync is running, and
    /// holds off every later sync until the returned hold drops.
    async fn flush(
        &self,
        views: impl FnOnce() -> Vec<(String, IndexView)>,
    ) -> Result<PersistedRunsHold, String> {
        if !self.loaded.load(Ordering::Acquire) {
            return Err("the persisted runs have not been loaded".to_string());
        }
        let generation = Arc::clone(&self.coordinator.owner).lock_owned().await;
        if !std::sync::Weak::ptr_eq(&generation, &Arc::downgrade(&self.owner)) {
            return Err("a newer instance of the table persists its runs".to_string());
        }
        let queued = self.pending.lock().take();
        let views = views();
        let result = if distinct_dirs(views.iter().map(|(dir, _)| dir.as_str())) {
            self.sync_views(&views).await
        } else {
            Err("two keys share a run directory".to_string())
        };
        if let Err(error) = result {
            if let Some(queued) = queued {
                self.pending.lock().get_or_insert(queued);
            }
            return Err(error);
        }
        Ok(PersistedRunsHold { _owner: generation })
    }

    fn path(&self, key: &str, run_name: &str) -> object_store::path::Path {
        self.root.clone().join(key).join(run_name)
    }

    async fn upload_run(
        &self,
        path: &object_store::path::Path,
        bytes: Bytes,
    ) -> object_store::Result<()> {
        let part_bytes = RUN_PART_BYTES;
        if bytes.len() <= part_bytes {
            self.store.put(path, bytes.into()).await?;
            return Ok(());
        }

        // S3 allows at most 10,000 parts. Slicing Bytes keeps the original
        // allocation (and its reservation) shared with every in-flight part.
        let part_bytes = part_bytes.max(bytes.len().div_ceil(10_000));
        let upload = self.store.put_multipart(path).await?;
        let mut upload = WriteMultipart::new_with_chunk_size(upload, part_bytes);
        for start in (0..bytes.len()).step_by(part_bytes) {
            if let Err(error) = upload.wait_for_capacity(PARALLEL_RUN_RANGES).await {
                let _ = upload.abort().await;
                return Err(error);
            }
            upload.put(bytes.slice(start..bytes.len().min(start.saturating_add(part_bytes))));
        }
        upload.finish().await?;
        Ok(())
    }

    async fn sync_views(&self, views: &[(String, IndexView)]) -> Result<(), String> {
        if !self.writes.allows() {
            return Ok(());
        }
        // Capture the writer's intent before reading committed registrations.
        // A run over a held file can still be part of a data commit in flight.
        let held = self.native_catalog().map(|_| self.in_flight.held_keys());
        // A queued view can outlive the write that produced it. Only committed
        // files qualify for background uploads; write-owned runs are staged by
        // their transaction. Registration still rechecks coverage after upload.
        let committed = if let Some(native) = self.native_catalog() {
            let Some(files) = native
                .committed_lookup_files(&self.table_id)
                .await
                .map_err(|e| format!("read committed lookup files: {e}"))?
            else {
                return Err("the metastore log is stopped until its reopen".to_string());
            };
            Some(files)
        } else {
            None
        };
        let registered = self
            .catalog
            .list_index_runs(&self.table_id)
            .await
            .map_err(|e| format!("list persisted runs: {e}"))?;
        let mut waiting_files: HashMap<&str, HashSet<String>> = HashMap::new();
        let mut registered_files: HashMap<&str, HashSet<String>> = HashMap::new();
        let mut existing: HashSet<(String, String)> = registered
            .into_iter()
            .filter(|record| !crate::full_text_index::owns_index_key(&record.index_key))
            .map(|record| (record.index_key, record.run_name))
            .collect();
        for (key, view) in views {
            let paged = paging::paged_dir(key);
            for run in view.paged_runs() {
                let Some(file) = PagedRunFile::of(run) else {
                    continue;
                };
                let id = (paged.clone(), file.name().to_string());
                existing.remove(&id);
                if held.is_some() {
                    let files: Vec<String> = run.files().iter().map(ToString::to_string).collect();
                    let registered = registered_files.entry(key).or_default();
                    registered.extend(files.iter().cloned());
                    self.covering.lock().insert(id, files.into());
                }
            }
            for run in view.run_list() {
                let name = run_file_name(&run);
                let files: Vec<String> = run.files().iter().map(ToString::to_string).collect();
                let id = (key.clone(), name.clone());
                if existing.remove(&id) {
                    // Registered, so no longer kept: an earlier registration
                    // whose outcome was unknown may have committed.
                    if held.is_some() {
                        registered_files
                            .entry(key)
                            .or_default()
                            .extend(files.iter().cloned());
                    }
                    self.covering.lock().insert(id.clone(), files.into());
                    self.kept.lock().remove(&id);
                    continue;
                }
                if held
                    .as_ref()
                    .is_some_and(|held| files.iter().any(|file| held.contains(file)))
                {
                    waiting_files.entry(key).or_default().extend(files);
                    continue;
                }
                if self
                    .write_runs
                    .lock()
                    .get(&id)
                    .and_then(std::sync::Weak::upgrade)
                    .is_some_and(|write| Arc::ptr_eq(&run, &write))
                {
                    continue;
                }
                let row_count = run.len() as u64;
                if committed
                    .as_ref()
                    .is_some_and(|committed| !files.iter().all(|file| committed.contains(file)))
                {
                    continue;
                }
                let bytes = tokio::task::spawn_blocking(move || run.to_bytes())
                    .await
                    .map_err(|e| format!("encode persisted run: {e}"))?;
                let record = IndexRunRecord {
                    table_id: self.table_id.clone(),
                    index_key: key.clone(),
                    run_name: name.clone(),
                    row_count,
                    size_bytes: bytes.len() as u64,
                };
                let path = self.path(key, &name);
                if !self.writes.allows() {
                    return Ok(());
                }
                self.upload_run(&path, bytes.into())
                    .await
                    .map_err(|e| format!("write {path}: {e}"))?;
                if !self.writes.allows() {
                    return Ok(());
                }
                // In the object-native location a run is registered only while
                // every data file it covers can still be read and its file is
                // not retired: its name then cannot be one a delete in flight
                // removes. A run refused here keeps its file unregistered.
                let registered = if let Some(native) = self.native_catalog() {
                    let Ok(_change) = self.enter_change() else {
                        return Ok(());
                    };
                    native
                        .register_index_run_covering(
                            &record,
                            &files,
                            &Self::retired_key(key, &name),
                            &self.in_flight.held_keys(),
                        )
                        .await
                        .map_err(|e| format!("register {path}: {e}"))?
                } else {
                    self.catalog
                        .register_index_run(&record)
                        .await
                        .map_err(|e| format!("register {path}: {e}"))?;
                    true
                };
                if held.is_some() {
                    if registered {
                        registered_files
                            .entry(key)
                            .or_default()
                            .extend(files.iter().cloned());
                    }
                    self.covering.lock().insert(id.clone(), files.into());
                    if registered {
                        self.kept.lock().remove(&id);
                    } else {
                        self.kept.lock().insert(id);
                    }
                }
            }
        }
        // What is left is registered but no longer wanted: runs merged or
        // retired since, and runs of a key the table no longer has.
        for id in existing {
            let refused = self.refused.lock().get(&id).cloned();
            if let Some(files) = refused {
                let dir = paging::resident_dir(&id.0);
                let covered = |file: &String| {
                    views.iter().any(|(key, view)| {
                        key == dir && (view.covers(file) || view.covers_paged(file))
                    })
                };
                if !files.iter().all(covered) {
                    continue;
                }
                self.refused.lock().remove(&id);
            }
            // Deduplication can trim a run to the files the write kept.
            // Keep that registration while the local view still uses its source.
            let source = self
                .write_runs
                .lock()
                .get(&id)
                .and_then(std::sync::Weak::upgrade);
            if held.is_some() {
                let (key, _) = &id;
                let resident = paging::resident_dir(key);
                let waiting = waiting_files.get(resident);
                // Newer commits may already appear in `existing`. Only retire a
                // run from a stale view if this sync has registered coverage for
                // every one of its files.
                let pending = self.pending.lock().is_some();
                if pending || waiting.is_some() {
                    let known = self.covering.lock().get(&id).cloned();
                    // A run a data commit registered may have merged out
                    // before sync ever saw it. Read its file list only after
                    // observing the registration, so aborted writes add no
                    // entries to the coverage map.
                    let files = if let Some(files) = known {
                        files
                    } else {
                        let Some(files) = self.describe(&self.path(key, &id.1), &id.1).await else {
                            continue;
                        };
                        let files = CoveredFiles::from(files);
                        self.covering.lock().insert(id.clone(), Arc::clone(&files));
                        files
                    };
                    if waiting
                        .is_some_and(|waiting| files.iter().any(|file| waiting.contains(file)))
                        || (pending
                            && !registered_files.get(resident).is_some_and(|registered| {
                                files.iter().all(|file| registered.contains(file))
                            }))
                    {
                        continue;
                    }
                }
            }
            let (key, name) = id;
            if source.is_some_and(|source| {
                views.iter().any(|(dir, view)| {
                    dir == &key && view.run_list().iter().any(|run| Arc::ptr_eq(run, &source))
                })
            }) {
                continue;
            }
            self.remove(&key, &name).await?;
        }
        self.retire_kept().await
    }

    /// Removes a run that is no longer wanted.
    ///
    /// In the object-native location its file is deleted only once one of the
    /// data files it covers is gone: no run over them can be built again, so
    /// the name cannot be registered again and a delete of it, however late it
    /// lands, removes nothing a registered run names. The run is unregistered
    /// and its file retired in one commit, and the retirement sweep deletes it.
    /// While all its data files can still be read, it is unregistered and its
    /// file kept: the same run, built again, registers that file. A paged run,
    /// whose name is unique, is retired at once. A run whose file cannot be
    /// described is unregistered and its file left.
    ///
    /// Elsewhere it is unregistered, then its file deleted; an orphan left by a
    /// failed deletion is eligible for cleanup during a successful open.
    async fn remove(&self, key: &str, name: &str) -> Result<(), String> {
        if !self.writes.allows() {
            return Ok(());
        }
        let path = self.path(key, name);
        let Some(native) = self.native_catalog() else {
            self.catalog
                .remove_index_run(&self.table_id, key, name)
                .await
                .map_err(|e| format!("unregister {path}: {e}"))?;
            PagedRunFile::delete(&self.store, &path).await;
            return Ok(());
        };
        let id = (key.to_string(), name.to_string());
        let known = self.covering.lock().get(&id).cloned();
        let files: Option<Arc<[String]>> = match known {
            Some(files) => Some(files),
            None if crate::metastore::object_native::is_paged_run(name) => Some(Arc::from([])),
            None => self.describe(&path, name).await.map(Into::into),
        };
        if !self.writes.allows() {
            return Ok(());
        }
        let Ok(change) = self.enter_change() else {
            return Ok(());
        };
        if let Some(files) = &files
            && native
                .retire_index_run(
                    &self.table_id,
                    key,
                    name,
                    files,
                    &Self::retired_key(key, name),
                    &self.in_flight.held_keys(),
                )
                .await
                .map_err(|e| format!("retire {path}: {e}"))?
        {
            self.covering.lock().remove(&id);
            self.kept.lock().remove(&id);
            return Ok(());
        }
        // The catalog fences the change below itself.
        drop(change);
        if !self.writes.allows() {
            return Ok(());
        }
        self.catalog
            .remove_index_run(&self.table_id, key, name)
            .await
            .map_err(|e| format!("unregister {path}: {e}"))?;
        if let Some(files) = files {
            self.covering.lock().insert(id.clone(), files);
            self.kept.lock().insert(id);
        }
        Ok(())
    }

    /// Retires the kept run files one of whose data files has gone since, in
    /// one commit that judges once which data files are gone.
    async fn retire_kept(&self) -> Result<(), String> {
        if !self.writes.allows() {
            return Ok(());
        }
        let Some(native) = self.native_catalog() else {
            return Ok(());
        };
        let kept: Vec<(RunId, CoveredFiles)> = {
            let covering = self.covering.lock();
            let kept = self.kept.lock();
            kept.iter()
                .filter_map(|id| {
                    covering
                        .get(id)
                        .map(|files| (id.clone(), Arc::clone(files)))
                })
                .collect()
        };
        if kept.is_empty() {
            return Ok(());
        }
        let run_keys: Vec<String> = kept
            .iter()
            .map(|((key, name), _)| Self::retired_key(key, name))
            .collect();
        let runs: Vec<crate::metastore::object_native::IndexRunFile<'_>> = kept
            .iter()
            .zip(&run_keys)
            .map(
                |(((key, name), files), run_key)| crate::metastore::object_native::IndexRunFile {
                    index_key: key,
                    run_name: name,
                    files,
                    run_key,
                    // Unregistered when it was kept, so its size is not known.
                    size: 0,
                    rule: crate::metastore::object_native::RetireIndexRun::of_unregistered(name),
                },
            )
            .collect();
        let Ok(_change) = self.enter_change() else {
            return Ok(());
        };
        let retired = native
            .retire_index_runs(&self.table_id, &runs, &self.in_flight.held_keys())
            .await
            .map_err(|e| format!("retire {} kept run files: {e}", runs.len()))?;
        drop(runs);
        let mut covering = self.covering.lock();
        let mut kept_ids = self.kept.lock();
        for ((id, _), retired) in kept.into_iter().zip(retired) {
            if retired {
                covering.remove(&id);
                kept_ids.remove(&id);
            }
        }
        Ok(())
    }

    /// The data files the run file at `path` covers ([`describe_run_file`]).
    async fn describe(&self, path: &object_store::path::Path, name: &str) -> Option<Vec<String>> {
        describe_run_file(self.store.as_ref(), path, name)
            .await
            .ok()
            .flatten()
    }

    /// Every key's persisted runs. A registered run whose file is missing or
    /// invalid is removed ([`Self::remove`]), and so is a file no run is registered
    /// for, left by a write that stopped before registering it
    /// ([`Self::delete_unregistered`]); in the object-native location either
    /// keeps its file while every data file it covers can still be read. An error
    /// when the registered runs cannot be listed: nothing is loaded, and
    /// nothing may be synced, since every run would then look unwanted.
    async fn load(
        &self,
        account: Option<&Arc<CayenneMemoryAccount>>,
    ) -> Result<LoadedRuns, PersistedReadError> {
        let registered = self
            .catalog
            .list_index_runs(&self.table_id)
            .await
            .map_err(|e| PersistedReadError::unreadable(format!("list persisted runs: {e}")))?;
        self.load_registered(&self.keys, registered, account, &HashSet::new(), None)
            .await
    }

    fn prune_followed_runs(&self, registered: &[IndexRunRecord]) {
        let registered: HashSet<_> = registered
            .iter()
            .map(|run| (&run.index_key, &run.run_name))
            .collect();
        self.skipped
            .lock()
            .retain(|(key, name), _| registered.contains(&(key, name)));
        self.damaged
            .lock()
            .retain(|(key, name)| registered.contains(&(key, name)));
    }

    /// Keeps a run that memory was refused to registered, for the next open to
    /// load, until other runs cover its files.
    async fn keep_refused(&self, key: &str, name: &str, path: &object_store::path::Path) {
        if let Some(files) = self.describe(path, name).await {
            let id = (key.to_string(), name.to_string());
            self.refused.lock().insert(id, files.into());
        }
    }

    async fn load_registered(
        &self,
        keys: &[String],
        mut registered: Vec<IndexRunRecord>,
        account: Option<&Arc<CayenneMemoryAccount>>,
        held: &HashSet<RunId>,
        replica: Option<&Followed<'_>>,
    ) -> Result<LoadedRuns, PersistedReadError> {
        let mut loaded = LoadedRuns {
            runs: keys.iter().map(|_| Vec::new()).collect(),
            paged: keys.iter().map(|_| Vec::new()).collect(),
            bytes: 0,
            reservation: account.and_then(|account| account.try_reserve_lookup_index(0)),
            refused: false,
        };
        let mut kept = HashSet::new();
        if let Some(account) = account
            && self.reads_paged()
        {
            let of = (keys, replica);
            self.load_paged(of, &mut registered, account, &mut loaded, &mut kept)
                .await?;
        }
        let newly_paged: Vec<HashSet<Arc<str>>> = (loaded.paged.iter())
            .map(|runs| {
                let files = runs.iter().flat_map(|run| run.files().iter().cloned());
                files.collect()
            })
            .collect();
        let mut reads = Vec::new();
        let progress = replica.map(|_| RunLoadProgress::new());
        let read = |slot, path, record| {
            let progress = progress.as_ref();
            let newly_paged = &newly_paged;
            async move {
                let account = account.ok_or(PersistedReadError::BudgetRefused)?;
                let replica = replica.map(|followed| (followed, &newly_paged[slot]));
                let read = self.read_registered(slot, path, record, account, replica, progress);
                if let Some(progress) = progress {
                    progress.until_stalled(read).await
                } else {
                    read.await
                }
            }
        };
        for record in registered {
            if crate::full_text_index::owns_index_key(&record.index_key) {
                continue;
            }
            let path = self.path(&record.index_key, &record.run_name);
            let Some(slot) = keys.iter().position(|key| *key == record.index_key) else {
                if replica.is_none()
                    && self.writes.allows()
                    && let Err(error) = self.remove(&record.index_key, &record.run_name).await
                {
                    tracing::debug!(table = %self.table_name, run_file = %path, %error, "A persisted secondary index run of a removed index was not deleted; the next sync retries");
                    kept.insert(path);
                }
                continue;
            };
            let id = (record.index_key.clone(), record.run_name.clone());
            if held.contains(&id) {
                kept.insert(path);
                continue;
            }
            reads.push((slot, path, record));
        }
        if !reads.is_empty() {
            // Finish a wave before retrying refused reservations, so its other
            // reads have released their transient buffers and decode scratch.
            for wave in reads.chunks(PARALLEL_RUN_READS) {
                let mut pending = Vec::with_capacity(wave.len());
                for (slot, path, record) in wave {
                    pending.push(read(*slot, path, record));
                }
                let results = futures::future::join_all(pending).await;
                for ((slot, path, record), result) in wave.iter().zip(results) {
                    let result = if matches!(result, Err(PersistedReadError::BudgetRefused)) {
                        read(*slot, path, record).await
                    } else {
                        result
                    };
                    let result = result.and_then(|run| {
                        if let Some((run, size_bytes, reservation)) = run {
                            if let Some(held) = loaded.reservation.as_mut() {
                                held.absorb(reservation)
                                    .map_err(|_| PersistedReadError::BudgetRefused)?;
                            } else {
                                loaded.reservation = Some(reservation);
                            }
                            return Ok(Some((run, size_bytes)));
                        }
                        Ok(None)
                    });
                    match result {
                        Ok(Some((run, size_bytes))) => {
                            kept.insert(path.clone());
                            if self.native_catalog().is_some() && self.writes.allows() {
                                self.covering.lock().insert(
                                    (record.index_key.clone(), record.run_name.clone()),
                                    run.files().iter().map(ToString::to_string).collect(),
                                );
                            }
                            loaded.bytes = loaded.bytes.saturating_add(size_bytes);
                            loaded.runs[*slot].push(run);
                        }
                        Ok(None) => {}
                        // Paging out the others makes room to index its files again.
                        Err(PersistedReadError::BudgetRefused)
                            if self.paging.is_some()
                                && replica.is_none()
                                && self.writes.allows() =>
                        {
                            loaded.refused = true;
                            self.keep_refused(&record.index_key, &record.run_name, path)
                                .await;
                            kept.insert(path.clone());
                        }
                        Err(
                            error @ (PersistedReadError::BudgetRefused
                            | PersistedReadError::Interrupted { .. }),
                        ) if replica.is_none() => return Err(error),
                        Err(error @ PersistedReadError::Transport { .. })
                            if replica.is_none() && self.writes.allows() =>
                        {
                            return Err(error);
                        }
                        Err(error @ PersistedReadError::Unreadable { .. })
                            if replica.is_none() && self.writes.allows() =>
                        {
                            tracing::debug!(table = %self.table_name, run_file = %path, %error, "Deleting a persisted secondary index run that cannot be read; its files are indexed again");
                            if let Err(error) =
                                self.remove(&record.index_key, &record.run_name).await
                            {
                                tracing::debug!(table = %self.table_name, run_file = %path, %error, "An unreadable persisted secondary index run was not deleted; the next sync retries");
                                kept.insert(path.clone());
                            }
                        }
                        Err(error) => {
                            loaded.refused |= matches!(error, PersistedReadError::BudgetRefused);
                            tracing::debug!(table = %self.table_name, run_file = %path, %error, "Persisted secondary index run unavailable; its files can be scanned");
                        }
                    }
                }
            }
        }
        if replica.is_none() && self.writes.allows() {
            self.delete_unregistered(&kept).await;
        }
        Ok(loaded)
    }

    async fn read_registered(
        &self,
        slot: usize,
        path: &object_store::path::Path,
        record: &IndexRunRecord,
        account: &Arc<CayenneMemoryAccount>,
        replica: Option<(&Followed<'_>, &HashSet<Arc<str>>)>,
        progress: Option<&RunLoadProgress>,
    ) -> Result<Option<(IndexRun, u64, LookupIndexReservation)>, PersistedReadError> {
        if let Some((followed, newly_paged)) = replica {
            let id = (record.index_key.clone(), record.run_name.clone());
            let skipped = self.skipped.lock().get(&id).cloned();
            let files: Option<CoveredFiles> = match skipped {
                Some(files) => Some(files),
                None => describe_run_file_with_progress(
                    self.store.as_ref(),
                    path,
                    &record.run_name,
                    progress,
                )
                .await
                .map_err(PersistedReadError::store)?
                .map(Into::into),
            };
            if let Some(files) = files
                && files.iter().all(|file| {
                    !followed.live.contains(file)
                        || followed.view.views[slot].covers(file)
                        || followed.paged[slot].contains(&**file)
                        || newly_paged.contains(&**file)
                })
            {
                self.skipped.lock().insert(id, files);
                return Ok(None);
            }
        }
        let loaded = self
            .read(path, account, record.size_bytes, progress)
            .await?;
        if loaded.0.len() as u64 != record.row_count || loaded.0.file_name() != record.run_name {
            return Err(PersistedReadError::unreadable(
                "persisted run does not match its registry record",
            ));
        }
        Ok(Some(loaded))
    }

    async fn read(
        &self,
        path: &object_store::path::Path,
        account: &Arc<CayenneMemoryAccount>,
        registered_size: u64,
        progress: Option<&RunLoadProgress>,
    ) -> Result<(IndexRun, u64, LookupIndexReservation), PersistedReadError> {
        use futures::TryStreamExt;

        // `F` is the local store's file handle, inferred from its `GetResultPayload`.
        enum RunBody<F> {
            Bytes(Vec<u8>),
            Parts(Vec<bytes::Bytes>),
            File(F),
        }

        let store = self.store.as_ref();
        let reserved_bytes = |size: u64| {
            usize::try_from(size)
                .ok()
                .and_then(|size| size.checked_mul(2))
                .and_then(|size| size.checked_add(8192))
                .ok_or(PersistedReadError::BudgetRefused)
        };
        let mut reservation = account
            .try_reserve_lookup_index(0)
            .ok_or(PersistedReadError::BudgetRefused)?;
        // Download and decode memory is temporary, so only the pool bounds it.
        if !reservation.try_resize_with_scratch(0, reserved_bytes(registered_size)?) {
            return Err(PersistedReadError::BudgetRefused);
        }
        let split_fetch = registered_size >= RUN_RANGE_BYTES * PARALLEL_RUN_RANGES as u64;
        let (result, size_bytes) = if split_fetch {
            let meta = store.head(path).await.map_err(PersistedReadError::store)?;
            (None, meta.size)
        } else {
            let result = store.get(path).await.map_err(PersistedReadError::store)?;
            if result.range.start != 0 || result.range.end != result.meta.size {
                return Err(PersistedReadError::unreadable("incomplete object range"));
            }
            let size = result.meta.size;
            (Some(result), size)
        };
        let size = usize::try_from(size_bytes).map_err(|_| PersistedReadError::BudgetRefused)?;
        // A collected buffer can coexist with the current stream chunk
        // or the ranged parts. Validate the actual object's size too.
        if !reservation.try_resize_with_scratch(0, reserved_bytes(size_bytes)?) {
            return Err(PersistedReadError::BudgetRefused);
        }
        let body = match result.map(|result| result.payload) {
            None => {
                use futures::{StreamExt, stream};
                let ranges = std::iter::successors(Some(0_u64), |start| {
                    start
                        .checked_add(RUN_RANGE_BYTES)
                        .filter(|&next| next < size_bytes)
                });
                let parts = stream::iter(ranges)
                    .map(|start| {
                        let end = start.saturating_add(RUN_RANGE_BYTES).min(size_bytes);
                        async move {
                            let part = fetch_run_range(store, path, start..end, progress)
                                .await
                                .map_err(PersistedReadError::store)?;
                            if part.len() as u64 != end - start {
                                return Err(PersistedReadError::unreadable(
                                    "incomplete object range",
                                ));
                            }
                            Ok::<_, PersistedReadError>(part)
                        }
                    })
                    .buffered(PARALLEL_RUN_RANGES);
                RunBody::Parts(parts.try_collect().await?)
            }
            Some(object_store::GetResultPayload::File(file, _)) => RunBody::File(file),
            Some(object_store::GetResultPayload::Stream(mut stream)) => {
                let mut bytes = Vec::with_capacity(size);
                while let Some(chunk) =
                    stream.try_next().await.map_err(PersistedReadError::store)?
                {
                    if chunk.len() > size.saturating_sub(bytes.len()) {
                        return Err(PersistedReadError::unreadable("object grew while reading"));
                    }
                    if let Some(progress) = progress {
                        progress.received(&chunk);
                    }
                    bytes.extend_from_slice(&chunk);
                }
                if bytes.len() != size {
                    return Err(PersistedReadError::unreadable("incomplete object body"));
                }
                RunBody::Bytes(bytes)
            }
        };
        let admitted = (body, reservation);
        let file_progress = progress.cloned();
        let decoded = tokio::task::spawn_blocking(move || {
            // Keep the body charged even if a queued closure never runs.
            let (body, mut reservation) = admitted;
            let bytes = match body {
                RunBody::Bytes(bytes) => bytes,
                RunBody::Parts(parts) => {
                    let mut bytes = Vec::with_capacity(size);
                    for part in parts {
                        bytes.extend_from_slice(&part);
                    }
                    bytes
                }
                RunBody::File(mut file) => {
                    use std::io::{Read, Seek, SeekFrom};
                    file.seek(SeekFrom::Start(0))
                        .map_err(|error| PersistedReadError::unreadable(error.to_string()))?;
                    let mut bytes = vec![0; size];
                    let mut remaining = bytes.as_mut_slice();
                    while !remaining.is_empty() {
                        let read = match file.read(remaining) {
                            Err(error) if error.kind() == std::io::ErrorKind::Interrupted => {
                                continue;
                            }
                            result => result.map_err(|error| {
                                PersistedReadError::unreadable(error.to_string())
                            })?,
                        };
                        if read == 0 {
                            return Err(PersistedReadError::unreadable("incomplete object body"));
                        }
                        if let Some(progress) = &file_progress {
                            progress.record();
                        }
                        remaining = &mut remaining[read..];
                    }
                    let mut extra = [0_u8];
                    if file
                        .read(&mut extra)
                        .map_err(|error| PersistedReadError::unreadable(error.to_string()))?
                        != 0
                    {
                        return Err(PersistedReadError::unreadable("object grew while reading"));
                    }
                    bytes
                }
            };
            let decoded = IndexRun::decode_memory_bound(&bytes)
                .map_err(|error| PersistedReadError::unreadable(error.to_string()))?;
            let peak = bytes
                .capacity()
                .checked_add(decoded)
                .ok_or(PersistedReadError::BudgetRefused)?;
            if !reservation.try_resize_with_scratch(0, peak) {
                return Err(PersistedReadError::BudgetRefused);
            }
            let run = IndexRun::from_bytes(&bytes)
                .map_err(|error| PersistedReadError::unreadable(error.to_string()))?;
            drop(bytes);
            // Decoder scratch is gone. Keep only resident bytes and the
            // run's share of publication headroom while later runs load.
            let publish = run
                .publication_memory_bound()
                .map_err(|error| PersistedReadError::unreadable(error.to_string()))?;
            debug_assert!(publish <= decoded, "publication fits decode headroom");
            let resident = run.published_heap_bytes();
            if !reservation.try_resize_with_scratch(resident, publish.saturating_sub(resident)) {
                return Err(PersistedReadError::BudgetRefused);
            }
            Ok((run, size_bytes, reservation))
        })
        .await
        .map_err(|error| PersistedReadError::Interrupted {
            message: error.to_string(),
        })??;
        if let Some(progress) = progress {
            progress.record();
        }
        Ok(decoded)
    }

    /// The table's catalog when it is the object-native one, whose instances
    /// can share the table's files.
    fn native_catalog(&self) -> Option<&crate::metastore::object_native::ObjectNativeCatalog> {
        self.catalog
            .as_any()
            .downcast_ref::<crate::metastore::object_native::ObjectNativeCatalog>()
    }

    /// Lets a change that goes around the table's fenced catalog through until
    /// the guard drops. An error once a newer provider took the table over.
    fn enter_change(&self) -> Result<Option<super::hand_over::ChangeGuard>, ()> {
        match &self.admission {
            Some(admission) => admission.enter_index_change().map(Some).ok_or(()),
            None => Ok(None),
        }
    }

    /// The key the retirement record names run `name` of index `key` by,
    /// relative to the table's directory.
    fn retired_key(key: &str, name: &str) -> String {
        format!("{}/{key}/{name}", super::constants::LOOKUP_INDEX_DIR_NAME)
    }

    /// Removes every file under the root that `kept` does not list. Runs only
    /// before the first sync, so no write of this process is in flight.
    ///
    /// In the object-native location such a file is a run written and never
    /// registered (or unregistered since), and is removed as [`Self::remove`]
    /// removes a run: retired, in a commit, only once one of the data files it
    /// covers is gone, and otherwise kept for the same run built again. `kept`
    /// was read from this instance's view of the table, which is stale once
    /// another instance has taken writing it over: the commit is refused then,
    /// so nothing is retired on that view. A file that cannot be described is
    /// left.
    async fn delete_unregistered(&self, kept: &HashSet<object_store::path::Path>) {
        use futures::TryStreamExt;
        let listed: Vec<ObjectMeta> = match self.store.list(Some(&self.root)).try_collect().await {
            Ok(listed) => listed,
            Err(error) => {
                tracing::debug!(table = %self.table_name, %error, "Unregistered persisted secondary index runs were not listed; the next open retries");
                return;
            }
        };
        if let Some(native) = self.native_catalog() {
            struct Unregistered {
                id: (String, String),
                files: Vec<String>,
                run_key: String,
                size: u64,
            }
            let mut unregistered: Vec<Unregistered> = Vec::new();
            for meta in listed {
                if kept.contains(&meta.location) {
                    continue;
                }
                let Some((key, name)) = crate::object_relative(&self.root, &meta.location)
                    .and_then(|relative| relative.split_once('/'))
                    .filter(|(_, name)| !name.contains('/'))
                else {
                    continue;
                };
                let files = if crate::metastore::object_native::is_paged_run(name) {
                    Some(Vec::new())
                } else {
                    self.describe(&meta.location, name).await
                };
                let Some(files) = files else {
                    tracing::debug!(table = %self.table_name, run_file = %meta.location, "Leaving an unregistered file under the persisted secondary index that cannot be read as a run");
                    continue;
                };
                unregistered.push(Unregistered {
                    id: (key.to_string(), name.to_string()),
                    files,
                    run_key: Self::retired_key(key, name),
                    size: meta.size,
                });
            }
            if unregistered.is_empty() || !self.writes.allows() {
                return;
            }
            let runs: Vec<crate::metastore::object_native::IndexRunFile<'_>> = unregistered
                .iter()
                .map(|run| crate::metastore::object_native::IndexRunFile {
                    index_key: &run.id.0,
                    run_name: &run.id.1,
                    files: &run.files,
                    run_key: &run.run_key,
                    size: run.size,
                    rule: crate::metastore::object_native::RetireIndexRun::of_unregistered(
                        &run.id.1,
                    ),
                })
                .collect();
            let Ok(_change) = self.enter_change() else {
                return;
            };
            match native
                .retire_index_runs(&self.table_id, &runs, &self.in_flight.held_keys())
                .await
            {
                Ok(retired) => {
                    drop(runs);
                    let mut covering = self.covering.lock();
                    let mut kept_ids = self.kept.lock();
                    for (run, retired) in unregistered.into_iter().zip(retired) {
                        if !retired {
                            covering.insert(run.id.clone(), run.files.into());
                            kept_ids.insert(run.id);
                        }
                    }
                }
                Err(error) => {
                    tracing::debug!(table = %self.table_name, runs = runs.len(), %error, "Unregistered persisted secondary index runs were not retired; the next open retries");
                }
            }
            return;
        }
        self.remove_unfinished().await;
        for meta in listed {
            if kept.contains(&meta.location) {
                continue;
            }
            PagedRunFile::delete(&self.store, &meta.location).await;
        }
    }
}

/// The line a reopened table logs once it has loaded its persisted index.
fn persisted_runs_loaded_message(
    table_name: &str,
    bytes: u64,
    covered: usize,
    files: usize,
) -> String {
    #[expect(
        clippy::cast_precision_loss,
        reason = "a size shown to one decimal place of a MiB"
    )]
    let mib = bytes as f64 / f64::from(1_u32 << 20);
    let coverage = if covered >= files {
        format!("covering all {files} of its files")
    } else {
        format!(
            "covering {covered} of its {files} files; the other {} are indexed in the background",
            files - covered
        )
    };
    format!(
        "Dataset '{table_name}' (cayenne): loaded its secondary index from disk ({mib:.1} MiB), {coverage}"
    )
}

/// Whether every key has a run directory of its own. Keys sharing one would
/// load each other's runs, and a lookup on one could then miss rows the
/// other's runs hold, so a table whose keys collide persists nothing.
fn distinct_dirs<'a>(mut dirs: impl Iterator<Item = &'a str>) -> bool {
    let mut unique = HashSet::new();
    dirs.all(|dir| unique.insert(dir))
}

/// The data files the run file at `path` covers, read from its first bytes,
/// when they name it: they are what its name `name` is derived from. A run
/// file of an earlier format version, which this release cannot load, is read
/// too ([`IndexRun::describe`]), so its file is reclaimed by the same rule
/// once a data file it covers is gone; one of a later version is left to the
/// release that wrote it.
/// `Ok(None)` when the file is not a run file or its name does not match, and
/// an error when it cannot be read now. Reads a growing prefix until the file
/// list ends, never the run's index after it.
pub(crate) async fn describe_run_file(
    store: &dyn ObjectStore,
    path: &object_store::path::Path,
    name: &str,
) -> object_store::Result<Option<Vec<String>>> {
    describe_run_file_with_progress(store, path, name, None).await
}

async fn describe_run_file_with_progress(
    store: &dyn ObjectStore,
    path: &object_store::path::Path,
    name: &str,
    progress: Option<&RunLoadProgress>,
) -> object_store::Result<Option<Vec<String>>> {
    let paged = path.extension() == Some("prun");
    let size = store.head(path).await?.size;
    let mut end = DESCRIBE_FIRST_READ.min(size);
    loop {
        let bytes = fetch_run_range(store, path, 0..end, progress).await?;
        let described = if paged {
            PagedRun::describe(&bytes)
        } else {
            IndexRun::describe(&bytes)
        };
        match described {
            // A paged run's name is unique, not derived from its files.
            Ok(Some(described)) if paged => return Ok(Some(described.files)),
            Ok(Some(described)) => {
                return Ok((described.file_name() == name).then_some(described.files));
            }
            Ok(None) if end < size => end = end.saturating_mul(4).min(size),
            _ => return Ok(None),
        }
    }
}

async fn fetch_run_range(
    store: &dyn ObjectStore,
    path: &object_store::path::Path,
    range: std::ops::Range<u64>,
    progress: Option<&RunLoadProgress>,
) -> object_store::Result<bytes::Bytes> {
    use futures::TryStreamExt;

    let Some(progress) = progress else {
        return store.get_range(path, range).await;
    };
    let mut result = store
        .get_opts(
            path,
            object_store::GetOptions::new().with_range(Some(range)),
        )
        .await?;
    if let object_store::GetResultPayload::Stream(stream) = result.payload {
        let progress = progress.clone();
        result.payload = object_store::GetResultPayload::Stream(
            stream
                .inspect_ok(move |chunk| progress.received(chunk))
                .boxed(),
        );
        return result.bytes().await;
    }
    let bytes = result.bytes().await?;
    progress.received(&bytes);
    Ok(bytes)
}

// Four runs let a fetch overlap decode without unbounded query-pool demand.
const PARALLEL_RUN_READS: usize = 4;
// Four ranges per large run keep up to 32 MiB of parts in flight.
const PARALLEL_RUN_RANGES: usize = 4;
// Amortize request latency while keeping parts small relative to large runs.
const RUN_PART_BYTES: usize = 8 * 1024 * 1024;
const RUN_RANGE_BYTES: u64 = RUN_PART_BYTES as u64;

/// The first read of a run file's start: the file list of a run over a few
/// hundred files. A longer list is read in reads four times as long.
const DESCRIBE_FIRST_READ: u64 = 64 * 1024;

/// Keeps serialization memory charged through background encoding and until
/// the last reference to the upload payload is released.
///
/// They are charged to the pool alone, not to the builds' share of it: how long an
/// upload holds its payload is up to the store.
fn charge_encoded_run(bytes: Vec<u8>, scratch: IndexBuildReservation) -> Bytes {
    struct EncodedRun {
        bytes: Vec<u8>,
        _scratch: MemoryReservation,
    }

    impl AsRef<[u8]> for EncodedRun {
        fn as_ref(&self) -> &[u8] {
            &self.bytes
        }
    }

    let scratch = scratch.into_pool_reservation();
    scratch.shrink(scratch.size().saturating_sub(bytes.capacity()));
    Bytes::from_owner(EncodedRun {
        bytes,
        _scratch: scratch,
    })
}

/// A persisted run's name: a digest of the run's files and size, so the same run
/// always has the same name ([`IndexRun::file_name`]).
fn run_file_name(run: &IndexRun) -> String {
    run.file_name()
}

/// Counts one probe's coverage, and reports the probe on
/// `cayenne_lookup_index_probe_total`.
pub(crate) fn record_probe_outcome(
    table_name: &str,
    counters: &Counters,
    shape: &str,
    coverage: Coverage,
) {
    counters.record(coverage);
    telemetry::cayenne::track_lookup_index_probe(&[
        telemetry::KeyValue::new("table", table_name.to_string()),
        telemetry::KeyValue::new("shape", shape.to_string()),
    ]);
}

/// The line a table logs when a schema change alters the encoding of the keys
/// `labels` name, so their indexes are rebuilt.
fn rebuilt_index_message(table_name: &str, labels: &[String]) -> String {
    format!(
        "Dataset '{table_name}' (cayenne): the schema change altered the key columns of its secondary index on {}, so the index is rebuilt from the table's files as lookups need it; until then those lookups read every file",
        labels.join(", ")
    )
}

/// What the warning says when the memory pool refuses to fit an index.
fn refused_build_message(table_name: &str) -> String {
    format!(
        "Dataset '{table_name}' (cayenne): its secondary index was not built because it does not fit the query memory pool now, of which all secondary indexes together may hold half, so lookups on it scan until a later attempt fits. Raise `runtime.query.memory_limit` or remove the entry from `indexes`. See: https://spiceai.org/docs/components/data-accelerators/cayenne"
    )
}

/// The right to run a table's one background build.
///
/// Dropping it without settling — the query that claimed it was cancelled while
/// listing files, say — frees the slot for the next lookup, so a cancelled query
/// can never leave the table unindexed.
pub(crate) struct BuildClaim {
    state: Arc<LookupIndexState>,
    claimed: Instant,
    /// `claimed`, later by any wait for the build's turn.
    started: Instant,
    settled: bool,
}

impl BuildClaim {
    /// Ends a build that covered every file it was given.
    fn published(mut self) {
        {
            let mut refused = self.state.memory_refused.lock();
            // A refusal since then is of a file this build may not have seen.
            refused.runs = refused.runs.filter(|at| *at > self.claimed);
        }
        self.finish(true);
    }

    /// Ends a build that found nothing to index.
    fn found_nothing(mut self) {
        self.finish(true);
    }

    /// Ends a build that published nothing — refused, failed, or unable to list
    /// its files — and backs off the next attempt.
    pub(crate) fn unpublished(mut self) {
        self.state
            .counters
            .builds_unpublished
            .fetch_add(1, Ordering::Relaxed);
        self.finish(false);
    }

    /// Settles a build the pool refused, which [`LookupIndexState::report_refusal`]
    /// has already counted as unpublished.
    fn refused(mut self) {
        self.finish(false);
    }

    fn finish(&mut self, published: bool) {
        self.settled = true;
        self.state
            .schedule
            .lock()
            .finished(Instant::now(), self.started.elapsed(), published);
    }
}

impl Drop for BuildClaim {
    fn drop(&mut self) {
        if !self.settled {
            self.state.schedule.lock().in_flight = false;
        }
    }
}

/// `reservation`, a build's working memory, cut down to the bytes of the `runs` it
/// finished, which it holds until they are published.
fn held_until_published(
    runs: &[IndexRun],
    mut reservation: IndexBuildReservation,
) -> IndexBuildReservation {
    reservation.shrink_to(runs.iter().map(IndexRun::heap_bytes).sum());
    reservation
}

/// Lists the files a reader can see now, for a build to publish against.
/// `None` when they cannot be listed.
pub(crate) type ListLive =
    Box<dyn Fn() -> futures::future::BoxFuture<'static, Option<Vec<String>>> + Send + Sync>;

/// Indexes `files` — the current snapshot's files no run covers — in the
/// background by reading them back, in groups whose working memory fits (see
/// [`read_back`]), and publishes each group's runs against the file set
/// `list_live` reports once they are built, so a file that left the set
/// meanwhile is never covered. Failures leave those files read in full
/// until the schedule allows another attempt. The returned handle finishes once
/// the build has published or given up.
pub(crate) fn spawn_build(
    mut claim: BuildClaim,
    store: Arc<dyn ObjectStore>,
    files: Vec<ObjectMeta>,
    list_live: ListLive,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let state = Arc::clone(&claim.state);
        let table = state.table_name.clone();
        if files.is_empty() {
            claim.found_nothing();
            return;
        }
        tracing::debug!(table = %table, files = files.len(), "Indexing files no secondary index run covers");
        let first_failure = state.schedule.lock().unpublished == 0;
        let mut rest = files.as_slice();
        let mut refused = false;
        let mut alone = true;
        while !rest.is_empty() {
            let waiting = Instant::now();
            let turn = if alone {
                state.account.background_build_turn().await
            } else {
                None
            };
            // One wait is enough for a build that found the turn held throughout.
            alone = turn.is_some();
            // Only work counts toward the pause before the next build.
            claim.started += waiting.elapsed();
            let built =
                match read_back(&state, &store, rest, state.account.background_build_bytes()).await
                {
                    Ok(Some(group)) => {
                        rest = &rest[group.files..];
                        finish_runs(group.builders).await.map(|runs| {
                            let held = held_until_published(&runs, group.reservation);
                            Some((runs, held))
                        })
                    }
                    Ok(None) => Ok(None),
                    Err(error) => Err(error),
                };
            drop(turn);
            match built {
                Ok(Some((runs, held))) => {
                    let Some(live) = list_live().await else {
                        claim.unpublished();
                        return;
                    };
                    let live: HashSet<&str> = live.iter().map(|path| file_name(path)).collect();
                    if !state.publish_runs(runs, Some(&live), false, Some(held), |_| {}) {
                        // `publish_runs` reported the pool's refusal, which counts it.
                        // The indexes' share is used up, so reading back more files
                        // would only repeat it.
                        claim.refused();
                        return;
                    }
                }
                Ok(None) => {
                    // Nothing fits the next file, but smaller ones after it may.
                    if !refused {
                        state.report_refusal();
                    }
                    refused = true;
                    rest = &rest[1..];
                }
                Err(error) => {
                    if first_failure {
                        tracing::warn!(
                            table = %table,
                            "Dataset '{table}' (cayenne): failed to build its secondary index, so lookups read its unindexed files in full until a later attempt succeeds. Cause: {error}"
                        );
                    } else {
                        tracing::debug!(table = %table, %error, "Secondary index build failed again");
                    }
                    claim.unpublished();
                    return;
                }
            }
        }
        if refused {
            claim.refused();
        } else {
            claim.published();
        }
    })
}

/// The first files of a list, read back into one run builder per key.
struct ReadBack {
    builders: Vec<RunBuilder>,
    /// How many files from the start of the list the builders cover.
    files: usize,
    /// The builders' working memory, enough to finish them too.
    reservation: IndexBuildReservation,
}

/// How reading back a group of files ended.
enum Reading {
    Done(ReadBack),
    /// Memory was refused while the file at this place in the list was read.
    RefusedAt(usize),
}

/// Working memory for each row of a key: a builder's 16-byte entry, and as much
/// again to finish the run.
const BUILD_BYTES_PER_ROW: usize = 32;

/// Working memory a builder can hold past its rows' entries: the unused part of
/// the last chunk of entries it allocated, and as much again to finish the run.
const BUILD_BYTES_SPARE: usize = 2 << 20;

/// One run builder per key over as many of `files`, from the first, as working
/// memory allows without a further file taking it past `group_bytes`. `None` when
/// the pool refuses even the first file's.
///
/// Every position comes from Vortex's `row_idx()` rather than from counting the
/// rows a scan returns, so this build shares no assumption about row order with
/// the write-time runs it verifies. Decoding and encoding is CPU work, so the
/// read runs on the blocking pool and drives its file reads from there.
async fn read_back(
    state: &Arc<LookupIndexState>,
    store: &Arc<dyn ObjectStore>,
    files: &[ObjectMeta],
    group_bytes: usize,
) -> Result<Option<ReadBack>, String> {
    let (state, store, files) = (Arc::clone(state), Arc::clone(store), files.to_vec());
    let runtime = tokio::runtime::Handle::current();
    tokio::task::spawn_blocking(move || {
        runtime.block_on(async {
            let mut files = files.as_slice();
            loop {
                match read_back_files(&state, &store, files, group_bytes).await? {
                    Reading::Done(group) => return Ok(Some(group)),
                    Reading::RefusedAt(0) => return Ok(None),
                    // A file took more than its rows suggested, and its rows are
                    // among those before it: read those files again without it.
                    Reading::RefusedAt(read) => files = &files[..read],
                }
            }
        })
    })
    .await
    .map_err(|e| format!("index build task failed: {e}"))?
}

async fn read_back_files(
    state: &LookupIndexState,
    store: &Arc<dyn ObjectStore>,
    files: &[ObjectMeta],
    group_bytes: usize,
) -> Result<Reading, String> {
    use vortex::expr::{get_item, pack, root};

    let shapes = state.shapes.load_full();
    let mut builders: Vec<RunBuilder> = shapes.iter().map(|shape| shape.run_builder()).collect();
    let mut reservation = state.build_reservation();
    // Every key column of every key, read once per file.
    let mut columns: Vec<&KeyColumn> = Vec::new();
    for shape in shapes.iter() {
        for column in &shape.columns {
            if !columns.iter().any(|seen| seen.name == column.name) {
                columns.push(column);
            }
        }
    }
    let session = VortexSession::default();
    let mut target_fields: Vec<FieldRef> =
        columns.iter().map(|column| column.stored_field()).collect();
    target_fields.push(Arc::new(Field::new(
        READ_BACK_POSITION_COLUMN,
        DataType::UInt64,
        false,
    )));
    let target = Field::new_struct("", target_fields, false);
    let projection = pack(
        columns
            .iter()
            .map(|column| (column.name.clone(), get_item(column.name.as_str(), root())))
            .chain(std::iter::once((
                READ_BACK_POSITION_COLUMN.to_string(),
                row_idx(),
            ))),
        Nullability::NonNullable,
    );

    let working_bytes = |builders: &[RunBuilder]| {
        builders
            .iter()
            .map(RunBuilder::heap_bytes)
            .sum::<usize>()
            .saturating_mul(2)
    };
    for (read, file) in files.iter().enumerate() {
        let name = file_name(file.location.as_ref());
        let vxf = vortex_datafusion::open_object_meta(&session, store, file)
            .await
            .map_err(|e| format!("open {}: {e}", file.location))?;
        // End the group before a file it has no memory for: the files read so far
        // are worth publishing. The first file is read as far as memory allows,
        // since its rows with a NULL key take none.
        let mut reserved = 0;
        if read > 0 {
            let rows = usize::try_from(vxf.row_count()).unwrap_or(usize::MAX);
            let file_bytes = rows
                .saturating_mul(BUILD_BYTES_PER_ROW)
                .saturating_add(BUILD_BYTES_SPARE)
                .saturating_mul(builders.len());
            reserved = working_bytes(&builders).saturating_add(file_bytes);
            if reserved > group_bytes || !reservation.try_resize(reserved) {
                return Ok(Reading::Done(ReadBack {
                    builders,
                    files: read,
                    reservation,
                }));
            }
        }
        // Covered even when it holds no row, or only NULL keys.
        for builder in &mut builders {
            builder.add_file(name).map_err(|e| e.to_string())?;
        }
        let file_projection = projection
            .bind(vxf.dtype())
            .map_err(|e| format!("bind projection {}: {e}", file.location))?;
        let mut stream = vxf
            .scan()
            .map_err(|e| format!("scan {}: {e}", file.location))?
            .with_projection(file_projection)
            .into_stream()
            .map_err(|e| format!("stream {}: {e}", file.location))?;
        while let Some(chunk) = stream.next().await {
            let chunk = chunk.map_err(|e| format!("read {}: {e}", file.location))?;
            if chunk.is_empty() {
                continue;
            }
            let mut ctx = session.create_execution_ctx();
            let array = session
                .arrow()
                .execute_arrow(chunk, Some(&target), &mut ctx)
                .map_err(|e| format!("to arrow {}: {e}", file.location))?;
            let batch = RecordBatch::from(
                array
                    .as_struct_opt()
                    .ok_or_else(|| format!("{}: scan did not return a struct", file.location))?,
            );
            let positions = batch
                .column_by_name(READ_BACK_POSITION_COLUMN)
                .and_then(|column| column.as_primitive_opt::<UInt64Type>())
                .ok_or_else(|| format!("{}: row positions are not UInt64", file.location))?;
            for (builder, shape) in builders.iter_mut().zip(shapes.iter()) {
                let key_columns = shape.key_columns(&batch)?;
                builder
                    .add_batch_at(name, positions.values(), &key_columns)
                    .map_err(|e| e.to_string())?;
            }
            if !reservation.try_resize(working_bytes(&builders).max(reserved)) {
                return Ok(Reading::RefusedAt(read));
            }
        }
    }
    Ok(Reading::Done(ReadBack {
        builders,
        files: files.len(),
        reservation,
    }))
}

/// A diff of the published runs against a read-back of the files they cover.
///
/// A write's runs trust that the sink reports each batch's position in its
/// file, so they are only as good as that invariant. A read-back takes every
/// position from Vortex's own `row_idx()`, so diffing the two turns that
/// invariant from an assumption into a check.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct LookupIndexVerification {
    /// The snapshot whose files were compared.
    pub snapshot_id: String,
    /// Files of the snapshot the published runs cover, all of them compared.
    /// More than one means the writer's file-roll path — where positions
    /// restart — was exercised.
    pub files: usize,
    /// Names of the published runs per lookup shape.
    pub runs_per_shape: Vec<Vec<String>>,
    /// Files of the snapshot no run covers, which lookups read in full.
    pub uncovered_files: usize,
    /// Distinct keys per lookup shape, as `(shape, published, read-back)`.
    pub keys_per_shape: Vec<(String, usize, usize)>,
    /// Row addresses per lookup shape, as `(shape, published, read-back)`.
    pub postings_per_shape: Vec<(String, usize, usize)>,
    /// Distinct keys whose row addresses were compared.
    pub keys_compared: usize,
    /// Every disagreement found, described in full.
    pub mismatches: Vec<String>,
}

impl LookupIndexVerification {
    /// `true` when the two agree on every key and every row address.
    #[must_use]
    pub fn agrees(&self) -> bool {
        self.mismatches.is_empty()
    }
}

/// How many entry disagreements a verification spells out before summarizing.
const MAX_REPORTED_MISMATCHES: usize = 20;

/// `(key word, file name, position)` entries of one key's runs, restricted
/// to `files`.
type Entries = std::collections::BTreeSet<(u64, String, u64)>;

fn entries_of(runs: &[Arc<IndexRun>], files: &HashSet<&str>) -> Entries {
    let mut entries = Entries::new();
    for run in runs {
        run.for_each_row(|word, file, position| {
            if files.contains(file) {
                entries.insert((word, file.to_string(), position));
            }
        });
    }
    entries
}

fn distinct_keys(entries: &Entries) -> usize {
    let mut keys = 0;
    let mut last: Option<u64> = None;
    for &(word, _, _) in entries {
        if last != Some(word) {
            keys += 1;
            last = Some(word);
        }
    }
    keys
}

/// Compares two indexes' entries for one key, appending every disagreement.
fn diff_entries(
    label: &str,
    published: &Entries,
    read: &Entries,
    report: &mut LookupIndexVerification,
) {
    let (published_keys, read_keys) = (distinct_keys(published), distinct_keys(read));
    report
        .keys_per_shape
        .push((label.to_string(), published_keys, read_keys));
    report
        .postings_per_shape
        .push((label.to_string(), published.len(), read.len()));
    report.keys_compared += read_keys;
    let mut disagreements = 0usize;
    for entry in published.symmetric_difference(read) {
        disagreements += 1;
        if disagreements <= MAX_REPORTED_MISMATCHES {
            let side = if read.contains(entry) {
                "read-back"
            } else {
                "published"
            };
            report.mismatches.push(format!(
                "{label}: only the {side} index has key {:?} at {} row {}",
                entry.0, entry.1, entry.2
            ));
        }
    }
    if disagreements > MAX_REPORTED_MISMATCHES {
        report.mismatches.push(format!(
            "{label}: {} further entries disagree",
            disagreements - MAX_REPORTED_MISMATCHES
        ));
    }
}

/// Diffs `view`'s runs against a read-back of the `files` it covers: every
/// file a lookup on current snapshot `snapshot_id` reads, its own and the
/// protected snapshots'.
pub(crate) async fn verify_against_read_back(
    state: &Arc<LookupIndexState>,
    view: Arc<LookupIndexView>,
    snapshot_id: String,
    store: &Arc<dyn ObjectStore>,
    files: Vec<ObjectMeta>,
) -> Result<LookupIndexVerification, String> {
    let (covered, uncovered): (Vec<ObjectMeta>, Vec<ObjectMeta>) = files
        .into_iter()
        .partition(|file| view.indexes(file.location.as_ref()));
    // In groups, as a background build reads them, so that a table larger than the
    // builds' share of the pool can be verified too.
    let mut read: Vec<Vec<Arc<IndexRun>>> = vec![Vec::new(); view.shapes.len()];
    let mut rest = covered.as_slice();
    while !rest.is_empty() {
        let group = read_back(state, store, rest, state.account.background_build_bytes())
            .await?
            .ok_or_else(|| "the memory pool refused the read-back build".to_string())?;
        rest = &rest[group.files..];
        for (runs, run) in read.iter_mut().zip(finish_runs(group.builders).await?) {
            runs.push(Arc::new(run));
        }
    }
    let mut paged = Vec::with_capacity(read.len());
    {
        let names: HashSet<&str> = (covered.iter())
            .map(|file| file_name(file.location.as_ref()))
            .collect();
        for (shape, read) in read.iter().enumerate() {
            paged.push(if view.has_paged(shape) {
                let read = entries_of(read, &names);
                Some(state.paged_entries(&view, shape, &names, &read).await?)
            } else {
                None
            });
        }
    }
    // Decoding every entry of both is CPU work, like building them.
    tokio::task::spawn_blocking(move || {
        let names: HashSet<&str> = covered
            .iter()
            .map(|file| file_name(file.location.as_ref()))
            .collect();
        let mut report = LookupIndexVerification {
            snapshot_id,
            files: covered.len(),
            uncovered_files: uncovered.len(),
            ..LookupIndexVerification::default()
        };
        for (((shape, read), key), paged) in
            (view.views.iter().zip(read).zip(view.shapes.iter())).zip(paged)
        {
            let runs = shape.run_list();
            let paged_files = shape.paged_runs().filter_map(|run| PagedRunFile::of(run));
            report.runs_per_shape.push(
                (runs.iter().map(|run| run.file_name()))
                    .chain(paged_files.map(|file| file.name().to_string()))
                    .collect(),
            );
            let mut published = entries_of(&runs, &names);
            if let Some((entries, rows)) = paged {
                // Found by the words read back, so any other is only counted.
                if entries.len() as u64 != rows {
                    report.mismatches.push(format!(
                        "{}: the paged runs hold {rows} rows, of which the read-back index has {}",
                        key.label,
                        entries.len()
                    ));
                }
                published.extend(entries);
            }
            let read = entries_of(&read, &names);
            diff_entries(&key.label, &published, &read, &mut report);
        }
        report
    })
    .await
    .map_err(|e| format!("index verification task failed: {e}"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{Int64Array, StringArray};
    use datafusion::execution::memory_pool::{GreedyMemoryPool, UnboundedMemoryPool};

    fn unbounded_pool() -> Arc<dyn MemoryPool> {
        Arc::new(UnboundedMemoryPool::default())
    }

    fn account(pool: &Arc<dyn MemoryPool>) -> Arc<CayenneMemoryAccount> {
        Arc::new(CayenneMemoryAccount::new("lookup_index_test", pool))
    }

    fn spec(columns: &[&str]) -> KeySpec {
        KeySpec::new(columns.iter().map(|c| (*c).to_string()).collect()).expect("columns")
    }

    /// Counts the build requests a runtime lookup makes.
    #[derive(Default)]
    struct BuildRequests(Arc<AtomicU64>);

    impl BuildRequests {
        fn callback(&self) -> Arc<dyn Fn() + Send + Sync> {
            let count = Arc::clone(&self.0);
            Arc::new(move || {
                count.fetch_add(1, Ordering::Relaxed);
            })
        }

        fn count(&self) -> u64 {
            self.0.load(Ordering::Relaxed)
        }
    }

    /// A scan's view of an indexed test file: size 1, modified at the epoch.
    fn scan_file(path: &str) -> ObjectMeta {
        let mut file = PartitionedFile::new(path.to_string(), 1).object_meta;
        file.last_modified = chrono::DateTime::from_timestamp_millis(0).expect("epoch");
        file
    }

    /// A hash join's dynamic filter after its build side completed with `values`.
    fn completed_dynamic_filter(
        column: &Arc<dyn PhysicalExpr>,
        values: &[i64],
    ) -> Arc<dyn PhysicalExpr> {
        let dynamic = Arc::new(DynamicFilterPhysicalExpr::new(
            vec![Arc::clone(column)],
            Arc::new(Literal::new(ScalarValue::Boolean(Some(true)))),
        ));
        dynamic
            .update(tenant_in_list(column, values))
            .expect("runtime filter");
        dynamic.mark_complete();
        dynamic
    }

    fn tenant_in_list(column: &Arc<dyn PhysicalExpr>, values: &[i64]) -> Arc<dyn PhysicalExpr> {
        let schema = arrow_schema::Schema::new(vec![Field::new("tenant", DataType::Int64, true)]);
        Arc::new(
            InListExpr::try_new(
                Arc::clone(column),
                values
                    .iter()
                    .map(|value| {
                        Arc::new(Literal::new(ScalarValue::Int64(Some(*value))))
                            as Arc<dyn PhysicalExpr>
                    })
                    .collect(),
                false,
                &schema,
            )
            .expect("IN list"),
        )
    }

    #[test]
    fn keys_are_labelled_by_their_columns_and_deduplicated() {
        assert!(KeySpec::new(Vec::new()).is_none());
        assert_eq!(spec(&["order_id"]).label(), "order_id");
        assert_eq!(spec(&["tenant", "service"]).label(), "(tenant, service)");
        let specs = KeySpec::from_indexes(&[
            vec!["a".to_string()],
            vec!["a".to_string(), "b".to_string()],
            vec!["a".to_string()],
            Vec::new(),
        ]);
        assert_eq!(
            specs.iter().map(KeySpec::label).collect::<Vec<_>>(),
            vec!["a", "(a, b)"]
        );
    }

    #[tokio::test]
    async fn runtime_filter_cache_tracks_expression_generation() {
        let pool = unbounded_pool();
        let schema = arrow_schema::Schema::new(vec![Field::new("tenant", DataType::Int64, true)]);
        let state = LookupIndexState::new(
            "dynamic_generation",
            vec![spec(&["tenant"])],
            &schema,
            Arc::clone(&pool),
            account(&pool),
            Arc::default(),
            None,
        )
        .expect("indexable")
        .expect("state");
        let builds = BuildRequests::default();
        let provider = DynamicLookupAccessPlanProvider::new(
            Arc::clone(&state),
            state.published(),
            Arc::new([]),
            Some(builds.callback()),
        );
        let column = Arc::new(Column::new("tenant", 0)) as Arc<dyn PhysicalExpr>;
        let dynamic = Arc::new(DynamicFilterPhysicalExpr::new(
            vec![Arc::clone(&column)],
            Arc::new(Literal::new(ScalarValue::Boolean(Some(true)))),
        ));
        let predicate = Arc::clone(&dynamic) as Arc<dyn PhysicalExpr>;

        assert!(provider.resolve(Some(&predicate)).await.is_none());
        assert_eq!(
            state.counters().none,
            0,
            "an unresolved filter is not probed"
        );
        assert_eq!(builds.count(), 0);

        dynamic
            .update(tenant_in_list(&column, &[1, 2]))
            .expect("first update");
        dynamic.mark_complete();
        assert!(provider.resolve(Some(&predicate)).await.is_none());
        assert_eq!(state.counters().none, 1);
        assert_eq!(builds.count(), 1);
        assert!(provider.resolve(Some(&predicate)).await.is_none());
        assert_eq!(
            state.counters().none,
            1,
            "one generation is probed only once"
        );
        assert_eq!(builds.count(), 1);

        dynamic
            .update(tenant_in_list(&column, &[3]))
            .expect("second update");
        assert!(provider.resolve(Some(&predicate)).await.is_none());
        assert_eq!(
            state.counters().none,
            2,
            "a later generation is resolved independently"
        );
        assert_eq!(builds.count(), 2);
    }

    #[test]
    fn runtime_filter_refuses_in_lists_nested_in_case() {
        let column = Arc::new(Column::new("tenant", 0)) as Arc<dyn PhysicalExpr>;
        let in_list = tenant_in_list(&column, &[1, 2]);
        let case = Arc::new(
            datafusion_physical_expr::expressions::CaseExpr::try_new(
                None,
                vec![(
                    Arc::new(Literal::new(ScalarValue::Boolean(Some(true))))
                        as Arc<dyn PhysicalExpr>,
                    in_list,
                )],
                Some(Arc::new(Literal::new(ScalarValue::Boolean(Some(false))))),
            )
            .expect("CASE"),
        ) as Arc<dyn PhysicalExpr>;
        let dynamic = Arc::new(DynamicFilterPhysicalExpr::new(
            vec![column],
            Arc::new(Literal::new(ScalarValue::Boolean(Some(true)))),
        ));
        dynamic.update(case).expect("update");
        dynamic.mark_complete();
        let predicate = dynamic as Arc<dyn PhysicalExpr>;

        assert!(dynamic_in_list_expr(&predicate, &["tenant".to_string()]).is_none());
    }

    #[test]
    fn runtime_filter_column_names_are_case_sensitive() {
        let column = Arc::new(Column::new("tenant", 0)) as Arc<dyn PhysicalExpr>;
        let in_list = tenant_in_list(&column, &[1, 2]);
        let in_list = in_list.downcast_ref::<InListExpr>().expect("IN list");

        assert!(in_list_matches_columns(in_list, &["tenant".to_string()]));
        assert!(!in_list_matches_columns(in_list, &["Tenant".to_string()]));
    }

    #[test]
    fn runtime_key_extraction_refuses_too_many_distinct_keys() {
        let column = Arc::new(Column::new("tenant", 0)) as Arc<dyn PhysicalExpr>;
        let values = (0..=RUNTIME_INDEX_MAX_KEYS)
            .map(|value| i64::try_from(value).expect("small key"))
            .collect::<Vec<_>>();
        let in_list = tenant_in_list(&column, &values);
        let keys = in_list_keys(&in_list, &["tenant".to_string()]);
        assert!(
            keys.is_none(),
            "extraction materialized {} keys instead of declining at the distinct-key bound",
            keys.as_ref().map_or(0, Vec::len)
        );
    }

    #[test]
    fn runtime_key_extraction_deduplicates_before_applying_the_bound() {
        let column = Arc::new(Column::new("tenant", 0)) as Arc<dyn PhysicalExpr>;
        let values = (0..RUNTIME_INDEX_MAX_KEYS)
            .cycle()
            .take(RUNTIME_INDEX_MAX_KEYS * 3)
            .map(|value| i64::try_from(value).expect("small key"))
            .collect::<Vec<_>>();
        let in_list = tenant_in_list(&column, &values);
        let keys = in_list_keys(&in_list, &["tenant".to_string()]).expect("bounded distinct keys");
        assert_eq!(keys.len(), RUNTIME_INDEX_MAX_KEYS);
        let expected: HashSet<_> = (0..RUNTIME_INDEX_MAX_KEYS)
            .map(|value| {
                vec![ScalarValue::Int64(Some(
                    i64::try_from(value).expect("small key"),
                ))]
            })
            .collect();
        assert_eq!(keys.into_iter().collect::<HashSet<_>>(), expected);
    }

    #[test]
    fn runtime_key_extraction_stops_at_the_first_excess_distinct_key() {
        let visited = std::cell::Cell::new(0);
        let values = (0..RUNTIME_INDEX_MAX_KEYS * 2)
            .map(|value| {
                Arc::new(Literal::new(ScalarValue::Int64(Some(
                    i64::try_from(value).expect("small key"),
                )))) as Arc<dyn PhysicalExpr>
            })
            .collect::<Vec<_>>();
        let keys =
            collect_runtime_keys(values.iter().inspect(|_| visited.set(visited.get() + 1)), 1);
        assert!(
            keys.is_none(),
            "an oversized list must not return partial keys"
        );
        assert_eq!(visited.get(), RUNTIME_INDEX_MAX_KEYS + 1);
    }

    #[test]
    fn runtime_key_extraction_preserves_correlated_non_null_tuples() {
        let fields = vec![
            Arc::new(Field::new("tenant", DataType::Int64, true)),
            Arc::new(Field::new("service", DataType::Utf8, true)),
        ];
        let literal = |tenant: Option<i64>, service: Option<&str>| {
            Arc::new(Literal::new(ScalarValue::Struct(Arc::new(
                arrow::array::StructArray::new(
                    fields.clone().into(),
                    vec![
                        Arc::new(Int64Array::from(vec![tenant])),
                        Arc::new(StringArray::from(vec![service])),
                    ],
                    None,
                ),
            )))) as Arc<dyn PhysicalExpr>
        };
        let mut values = vec![literal(Some(1), Some("a")); RUNTIME_INDEX_MAX_KEYS * 2];
        values.extend([
            literal(Some(2), Some("b")),
            literal(None, Some("a")),
            literal(Some(1), None),
        ]);
        let keys = collect_runtime_keys(&values, 2).expect("two distinct non-null tuples");
        assert_eq!(
            keys.into_iter().collect::<HashSet<_>>(),
            HashSet::from([
                vec![ScalarValue::Int64(Some(1)), ScalarValue::from("a")],
                vec![ScalarValue::Int64(Some(2)), ScalarValue::from("b")],
            ])
        );
        let oversized = (0..RUNTIME_INDEX_MAX_KEYS * 2)
            .map(|value| literal(Some(i64::try_from(value).expect("small key")), Some("a")))
            .collect::<Vec<_>>();
        let visited = std::cell::Cell::new(0);
        assert!(
            collect_runtime_keys(
                oversized.iter().inspect(|_| visited.set(visited.get() + 1)),
                2,
            )
            .is_none()
        );
        assert_eq!(visited.get(), RUNTIME_INDEX_MAX_KEYS + 1);
    }

    #[test]
    fn a_column_matching_by_case_only_twice_is_refused() {
        let schema = arrow_schema::Schema::new(vec![
            Field::new("TenantId", DataType::Utf8, false),
            Field::new("tenantid", DataType::Utf8, false),
            Field::new("Service", DataType::Utf8, true),
        ]);
        assert_eq!(
            KeyColumn::resolve(&schema, "tenantid").expect("exact").name,
            "tenantid"
        );
        KeyColumn::resolve(&schema, "TENANTID").expect_err("a name matching two columns by case");
        let service = KeyColumn::resolve(&schema, "service").expect("unique by case");
        assert_eq!(service.name, "Service");
        assert!(service.nullable);
    }

    /// Floating-point columns can be indexed: the key encoding gives every
    /// pair of floats SQL can hold equal one encoding.
    #[test]
    fn floating_point_key_columns_can_be_indexed() {
        for data_type in [DataType::Float16, DataType::Float32, DataType::Float64] {
            let schema =
                arrow_schema::Schema::new(vec![Field::new("score", data_type.clone(), false)]);
            KeyColumn::resolve(&schema, "score").expect("a float column resolves");
            supported_key_type(&data_type).expect("a float key is supported");
        }
    }

    #[test]
    fn background_builds_are_paced_and_back_off_while_they_publish_nothing() {
        let start = Instant::now();
        let mut schedule = BuildSchedule::default();
        assert!(schedule.can_start(start));
        schedule.in_flight = true;
        assert!(!schedule.can_start(start), "one build at a time");

        // A published build waits the minimum, or ten times its own duration.
        schedule.finished(start, Duration::from_millis(10), true);
        assert!(!schedule.can_start(start + Duration::from_millis(999)));
        assert!(schedule.can_start(start + MIN_BUILD_INTERVAL));
        schedule.finished(start, Duration::from_secs(3), true);
        assert!(!schedule.can_start(start + Duration::from_secs(29)));
        assert!(schedule.can_start(start + Duration::from_secs(30)));

        // Each build in a row that publishes nothing doubles the wait.
        let mut waits = Vec::new();
        for _ in 0..4 {
            schedule.in_flight = true;
            schedule.finished(start, Duration::from_millis(10), false);
            waits.push(schedule.not_before.expect("scheduled") - start);
        }
        assert_eq!(
            waits,
            vec![
                Duration::from_secs(2),
                Duration::from_secs(4),
                Duration::from_secs(8),
                Duration::from_secs(16)
            ]
        );
        for _ in 0..40 {
            schedule.finished(start, Duration::from_millis(10), false);
        }
        assert_eq!(
            schedule.not_before.expect("scheduled") - start,
            MAX_BUILD_INTERVAL,
            "the backoff is capped"
        );
        schedule.finished(start, Duration::from_millis(10), true);
        assert_eq!(
            schedule.unpublished, 0,
            "a published index resets the backoff"
        );
    }

    fn keyed_schema() -> Arc<arrow_schema::Schema> {
        Arc::new(arrow_schema::Schema::new(vec![
            Field::new("tenant", DataType::Int64, true),
            Field::new("service", DataType::Utf8, true),
            Field::new("value", DataType::Int64, false),
        ]))
    }

    fn keyed_batch(tenants: &[Option<i64>], services: &[Option<&str>]) -> RecordBatch {
        let values: Vec<i64> = (0..tenants.len())
            .map(|row| i64::try_from(row).expect("small"))
            .collect();
        RecordBatch::try_new(
            keyed_schema(),
            vec![
                Arc::new(Int64Array::from(tenants.to_vec())),
                Arc::new(StringArray::from(services.to_vec())),
                Arc::new(Int64Array::from(values)),
            ],
        )
        .expect("batch")
    }

    fn keyed_state(pool: &Arc<dyn MemoryPool>) -> Arc<LookupIndexState> {
        LookupIndexState::new(
            "keyed",
            vec![spec(&["tenant"]), spec(&["tenant", "service"])],
            &keyed_schema(),
            Arc::clone(pool),
            account(pool),
            Arc::default(),
            None,
        )
        .expect("indexable")
        .expect("state")
    }

    /// A table whose writes keep failing to index warns once, not on every
    /// write, until runs publish again.
    #[tokio::test]
    async fn a_failing_write_warns_once_until_runs_publish() {
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(64 << 20));
        let state = keyed_state(&pool);
        state.write_unindexed("first");
        assert!(state.write_failure.warned(), "the first failure warns");
        state.write_unindexed("second");
        write(
            &state,
            &[("a.vortex", 0, keyed_batch(&[Some(1)], &[Some("x")]))],
        )
        .await;
        assert!(
            !state.write_failure.warned(),
            "a failure after runs published warns again"
        );
        state.write_unindexed("after a publish");
        assert_eq!(state.counters().builds_unpublished, 3);
    }

    /// A join's runtime probe answers for the files its scan reads, and no
    /// other: a key held only by a file outside the scan selects nothing there,
    /// so the probe is fully covered and reads nothing, not a selection of a
    /// file the scan never opens.
    #[tokio::test]
    async fn a_runtime_probe_counts_only_the_files_its_scan_reads() {
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(64 << 20));
        let state = keyed_state(&pool);
        write(
            &state,
            &[("a.vortex", 0, keyed_batch(&[Some(1)], &[Some("x")]))],
        )
        .await;
        write(
            &state,
            &[("b.vortex", 0, keyed_batch(&[Some(2)], &[Some("y")]))],
        )
        .await;
        let view = state.published();
        let scan = [scan_file("table/snapshot/a.vortex")];
        let before = state.counters();
        let probed =
            state.probe_runtime_filter(0, &view, &scan, &[vec![ScalarValue::Int64(Some(2))]], None);
        let after = state.counters();
        assert!(
            matches!(
                probed,
                RuntimeProbe::Selection {
                    uncovered: false,
                    ..
                }
            ),
            "the scan's one file is covered"
        );
        assert_eq!(
            (
                after.full - before.full,
                after.partial - before.partial,
                after.candidate_files - before.candidate_files
            ),
            (1, 0, 0),
            "a key only in a file the scan does not read is a fully covered probe that reads nothing: {before:?} -> {after:?}"
        );
    }

    /// A schema change resets the index of exactly the keys whose encoding it
    /// changes: `service` becoming `LargeUtf8` changes `(tenant, service)`,
    /// whose index then covers nothing until it is rebuilt, and leaves
    /// `tenant`'s index as it was. A key column of a type the index cannot hold
    /// is refused before anything is swapped.
    #[tokio::test]
    async fn a_schema_change_resets_only_the_keys_whose_encoding_it_changes() {
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(64 << 20));
        let state = keyed_state(&pool);
        write(
            &state,
            &[(
                "a.vortex",
                0,
                keyed_batch(&[Some(1), Some(2)], &[Some("x"), Some("y")]),
            )],
        )
        .await;
        let covers = |state: &LookupIndexState| -> Vec<bool> {
            state
                .shapes
                .load()
                .iter()
                .map(|shape| shape.index.view().covers("a.vortex"))
                .collect()
        };
        assert_eq!(covers(&state), vec![true, true]);

        let nested = arrow_schema::Schema::new(vec![
            Field::new(
                "tenant",
                DataType::List(Arc::new(Field::new("item", DataType::Int64, true))),
                true,
            ),
            Field::new("service", DataType::Utf8, true),
            Field::new("value", DataType::Int64, false),
        ]);
        let refused = state
            .shapes_for(&nested)
            .err()
            .expect("a nested key is refused");
        assert!(refused.contains("tenant"), "{refused}");
        assert_eq!(
            covers(&state),
            vec![true, true],
            "a refused change swaps nothing"
        );

        let large = arrow_schema::Schema::new(vec![
            Field::new("tenant", DataType::Int64, true),
            Field::new("service", DataType::LargeUtf8, true),
            Field::new("value", DataType::Int64, false),
        ]);
        state.adopt_shapes(state.shapes_for(&large).expect("indexable"));
        assert_eq!(
            covers(&state),
            vec![true, false],
            "only the key whose encoding changed is reset"
        );
        let view = state.published();
        assert!(
            !view.covers("table/snapshot/a.vortex"),
            "the published view must not cover a file the reset key does not"
        );
    }

    fn path(name: &str) -> object_store::path::Path {
        object_store::path::Path::from(format!("table/snapshot/{name}"))
    }

    /// The runs each key holds, once no background merge is under way.
    async fn settled_runs(state: &Arc<LookupIndexState>) -> Vec<usize> {
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
        while state.merging.load(Ordering::Acquire) {
            assert!(
                std::time::Instant::now() < deadline,
                "the background merge did not finish in 30 s"
            );
            tokio::time::sleep(std::time::Duration::from_millis(2)).await;
        }
        state
            .shapes
            .load()
            .iter()
            .map(|shape| shape.index.view().runs())
            .collect()
    }

    /// The tenant every merge test file has rows of.
    const SHARED_TENANT: i64 = 1_000;

    /// The rows of merge test file `name`: five, two of tenant `own` and
    /// three of the tenant every file has, so a merged run holds both keys
    /// that are one file's and keys whose rows come from every run it
    /// merged. Every such file's run takes the same bytes.
    fn merge_test_batch(own: i64) -> RecordBatch {
        let own = Some(own);
        let shared = Some(SHARED_TENANT);
        keyed_batch(
            &[own, own, shared, shared, shared],
            &[Some("x"), Some("y"), Some("x"), Some("x"), Some("z")],
        )
    }

    /// Writes file `f<file>.vortex` of a merge test as one write, with
    /// tenant `file` as its own.
    async fn write_merge_test_file(state: &Arc<LookupIndexState>, file: usize) {
        let name = format!("f{file}.vortex");
        let batch = merge_test_batch(i64::try_from(file).expect("small"));
        write(state, &[(&name, 0, batch)]).await;
    }

    /// Writes one more file than a key may hold runs, each its own write,
    /// letting background work finish between writes so the last write is
    /// the one that finds the runs over the limit.
    async fn write_one_run_past_the_merge_limit(state: &Arc<LookupIndexState>) {
        for file in 0..=MERGE_ABOVE_RUNS {
            write_merge_test_file(state, file).await;
            settled_runs(state).await;
        }
    }

    /// Writes one more file than a key may hold runs, each its own write,
    /// with the merge slot taken, so that every run is published before any
    /// merge is tried. The caller frees the slot.
    async fn write_one_run_past_the_merge_limit_unmerged(state: &Arc<LookupIndexState>) {
        state.merging.store(true, Ordering::Release);
        for file in 0..=MERGE_ABOVE_RUNS {
            write_merge_test_file(state, file).await;
        }
    }

    fn reconcile_files(state: &Arc<LookupIndexState>, snapshot: &str, files: &[String]) {
        let files: Vec<String> = files
            .iter()
            .map(|file| format!("table/snapshot/{file}"))
            .collect();
        state.reconcile(
            snapshot,
            FileSetVersion::default(),
            files.iter().map(String::as_str),
        );
    }

    fn merge_test_files() -> Vec<String> {
        (0..=MERGE_ABOVE_RUNS)
            .map(|file| format!("f{file}.vortex"))
            .collect()
    }

    /// The bytes of each key's merged run of four merge test files, in key
    /// order: what the first merge takes once a key holds one run past the
    /// limit.
    async fn merged_run_bytes(
        state: fn(&Arc<dyn MemoryPool>) -> Arc<LookupIndexState>,
    ) -> Vec<usize> {
        let roomy = unbounded_pool();
        let measured = state(&roomy);
        write_one_run_past_the_merge_limit_unmerged(&measured).await;
        measured.merging.store(false, Ordering::Release);
        reconcile_files(&measured, "s1", &merge_test_files());
        settled_runs(&measured).await;
        measured
            .shapes
            .load()
            .iter()
            .map(|shape| {
                let runs = shape.index.view().run_list();
                let merged: Vec<&Arc<IndexRun>> =
                    runs.iter().filter(|run| run.files().len() == 4).collect();
                let [merged] = merged[..] else {
                    panic!("one merged run of four files a key, of {} runs", runs.len());
                };
                merged.heap_bytes()
            })
            .collect()
    }

    /// The rows a lookup of `tenant` selects, sorted: `(file, position)`.
    fn rows_of_tenant(state: &Arc<LookupIndexState>, tenant: i64) -> Vec<(String, u64)> {
        let view = state.published();
        let hit = selection(probe(state, &view, &tenant_values(&[tenant])));
        let mut rows: Vec<(String, u64)> = hit
            .per_file
            .iter()
            .flat_map(|(file, positions)| positions.iter().map(|p| (file.clone(), *p)))
            .collect();
        rows.sort();
        rows
    }

    /// Requires a lookup of every tenant of merge test files `files` (name,
    /// own tenant) to select exactly that tenant's rows in them, and a
    /// lookup of each of `gone` to select nothing.
    fn assert_merge_test_rows(
        state: &Arc<LookupIndexState>,
        files: &[(String, i64)],
        gone: &[i64],
        when: &str,
    ) {
        let mut shared: Vec<(String, u64)> = Vec::new();
        for (file, own) in files {
            assert_eq!(
                rows_of_tenant(state, *own),
                vec![(file.clone(), 0), (file.clone(), 1)],
                "tenant {own}, {when}"
            );
            shared.extend((2..5).map(|position| (file.clone(), position)));
        }
        shared.sort();
        assert_eq!(
            rows_of_tenant(state, SHARED_TENANT),
            shared,
            "the tenant every file has, {when}"
        );
        for tenant in gone {
            assert_eq!(
                rows_of_tenant(state, *tenant),
                vec![],
                "tenant {tenant}, {when}"
            );
        }
    }

    /// The merge test files `f0..=f8`, each with its own tenant.
    fn merge_test_tenants() -> Vec<(String, i64)> {
        (0..=MERGE_ABOVE_RUNS)
            .map(|file| {
                (
                    format!("f{file}.vortex"),
                    i64::try_from(file).expect("small"),
                )
            })
            .collect()
    }

    /// Once a key holds more runs than [`MERGE_ABOVE_RUNS`], four are merged
    /// in the background, and what the merge reserved is returned: the account
    /// then holds the runs' bytes and nothing else, and a lookup selects
    /// exactly the rows it did before.
    #[tokio::test]
    async fn runs_over_the_limit_are_merged_and_the_merge_returns_what_it_reserved() {
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(64 << 20));
        let state = keyed_state(&pool);
        write_one_run_past_the_merge_limit(&state).await;
        assert_eq!(
            settled_runs(&state).await,
            vec![MERGE_ABOVE_RUNS - 2, MERGE_ABOVE_RUNS - 2],
            "nine runs a key, four of them merged into one"
        );
        assert_eq!(
            state.account.snapshot().lookup_index,
            state.run_bytes(),
            "the runs' bytes, with nothing left of the merge's reservation"
        );
        assert_eq!(state.merge_wanted.load(Ordering::Acquire), 0);
        let view = state.published();
        for file in 0..=MERGE_ABOVE_RUNS {
            assert!(view.covers(&format!("f{file}.vortex")), "file {file}");
        }
        assert_merge_test_rows(&state, &merge_test_tenants(), &[9, 77], "after the merge");
    }

    /// A run that has lost at least a quarter of its rows is rewritten
    /// without them once a reconcile retires their files, however few runs
    /// the key holds, and the account then holds exactly what the rewritten
    /// run takes: as much as a run built over the kept files alone. A lookup
    /// selects the rows of the kept files and none of a retired file.
    #[tokio::test]
    async fn a_run_that_lost_a_quarter_of_its_rows_is_rewritten_and_its_bytes_returned() {
        let files = |files: &[usize]| -> Vec<(String, i64)> {
            files
                .iter()
                .map(|&file| {
                    (
                        format!("f{file}.vortex"),
                        i64::try_from(file).expect("small"),
                    )
                })
                .collect()
        };
        let write_files = async |state: &Arc<LookupIndexState>, written: &[usize]| {
            let batches: Vec<(String, RecordBatch)> = files(written)
                .into_iter()
                .map(|(name, own)| (name, merge_test_batch(own)))
                .collect();
            let batches: Vec<(&str, u64, RecordBatch)> = batches
                .iter()
                .map(|(name, batch)| (name.as_str(), 0, batch.clone()))
                .collect();
            write(state, &batches).await;
        };
        let names = |live: &[usize]| -> Vec<String> {
            files(live).into_iter().map(|(name, _)| name).collect()
        };
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(64 << 20));
        let kept_alone = {
            let state = keyed_state(&pool);
            write_files(&state, &[2, 3, 4]).await;
            state.run_bytes()
        };

        // Every file holds as many rows, so a file of five is a fifth of the
        // run's rows.
        let state = keyed_state(&pool);
        write_files(&state, &[0, 1, 2, 3, 4]).await;
        let written = state.run_bytes();
        assert!(written > kept_alone, "{written} bytes over five files");
        reconcile_files(&state, "s1", &names(&[0, 1, 2, 3, 4]));
        assert_eq!(settled_runs(&state).await, vec![1, 1]);
        assert_eq!(state.run_bytes(), written, "every file is live");
        assert_merge_test_rows(
            &state,
            &files(&[0, 1, 2, 3, 4]),
            &[],
            "with every file live",
        );

        reconcile_files(&state, "s2", &names(&[1, 2, 3, 4]));
        assert_eq!(settled_runs(&state).await, vec![1, 1]);
        assert_eq!(
            state.run_bytes(),
            written,
            "a fifth of its rows retired: the run stays as it is"
        );
        assert_merge_test_rows(&state, &files(&[1, 2, 3, 4]), &[0], "with one file retired");

        reconcile_files(&state, "s3", &names(&[2, 3, 4]));
        assert_eq!(settled_runs(&state).await, vec![1, 1]);
        assert_eq!(
            state.run_bytes(),
            kept_alone,
            "two fifths of its rows retired: the run holds only the three files it keeps"
        );
        assert_eq!(
            state.account.snapshot().lookup_index,
            kept_alone,
            "and nothing is left of the rewrite's reservation"
        );
        let view = state.published();
        assert!(view.covers("f2.vortex") && view.covers("f3.vortex") && view.covers("f4.vortex"));
        assert!(!view.covers("f0.vortex") && !view.covers("f1.vortex"));
        assert_merge_test_rows(&state, &files(&[2, 3, 4]), &[0, 1], "after the rewrite");
    }

    /// A merge takes exactly its run's bytes from the pool, or nothing: when
    /// the pool cannot fit them it is refused for now, holds nothing, and
    /// remembers the fewest bytes it was refused.
    #[tokio::test]
    async fn a_merge_reserves_exactly_its_run_or_nothing() {
        let limit = 1_600;
        // What the indexes of every table on the pool may hold.
        let share = limit / 2;
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(limit));
        let state = keyed_state(&pool);
        let reserved = |state: &LookupIndexState| {
            let account = state.account.snapshot();
            (account.lookup_index, account.reserved)
        };

        let mut merge = MergeReservation::new(&state);
        assert_eq!(merge.largest(), 100, "a sixteenth of the pool's limit");
        assert!(!merge.reserve(share + 7), "over the indexes' share");
        assert_eq!(merge.refused, Some(share + 7), "a merge to try again");
        assert_eq!(reserved(&state), (0, 0));
        assert!(!merge.reserve(share + 1), "one byte over the share");
        assert!(!merge.reserve(share + 3));
        assert_eq!(merge.refused, Some(share + 1), "the fewest bytes refused");
        assert_eq!(reserved(&state), (0, 0));
        assert!(merge.reserve(share), "the whole share, when it is free");
        assert_eq!(reserved(&state), (share, share));
        assert_eq!(
            merge.refused,
            Some(share + 1),
            "a rewrite that fits after a merge that did not leaves the merge to try again"
        );
        drop(merge);
        assert_eq!(reserved(&state), (0, 0), "dropped, it returns what it held");

        let other = MemoryConsumer::new("other").register(&pool);
        other
            .try_grow(limit - 99)
            .expect("room for the other consumer");
        let mut tight = MergeReservation::new(&state);
        assert!(!tight.reserve(100), "the pool has 99 bytes left");
        assert_eq!(tight.refused, Some(100));
        assert_eq!(
            reserved(&state),
            (0, 0),
            "a merge that is not made holds nothing"
        );
        assert!(tight.reserve(99));
        assert_eq!(reserved(&state), (99, 99));
        assert_eq!(
            tight.held.as_ref().map(LookupIndexReservation::bytes),
            Some(99)
        );

        let unbounded = unbounded_pool();
        let state = keyed_state(&unbounded);
        let mut any = MergeReservation::new(&state);
        assert!(any.reserve(1 << 40), "a pool without a limit");
        assert_eq!(any.refused, None);
        assert_eq!(reserved(&state).0, 1 << 40);
    }

    /// A merge the pool has no room for is not made and publishes nothing:
    /// scans keep the view they have. It is tried again when the table
    /// changes, and from a reconcile that changed nothing only once the pool
    /// has the room it was refused: on a table nobody writes to, nothing
    /// else would try it. A lookup selects the same rows throughout.
    #[tokio::test]
    async fn a_merge_the_pool_refused_is_tried_again_once_the_pool_has_room() {
        let merged_bytes = merged_run_bytes(keyed_state).await;
        let smallest = *merged_bytes.iter().min().expect("two keys");
        let limit = 64 << 20;
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(limit));
        let state = keyed_state(&pool);
        write_one_run_past_the_merge_limit_unmerged(&state).await;
        // Leave the pool one byte short of the smaller key's merged run.
        let other = MemoryConsumer::new("other").register(&pool);
        other
            .try_grow(limit - pool.reserved() - (smallest - 1))
            .expect("room for the other consumer");
        state.merging.store(false, Ordering::Release);
        let over_the_limit = vec![MERGE_ABOVE_RUNS + 1, MERGE_ABOVE_RUNS + 1];
        assert_eq!(settled_runs(&state).await, over_the_limit);
        assert_eq!(state.merge_wanted.load(Ordering::Acquire), 0);

        // The first reconcile of the file set tries the merge.
        let files = merge_test_files();
        reconcile_files(&state, "s1", &files);
        assert_eq!(
            settled_runs(&state).await,
            over_the_limit,
            "no merge fitted"
        );
        let unmerged = state.published();
        let version = state.scan_input_version.load(Ordering::Acquire);
        let held = state.account.snapshot().lookup_index;
        assert_eq!(held, state.run_bytes(), "the runs' bytes and no more");
        let unchanged = |when: &str| {
            assert!(
                Arc::ptr_eq(&state.published(), &unmerged),
                "the published view was replaced {when}"
            );
            assert_eq!(
                state.scan_input_version.load(Ordering::Acquire),
                version,
                "scans were made to build their view again {when}"
            );
            assert_eq!(
                state.merge_wanted.load(Ordering::Acquire),
                smallest,
                "the smaller key's merged run is what the pool has no room for, {when}"
            );
            assert_eq!(state.account.snapshot().lookup_index, held, "{when}");
            assert_merge_test_rows(&state, &merge_test_tenants(), &[9], when);
        };
        unchanged("after the first refusal");

        // The same snapshot and file set from here on: nothing to retire,
        // and no room, so nothing is started.
        assert!(!state.retry_refused_merge(), "the pool has no room for it");
        reconcile_files(&state, "s1", &files);
        assert_eq!(settled_runs(&state).await, over_the_limit, "still no room");
        unchanged("after a reconcile that changed nothing");

        // A change to the table tries it again, and it is refused again.
        assert!(state.maybe_merge(), "the runs are over the limit");
        assert_eq!(settled_runs(&state).await, over_the_limit);
        unchanged("after a second refusal");

        drop(other);
        reconcile_files(&state, "s1", &files);
        assert_eq!(
            settled_runs(&state).await,
            vec![MERGE_ABOVE_RUNS - 2, MERGE_ABOVE_RUNS - 2],
            "with room again, four runs of each key were merged into one"
        );
        assert_eq!(state.merge_wanted.load(Ordering::Acquire), 0);
        assert!(!Arc::ptr_eq(&state.published(), &unmerged));
        assert_eq!(
            state.account.snapshot().lookup_index,
            state.run_bytes(),
            "the runs' bytes, with nothing left of a merge's reservation"
        );
        assert_merge_test_rows(&state, &merge_test_tenants(), &[9], "after the merge");
        assert!(!state.retry_refused_merge(), "nothing is left to try again");
    }

    /// Runs that keep more than their share of the pool's limit between
    /// them are not merged: the key keeps its runs, no background work is
    /// started for them, and a lookup selects every row. With one byte more
    /// of a share, they are merged. A pool without a limit sets no bound.
    #[tokio::test]
    async fn runs_that_keep_more_than_their_share_of_the_pool_are_not_merged() {
        // What the four runs of the first merge keep between them.
        let four = {
            let roomy = unbounded_pool();
            let measured = tenant_state(&roomy);
            assert_eq!(measured.largest_merge(), usize::MAX);
            write_merge_test_file(&measured, 0).await;
            let runs = measured.shapes.load()[0].index.view().run_list();
            let [run] = &runs[..] else {
                panic!("one run of one file");
            };
            4 * run.heap_bytes()
        };

        let pool: Arc<dyn MemoryPool> =
            Arc::new(GreedyMemoryPool::new(MERGE_POOL_DIVISOR * four - 1));
        let state = tenant_state(&pool);
        assert_eq!(state.largest_merge(), four - 1);
        write_one_run_past_the_merge_limit(&state).await;
        assert_eq!(
            settled_runs(&state).await,
            vec![MERGE_ABOVE_RUNS + 1],
            "no four runs are within the bound"
        );
        assert!(!state.maybe_merge(), "and nothing is started for them");
        assert_eq!(state.merge_wanted.load(Ordering::Acquire), 0);
        assert_eq!(state.account.snapshot().lookup_index, state.run_bytes());
        assert_merge_test_rows(&state, &merge_test_tenants(), &[9], "with the runs apart");

        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(MERGE_POOL_DIVISOR * four));
        let state = tenant_state(&pool);
        assert_eq!(state.largest_merge(), four);
        assert_eq!(MergeReservation::new(&state).largest(), four);
        write_one_run_past_the_merge_limit(&state).await;
        assert_eq!(
            settled_runs(&state).await,
            vec![MERGE_ABOVE_RUNS - 2],
            "four runs within the bound were merged into one"
        );
        assert_eq!(state.account.snapshot().lookup_index, state.run_bytes());
        assert_merge_test_rows(&state, &merge_test_tenants(), &[9], "after the merge");
    }

    fn tenant_state(pool: &Arc<dyn MemoryPool>) -> Arc<LookupIndexState> {
        LookupIndexState::new(
            "keyed",
            vec![spec(&["tenant"])],
            &keyed_schema(),
            Arc::clone(pool),
            account(pool),
            Arc::default(),
            None,
        )
        .expect("indexable")
        .expect("state")
    }

    /// A run read back from its persisted bytes, as a reopened table loads
    /// it, has not had the rows of each of its files counted. When one of its
    /// files retires, one background pass counts it; with under a quarter of
    /// its rows retired the pass leaves it as it is, and no other pass is
    /// started. When more retire, the run is rewritten without them. A
    /// lookup selects exactly the rows of the live files throughout.
    #[tokio::test]
    async fn a_loaded_run_that_loses_a_file_is_counted_by_one_background_pass() {
        const FILES: usize = 5;
        let pool = unbounded_pool();
        let names: Vec<String> = (0..FILES).map(|file| format!("f{file}.vortex")).collect();
        let tenants = |files: std::ops::Range<usize>| -> Vec<(String, i64)> {
            files
                .map(|file| (names[file].clone(), i64::try_from(file).expect("small")))
                .collect()
        };
        // One run of five files, as one write makes it.
        let (bytes, heap_bytes) = {
            let built = tenant_state(&pool);
            let batches: Vec<(&str, u64, RecordBatch)> = tenants(0..FILES)
                .iter()
                .zip(&names)
                .map(|((_, own), name)| (name.as_str(), 0, merge_test_batch(*own)))
                .collect();
            write(&built, &batches).await;
            let runs = built.shapes.load()[0].index.view().run_list();
            let [run] = &runs[..] else {
                panic!("one run of five files");
            };
            (run.to_bytes(), run.heap_bytes())
        };

        let state = tenant_state(&pool);
        let loaded = LoadedRuns {
            runs: vec![vec![IndexRun::from_bytes(&bytes).expect("reads back")]],
            paged: vec![Vec::new()],
            bytes: bytes.len() as u64,
            reservation: state.account.try_reserve_lookup_index(heap_bytes),
            refused: false,
        };
        let live: HashSet<String> = names.iter().cloned().collect();
        assert!(state.publish_loaded(loaded, &live, false));
        let shapes = state.shapes.load_full();
        let index = &shapes[0].index;
        assert_eq!(state.account.snapshot().lookup_index, state.run_bytes());
        assert!(
            !state.maybe_merge(),
            "no file has retired: nothing to count"
        );
        assert_merge_test_rows(&state, &tenants(0..FILES), &[], "as loaded");

        // `f4` retires while the one slot for background work is taken, so
        // that no pass has run yet.
        state.merging.store(true, Ordering::Release);
        reconcile_files(&state, "one retired", &names[..4]);
        assert!(index.rewrite_due(), "the loaded run has to be counted");
        assert_merge_test_rows(&state, &tenants(0..4), &[4], "before the count");
        state.merging.store(false, Ordering::Release);
        assert!(state.maybe_merge(), "one pass is started to count it");
        assert_eq!(settled_runs(&state).await, vec![1]);
        // 5 of its 25 rows are retired, under a quarter: it stays as it is.
        assert!(!index.rewrite_due());
        assert!(!state.maybe_merge(), "and no other pass is started");
        assert_eq!(state.merge_wanted.load(Ordering::Acquire), 0);
        let runs = index.view().run_list();
        let [kept] = &runs[..] else {
            panic!("one run");
        };
        assert_eq!(kept.to_bytes(), bytes, "counted, not rewritten");
        assert_eq!(state.account.snapshot().lookup_index, state.run_bytes());
        assert_merge_test_rows(&state, &tenants(0..4), &[4], "after the count");

        // `f3` retires too: 10 of the 25 rows, and the run is rewritten.
        reconcile_files(&state, "two retired", &names[..3]);
        assert_eq!(settled_runs(&state).await, vec![1]);
        let runs = index.view().run_list();
        let [rewritten] = &runs[..] else {
            panic!("one run");
        };
        let mut files: Vec<String> = rewritten.files().iter().map(ToString::to_string).collect();
        files.sort();
        assert_eq!(files, names[..3]);
        assert!(!index.rewrite_due());
        assert!(!state.maybe_merge(), "nothing is left to do");
        assert_eq!(state.account.snapshot().lookup_index, state.run_bytes());
        assert_merge_test_rows(&state, &tenants(0..3), &[3, 4], "after the rewrite");
    }

    /// When the pool has no room for the merge that is due, a run that lost
    /// most of its files is rewritten instead, and the run it replaces is
    /// let go at once, so that what it returns is there for the merge: with
    /// the pool one byte short of the merge, the rewrite makes the room and
    /// the merge is made in the same pass.
    #[tokio::test]
    async fn a_rewrite_made_for_want_of_room_returns_its_bytes_to_the_merge() {
        let [merged] = merged_run_bytes(tenant_state).await[..] else {
            panic!("one key");
        };
        let limit = 64 << 20;
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(limit));
        let state = tenant_state(&pool);
        // One run over four files, then eight runs of one file each: nine.
        state.merging.store(true, Ordering::Release);
        let wide: Vec<(String, i64)> = (0..4_i64)
            .map(|file| (format!("g{file}.vortex"), 100 + file))
            .collect();
        let batches: Vec<(&str, u64, RecordBatch)> = wide
            .iter()
            .map(|(name, own)| (name.as_str(), 0, merge_test_batch(*own)))
            .collect();
        write(&state, &batches).await;
        for file in 0..MERGE_ABOVE_RUNS {
            write_merge_test_file(&state, file).await;
        }
        let narrow: Vec<(String, i64)> = merge_test_tenants()[..MERGE_ABOVE_RUNS].to_vec();
        let other = MemoryConsumer::new("other").register(&pool);
        other
            .try_grow(limit - pool.reserved() - (merged - 1))
            .expect("room for the other consumer");
        state.merging.store(false, Ordering::Release);

        let live = |wide_live: &[(String, i64)]| -> Vec<String> {
            wide_live
                .iter()
                .chain(&narrow)
                .map(|(name, _)| name.clone())
                .collect()
        };
        reconcile_files(&state, "s1", &live(&wide));
        assert_eq!(
            settled_runs(&state).await,
            vec![MERGE_ABOVE_RUNS + 1],
            "the merge of four has no room, and no run has lost a file"
        );
        assert_eq!(state.merge_wanted.load(Ordering::Acquire), merged);
        let every: Vec<(String, i64)> = wide.iter().chain(&narrow).cloned().collect();
        assert_merge_test_rows(&state, &every, &[], "with the merge refused");

        // Three of the wide run's four files leave the table.
        reconcile_files(&state, "s2", &live(&wide[3..]));
        assert_eq!(
            settled_runs(&state).await,
            vec![MERGE_ABOVE_RUNS - 2],
            "the wide run was rewritten, and then four runs were merged into one"
        );
        assert_eq!(state.merge_wanted.load(Ordering::Acquire), 0);
        assert_eq!(
            state.account.snapshot().lookup_index,
            state.run_bytes(),
            "the runs' bytes, with nothing left of either reservation"
        );
        let kept: Vec<(String, i64)> = wide[3..].iter().chain(&narrow).cloned().collect();
        assert_merge_test_rows(
            &state,
            &kept,
            &[100, 101, 102],
            "after the rewrite and the merge",
        );
        let view = state.published();
        assert!(view.covers("g3.vortex") && !view.covers("g0.vortex"));
    }

    async fn write(state: &Arc<LookupIndexState>, batches: &[(&str, u64, RecordBatch)]) {
        use vortex_datafusion::VortexWriteObserver;
        let observer = state.write_observer(false);
        for (file, first, batch) in batches {
            observer.batch_written(&path(file), *first, batch);
        }
        state.finish_write(&observer, None).await;
    }

    /// With its indexing thread behind and its queue full, an append drops
    /// its run (its files are read in full until a background build indexes
    /// them) rather than wait, while a rewrite indexes the overflow itself, so
    /// every file it swaps in is covered.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_full_queue_drops_an_append_but_not_a_rewrite() {
        use vortex_datafusion::VortexWriteObserver;
        for replaces in [false, true] {
            let pool: Arc<dyn MemoryPool> = Arc::new(UnboundedMemoryPool::default());
            let state = keyed_state(&pool);
            let (go, gate) = std::sync::mpsc::channel();
            // A one-byte queue: every batch finds it full.
            let observer = state.write_observer_with(replaces, 1, Some(gate));
            let files: Vec<String> = (0..6).map(|i| format!("f{i}.vortex")).collect();
            for (i, file) in files.iter().enumerate() {
                let tenant = i64::try_from(i).expect("small");
                let services: Vec<String> = (0..10).map(|row| format!("s{i}-{row}")).collect();
                let services: Vec<Option<&str>> =
                    services.iter().map(|s| Some(s.as_str())).collect();
                observer.batch_written(
                    &path(file),
                    0,
                    &keyed_batch(&[Some(tenant); 10], &services),
                );
            }
            go.send(()).expect("release the indexing thread");
            let unpublished = state.counters.builds_unpublished.load(Ordering::Relaxed);
            state.finish_write(&observer, None).await;
            let covered: Vec<bool> = files
                .iter()
                .map(|file| state.published().covers(&format!("table/snapshot/{file}")))
                .collect();
            let unpublished =
                state.counters.builds_unpublished.load(Ordering::Relaxed) - unpublished;
            if replaces {
                assert_eq!(
                    (
                        covered,
                        observer.shared.inline_batches.load(Ordering::Relaxed),
                        unpublished
                    ),
                    (vec![true; 6], 6, 0),
                    "a rewrite must cover every file it writes"
                );
            } else {
                assert_eq!(
                    (covered, unpublished),
                    (vec![false; 6], 1),
                    "an append that outpaced its index must drop its run"
                );
            }
        }
    }

    /// A write whose rows cannot all be indexed publishes no run, so none of
    /// its files is covered and a lookup reads them in full. The case that
    /// matters is a file whose first batch indexed and whose second did not:
    /// publishing that run would claim the file while missing the second
    /// batch's rows, and a lookup for them would skip the file.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_write_that_fails_to_index_covers_none_of_its_files() {
        use vortex_datafusion::VortexWriteObserver;
        // A batch without the `service` key column.
        let unkeyed = RecordBatch::try_new(
            Arc::new(arrow_schema::Schema::new(vec![Field::new(
                "tenant",
                DataType::Int64,
                true,
            )])),
            vec![Arc::new(Int64Array::from(vec![Some(7_i64); 3]))],
        )
        .expect("batch");
        for replaces in [false, true] {
            let pool: Arc<dyn MemoryPool> = Arc::new(UnboundedMemoryPool::default());
            let state = keyed_state(&pool);
            let observer = state.write_observer(replaces);
            observer.batch_written(
                &path("good.vortex"),
                0,
                &keyed_batch(&[Some(1); 3], &[Some("a"), Some("b"), Some("c")]),
            );
            observer.batch_written(
                &path("split.vortex"),
                0,
                &keyed_batch(&[Some(7); 3], &[Some("x"), Some("y"), Some("z")]),
            );
            observer.batch_written(&path("split.vortex"), 3, &unkeyed);
            let unpublished = state.counters.builds_unpublished.load(Ordering::Relaxed);
            state.finish_write(&observer, None).await;
            let covered: Vec<bool> = ["good.vortex", "split.vortex"]
                .iter()
                .map(|file| state.published().covers(&format!("table/snapshot/{file}")))
                .collect();
            assert_eq!(
                (
                    covered,
                    state.counters.builds_unpublished.load(Ordering::Relaxed) - unpublished
                ),
                (vec![false, false], 1),
                "a write with an unindexed batch (replaces: {replaces}) must cover none of its files"
            );
            assert_eq!(
                state.counters().index_bytes,
                0,
                "an unpublished run holds nothing"
            );
        }
    }

    /// Coverage counts the table's current files per key: none before a scan
    /// has listed them, then the files a published run holds against the
    /// rest, following publishes and retirements.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn coverage_counts_each_keys_covered_and_uncovered_files() {
        let pool: Arc<dyn MemoryPool> = Arc::new(UnboundedMemoryPool::default());
        let state = keyed_state(&pool);
        assert_eq!(state.coverage(), None, "no file set listed yet");
        let files = ["a.vortex", "b.vortex", "c.vortex"];
        state.reconcile(
            "s1",
            FileSetVersion::default(),
            files
                .iter()
                .map(|file| format!("table/snapshot/{file}"))
                .collect::<Vec<_>>()
                .iter()
                .map(String::as_str),
        );
        assert_eq!(
            state.coverage(),
            Some(vec![
                ("tenant".to_string(), 0, 3),
                ("(tenant, service)".to_string(), 0, 3)
            ])
        );
        write(
            &state,
            &[(
                "a.vortex",
                0,
                keyed_batch(&[Some(1); 2], &[Some("x"), Some("y")]),
            )],
        )
        .await;
        assert_eq!(
            state.coverage(),
            Some(vec![
                ("tenant".to_string(), 1, 2),
                ("(tenant, service)".to_string(), 1, 2)
            ])
        );
    }

    #[test]
    fn the_loaded_runs_message_names_the_table_its_size_and_its_coverage() {
        assert_eq!(
            persisted_runs_loaded_message("orders", 5 << 20, 20, 20),
            "Dataset 'orders' (cayenne): loaded its secondary index from disk (5.0 MiB), covering all 20 of its files"
        );
        assert_eq!(
            persisted_runs_loaded_message("orders", 3 << 19, 18, 20),
            "Dataset 'orders' (cayenne): loaded its secondary index from disk (1.5 MiB), covering 18 of its 20 files; the other 2 are indexed in the background"
        );
        assert_eq!(
            persisted_runs_loaded_message("orders", 5 << 20, 4, 4),
            "Dataset 'orders' (cayenne): loaded its secondary index from disk (5.0 MiB), covering all 4 of its files"
        );
    }

    /// A batch that arrives after its write's index was finished has no run
    /// to join: its file stays uncovered while the finished run still covers
    /// the files it holds in full.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_batch_after_the_write_finished_leaves_its_file_uncovered() {
        use vortex_datafusion::VortexWriteObserver;
        let pool: Arc<dyn MemoryPool> = Arc::new(UnboundedMemoryPool::default());
        let state = keyed_state(&pool);
        let observer = state.write_observer(false);
        observer.batch_written(
            &path("first.vortex"),
            0,
            &keyed_batch(&[Some(1); 2], &[Some("a"), Some("b")]),
        );
        state.finish_write(&observer, None).await;
        observer.batch_written(
            &path("late.vortex"),
            0,
            &keyed_batch(&[Some(2); 2], &[Some("c"), Some("d")]),
        );
        let view = state.published();
        assert!(view.covers("table/snapshot/first.vortex"));
        assert!(
            !view.covers("table/snapshot/late.vortex"),
            "a late batch's file must be read in full"
        );
    }

    /// An append arrives in a burst far faster than its keys encode, and the
    /// queue absorbs it: an ordinary append of many batches is covered, not
    /// dropped as behind.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_burst_of_batches_is_queued_not_dropped() {
        use vortex_datafusion::VortexWriteObserver;
        let pool: Arc<dyn MemoryPool> = Arc::new(UnboundedMemoryPool::default());
        let state = keyed_state(&pool);
        let observer = state.write_observer(false);
        let names: Vec<String> = (0..1_000).map(|row| format!("s{row}")).collect();
        let services: Vec<Option<&str>> = names.iter().map(|name| Some(name.as_str())).collect();
        for batch in 0..200_u64 {
            let tenant = i64::try_from(batch).expect("small");
            observer.batch_written(
                &path("burst.vortex"),
                batch * 1_000,
                &keyed_batch(&[Some(tenant); 1_000], &services),
            );
        }
        let unpublished = state.counters.builds_unpublished.load(Ordering::Relaxed);
        state.finish_write(&observer, None).await;
        assert_eq!(
            (
                state.published().covers("table/snapshot/burst.vortex"),
                state.counters.builds_unpublished.load(Ordering::Relaxed) - unpublished,
            ),
            (true, 0),
            "an ordinary append must be indexed, not dropped as behind"
        );
    }

    #[tokio::test]
    async fn lookup_index_describes_a_deferred_retirement_once() {
        use crate::metadata::{CreateTableOptions, VortexConfig};
        use crate::metastore::object_native::{ObjectNativeCatalog, new_dataset_folder};
        use object_store::path::Path;
        use object_store_sim::{Op, fault::FaultStore};

        const TABLE: &str = "deferred_run_retirement";
        let faults = Arc::new(FaultStore::new(Arc::new(
            object_store::memory::InMemory::new(),
        )));
        let store: Arc<dyn ObjectStore> = Arc::clone(&faults) as _;
        let catalog = Arc::new(
            ObjectNativeCatalog::open_or_create_at(
                Arc::clone(&store),
                Path::from("state/cayenne/v1/catalog"),
                "s3://bucket/state/cayenne/v1",
            )
            .await
            .expect("open the object-native catalog"),
        );
        catalog.init().await.expect("initialize the catalog");
        let data = catalog
            .datasets_prefix()
            .clone()
            .join(new_dataset_folder(TABLE).as_str())
            .join("data");
        let table_id = catalog
            .create_table(CreateTableOptions {
                table_name: TABLE.to_owned(),
                schema: keyed_schema(),
                primary_key: Vec::new(),
                on_conflict: None,
                base_path: format!("s3://bucket/{data}"),
                partition_column: None,
                vortex_config: VortexConfig::default(),
            })
            .await
            .expect("create the table");
        let data = catalog
            .dataset_log(TABLE)
            .expect("the dataset's log")
            .join("data");
        let state = keyed_state(&unbounded_pool());
        write(
            &state,
            &[("gone.vortex", 0, keyed_batch(&[Some(1)], &[None]))],
        )
        .await;
        let (key, view) = state
            .index
            .load()
            .persisted_views()
            .into_iter()
            .next()
            .expect("keyed view");
        let run = view.run_list().into_iter().next().expect("single-file run");
        let name = run_file_name(&run);
        let bytes = run.to_bytes();
        let size_bytes = bytes.len() as u64;
        let persistence = PersistedRuns::new(
            TABLE.to_owned(),
            store,
            PersistedTable {
                catalog: Arc::clone(&catalog) as Arc<dyn MetadataCatalog>,
                table_id: table_id.clone(),
                in_flight: Arc::default(),
                writes: DataWriteGate::open(),
                paging: None,
                admission: None,
            },
            data.join(super::super::constants::LOOKUP_INDEX_DIR_NAME),
            TABLE,
            vec![key.clone()],
            (
                PersistenceCoordinator::for_location(TABLE.to_owned()),
                Arc::new(()),
            ),
        );
        let run_path = persistence.path(&key, &name);
        persistence
            .upload_run(&run_path, bytes.into())
            .await
            .expect("save the run");
        catalog
            .register_index_run(&IndexRunRecord {
                table_id: table_id.clone(),
                index_key: key.clone(),
                run_name: name.clone(),
                row_count: 1,
                size_bytes,
            })
            .await
            .expect("register the run outside persistence");

        // A stale view lacks the run while a newer view is queued.
        *persistence.pending.lock() = Some(vec![(key.clone(), view)]);
        for _ in 0..2 {
            persistence
                .sync_views(&[])
                .await
                .expect("sync the stale view");
            let registered = catalog.list_index_runs(&table_id).await.expect("list runs");
            assert_eq!(
                registered
                    .iter()
                    .map(|run| run.run_name.as_str())
                    .collect::<Vec<_>>(),
                [name.as_str()],
                "pending work defers retirement"
            );
        }
        let reads = faults
            .log()
            .iter()
            .filter(|request| request.op == Op::Get && request.path == run_path)
            .count();
        assert_eq!(reads, 1, "two deferred syncs read the run's file list once");

        persistence.pending.lock().take();
        persistence
            .sync_views(&[])
            .await
            .expect("retire the run over a gone file");
        assert_eq!(
            catalog
                .list_index_runs(&table_id)
                .await
                .expect("list runs")
                .len(),
            0
        );
        assert_eq!(persistence.covering.lock().get(&(key, name)), None);
    }

    /// A replaced provider can still have a sync to finish while its
    /// replacement opens: the runs are the replacement's then.
    #[tokio::test]
    async fn a_replaced_provider_changes_no_registered_run() {
        use crate::metastore::object_native::{ObjectNativeCatalog, new_dataset_folder};
        use crate::provider::hand_over::{HandOver, WriteAdmission};

        const TABLE: &str = "replaced";
        let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let catalog = Arc::new(
            ObjectNativeCatalog::open_or_create_at(
                Arc::clone(&store),
                object_store::path::Path::from("state/cayenne/v1/catalog"),
                "s3://bucket/state/cayenne/v1",
            )
            .await
            .expect("open the object-native catalog"),
        );
        catalog.init().await.expect("initialize the catalog");
        let data = catalog
            .datasets_prefix()
            .clone()
            .join(new_dataset_folder(TABLE).as_str())
            .join("data");
        let table_id = catalog
            .create_table(crate::metadata::CreateTableOptions {
                table_name: TABLE.to_owned(),
                schema: keyed_schema(),
                primary_key: Vec::new(),
                on_conflict: None,
                base_path: format!("s3://bucket/{data}"),
                partition_column: None,
                vortex_config: crate::metadata::VortexConfig::default(),
            })
            .await
            .expect("create the table");

        let admission = || {
            let closed = tokio::sync::watch::channel(false).0;
            WriteAdmission::new(Arc::default(), Arc::new(closed))
        };
        let (replaced, replacement) = (admission(), admission());
        let hand_over = HandOver::default();
        drop(hand_over.take_over(&replaced).await);
        let persistence = PersistedRuns::new(
            TABLE.to_owned(),
            Arc::clone(&store),
            PersistedTable {
                catalog: Arc::clone(&catalog) as Arc<dyn MetadataCatalog>,
                table_id: table_id.clone(),
                in_flight: Arc::default(),
                writes: DataWriteGate::open(),
                paging: None,
                admission: Some(replaced),
            },
            data.join(super::super::constants::LOOKUP_INDEX_DIR_NAME),
            TABLE,
            vec!["key".to_owned()],
            (
                PersistenceCoordinator::for_location(TABLE.to_owned()),
                Arc::new(()),
            ),
        );
        let gone: CoveredFiles = Arc::from(["gone.vortex".to_owned()]);
        for name in ["resident.run", "paged.prun"] {
            catalog
                .register_index_run(&IndexRunRecord {
                    table_id: table_id.clone(),
                    index_key: "key".to_owned(),
                    run_name: name.to_owned(),
                    row_count: 1,
                    size_bytes: 1,
                })
                .await
                .expect("register a run");
            let id = ("key".to_owned(), name.to_owned());
            persistence.covering.lock().insert(id, Arc::clone(&gone));
        }
        let kept = ("key".to_owned(), "kept.prun".to_owned());
        persistence.covering.lock().insert(kept.clone(), gone);
        persistence.kept.lock().insert(kept);
        store
            .put(&persistence.path("key", "unregistered.prun"), "run".into())
            .await
            .expect("store an unregistered run");

        let _opening = hand_over.take_over(&replacement).await;
        persistence.sync_views(&[]).await.expect("sync");
        persistence.retire_kept().await.expect("retire kept runs");
        persistence.delete_unregistered(&HashSet::new()).await;

        let runs = catalog.list_index_runs(&table_id).await.expect("list runs");
        let mut names: Vec<_> = runs.iter().map(|run| run.run_name.as_str()).collect();
        names.sort_unstable();
        assert_eq!(names, ["paged.prun", "resident.run"]);
        let retired = catalog.retired_files(&table_id).await.expect("retired");
        assert_eq!(retired.into_iter().flatten().count(), 0, "retired files");
    }

    #[tokio::test]
    async fn lookup_index_encoding_refusal_logs_all_deferred_runs() {
        use crate::provider::uncommitted_files::{UncommittedFiles, WrittenFileRecord};
        use vortex_datafusion::VortexWriteObserver;

        const CAPACITY: usize = 64 << 20;
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(CAPACITY));
        let state = keyed_state(&pool);
        let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let catalog = crate::metastore::object_native::ObjectNativeCatalog::open_or_create_at(
            Arc::clone(&store),
            object_store::path::Path::from("state/catalog"),
            "s3://bucket/state",
        )
        .await
        .expect("object-native catalog");
        let in_flight = Arc::new(UncommittedFiles::default());
        state
            .open_persisted_runs(
                store,
                PersistedTable {
                    catalog: Arc::new(catalog),
                    table_id: "keyed".to_owned(),
                    in_flight: Arc::clone(&in_flight),
                    writes: DataWriteGate::open(),
                    paging: None,
                    admission: None,
                },
                &datafusion::datasource::listing::ListingTableUrl::parse("s3://bucket/keyed/")
                    .expect("run location"),
                Vec::new(),
                Some(Vec::new()),
            )
            .await;

        let file = "refused.vortex";
        in_flight.note("snapshot", file, 1, WrittenFileRecord::default());
        let observer = state.write_observer(false);
        observer.batch_written(&path(file), 0, &keyed_batch(&[Some(1)], &[Some("a")]));
        state.finish_write(&observer, Some("snapshot")).await;
        assert_eq!(state.published().rows, 1);
        let runs = in_flight.lookup_runs("snapshot", &HashSet::from([file]));
        assert_eq!(runs.iter().map(|group| group.runs.len()).sum::<usize>(), 2);

        let competing = MemoryConsumer::new("test competing query").register(&pool);
        competing
            .try_grow(CAPACITY - pool.reserved())
            .expect("reserve the remaining pool capacity");
        let log = tempfile::NamedTempFile::new().expect("log file");
        let subscriber = tracing_subscriber::fmt()
            .with_max_level(tracing::Level::DEBUG)
            .with_ansi(false)
            .with_writer(Arc::new(log.reopen().expect("open log writer")))
            .finish();
        // Registering a dispatcher makes tracing re-check which callsites are enabled,
        // so the debug event below is not filtered by interest cached earlier.
        let _callsite_dispatch = tracing::Dispatch::new(tracing_subscriber::fmt().finish());
        let _subscriber = tracing::subscriber::set_default(subscriber);
        let records = state
            .stage_write_runs("snapshot", &[(file.to_owned(), 1)])
            .await
            .expect("memory refusal leaves the write eligible to commit");
        assert_eq!(records.len(), 0);
        assert_eq!(state.published().rows, 1);
        let output = std::fs::read_to_string(log.path()).expect("read debug log");
        let expected = "Memory was refused for 2 secondary index runs for dataset 'keyed', so the writer registers them later";
        let refusals: Vec<_> = output
            .lines()
            .filter(|line| line.contains(expected))
            .collect();
        eprintln!("refusal debug events: {refusals:?}");
        assert_eq!(refusals.len(), 1);
    }

    /// A large append waits for sorting only when its runs can ride the data commit.
    #[test]
    fn lookup_index_large_writes_wait_for_sorting_only_for_the_data_commit() {
        use vortex_datafusion::VortexWriteObserver;

        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .max_blocking_threads(1)
            .build()
            .expect("runtime with one blocking worker");
        runtime.block_on(async {
            let temp = tempfile::tempdir().expect("SQLite catalog directory");
            let legacy = crate::cayenne_catalog::CayenneCatalog::new(format!(
                "sqlite://{}/catalog.db",
                temp.path().display()
            ))
            .expect("SQLite catalog");
            let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
            let native = crate::metastore::object_native::ObjectNativeCatalog::open_or_create_at(
                Arc::clone(&store),
                object_store::path::Path::from("state/catalog"),
                "s3://bucket/state",
            )
            .await
            .expect("object-native catalog");
            let native: Arc<dyn MetadataCatalog> = Arc::new(native);
            let catalogs: [(_, Option<Arc<dyn MetadataCatalog>>, _); 4] = [
                ("object-native", Some(Arc::clone(&native)), Some("snapshot")),
                ("staged", Some(native), None),
                ("SQLite", Some(Arc::new(legacy)), Some("snapshot")),
                ("unpersisted", None, Some("snapshot")),
            ];

            let rows = (1 << 20) + 1;
            let tenants = vec![Some(1); rows];
            let services = vec![Some("a"); rows];
            let batch = keyed_batch(&tenants, &services);
            let mut returned_while_blocked = Vec::new();
            for (name, catalog, commit_key) in catalogs {
                let state = keyed_state(&unbounded_pool());
                if let Some(catalog) = catalog {
                    state
                        .open_persisted_runs(
                            Arc::clone(&store),
                            PersistedTable {
                                catalog,
                                table_id: name.to_owned(),
                                in_flight: Arc::default(),
                                writes: DataWriteGate::open(),
                                paging: None,
                                admission: None,
                            },
                            &datafusion::datasource::listing::ListingTableUrl::parse(format!(
                                "s3://bucket/{name}/"
                            ))
                            .expect("run location"),
                            Vec::new(),
                            Some(Vec::new()),
                        )
                        .await;
                }
                let observer = state.write_observer(false);
                observer.batch_written(&path("large.vortex"), 0, &batch);
                observer.drain().await;

                // Park the only blocking worker so an inline wait cannot
                // complete while the background path can return immediately.
                let (parked, entered) = tokio::sync::oneshot::channel();
                let (release, held) = std::sync::mpsc::channel();
                let blocker = tokio::task::spawn_blocking(move || {
                    parked.send(()).expect("signal the worker is parked");
                    held.recv().expect("release the worker");
                });
                entered.await.expect("blocking worker entered");
                let finish = state.finish_write(&observer, commit_key);
                tokio::pin!(finish);
                let ready = futures::poll!(finish.as_mut()).is_ready();
                let rows_on_return = ready.then(|| state.published().rows);
                release.send(()).expect("release the worker");
                blocker.await.expect("join the worker");
                let rows_on_return = if let Some(published) = rows_on_return {
                    published
                } else {
                    finish.await;
                    state.published().rows
                };
                returned_while_blocked.push((name, ready));
                let expected = if name == "object-native" { rows } else { 0 };
                eprintln!("{name}: ready while sorting was blocked={ready}, rows published on return={rows_on_return}");
                assert_eq!(rows_on_return, expected, "{name}: published rows on return");

                tokio::time::timeout(Duration::from_secs(30), async {
                    while !state.published().covers("table/snapshot/large.vortex") {
                        tokio::time::sleep(Duration::from_millis(10)).await;
                    }
                })
                .await
                .expect("the finished run covers the file");
                assert_eq!(state.published().rows, rows, "{name} indexes every row");
            }
            eprintln!("Append returned while sorting was blocked: {returned_while_blocked:?}");
            assert_eq!(
                returned_while_blocked,
                [
                    ("object-native", false),
                    ("staged", true),
                    ("SQLite", true),
                    ("unpersisted", true)
                ]
            );
        });
    }

    fn tenant_values(values: &[i64]) -> impl Fn(&str) -> Option<Vec<ScalarValue>> + '_ {
        move |column: &str| {
            (column == "tenant").then(|| {
                values
                    .iter()
                    .map(|v| ScalarValue::Int64(Some(*v)))
                    .collect()
            })
        }
    }

    fn probe(
        state: &Arc<LookupIndexState>,
        view: &Arc<LookupIndexView>,
        values_for: &dyn Fn(&str) -> Option<Vec<ScalarValue>>,
    ) -> LookupProbe {
        match state.pinned_keys(view, values_for) {
            Ok(keys) => state.probe(view, &keys, None),
            Err(explain) => LookupProbe::Fallback(*explain),
        }
    }

    fn selection(probe: LookupProbe) -> LookupSelection {
        match probe {
            LookupProbe::Selection(selection) => selection,
            LookupProbe::Fallback(explain) => panic!("expected a selection, got {explain:?}"),
        }
    }

    fn group(names: &[&str]) -> Vec<FileGroup> {
        vec![FileGroup::new(
            names
                .iter()
                .map(|name| PartitionedFile::new(path(name).to_string(), 1))
                .collect(),
        )]
    }

    fn no_table_plans() -> Arc<dyn VortexAccessPlanProvider> {
        Arc::new(NoPlans)
    }

    #[derive(Debug)]
    struct NoPlans;

    impl VortexAccessPlanProvider for NoPlans {
        fn access_plan_for_file(&self, _: &PartitionedFile) -> Option<Arc<VortexAccessPlan>> {
            None
        }

        fn adjust_statistics(&self, _: &ObjectMeta, statistics: Statistics) -> Statistics {
            statistics
        }
    }

    /// `(file, position)` rows of one key.
    type FileRows = Vec<(String, u64)>;

    /// Every write, file roll and batch boundary lands where a brute-force
    /// map of the written rows says, for single and composite keys, single
    /// values and `IN` lists, and NULL keys never match.
    #[tokio::test]
    async fn written_rows_probe_like_a_brute_force_map() {
        let pool = unbounded_pool();
        let state = keyed_state(&pool);
        let mut truth: std::collections::BTreeMap<(i64, Option<String>), FileRows> =
            std::collections::BTreeMap::new();
        for write_no in 0..3_i64 {
            let mut batches = Vec::new();
            for file_no in 0..2 {
                let file = format!("w{write_no}_p00{file_no}_00000.vortex");
                let mut first = 0_u64;
                for batch_no in 0..3_i64 {
                    let rows = 50;
                    let tenants: Vec<Option<i64>> = (0..rows)
                        .map(|row| (row % 11 != 0).then_some((row * 7 + batch_no + write_no) % 13))
                        .collect();
                    let services: Vec<Option<String>> = (0..rows)
                        .map(|row| (row % 5 != 0).then(|| format!("s{}", row % 3)))
                        .collect();
                    let service_refs: Vec<Option<&str>> =
                        services.iter().map(Option::as_deref).collect();
                    for (row, tenant) in tenants.iter().enumerate() {
                        if let Some(tenant) = tenant {
                            truth
                                .entry((*tenant, services[row].clone()))
                                .or_default()
                                .push((file.clone(), first + row as u64));
                        }
                    }
                    batches.push((file.clone(), first, keyed_batch(&tenants, &service_refs)));
                    first += rows.cast_unsigned();
                }
            }
            let batches: Vec<(&str, u64, RecordBatch)> = batches
                .iter()
                .map(|(file, first, batch)| (file.as_str(), *first, batch.clone()))
                .collect();
            write(&state, &batches).await;
        }
        let view = state.published();
        let flatten = |per_file: &HashMap<String, Vec<u64>>| {
            let mut rows: Vec<(String, u64)> = per_file
                .iter()
                .flat_map(|(file, positions)| positions.iter().map(|p| (file.clone(), *p)))
                .collect();
            rows.sort();
            rows
        };
        // Single tenants, and IN lists of them.
        for tenants in [
            vec![0],
            vec![5],
            vec![12],
            vec![99],
            vec![1, 4, 9],
            vec![3, 3, 99],
        ] {
            let hit = selection(probe(&state, &view, &tenant_values(&tenants)));
            let mut expected: Vec<(String, u64)> = truth
                .iter()
                .filter(|((tenant, _), _)| tenants.contains(tenant))
                .flat_map(|(_, rows)| rows.clone())
                .collect();
            expected.sort();
            expected.dedup();
            assert_eq!(flatten(&hit.per_file), expected, "tenants {tenants:?}");
        }
        // Composite keys: every (tenant, service) combination, and a NULL.
        let composite = |tenant: i64, services: &[Option<&str>]| {
            let services: Vec<ScalarValue> = services
                .iter()
                .map(|service| ScalarValue::Utf8(service.map(str::to_string)))
                .collect();
            move |column: &str| match column {
                "tenant" => Some(vec![ScalarValue::Int64(Some(tenant))]),
                "service" => Some(services.clone()),
                _ => None,
            }
        };
        for tenant in 0..13 {
            let values = composite(tenant, &[Some("s0"), Some("s2"), None]);
            // The single-column key is declared first, so pin it out.
            let shape = state.matched_shape(&values).expect("a key");
            assert_eq!(state.shape_label(shape), "tenant");
            let keys = key_tuples(&["tenant".to_string(), "service".to_string()], &values)
                .expect("bounded");
            let encoded = state.shapes.load()[1].encode_keys(&keys).expect("encodes");
            assert_eq!(encoded.iter().filter(|key| key.is_none()).count(), 1);
            let hit = view
                .probe_keys(1, &encoded, None, None, None)
                .expect("unbounded");
            let mut expected: Vec<(String, u64)> = ["s0", "s2"]
                .iter()
                .filter_map(|service| truth.get(&(tenant, Some((*service).to_string()))))
                .flatten()
                .cloned()
                .collect();
            expected.sort();
            assert_eq!(flatten(&hit.per_file), expected, "tenant {tenant}");
        }
        // A NULL literal matches nothing.
        let null = |column: &str| (column == "tenant").then(|| vec![ScalarValue::Int64(None)]);
        assert!(selection(probe(&state, &view, &null)).per_file.is_empty());
    }

    /// Every key persists its runs in a directory of its own, named by a
    /// 128-bit digest; keys that shared one would load each other's runs, so
    /// a set of directories with a repeat is refused.
    #[test]
    fn every_key_persists_in_a_directory_of_its_own() {
        let pool = unbounded_pool();
        let state = keyed_state(&pool);
        let dirs: Vec<String> = state
            .shapes
            .load()
            .iter()
            .map(|shape| shape.persisted_dir())
            .collect();
        assert_eq!(dirs.len(), 2);
        assert!(
            dirs.iter()
                .all(|dir| dir.len() == 32 && dir.chars().all(|c| c.is_ascii_hexdigit())),
            "{dirs:?}"
        );
        assert!(distinct_dirs(dirs.iter().map(String::as_str)), "{dirs:?}");
        assert!(!distinct_dirs(
            [dirs[0].as_str(), dirs[1].as_str(), dirs[0].as_str()].into_iter()
        ));
    }

    #[tokio::test]
    async fn a_scan_reads_uncovered_files_in_full_and_narrows_covered_ones() {
        let pool = unbounded_pool();
        let state = keyed_state(&pool);
        write(
            &state,
            &[(
                "a.vortex",
                0,
                keyed_batch(&[Some(1), Some(2), Some(1)], &[None, None, None]),
            )],
        )
        .await;
        let view = state.published();
        assert!(view.covers(path("a.vortex").as_ref()));
        assert!(
            view.covers("another/dir/a.vortex"),
            "coverage follows the file name, not the directory it moved to"
        );
        assert!(!view.covers(path("b.vortex").as_ref()));

        // Key 1 is at rows 0 and 2 of `a`; `b` is unindexed, so read whole.
        let (groups, provider, explain, uncovered) =
            selection(probe(&state, &view, &tenant_values(&[1])))
                .restrict(group(&["a.vortex", "b.vortex"]), no_table_plans());
        assert!(uncovered);
        assert_eq!(
            explain.outcome,
            LookupIndexExplainOutcome::Probed(Coverage::Partial)
        );
        assert_eq!(
            (explain.candidate_files, explain.uncovered_files),
            (Some(2), Some(1)),
            "the uncovered file is a candidate, and reported as read in full"
        );
        let files: Vec<&PartitionedFile> = groups.iter().flat_map(FileGroup::iter).collect();
        assert_eq!(files.len(), 2);
        let provider = provider.expect("a selection");
        let plan_a = provider.access_plan_for_file(files[0]).expect("covered");
        assert_eq!(
            format!("{:?}", plan_a.selection()),
            format!(
                "{:?}",
                Some(&include_by_index(&Buffer::from(vec![0_u64, 2])))
            ),
        );
        assert!(
            provider.access_plan_for_file(files[1]).is_none(),
            "an uncovered file is read as the table reads it"
        );

        // A key in no covered file drops `a` but still reads `b`: the coverage
        // is partial.
        let (groups, _, explain, uncovered) = selection(probe(&state, &view, &tenant_values(&[7])))
            .restrict(group(&["a.vortex", "b.vortex"]), no_table_plans());
        assert!(uncovered);
        assert_eq!(
            explain.outcome,
            LookupIndexExplainOutcome::Probed(Coverage::Partial)
        );
        assert_eq!(
            (explain.candidate_files, explain.uncovered_files),
            (Some(1), Some(1))
        );
        let names: Vec<String> = groups
            .iter()
            .flat_map(FileGroup::iter)
            .map(|file| file.object_meta.location.to_string())
            .collect();
        assert_eq!(names, vec![path("b.vortex").to_string()]);

        // Only covered files: full coverage, and an answer of no rows reads
        // nothing.
        let (groups, provider, explain, uncovered) =
            selection(probe(&state, &view, &tenant_values(&[7])))
                .restrict(group(&["a.vortex"]), no_table_plans());
        assert!(!uncovered && groups.is_empty() && provider.is_none());
        assert_eq!(
            explain.outcome,
            LookupIndexExplainOutcome::Probed(Coverage::Full)
        );

        // Only uncovered files: nothing to narrow.
        let (_, provider, explain, uncovered) =
            selection(probe(&state, &view, &tenant_values(&[1])))
                .restrict(group(&["b.vortex"]), no_table_plans());
        assert!(uncovered && provider.is_none());
        assert_eq!(
            explain.outcome,
            LookupIndexExplainOutcome::Probed(Coverage::Unindexed)
        );
        assert_eq!(
            (explain.candidate_files, explain.uncovered_files),
            (Some(1), Some(1))
        );
    }

    /// A lookup over several snapshots is counted once, with the coverage
    /// `EXPLAIN` reports for the whole scan: a current snapshot the index
    /// covers and a protected one it does not make a partly covered lookup,
    /// and a current snapshot with no files leaves the protected one's `none`.
    #[tokio::test]
    async fn a_lookup_over_several_snapshots_is_counted_with_its_merged_coverage() {
        let pool = unbounded_pool();
        let state = keyed_state(&pool);
        write(&state, &[("a.vortex", 0, keyed_batch(&[Some(1)], &[None]))]).await;
        let view = state.published();
        let counts = |state: &LookupIndexState| {
            let counters = state.counters.snapshot(0);
            (counters.none, counters.partial, counters.full)
        };
        for (current, protected, expected) in [
            (&["a.vortex"][..], &["b.vortex"][..], Coverage::Partial),
            (&[][..], &["b.vortex"][..], Coverage::Unindexed),
        ] {
            let before = counts(&state);
            let selection = selection(probe(&state, &view, &tenant_values(&[1])));
            let (_, _, protected_explain, _) = selection
                .clone()
                .restrict(group(protected), no_table_plans());
            let (_, _, current_explain, _) = selection.restrict(group(current), no_table_plans());
            let explain = current_explain.merge(protected_explain);
            state.record_lookup(&explain);
            let after = counts(&state);
            let recorded = (after.0 - before.0, after.1 - before.1, after.2 - before.2);
            let reported = match explain.outcome {
                LookupIndexExplainOutcome::Probed(Coverage::Unindexed) => (1, 0, 0),
                LookupIndexExplainOutcome::Probed(Coverage::Partial) => (0, 1, 0),
                LookupIndexExplainOutcome::Probed(Coverage::Full) => (0, 0, 1),
                LookupIndexExplainOutcome::NotApplicable => (0, 0, 0),
            };
            assert_eq!(
                explain.outcome,
                LookupIndexExplainOutcome::Probed(expected),
                "{current:?} + {protected:?}"
            );
            assert_eq!(
                recorded, reported,
                "{current:?} + {protected:?}: the metric matches EXPLAIN"
            );
        }
    }

    /// A scan over several snapshots, one of them read in full, is one
    /// decision: partly covered, with the snapshot read in full counted among
    /// its candidate and uncovered files. Two fully covered snapshots stay
    /// full, and two unindexed ones stay none.
    #[test]
    fn a_selection_merged_with_an_unindexed_snapshot_counts_its_files() {
        let full = |files: usize| LookupIndexExplain {
            uncovered_files: Some(0),
            indexed_files: Some(files),
            ..LookupIndexExplain::selection(
                "TenantId".to_string(),
                LookupIndexExplainOutcome::Probed(Coverage::Full),
                Some(files),
                4,
            )
        };
        let unindexed = LookupIndexExplain {
            candidate_files: Some(3),
            uncovered_files: Some(3),
            indexed_files: Some(0),
            candidate_rows: None,
            ..LookupIndexExplain::selection(
                "TenantId".to_string(),
                LookupIndexExplainOutcome::Probed(Coverage::Unindexed),
                None,
                0,
            )
        };
        assert_eq!(
            full(2).merge(full(1)).outcome,
            LookupIndexExplainOutcome::Probed(Coverage::Full)
        );
        assert_eq!(
            unindexed.clone().merge(unindexed.clone()).outcome,
            LookupIndexExplainOutcome::Probed(Coverage::Unindexed)
        );
        for merged in [full(2).merge(unindexed.clone()), unindexed.merge(full(2))] {
            assert_eq!(
                merged.outcome,
                LookupIndexExplainOutcome::Probed(Coverage::Partial)
            );
            assert_eq!(
                (
                    merged.candidate_files,
                    merged.uncovered_files,
                    merged.candidate_rows
                ),
                (Some(5), Some(3), Some(4)),
                "{merged:?}"
            );
        }
    }

    #[tokio::test]
    async fn retired_files_release_their_memory() {
        let pool = unbounded_pool();
        let state = keyed_state(&pool);
        write(
            &state,
            &[("a.vortex", 0, keyed_batch(&[Some(1)], &[Some("x")]))],
        )
        .await;
        write(
            &state,
            &[("b.vortex", 0, keyed_batch(&[Some(2)], &[Some("y")]))],
        )
        .await;
        let charged = state.counters().index_bytes;
        assert!(charged > 0, "published runs are charged");
        assert_eq!(pool.reserved() as u64, charged);
        let reconcile = |generation: u64, live: &[&str]| {
            let live: Vec<String> = live.iter().map(|name| path(name).to_string()).collect();
            state.reconcile(
                "snapshot",
                FileSetVersion {
                    dir_generation: generation,
                    listing_epoch: 0,
                    protected: 0,
                },
                live.iter().map(String::as_str),
            );
        };
        reconcile(1, &["a.vortex", "b.vortex"]);
        // `a` was compacted away.
        reconcile(2, &["b.vortex"]);
        let view = state.published();
        assert!(!view.covers("a.vortex") && view.covers("b.vortex"));
        let after = state.counters().index_bytes;
        assert!(
            after < charged,
            "{after} bytes still charged after retiring a run of {charged}"
        );
        assert_eq!(pool.reserved() as u64, after);
        reconcile(3, &[]);
        assert_eq!(state.counters().index_bytes, 0);
        assert_eq!(pool.reserved(), 0);
    }

    #[tokio::test]
    async fn a_write_the_pool_cannot_fit_stays_uncovered() {
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(64));
        let state = keyed_state(&pool);
        let tenants: Vec<Option<i64>> = (0..1_000).map(Some).collect();
        let services: Vec<Option<&str>> = vec![Some("s"); 1_000];
        write(&state, &[("a.vortex", 0, keyed_batch(&tenants, &services))]).await;
        assert!(!state.published().covers("a.vortex"));
        let counters = state.counters();
        assert_eq!(
            (counters.builds_published, counters.builds_unpublished),
            (0, 1)
        );
        assert_eq!(pool.reserved(), 0, "the refused write released its memory");
    }

    #[tokio::test]
    async fn a_failed_write_publishes_nothing() {
        use vortex_datafusion::VortexWriteObserver;
        let pool = unbounded_pool();
        let state = keyed_state(&pool);
        let observer = state.write_observer(false);
        observer.batch_written(&path("a.vortex"), 0, &keyed_batch(&[Some(1)], &[None]));
        // A batch without the key columns cannot be indexed.
        let other = RecordBatch::try_new(
            Arc::new(arrow_schema::Schema::new(vec![Field::new(
                "value",
                DataType::Int64,
                false,
            )])),
            vec![Arc::new(Int64Array::from(vec![1]))],
        )
        .expect("batch");
        observer.batch_written(&path("a.vortex"), 1, &other);
        state.finish_write(&observer, None).await;
        assert!(
            !state.published().covers("a.vortex"),
            "a run missing rows is never published"
        );
    }

    #[tokio::test]
    async fn a_runtime_probe_selects_in_covered_files_and_requests_the_rest() {
        let pool = unbounded_pool();
        let state = keyed_state(&pool);
        write(
            &state,
            &[(
                "a.vortex",
                0,
                keyed_batch(&[Some(1), Some(2), Some(1)], &[None, None, None]),
            )],
        )
        .await;
        let builds = BuildRequests::default();
        let scan_files: Arc<[ObjectMeta]> = Arc::new([
            scan_file(path("a.vortex").as_ref()),
            scan_file(path("b.vortex").as_ref()),
        ]);
        let provider = DynamicLookupAccessPlanProvider::new(
            Arc::clone(&state),
            state.published(),
            scan_files,
            Some(builds.callback()),
        );
        let column = Arc::new(Column::new("tenant", 0)) as Arc<dyn PhysicalExpr>;
        let predicate = completed_dynamic_filter(&column, &[1]);
        let file = |name: &str| PartitionedFile::new(path(name).to_string(), 1);
        let evaluator = crate::provider::predicate_cache::tests::no_evaluator();
        let covered = provider
            .runtime_access_plan_for_file(&file("a.vortex"), Some(&predicate), &evaluator)
            .await
            .expect("a covered file is selected");
        assert_eq!(
            format!("{:?}", covered.selection()),
            format!(
                "{:?}",
                Some(&include_by_index(&Buffer::from(vec![0_u64, 2])))
            ),
        );
        assert!(
            provider
                .runtime_access_plan_for_file(&file("b.vortex"), Some(&predicate), &evaluator)
                .await
                .is_none(),
            "an uncovered file is read as planned"
        );
        assert_eq!(
            builds.count(),
            1,
            "the uncovered file is sent to be indexed"
        );
        assert_eq!(
            state.counters().partial,
            1,
            "one probe per filter generation"
        );
    }

    /// The files at the bottom of `plan`'s chain of single-child nodes.
    fn planned_files(plan: &Arc<dyn datafusion::physical_plan::ExecutionPlan>) -> Vec<String> {
        use datafusion_datasource::file_scan_config::FileScanConfig;
        use datafusion_datasource::source::DataSourceExec;
        if let Some(config) = plan
            .downcast_ref::<DataSourceExec>()
            .and_then(|scan| scan.data_source().downcast_ref::<FileScanConfig>())
        {
            return config
                .file_groups
                .iter()
                .flat_map(FileGroup::iter)
                .map(|file| file.object_meta.location.to_string())
                .collect();
        }
        plan.children()
            .into_iter()
            .flat_map(planned_files)
            .collect()
    }

    /// A runtime-restricted scan of two indexed files, holding keys 1 and 2,
    /// whose hash-join filter has not been published yet, with that filter
    /// and its key column.
    async fn restricted_scan_of_two_files() -> (
        super::super::runtime_restricted_scan::RuntimeRestrictedScanExec,
        Arc<DynamicFilterPhysicalExpr>,
        Arc<dyn PhysicalExpr>,
    ) {
        use datafusion::datasource::physical_plan::ParquetSource;
        use datafusion_datasource::file_scan_config::FileScanConfigBuilder;
        use datafusion_datasource::source::DataSourceExec;
        use datafusion_execution::object_store::ObjectStoreUrl;

        let pool = unbounded_pool();
        let state = keyed_state(&pool);
        write(
            &state,
            &[
                ("a.vortex", 0, keyed_batch(&[Some(1)], &[None])),
                ("b.vortex", 0, keyed_batch(&[Some(2)], &[None])),
            ],
        )
        .await;
        let provider = Arc::new(DynamicLookupAccessPlanProvider::new(
            Arc::clone(&state),
            state.published(),
            Arc::new([
                scan_file(path("a.vortex").as_ref()),
                scan_file(path("b.vortex").as_ref()),
            ]),
            None,
        ));
        let column = Arc::new(Column::new("tenant", 0)) as Arc<dyn PhysicalExpr>;
        let dynamic = Arc::new(DynamicFilterPhysicalExpr::new(
            vec![Arc::clone(&column)],
            Arc::new(Literal::new(ScalarValue::Boolean(Some(true)))),
        ));
        let file = |name: &str| PartitionedFile::new(path(name).to_string(), 1);
        let input = DataSourceExec::from_data_source(
            FileScanConfigBuilder::new(
                ObjectStoreUrl::local_filesystem(),
                Arc::new(
                    ParquetSource::new(keyed_schema())
                        .with_predicate(Arc::clone(&dynamic) as Arc<dyn PhysicalExpr>),
                ),
            )
            .with_file_groups(vec![
                FileGroup::new(vec![file("a.vortex")]),
                FileGroup::new(vec![file("b.vortex")]),
            ])
            .build(),
        );
        (
            super::super::runtime_restricted_scan::RuntimeRestrictedScanExec::new(input, provider),
            dynamic,
            column,
        )
    }

    /// Regression test: a partition that starts after the join publishes its
    /// keys runs the scan a partition that started before them chose. A file
    /// scan's partitions drain one queue of files per plan, so the narrowed
    /// scan it would otherwise run reads files the unrestricted scan's
    /// partitions also read. TPC-H q11 over an index on `supplier.s_nationkey`
    /// read every German supplier twice that way and returned 6 of its 1048
    /// rows.
    #[tokio::test]
    async fn a_partition_starting_after_the_keys_runs_the_scan_chosen_before_them() {
        let (scan, dynamic, column) = restricted_scan_of_two_files().await;

        let before_keys = scan
            .chosen_scan()
            .await
            .expect("the first partition's scan");
        dynamic
            .update(tenant_in_list(&column, &[1]))
            .expect("the build side's keys");
        dynamic.mark_complete();
        let after_keys = scan
            .chosen_scan()
            .await
            .expect("the second partition's scan");

        assert_eq!(
            planned_files(&before_keys),
            vec![
                "table/snapshot/a.vortex".to_string(),
                "table/snapshot/b.vortex".to_string()
            ],
            "with no keys published the scan reads every file"
        );
        assert!(
            Arc::ptr_eq(&before_keys, &after_keys),
            "the second partition ran a separately narrowed scan over {:?}, which the first \
             partition's unrestricted scan also reads",
            planned_files(&after_keys)
        );
    }

    /// Regression test: every partition of one execution runs the scan the
    /// first partition chose, even when a later probe resolves the same keys to
    /// a new selection, as a new generation of the filter does.
    #[tokio::test]
    async fn every_partition_of_a_restricted_scan_runs_the_plan_the_first_chose() {
        let (scan, dynamic, column) = restricted_scan_of_two_files().await;
        dynamic
            .update(tenant_in_list(&column, &[1]))
            .expect("the build side's keys");
        dynamic.mark_complete();

        let first = scan
            .chosen_scan()
            .await
            .expect("the first partition's scan");
        dynamic
            .update(tenant_in_list(&column, &[1]))
            .expect("the same keys, a later generation");
        let second = scan
            .chosen_scan()
            .await
            .expect("the second partition's scan");

        assert_eq!(
            planned_files(&first),
            vec!["table/snapshot/a.vortex".to_string()],
            "the index narrows the scan to the file holding key 1"
        );
        assert!(
            Arc::ptr_eq(&first, &second),
            "the second partition ran a separately narrowed scan, which reads {:?} again",
            planned_files(&second)
        );
    }

    #[tokio::test]
    async fn a_claim_dropped_before_its_build_runs_frees_the_slot() {
        let pool = unbounded_pool();
        let state = keyed_state(&pool);
        let claim = state.claim_build().expect("first claim");
        assert!(state.claim_build().is_none(), "one build at a time");
        drop(claim);
        let claim = state
            .claim_build()
            .expect("a dropped claim frees the slot without delaying the next");
        claim.unpublished();
        assert!(
            state.claim_build().is_none(),
            "a build that published nothing delays the next"
        );
        assert_eq!(state.counters().builds_started, 2);
        assert_eq!(state.counters().builds_unpublished, 1);
    }

    #[test]
    fn nested_key_columns_are_refused() {
        let nested = DataType::List(Arc::new(Field::new("item", DataType::Int64, true)));
        assert!(supported_key_type(&nested).is_err());
        for supported in [
            DataType::Int64,
            DataType::Utf8,
            DataType::Utf8View,
            DataType::Decimal128(20, 2),
            DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8)),
        ] {
            supported_key_type(&supported).expect("indexable");
        }
    }
}
