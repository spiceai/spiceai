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

//! Delta-write encoding levels (`cayenne_delta_encoding`).
//!
//! ## Why delta writes get their own encoding policy
//!
//! Fresh CDC/append snapshot files and compaction outputs are different
//! workloads wearing the same encoder. A staged CDC delta is small, written
//! on the ingestion hot path, read a handful of times, and then folded into a
//! properly-encoded file by the tiered compactor — its encoding quality buys
//! almost nothing. A compaction output is the long-lived artifact whose
//! encoding pays for scan throughput, storage footprint, and (on S3) egress.
//!
//! Every delta write pays the Vortex `BtrBlocks` per-file encoder-strategy
//! search (per column, with FSST symbol-table training for strings) for an
//! encoding that is discarded at the next compaction pass. Local micro-benches
//! showed this cost to be small per 2k-row delta on a laptop; the per-level
//! design exists for the aggregate CPU spent across millions of CDC deltas at
//! production scale, and as an explicit A/B knob for measuring exactly that.
//! This is the storage-engine-universal per-level pattern: `RocksDB` flushes
//! L0 with no/light compression and re-compresses at deeper levels,
//! `ClickHouse` re-compresses on merge, and lakehouse `OPTIMIZE`/compaction
//! rewrites small commits with proper encoding.
//!
//! ## The level scale
//!
//! zstd-style: higher level = more encode effort = better ratio.
//!
//! | level | scheme set |
//! |---|---|
//! | 0 | `Uncompressed` only (canonical arrays; zero search, zero transform) |
//! | 1 | `Sparse` only (near-free detection; constant detection is built into the cascade as of Vortex 0.79) |
//! | 2 | string `Zstd` only — the `auto` light level (one entropy pass over the string residual; numerics stay canonical until compaction); a write's top-level string columns whose first values repeat take the stored JSON columns' set: a dictionary, its codes run-end encoded or bit-packed |
//! | 3 | rich light: dictionaries + cheap numeric schemes (`For`, `BitPacking`, `ZigZag`, `RunEnd`, `Sequence`) + `Zstd` |
//! | 4–6 | full default **minus FSST** (skips symbol-table training, keeps the rest) |
//! | 7–10 | full default `BtrBlocks` cascade (today's behavior; upper levels reserved) |
//!
//! `auto` (the default) encodes every delta at [`AUTO_LIGHT_LEVEL`]: a delta is
//! a transient staged stream (e.g. the off-fence mem-tier checkpoint) that
//! compaction rewrites, so it skips the full cascade regardless of size. Level
//! `7` is the explicit opt-out (byte-for-byte the pre-feature behavior).
//! Maintenance writes ([`WriteClass::Maintenance`]) always use the full default
//! regardless of the configured level.
//!
//! ## Stored JSON key columns
//!
//! The key text and answer columns a file stores for a JSON column
//! (`json_shred::StoredJsonKeys`) are encoded with one fixed scheme set on every
//! write, delta or maintenance, whatever the level: see
//! [`with_stored_json_columns`]. Only the table's own columns follow the levels
//! above.

use std::sync::{Arc, LazyLock};

use arrow::array::{ArrayRef, AsArray, RecordBatch};
use arrow::datatypes::DataType;

use vortex::VortexSessionDefault;
use vortex::array::arrays::{VarBin, VarBinView};
use vortex::array::builders::dict::{DictConstraints, dict_encode_with_constraints};
use vortex::array::{ExecutionCtx, IntoArray};
use vortex::dtype::{DType, FieldPath};
use vortex::error::VortexResult;
use vortex::file::WriteStrategyBuilder;
use vortex::io::session::RuntimeSessionExt as _;
use vortex::layout::LayoutStrategy;
use vortex::layout::layouts::compressed::CompressorPlugin;
use vortex::utils::aliases::hash_set::HashSet;
use vortex_btrblocks::schemes::{float, integer, string};
use vortex_btrblocks::{
    BtrBlocksCompressor, BtrBlocksCompressorBuilder, CompressionSessionExt, SchemeExt, SchemeId,
};
use vortex_session::VortexSession;

/// The session every Cayenne write uses, built once: the default encodings,
/// compression schemes and editions.
///
/// A Vortex writer accepts only the encodings of its session's enabled editions,
/// and fails the write on any other (`Serialized array ID … not permitted by
/// ctx`). Every compressor below starts from this session, which keeps only the
/// schemes whose encodings those editions permit.
///
/// Its writes spawn on the Tokio runtime current where they run, so a write must run inside
/// one; every Cayenne write does. A default session instead binds the runtime found on the
/// thread that first touches it, and has none when that thread is outside Tokio, which fails
/// every later write with `Runtime handle not configured`.
static WRITE_SESSION: LazyLock<VortexSession> =
    LazyLock::new(|| VortexSession::default().with_tokio());

/// The session every Cayenne write format uses: the one its write strategies are built from.
pub(crate) fn write_session() -> VortexSession {
    WRITE_SESSION.clone()
}

/// The writer's default compressor: the session's schemes in the default preset,
/// which leaves out Zstd and Pco.
fn default_compressor() -> BtrBlocksCompressorBuilder {
    BtrBlocksCompressorBuilder::from_session(&WRITE_SESSION)
}

/// The most uncompressed bytes one data block of a string or binary column may reference.
///
/// A data block is the smallest unit Vortex reads, and without a cap a string column's block holds
/// 8,192 rows whatever their width: about 12.5 MiB for ~3 KB JSON documents, all of which a
/// one-row lookup reads and copies (spiceai/spiceai#15323). Over the cap a block is split into
/// power-of-two row counts. Each block, split or not, replays the encodings its column chose for
/// earlier blocks while they still fit, rather than searching again (Vortex's per-column plan
/// reuse). At 4 MiB a ~3 KB/row column reads ~7.5x fewer bytes per lookup for ~7% more bytes on
/// disk; a column whose blocks are under the cap (rows under 512 bytes) is written exactly as
/// without it.
const DATA_BLOCK_MAX_BYTES: usize = 4 << 20;

// Cayenne's point reads are measured with 1 MiB dictionaries. Vortex defaults to 2 MiB.
const DICTIONARY_MAX_BYTES: usize = 1 << 20;

/// About the most uncompressed bytes a data block of a string or binary column holds,
/// from the average size of its rows: the writer adds 8,192 rows at a time until a block
/// has 1 MiB, then splits one over [`DATA_BLOCK_MAX_BYTES`], down to a single row.
pub(super) fn text_data_block_bytes(row_bytes: Option<usize>) -> usize {
    row_bytes.map_or(DATA_BLOCK_MAX_BYTES, |row_bytes| {
        row_bytes
            .saturating_mul(8192)
            .saturating_add(1 << 20)
            .min(DATA_BLOCK_MAX_BYTES)
            .max(row_bytes)
    })
}

/// A write strategy that compresses with `compressor`.
fn write_strategy(compressor: BtrBlocksCompressorBuilder) -> WriteStrategyBuilder {
    WriteStrategyBuilder::from_session(&WRITE_SESSION)
        .with_btrblocks_builder(compressor)
        .with_data_block_max_bytes(Some(DATA_BLOCK_MAX_BYTES as u64))
        .with_dict_max_bytes(DICTIONARY_MAX_BYTES)
}

/// Build a [`BtrBlocksCompressorBuilder`] restricted to the schemes `ids` name.
///
/// Starts from the session's schemes, so the ones whose encodings its editions
/// do not permit stay out, and a scheme the session registers in one version
/// (such as frame-of-reference) is kept whichever version that is. The compact
/// preset leaves Zstd available, which the default preset drops; every scheme
/// outside `ids` is then excluded. With no schemes, anything the cascade cannot
/// shrink falls back to the canonical (uncompressed) encoding.
fn builder_with_schemes(ids: &[SchemeId]) -> BtrBlocksCompressorBuilder {
    let wanted: HashSet<SchemeId> = ids.iter().copied().collect();
    let excluded: Vec<SchemeId> = WRITE_SESSION
        .compression()
        .schemes()
        .iter()
        .map(|scheme| scheme.id())
        .filter(|id| !wanted.contains(id))
        .collect();
    default_compressor()
        .with_compact()
        .exclude_schemes(excluded)
}

use crate::metadata::{
    CompressionStrategy, DELTA_ENCODING_FULL_LEVEL, DELTA_ENCODING_MAX_LEVEL, DeltaEncoding,
};

/// The schemes every stored JSON key and answer column is compressed with.
///
/// These columns hold the values of a JSON column's frequent keys: mostly
/// few-valued strings (paths, pod names, methods, status codes as text) and
/// small integers, a dozen or more columns per JSON column. A dictionary, or
/// frame of reference and bit packing, captures most of their size without the
/// full cascade's search: FSST and `OnPair` symbol training on a sample of every
/// string column and on every dictionary's values, and a trial of every integer
/// and float scheme. The set is the same on every write, so an append and a
/// compaction encode these columns alike.
///
/// - Strings: a dictionary when the values repeat; its values, and a column
///   whose values do not repeat, Zstd-compressed (frames of 8,192 values) when
///   that is smaller. No FSST or `OnPair`.
/// - Integers (`json_get_int` answers, a dictionary's codes): a dictionary when
///   few values repeat, as status codes do, run-end when values come in runs,
///   otherwise frame of reference and bit packing. The writer tries a dictionary
///   for a whole column (its first chunk decides), never per chunk.
///
/// Whether a string column is a dictionary does not follow from these schemes'
/// sizes: [`FewValuesDictionaryProbe`] makes every string column whose first
/// chunk holds few distinct values a dictionary. Run-end still matters for a
/// dictionary's codes: a logs table's resource attributes (a pod's name, its
/// service) repeat on every record of an export, so a block holds a few long
/// runs of a few values, which run-end codes store in a few bytes.
/// - Floats (`json_get_float` answers): ALP, which turns the decimal numbers a
///   JSON document spells into integers, then packs those.
/// - Booleans (`json_get_bool` answers): canonical, a bit per value.
///
/// A constant column is a constant whatever the set (the cascade detects it
/// first). The schemes keep the session's registration order, which breaks
/// ties between schemes that compress equally.
fn stored_json_column_schemes() -> BtrBlocksCompressorBuilder {
    builder_with_schemes(&[
        integer::FoRScheme::v1().id(),
        integer::BitPackingScheme::v1().id(),
        integer::IntDictScheme.id(),
        integer::RunEndScheme.id(),
        float::ALPScheme.id(),
        string::StringDictScheme.id(),
        string::ZstdScheme.id(),
    ])
}

/// The layout strategy every stored JSON key and answer column is written with
/// ([`stored_json_column_schemes`], with the table columns' data block cap).
/// Built once: a strategy holds no state of its own, so every column of every
/// write shares it, as a file's columns share the table columns' strategy.
static STORED_JSON_COLUMN_STRATEGY: LazyLock<Arc<dyn LayoutStrategy>> = LazyLock::new(|| {
    write_strategy(stored_json_column_schemes())
        .with_probe_compressor(FewValuesDictionaryProbe {
            schemes: stored_json_column_schemes().build(),
        })
        .build()
});

/// Decides which stored string columns the Vortex writer stores as dictionary
/// layouts: every column whose first chunk holds at most one distinct value per
/// [`REPEATS_PER_VALUE`] values, whatever another encoding would save.
///
/// The writer's dictionary layout probes a column's first chunk with this
/// compressor and keeps the dictionary layout for the whole column only when the
/// result is a dictionary; otherwise it writes the column with the scheme set as
/// it is. Left to the scheme set, the choice follows size alone. For values that
/// come in long runs, Zstd frames of the strings can be smaller than a
/// dictionary even with run-end codes (five short node names over 30,000 rows),
/// and a first chunk of one value compresses to a constant, not a dictionary.
/// Either way the whole column became Zstd frames, which a scan decompresses in
/// full for any row it reads and cannot return as an Arrow dictionary, so a
/// `GROUP BY` of the answer grouped on expanded strings. A stored column exists
/// to make reads cheap, so a column of few values is always a dictionary; a
/// column of many values (an id, a message) is probed by the scheme set as
/// before and stays Zstd frames.
///
/// The answer is a dictionary encoding of the first chunk, which the writer
/// only inspects for its kind: the layout encodes every chunk itself. Integer
/// columns keep the scheme set's own choice, which tries a dictionary of its
/// own (`IntDictScheme`).
struct FewValuesDictionaryProbe {
    schemes: BtrBlocksCompressor,
}

impl FewValuesDictionaryProbe {
    /// `chunk` as a dictionary when it is a canonical string or binary array of
    /// at most one distinct value per [`REPEATS_PER_VALUE`] values, else `None`.
    fn few_values_dictionary(
        chunk: &vortex::array::ArrayRef,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<Option<vortex::array::ArrayRef>> {
        if !matches!(chunk.dtype(), DType::Utf8(_) | DType::Binary(_))
            || !(chunk.is::<VarBinView>() || chunk.is::<VarBin>())
        {
            return Ok(None);
        }
        let constraints = DictConstraints {
            max_bytes: DICTIONARY_MAX_BYTES,
            max_len: (chunk.len() / REPEATS_PER_VALUE).max(1),
        };
        // A constrained encoder stops at the first value past either bound, so a
        // column of many values costs this check a prefix of its first chunk.
        let dictionary = dict_encode_with_constraints(chunk, &constraints, ctx)?;
        Ok((dictionary.len() == chunk.len()).then(|| dictionary.into_array()))
    }
}

impl CompressorPlugin for FewValuesDictionaryProbe {
    fn compress_chunk(
        &self,
        chunk: &vortex::array::ArrayRef,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<vortex::array::ArrayRef> {
        match Self::few_values_dictionary(chunk, ctx)? {
            Some(dictionary) => Ok(dictionary),
            None => self.schemes.compress_chunk(chunk, ctx),
        }
    }

    /// Each chunk is decided on its own: the probe's answer is a property of the
    /// chunk's values, not an encoding search a group of chunks could share, and
    /// the writer probes only one chunk.
    fn compress_chunks(
        &self,
        chunks: &[vortex::array::ArrayRef],
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<Vec<vortex::array::ArrayRef>> {
        chunks
            .iter()
            .map(|chunk| self.compress_chunk(chunk, ctx))
            .collect()
    }
}

/// `strategy`, writing each of `columns` (the names of a write's stored JSON key
/// and answer columns, and of its string columns at the light level; top-level
/// fields of its files) with the stored columns' own scheme set
/// ([`stored_json_column_schemes`]) and every other column as `strategy` does.
///
/// Every write that stores key columns names them before its first file opens
/// (`CayenneTableProvider::sample_stored_json_keys`), so the policy is set per
/// write, by name, through [`WriteStrategyBuilder::with_field_writer`].
pub(crate) fn with_stored_json_columns<'a>(
    strategy: WriteStrategyBuilder,
    columns: impl IntoIterator<Item = &'a str>,
) -> WriteStrategyBuilder {
    columns.into_iter().fold(strategy, |strategy, column| {
        strategy.with_field_writer(
            FieldPath::from_name(column),
            Arc::clone(&STORED_JSON_COLUMN_STRATEGY),
        )
    })
}

/// The write strategy for a write at `level` whose files store `stored_columns`
/// (none for a write without stored JSON key columns), or `None` when the
/// session's own strategy, the table's full tier, is exactly it.
#[must_use]
pub fn write_strategy_for<'a>(
    level: u8,
    compression: &CompressionStrategy,
    stored_columns: impl IntoIterator<Item = &'a str>,
) -> Option<WriteStrategyBuilder> {
    write_strategy_for_columns(level, compression, stored_columns, [])
}

/// [`write_strategy_for`] for a write whose top-level string columns of few
/// values are `string_columns` ([`repeating_string_columns`]). At
/// [`AUTO_LIGHT_LEVEL`] each of them is written with the stored columns' scheme
/// set ([`stored_json_column_schemes`]): a dictionary when its first chunk holds
/// few values ([`FewValuesDictionaryProbe`]), its codes run-end encoded or
/// bit-packed, otherwise Zstd. The level's own set, Zstd alone, would store
/// a column of few values as Zstd frames of its strings, which a scan expands
/// row by row; as a dictionary the column is smaller and a scan can hand it
/// over as an Arrow dictionary (`JsonKeyColumn::table_column_dictionary`). The
/// other levels keep their own string schemes: below it a level asks for less
/// work than a dictionary, and above it every level already tries one.
#[must_use]
pub fn write_strategy_for_columns<'a>(
    level: u8,
    compression: &CompressionStrategy,
    stored_columns: impl IntoIterator<Item = &'a str>,
    string_columns: impl IntoIterator<Item = &'a str>,
) -> Option<WriteStrategyBuilder> {
    let mut columns = stored_columns
        .into_iter()
        .chain(
            string_columns
                .into_iter()
                .filter(|_| level == AUTO_LIGHT_LEVEL),
        )
        .peekable();
    let strategy = strategy_builder_for_level(level);
    if columns.peek().is_none() {
        return strategy;
    }
    let strategy = strategy.unwrap_or_else(|| full_strategy_builder_for(compression));
    Some(with_stored_json_columns(strategy, columns))
}

/// Rows of a write's head [`repeating_string_columns`] reads per column.
const REPEAT_SAMPLE_ROWS: usize = 4_096;

/// How many sampled values a string column needs per distinct value to count as
/// one of few values ([`repeating_string_columns`]).
const REPEATS_PER_VALUE: usize = 8;

/// The top-level string columns of `head`, the first batches of a write, whose
/// values repeat: among the first [`REPEAT_SAMPLE_ROWS`] non-NULL values, at
/// least [`REPEATS_PER_VALUE`] per distinct value. At [`AUTO_LIGHT_LEVEL`] these
/// are written as dictionaries ([`write_strategy_for_columns`]); every other
/// string column keeps the level's Zstd.
///
/// A column whose values seldom repeat — a JSON document, a log message, an
/// identifier — would not be stored as a dictionary anyway, and trying one
/// costs the write a dictionary estimate on its first chunk. Counting stops
/// at the first distinct value past the bound, so such a column costs this
/// check a few hundred hashes. A column with no non-NULL value in the head is
/// left to the level's own schemes.
#[must_use]
pub(crate) fn repeating_string_columns(head: &[RecordBatch]) -> Vec<String> {
    let Some(schema) = head.first().map(RecordBatch::schema) else {
        return Vec::new();
    };
    schema
        .fields()
        .iter()
        .enumerate()
        .filter(|(index, field)| {
            matches!(
                field.data_type(),
                DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
            ) && values_repeat(head.iter().map(|batch| batch.column(*index)))
        })
        .map(|(_, field)| field.name().clone())
        .collect()
}

/// Whether the first [`REPEAT_SAMPLE_ROWS`] non-NULL values of `columns`, string
/// arrays in order, hold at most one distinct value per [`REPEATS_PER_VALUE`].
fn values_repeat<'a>(columns: impl Iterator<Item = &'a ArrayRef>) -> bool {
    let bound = REPEAT_SAMPLE_ROWS / REPEATS_PER_VALUE;
    let mut distinct: std::collections::HashSet<&[u8]> = std::collections::HashSet::new();
    let mut sampled = 0_usize;
    for column in columns {
        let values: Box<dyn Iterator<Item = Option<&[u8]>>> = match column.data_type() {
            DataType::Utf8 => Box::new(
                column
                    .as_string::<i32>()
                    .iter()
                    .map(|v| v.map(str::as_bytes)),
            ),
            DataType::LargeUtf8 => Box::new(
                column
                    .as_string::<i64>()
                    .iter()
                    .map(|v| v.map(str::as_bytes)),
            ),
            DataType::Utf8View => {
                Box::new(column.as_string_view().iter().map(|v| v.map(str::as_bytes)))
            }
            _ => return false,
        };
        for value in values.flatten() {
            if sampled == REPEAT_SAMPLE_ROWS {
                break;
            }
            sampled += 1;
            if distinct.insert(value) && distinct.len() > bound {
                return false;
            }
        }
    }
    sampled > 0 && distinct.len() * REPEATS_PER_VALUE <= sampled
}

/// Map the table's [`CompressionStrategy`] to the FULL-tier write strategy —
/// the session-level strategy the base `VortexFormat` carries, used by
/// maintenance writes and by delta writes that resolve to a full level.
///
/// `Btrblocks` is the `BtrBlocks` cascade the Vortex writer defaults to, with
/// [`DATA_BLOCK_MAX_BYTES`] applied. `Zstd` replaces the default's FSST and `OnPair`
/// string schemes with Zstd: dictionaries still encode low-cardinality strings, and
/// the cascade picks Zstd for the rest without training a symbol table per chunk.
#[must_use]
pub fn full_strategy_builder_for(strategy: &CompressionStrategy) -> WriteStrategyBuilder {
    write_strategy(full_compressor_for(strategy))
}

/// The compressor of the FULL tier for `strategy`.
fn full_compressor_for(strategy: &CompressionStrategy) -> BtrBlocksCompressorBuilder {
    match strategy {
        CompressionStrategy::Btrblocks => default_compressor(),
        // The default preset leaves out the Zstd string and binary schemes; the
        // compact preset keeps them, along with Pco, which stays out. FSST and
        // OnPair stay out too: the cascade trains both on a sample of every chunk,
        // and on text that Zstd compresses they cost that CPU without being chosen.
        // FSST also encodes binary columns, which binary Zstd takes over.
        CompressionStrategy::Zstd => default_compressor().with_compact().exclude_schemes([
            integer::PcoScheme.id(),
            float::PcoScheme.id(),
            string::FSSTScheme.id(),
            string::OnPairScheme::default().id(),
        ]),
    }
}

/// Classifies a snapshot write for encoding-policy purposes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum WriteClass {
    /// A fresh delta: staged/inline CDC appends, on-conflict snapshot inserts,
    /// inline-memtable flushes. Subject to `cayenne_delta_encoding`.
    Delta,
    /// A maintenance rewrite: compaction outputs, sorted rewrites, overwrites.
    /// Always encoded with the full default strategy — the output is the
    /// long-lived artifact whose encoding quality pays for scan throughput.
    Maintenance,
}

/// Whether a write's encode takes permits from the process-global encode budget
/// (see `write_budget`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum EncodeBudgetUse {
    /// Takes its shards' permits, capped by its class.
    Shared,
    /// Takes none: a refresh's append ([`WritePolicy::REFRESH_APPEND`]), and the
    /// whole-table reclaim of an `auto` table, at any size and on either kind of
    /// delete (see
    /// `CayenneTableProvider::rewrite_current_snapshot_holding_bounded`).
    Exempt,
}

/// How a snapshot write should be treated: the encoding policy it falls under,
/// whether it may fan its encode across shards at all, and whether its encode
/// takes permits from the global encode budget.
///
/// Bundled because both answer "what kind of write is this?", travel together
/// through every write path, and are decided by the same caller at the same
/// point — the one that built the stream.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct WritePolicy {
    pub(crate) class: WriteClass,
    pub(crate) fan_out: crate::provider::table::EncodeFanOut,
    pub(crate) encode_budget: EncodeBudgetUse,
    pub(crate) routing: ShardRouting,
    pub(crate) lookup_runs: LookupRunCommit,
    /// Encode shards this write may run at most, whatever the table's write
    /// concurrency asks for. `None` leaves the fan-out to the table.
    pub(crate) max_shards: Option<usize>,
    /// The caller's stream is already in the table's configured sort order, so
    /// each file the write produces is a sorted run and is attested as one
    /// (see `CayenneTableProvider::sorted_file_order`). A delta write sorts its
    /// own input and needs no declaration.
    pub(crate) sorted_input: bool,
    /// The bytes the write's input holds in memory, when its caller measured
    /// them: a delta's sort then reserves room for all of it rather than
    /// spilling past its base reservation. `None` reserves the base.
    pub(crate) sort_input_bytes: Option<u64>,
    /// The write's files hold rows no published NDV sketch holds, and its
    /// caller records its statistics: each file is committed as unsketched and
    /// named in the statistics accumulator, so the record that publishes the
    /// sketches clears it ([`crate::metadata::TableStatistics::sketched_files`]).
    /// A rewrite of rows already sketched marks nothing; the metastore marks
    /// its files when it replaces unsketched ones.
    pub(crate) marks_unsketched: bool,
    /// The writes of one pass that run side by side, this one included. A
    /// partitioned write holds its share of the rows waiting for an open file
    /// (`MAX_BUFFERED_PARTITION_BYTES` divided by this), so the pass holds no
    /// more than one write would.
    pub(crate) side_by_side_writes: usize,
}

/// Which commit registers the lookup runs a write observes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum LookupRunCommit {
    /// The caller's data commit carries them.
    WithData,
    /// Background sync registers them after the data commit.
    AfterData,
}

/// How a sharded write assigns its input to the shard encoders.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ShardRouting {
    /// Split every batch row-wise on the shard key (configured, inferred, or
    /// the primary key), or on range bounds when the caller supplies them.
    Key,
    /// Hand whole batches to the shards in turn when the table requested no
    /// layout. A row-wise split hashes every row on the single task that feeds
    /// the encoders, which bounds a bulk load's throughput.
    WholeBatch,
}

impl WritePolicy {
    /// A fresh CDC/inline delta, free to shard — the hot ingest shape.
    pub(crate) const DELTA: Self = Self {
        class: WriteClass::Delta,
        fan_out: crate::provider::table::EncodeFanOut::Sized,
        encode_budget: EncodeBudgetUse::Shared,
        routing: ShardRouting::Key,
        lookup_runs: LookupRunCommit::WithData,
        max_shards: None,
        sorted_input: false,
        sort_input_bytes: None,
        marks_unsketched: true,
        side_by_side_writes: 1,
    };

    /// The append of a refresh, written as one, into a table that holds rows. It
    /// encodes at the pace of the refresh's source, for as long as that sends,
    /// and permits held for that time would keep every other table from writing:
    /// it takes none, and is limited to one encoder instead, whatever the table is
    /// partitioned by.
    ///
    /// A first load, into an empty table, is a [`Self::DELTA`] and takes permits:
    /// after a start every table loads at once, and the permits bound the memory
    /// of that.
    pub(crate) const REFRESH_APPEND: Self = Self {
        encode_budget: EncodeBudgetUse::Exempt,
        max_shards: Some(1),
        ..Self::DELTA
    };

    /// A load into an empty table, routed in whole batches. It writes the
    /// table's durable files, as a full refresh's replace does, so it is
    /// maintenance: it encodes at the full level, leaves the encode permits
    /// reserved for deltas free, and finishes its secondary index runs before
    /// it is visible.
    pub(crate) const BULK_LOAD: Self = Self {
        routing: ShardRouting::WholeBatch,
        // New rows, whose statistics the load records.
        marks_unsketched: true,
        ..Self::MAINTENANCE
    };

    /// A maintenance rewrite that may shard: compaction outputs and overwrites
    /// whose output shape carries nothing a reader depends on.
    pub(crate) const MAINTENANCE: Self = Self {
        class: WriteClass::Maintenance,
        fan_out: crate::provider::table::EncodeFanOut::Sized,
        encode_budget: EncodeBudgetUse::Shared,
        routing: ShardRouting::Key,
        lookup_runs: LookupRunCommit::WithData,
        max_shards: None,
        sorted_input: false,
        sort_input_bytes: None,
        marks_unsketched: false,
        side_by_side_writes: 1,
    };

    /// A maintenance rewrite that must emit ONE sequence of files, whatever the
    /// table is configured for. See [`crate::provider::table::EncodeFanOut`].
    pub(crate) const MAINTENANCE_SERIAL: Self = Self {
        class: WriteClass::Maintenance,
        fan_out: crate::provider::table::EncodeFanOut::Serial,
        encode_budget: EncodeBudgetUse::Shared,
        routing: ShardRouting::Key,
        lookup_runs: LookupRunCommit::WithData,
        max_shards: None,
        sorted_input: false,
        sort_input_bytes: None,
        marks_unsketched: false,
        side_by_side_writes: 1,
    };

    /// This policy, for a write of new rows: its files are committed as
    /// unsketched, and named in its statistics.
    pub(crate) const fn marking_unsketched(self) -> Self {
        Self {
            marks_unsketched: true,
            ..self
        }
    }

    /// This policy, for a stream already in the table's configured sort order.
    pub(crate) const fn with_sorted_input(self) -> Self {
        Self {
            sorted_input: true,
            ..self
        }
    }

    /// This policy, with an encode that takes no permit from the global budget.
    pub(crate) const fn without_encode_budget(self) -> Self {
        Self {
            encode_budget: EncodeBudgetUse::Exempt,
            ..self
        }
    }
}

/// Level used for every [`WriteClass::Maintenance`] write: the full default
/// `BtrBlocks` cascade. Aliases the metadata constant so the config default
/// and the mapping boundary can't drift apart.
pub const FULL_LEVEL: u8 = DELTA_ENCODING_FULL_LEVEL;

/// Level chosen by `auto` for every delta write: string `Zstd` only. A single
/// entropy-coding pass over the string residual captures most of the
/// transient-file byte win (417k-row harness, release: 103.1 MB vs 172.5 MB
/// for the prior Sparse+Dict set and 115.8 MB for the FULL cascade) at equal
/// light-path encode wall time, while skipping the per-file strategy search
/// and FSST training that dominates small-write encode cost. Every delta is
/// transient — compaction re-encodes it at [`FULL_LEVEL`] — so the light
/// scheme set trades a larger transient file (compaction folds it) for
/// materially cheaper CDC-hot-path encode. Numeric columns stay canonical on
/// this path; the full cascade is reserved for the durable
/// [`WriteClass::Maintenance`] artifacts whose encoding quality pays for scan
/// throughput.
pub const AUTO_LIGHT_LEVEL: u8 = 2;

/// Resolve the effective encoding level for one snapshot write.
///
/// Under `auto`, every [`WriteClass::Delta`] write encodes LIGHT
/// ([`AUTO_LIGHT_LEVEL`]): deltas are transient staged CDC streams (e.g. the
/// off-fence mem-tier checkpoint) that compaction rewrites at [`FULL_LEVEL`],
/// so paying the full `BtrBlocks` cascade (incl. the FSST symbol-table
/// double-train) on the CDC hot path is wasted work — the file is re-encoded
/// before it becomes long-lived. Only durable [`WriteClass::Maintenance`]
/// writes take [`FULL_LEVEL`] under `auto`; an explicit
/// [`DeltaEncoding::Level`] overrides the delta path with a fixed level.
pub(crate) fn effective_level(encoding: DeltaEncoding, write_class: WriteClass) -> u8 {
    if write_class == WriteClass::Maintenance {
        return FULL_LEVEL;
    }
    match encoding {
        DeltaEncoding::Level(level) => level.min(DELTA_ENCODING_MAX_LEVEL),
        DeltaEncoding::Auto => AUTO_LIGHT_LEVEL,
    }
}

/// Map an encoding level to a Vortex write strategy override.
///
/// Returns `None` for levels at or above [`FULL_LEVEL`] — the caller uses the
/// session's default strategy (the full `BtrBlocks` cascade), which is
/// byte-for-byte today's behavior. Lower levels return a
/// [`WriteStrategyBuilder`] whose compressor is restricted to the level's
/// scheme set (see the module table).
#[must_use]
pub fn strategy_builder_for_level(level: u8) -> Option<WriteStrategyBuilder> {
    if level >= FULL_LEVEL {
        return None;
    }

    // `BtrBlocks` is scheme-list driven: with no schemes the cascade falls back
    // to canonical (uncompressed) arrays for anything it cannot shrink — there
    // is no explicit "uncompressed" scheme to add. Each light level keeps a
    // widening subset of the session's schemes; the full tier (handled above by
    // the early return) keeps the session-default cascade.
    let builder = match level {
        // 0: no schemes — pure canonical/uncompressed (zero search, zero transform).
        0 => BtrBlocksCompressorBuilder::empty(),
        // 1: + sparse detection (near-free; common CDC shapes). Constant
        // detection is built into the cascading compressor as of Vortex 0.79.
        1 => builder_with_schemes(&[
            integer::SparseScheme.id(),
            float::NullDominatedSparseScheme.id(),
            string::NullDominatedSparseScheme.id(),
        ]),
        // 2 (the `auto` light level): string Zstd only, though a write's
        // top-level string columns of few values take the stored columns'
        // scheme set, a dictionary (`write_strategy_for_columns`,
        // `repeating_string_columns`).
        // One entropy-coding
        // pass over the string residual captures most of the transient-file
        // byte win at light-path encode cost — measured on the 417k-row
        // round-trip harness (release): zstd-only 103.1 MB vs Sparse+Dict
        // 172.5 MB vs the FULL cascade 115.8 MB, at statistically equal
        // encode wall time (~100 ms; FULL 126 ms). Numeric columns stay
        // canonical here; compaction's FULL re-encode optimizes them for the
        // long-lived artifact. Dict+numeric light sets remain at level 3 as
        // the explicit A/B rung (dict+zstd measured only ~4% smaller).
        2 => builder_with_schemes(&[string::ZstdScheme.id()]),
        // 3: rich light — dictionaries + cheap numeric schemes + Zstd.
        3 => builder_with_schemes(&[
            integer::SparseScheme.id(),
            integer::IntDictScheme.id(),
            integer::FoRScheme::v1().id(),
            integer::BitPackingScheme::v1().id(),
            integer::ZigZagScheme.id(),
            integer::RunEndScheme.id(),
            integer::SequenceScheme.id(),
            float::NullDominatedSparseScheme.id(),
            float::FloatDictScheme.id(),
            float::FloatRLEScheme.id(),
            string::NullDominatedSparseScheme.id(),
            string::StringDictScheme.id(),
            string::ZstdScheme.id(),
        ]),
        // 4-6: everything in the default set except FSST — the symbol-table
        // training is the profiled dominant fixed cost on small string-bearing
        // deltas; numeric schemes keep their full default sets.
        _ => default_compressor().exclude_schemes([string::FSSTScheme.id()]),
    };

    Some(write_strategy(builder))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A head of `rows` rows: `few` cycles through 8 services with a NULL in
    /// every 10th row, `view` is the same as views, `unique` never repeats, a
    /// `document` is near-unique JSON, `nulls` is all NULL and `id` is no string.
    fn head(rows: usize) -> Vec<RecordBatch> {
        use arrow::array::{Int64Array, StringArray, StringViewArray};
        use arrow::datatypes::{Field, Schema};

        let services = [
            "checkout", "cart", "payments", "catalog", "search", "auth", "shipping", "",
        ];
        let few: Vec<Option<&str>> = (0..rows)
            .map(|row| (row % 10 != 9).then_some(services[row % services.len()]))
            .collect();
        let unique: Vec<String> = (0..rows).map(|row| format!("message {row}")).collect();
        let documents: Vec<String> = (0..rows)
            .map(|row| format!(r#"{{"id":{row},"path":"/api/v1/items/{}"}}"#, row % 3))
            .collect();
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("few", DataType::Utf8, true),
            Field::new("view", DataType::Utf8View, true),
            Field::new("unique", DataType::LargeUtf8, true),
            Field::new("document", DataType::Utf8, true),
            Field::new("nulls", DataType::Utf8, true),
        ]));
        let rows_i64 = i64::try_from(rows).expect("rows fit");
        let batch = |range: std::ops::Range<usize>| {
            RecordBatch::try_new(
                Arc::clone(&schema),
                vec![
                    Arc::new(
                        Int64Array::from_iter_values(0..rows_i64).slice(range.start, range.len()),
                    ),
                    Arc::new(StringArray::from(few[range.clone()].to_vec())),
                    Arc::new(StringViewArray::from(few[range.clone()].to_vec())),
                    Arc::new(arrow::array::LargeStringArray::from_iter_values(
                        unique[range.clone()].iter(),
                    )),
                    Arc::new(StringArray::from_iter_values(
                        documents[range.clone()].iter(),
                    )),
                    Arc::new(StringArray::from(vec![None::<&str>; range.len()])),
                ],
            )
            .expect("a batch")
        };
        // Two batches, so the sample reads across them.
        vec![batch(0..rows / 2), batch(rows / 2..rows)]
    }

    /// A string column whose head values repeat is written as a dictionary at
    /// the light level; one whose values seldom repeat (a message, a JSON
    /// document), an all-NULL one and a non-string one are not.
    #[test]
    fn repeating_string_columns_are_those_of_few_values() {
        assert_eq!(
            repeating_string_columns(&head(10_000)),
            vec!["few".to_string(), "view".to_string()]
        );
        // A head of fewer rows than the sample decides from what it has.
        assert_eq!(
            repeating_string_columns(&head(80)),
            vec!["few".to_string(), "view".to_string()]
        );
        assert_eq!(repeating_string_columns(&[]), Vec::<String>::new());
    }

    /// A column just within one distinct value per [`REPEATS_PER_VALUE`]
    /// sampled values repeats; one value more and it does not.
    #[test]
    fn repeating_is_bounded_by_values_per_sampled_row() {
        use arrow::array::StringArray;
        use arrow::datatypes::{Field, Schema};

        let column = |distinct: usize| {
            let values: Vec<String> = (0..REPEAT_SAMPLE_ROWS)
                .map(|row| format!("v{}", row % distinct))
                .collect();
            vec![
                RecordBatch::try_new(
                    Arc::new(Schema::new(vec![Field::new("s", DataType::Utf8, true)])),
                    vec![Arc::new(StringArray::from_iter_values(values.iter()))],
                )
                .expect("a batch"),
            ]
        };
        let bound = REPEAT_SAMPLE_ROWS / REPEATS_PER_VALUE;
        assert_eq!(
            repeating_string_columns(&column(bound)),
            vec!["s".to_string()]
        );
        assert_eq!(
            repeating_string_columns(&column(bound + 1)),
            Vec::<String>::new()
        );
    }

    #[test]
    fn parse_accepts_auto_and_levels() {
        assert_eq!("auto".parse::<DeltaEncoding>(), Ok(DeltaEncoding::Auto));
        assert_eq!("AUTO".parse::<DeltaEncoding>(), Ok(DeltaEncoding::Auto));
        assert_eq!("0".parse::<DeltaEncoding>(), Ok(DeltaEncoding::Level(0)));
        assert_eq!("10".parse::<DeltaEncoding>(), Ok(DeltaEncoding::Level(10)));
        "11".parse::<DeltaEncoding>()
            .expect_err("level 11 must be rejected (max is 10)");
        "fast"
            .parse::<DeltaEncoding>()
            .expect_err("non-numeric, non-auto values must be rejected");
        "-1".parse::<DeltaEncoding>()
            .expect_err("negative levels must be rejected");
    }

    #[test]
    fn default_is_auto_with_light_deltas_and_full_opt_out() {
        // Product decision: `auto` ships as the default — every delta (a
        // transient, compaction-rewritten write) encodes light; maintenance
        // stays on the full cascade. Level 7 is the explicit opt-out.
        assert_eq!(DeltaEncoding::default(), DeltaEncoding::Auto);
        assert!(
            strategy_builder_for_level(effective_level(
                DeltaEncoding::default(),
                WriteClass::Delta,
            ))
            .is_some(),
            "default auto must light-encode a delta write"
        );
        assert!(
            strategy_builder_for_level(effective_level(
                DeltaEncoding::Level(FULL_LEVEL),
                WriteClass::Delta,
            ))
            .is_none(),
            "level 7 must be the explicit opt-out (full strategy) for a delta"
        );
    }

    #[test]
    fn auto_lights_every_delta_regardless_of_size() {
        // No size gate: under `auto` a delta encodes LIGHT whether it is a
        // small fresh write or a large mem-tier checkpoint. Every delta is
        // transient (compaction re-encodes it at FULL), so the CDC hot path
        // never pays the full BtrBlocks + FSST cascade.
        assert_eq!(
            effective_level(DeltaEncoding::Auto, WriteClass::Delta),
            AUTO_LIGHT_LEVEL,
            "auto must light-encode a delta write"
        );
        // Maintenance is the one class that keeps the full cascade under auto.
        assert_eq!(
            effective_level(DeltaEncoding::Auto, WriteClass::Maintenance),
            FULL_LEVEL,
            "auto maintenance must use the full cascade"
        );
    }

    #[test]
    fn maintenance_always_full_even_with_explicit_level() {
        assert_eq!(
            effective_level(DeltaEncoding::Level(0), WriteClass::Maintenance),
            FULL_LEVEL
        );
    }

    #[test]
    fn explicit_level_applies_to_a_delta() {
        assert_eq!(
            effective_level(DeltaEncoding::Level(3), WriteClass::Delta),
            3
        );
        assert_eq!(
            effective_level(DeltaEncoding::Level(9), WriteClass::Delta),
            9
        );
    }

    /// `zstd` adds the Zstd string scheme to the search, which the default
    /// cascade leaves out: on strings whose repeats are longer than FSST's
    /// symbols, only the `zstd` strategy encodes with it.
    #[test]
    fn zstd_full_strategy_includes_zstd_string_schemes() {
        use vortex::array::IntoArray;
        use vortex::array::VortexSessionExecute;
        use vortex::array::arrays::VarBinViewArray;

        // A 2 KiB run repeated in every row, with a short unique suffix.
        let mut state = 0x9e37_79b9_u64;
        let base: String = (0..2048)
            .map(|_| {
                state ^= state << 13;
                state ^= state >> 7;
                state ^= state << 17;
                char::from(b'a' + u8::try_from(state % 26).expect("a letter"))
            })
            .collect();
        let strings = VarBinViewArray::from_iter_str((0..1024).map(|row| format!("{base}{row}")))
            .into_array();

        let encodings = |strategy: &CompressionStrategy| {
            let mut ctx = WRITE_SESSION.create_execution_ctx();
            full_compressor_for(strategy)
                .build()
                .compress(&strings, &mut ctx)
                .expect("compress")
                .display_tree_encodings_only()
                .to_string()
        };
        let zstd = encodings(&CompressionStrategy::Zstd);
        let btrblocks = encodings(&CompressionStrategy::Btrblocks);
        assert!(
            zstd.contains("zstd"),
            "the zstd strategy encodes these strings with Zstd: {zstd}"
        );
        assert!(
            !btrblocks.contains("zstd"),
            "the default cascade has no Zstd scheme: {btrblocks}"
        );
    }

    /// Under `zstd`, binary columns use binary Zstd (FSST is out of the search),
    /// and low-cardinality strings stay dictionaries.
    #[test]
    fn zstd_full_strategy_keeps_dictionaries_and_zstd_encodes_binary() {
        use vortex::array::IntoArray;
        use vortex::array::VortexSessionExecute;
        use vortex::array::arrays::VarBinViewArray;

        let encodings = |array: &vortex::array::ArrayRef| {
            let mut ctx = WRITE_SESSION.create_execution_ctx();
            full_compressor_for(&CompressionStrategy::Zstd)
                .build()
                .compress(array, &mut ctx)
                .expect("compress")
                .display_tree_encodings_only()
                .to_string()
        };
        let payloads: Vec<Vec<u8>> = (0..8192_u32)
            .map(|row| {
                format!("payload-{}-{row}", row.wrapping_mul(2_654_435_761) % 5000).into_bytes()
            })
            .collect();
        let binary = encodings(
            &VarBinViewArray::from_iter_bin(payloads.iter().map(Vec::as_slice)).into_array(),
        );
        assert!(
            binary.starts_with("root: vortex.zstd(binary"),
            "binary payloads must be Zstd-encoded: {binary}"
        );
        // In a periodic order Zstd beats a dictionary, so shuffle the values.
        let mut state = 0x9e37_79b9_u64;
        let services = encodings(
            &VarBinViewArray::from_iter_str((0..8192).map(|_| {
                state ^= state << 13;
                state ^= state >> 7;
                state ^= state << 17;
                format!("service-{}", state % 16)
            }))
            .into_array(),
        );
        assert!(
            services.starts_with("root: vortex.dict(utf8"),
            "16 distinct strings must stay a dictionary: {services}"
        );
    }

    /// A table written with the `zstd` strategy reads back as written: NULL, empty
    /// and repeated strings, and NULL, empty and wide binary values of every byte.
    #[tokio::test]
    async fn zstd_full_tier_round_trips_strings_and_binary() {
        use std::sync::Arc;

        use arrow::array::{ArrayRef, BinaryArray, RecordBatch, StringArray};

        let rows = 10_000_usize;
        let body: Vec<Option<String>> = (0..rows)
            .map(|row| match row % 7 {
                0 => None,
                1 => Some(String::new()),
                2 => Some("repeated log line".to_string()),
                _ => Some(format!(
                    "{{\"ts\":{row},\"msg\":\"request {row} finished\",\"attrs\":{{\"k{}\":\"{}\"}},\"pad\":\"{}\"}}",
                    row % 13,
                    row * 31,
                    "x".repeat(row % 300)
                )),
            })
            .collect();
        let service: Vec<Option<String>> = (0..rows)
            .map(|row| (row % 11 != 0).then(|| format!("service-{}", row % 5)))
            .collect();
        // Up to 4 KiB per value: an 8,192-row block of `payload` holds ~10 MiB,
        // so the 4 MiB cap splits it.
        let payload: Vec<Option<Vec<u8>>> = (0..rows)
            .map(|row| match row % 5 {
                0 => None,
                1 => Some(Vec::new()),
                _ => Some(
                    (0..row * 7919 % 4096)
                        .map(|i| (i * 131 + row).to_le_bytes()[0])
                        .collect(),
                ),
            })
            .collect();
        let batch = RecordBatch::try_from_iter([
            ("body", Arc::new(StringArray::from(body)) as ArrayRef),
            ("service", Arc::new(StringArray::from(service)) as ArrayRef),
            (
                "payload",
                Arc::new(BinaryArray::from_iter(payload.iter().map(Option::as_deref))) as ArrayRef,
            ),
        ])
        .expect("build the probe batch");

        let uncapped = WriteStrategyBuilder::from_session(&WRITE_SESSION)
            .with_btrblocks_builder(full_compressor_for(&CompressionStrategy::Zstd));
        let (_, uncapped_segments) = write_file(Some(uncapped), &batch).await;
        let (file, segments) = write_file(
            Some(full_strategy_builder_for(&CompressionStrategy::Zstd)),
            &batch,
        )
        .await;
        assert!(
            segments > uncapped_segments,
            "the 4 MiB cap must split `payload`: {segments} segments vs {uncapped_segments}"
        );
        assert_eq!(read_file(file, &batch).await, batch);
    }

    #[test]
    fn full_levels_use_default_strategy() {
        for level in FULL_LEVEL..=DELTA_ENCODING_MAX_LEVEL {
            assert!(
                strategy_builder_for_level(level).is_none(),
                "level {level} must use the session-default (full) strategy"
            );
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn light_levels_produce_strategy_overrides() {
        for level in 0..FULL_LEVEL {
            assert!(
                strategy_builder_for_level(level).is_some(),
                "level {level} must produce a restricted-scheme strategy override"
            );
        }

        // The overrides are not interchangeable. The pinned builder no longer exposes its
        // scheme list, so compare what each writes for the same column: level 0 registers no
        // scheme, so strings stay canonical — larger even than the full default cascade —
        // while the `auto` light level and the rich light level both carry string `Zstd`.
        let batch = compressible_strings();
        let canonical = encoded_file_size(0, &batch).await;
        let full = encoded_file_size(FULL_LEVEL, &batch).await;
        let auto_light = encoded_file_size(AUTO_LIGHT_LEVEL, &batch).await;
        let rich_light = encoded_file_size(3, &batch).await;
        assert!(
            full < canonical,
            "level 0 must leave strings uncompressed: {canonical} bytes vs {full} for the full cascade"
        );
        assert!(
            auto_light * 2 < canonical,
            "the auto light level must Zstd-encode strings: {auto_light} bytes vs {canonical} canonical"
        );
        assert!(
            rich_light * 2 < canonical,
            "level 3 must Zstd-encode strings: {rich_light} bytes vs {canonical} canonical"
        );
    }

    /// Writes `batch` with `strategy`, or the writer default, and returns the file bytes and
    /// its segment count.
    async fn write_file(
        strategy: Option<WriteStrategyBuilder>,
        batch: &arrow::array::RecordBatch,
    ) -> (vortex::buffer::ByteBuffer, usize) {
        use vortex::array::stream::ArrayStreamAdapter;
        use vortex::arrow::ArrowSessionExt;
        use vortex::buffer::ByteBufferMut;
        use vortex::file::{OpenOptionsSessionExt, WriteOptionsSessionExt};

        let session = write_session();

        let schema = batch.schema();
        let arrow = session.arrow();
        let dtype = arrow
            .from_arrow_schema(&schema)
            .expect("schema converts to a Vortex dtype");
        let chunk = arrow.from_arrow_record_batch(batch.clone(), &schema);
        drop(arrow);
        let stream = ArrayStreamAdapter::new(dtype, futures::stream::iter([chunk]));
        let mut file = ByteBufferMut::empty();
        let mut options = session.write_options();
        if let Some(strategy) = strategy {
            options = options.with_strategy(strategy.build());
        }
        options
            .write(&mut file, stream)
            .await
            .expect("write the probe table");
        let file = file.freeze();
        let segments = session
            .open_options()
            .open_buffer(file.clone())
            .expect("open the probe table")
            .footer()
            .segment_map()
            .len();
        (file, segments)
    }

    /// A table of `rows` rows: an integer key and a string column of `width`-byte values.
    fn keyed_strings(rows: usize, width: usize) -> arrow::array::RecordBatch {
        use std::fmt::Write as _;

        let ids: Vec<i64> = (0..i64::try_from(rows).expect("row count fits in i64")).collect();
        let values: Vec<String> = (0..rows)
            .map(|i| {
                let mut v = format!("{{\"id\":{i},\"body\":\"");
                while v.len() < width {
                    let token = (i * 31 + v.len()) % 977;
                    write!(v, "item-{token:x}-").expect("writing to a String cannot fail");
                }
                v
            })
            .collect();
        arrow::array::RecordBatch::try_from_iter([
            (
                "id",
                std::sync::Arc::new(arrow::array::Int64Array::from(ids)) as arrow::array::ArrayRef,
            ),
            (
                "s",
                std::sync::Arc::new(arrow::array::StringArray::from(values))
                    as arrow::array::ArrayRef,
            ),
        ])
        .expect("build the probe batch")
    }

    /// Below the data block cap the full tier is the Vortex writer's own default, to the byte.
    #[tokio::test]
    async fn btrblocks_full_tier_matches_the_writer_default_below_the_cap() {
        // 64-byte strings: an 8,192-row block references ~640 KiB, under the 4 MiB cap.
        let batch = keyed_strings(20_000, 64);
        let (default_file, _) = write_file(None, &batch).await;
        let (full_file, _) = write_file(
            Some(full_strategy_builder_for(&CompressionStrategy::Btrblocks)),
            &batch,
        )
        .await;
        assert_eq!(full_file.len(), default_file.len());
        assert!(
            full_file.as_slice() == default_file.as_slice(),
            "the full tier must write the same bytes as the writer default"
        );
    }

    /// Over the cap a string column's blocks are split, and the file reads back as written.
    #[tokio::test]
    async fn btrblocks_full_tier_splits_wide_string_blocks() {
        // ~3 KB strings: an 8,192-row block references ~24 MiB, so a 4 MiB cap
        // splits it into 1,024-row blocks.
        let batch = keyed_strings(16_384, 3000);
        let (default_file, default_segments) = write_file(None, &batch).await;
        let (full_file, full_segments) = write_file(
            Some(full_strategy_builder_for(&CompressionStrategy::Btrblocks)),
            &batch,
        )
        .await;
        assert!(
            full_segments >= default_segments + 12,
            "a 4 MiB cap must split the two 8,192-row blocks of `s`: {full_segments} segments vs {default_segments}"
        );
        assert!(full_file.len() > default_file.len() / 2);
        assert_eq!(read_file(full_file, &batch).await, batch);
    }

    /// The rows and the Tokio task of a search.
    type StringSearch = (usize, Option<tokio::task::Id>);

    /// String-column searches of the array itself (not of a sample) seen by
    /// [`StringSearchCounter`].
    static STRING_SEARCHES: std::sync::Mutex<Vec<StringSearch>> = std::sync::Mutex::new(Vec::new());

    /// A scheme that never wins and counts how often a write searches a string column.
    #[derive(Debug)]
    struct StringSearchCounter;

    impl vortex::compressor::Scheme for StringSearchCounter {
        fn scheme_name(&self) -> &'static str {
            "spice.test.string_search_counter"
        }

        fn matches(&self, canonical: &vortex::array::Canonical) -> bool {
            matches!(canonical, vortex::array::Canonical::VarBinView(_))
        }

        fn produced_encodings(&self) -> Vec<vortex::array::ArrayId> {
            Vec::new()
        }

        fn expected_compression_ratio(
            &self,
            data: &vortex_btrblocks::ArrayAndStats,
            compress_ctx: vortex_btrblocks::CompressorContext,
            _exec_ctx: &mut ExecutionCtx,
        ) -> vortex_compressor::scheme::CompressionEstimate {
            if !compress_ctx.is_sample() {
                STRING_SEARCHES
                    .lock()
                    .expect("no search panicked")
                    .push((data.array().len(), tokio::task::try_id()));
            }
            vortex_compressor::scheme::CompressionEstimate::Verdict(
                vortex_compressor::scheme::EstimateVerdict::Skip,
            )
        }

        fn encode(
            &self,
            _data: &vortex_btrblocks::ArrayAndStats,
            _compress_ctx: &vortex_btrblocks::CompressorContext,
            _exec_ctx: &mut ExecutionCtx,
        ) -> VortexResult<vortex_btrblocks::Encoded> {
            unreachable!("a skipped scheme is never compressed with")
        }
    }

    /// Writes `batch` with the full tier plus [`StringSearchCounter`], with or without plan reuse,
    /// and returns the file and the searches of its string column. The list is shared by every
    /// write of the process, so one such write runs at a time.
    async fn write_counting_string_searches(
        batch: &arrow::array::RecordBatch,
        plan_reuse: bool,
    ) -> (vortex::buffer::ByteBuffer, Vec<StringSearch>) {
        static ONE_WRITE: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

        let _one_write = ONE_WRITE.lock().await;
        let mut strategy = write_strategy(
            full_compressor_for(&CompressionStrategy::Btrblocks)
                .with_new_scheme(&StringSearchCounter),
        );
        if !plan_reuse {
            strategy = strategy.with_plan_reuse(None);
        }
        STRING_SEARCHES.lock().expect("no search panicked").clear();
        let (file, _) = write_file(Some(strategy), batch).await;
        let searches = std::mem::take(&mut *STRING_SEARCHES.lock().expect("no search panicked"));
        (file, searches)
    }

    /// A maintenance write (the full tier) chooses a column's encodings on its first data block
    /// and replays them on the next ones while they fit, instead of searching every block: the
    /// Vortex fork's per-column plan reuse (`docs/dev/fork_patches.md`, vortex). Each 8,192-row
    /// block of ~200-byte strings is a data block of its own (over the 1 MiB target, under the
    /// 4 MiB cap), so the same write without reuse searches each of the 40. Both files read back
    /// as written, are compressed, and the reusing one is no more than 5% larger.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_maintenance_write_reuses_encoding_choices_across_data_blocks() {
        let blocks = 40;
        let width = 200;
        let batch = keyed_strings(blocks * 8192, width);

        let (file_without_reuse, searches_without_reuse) =
            write_counting_string_searches(&batch, false).await;
        let searches_without_reuse = searches_without_reuse.len();
        assert!(
            searches_without_reuse >= blocks,
            "without plan reuse {blocks} data blocks of one string column were searched only \
             {searches_without_reuse} times, so the counter does not see each block's search"
        );
        let (file_with_reuse, searches_with_reuse) =
            write_counting_string_searches(&batch, true).await;
        let searches_with_reuse = searches_with_reuse.len();
        assert!(
            searches_with_reuse <= blocks / 2,
            "{blocks} data blocks of one string column searched {searches_with_reuse} times"
        );

        let raw_string_bytes = blocks * 8192 * width;
        for (name, file) in [
            ("reusing", &file_with_reuse),
            ("searching", &file_without_reuse),
        ] {
            assert!(
                file.len() * 2 < raw_string_bytes,
                "the {name} write is {} bytes for {raw_string_bytes} bytes of strings, so it did \
                 not compress them",
                file.len()
            );
        }
        assert!(
            file_with_reuse.len() * 100 <= file_without_reuse.len() * 105,
            "the reusing write is {} bytes against {} for searching every block",
            file_with_reuse.len(),
            file_without_reuse.len()
        );
        assert_eq!(read_file(file_with_reuse, &batch).await, batch);
        assert_eq!(read_file(file_without_reuse, &batch).await, batch);
    }

    /// A dictionary-encoded column is written as runs, one dictionary each, and a maintenance write
    /// searches for the encoding of a run's values in every ninth run and replays it on the others
    /// (the Vortex fork's shared choice for dictionary runs: `docs/dev/fork_patches.md`, vortex).
    /// Without that a run's values are a one-block column of their own, so every run is searched.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_maintenance_write_reuses_the_encoding_choice_across_dictionary_runs() {
        // Each string twice in a row, which a dictionary halves. 1 MiB of values fills one.
        let distinct = 40_000;
        let rows = arrow::array::UInt32Array::from_iter_values((0..2 * distinct).map(|i| i / 2));
        let batch =
            arrow::compute::take_record_batch(&keyed_strings(distinct as usize, 500), &rows)
                .expect("repeat every row");

        let (file_without_reuse, searches_without_reuse) =
            write_counting_string_searches(&batch, false).await;
        let (file_with_reuse, searches_with_reuse) =
            write_counting_string_searches(&batch, true).await;
        // The searches are not all made by the task that polls the column. A full run holds about
        // 2,000 values; the first block's 4,096 and the zone statistics are searched apart from it.
        let searching_tasks: HashSet<_> = searches_with_reuse
            .iter()
            .filter(|(rows, _)| (1024..4096).contains(rows))
            .map(|(_, task)| *task)
            .collect();
        let (searches_without_reuse, searches_with_reuse) =
            (searches_without_reuse.len(), searches_with_reuse.len());
        let runs = dictionary_runs(file_with_reuse.clone());
        assert!(
            runs >= 18 && dictionary_runs(file_without_reuse.clone()) == runs,
            "{runs} dictionary runs"
        );
        assert!(
            searching_tasks.len() >= runs.div_ceil(9),
            "every ninth of {runs} dictionary runs is searched, but by only {} tasks",
            searching_tasks.len()
        );
        assert!(
            searches_without_reuse >= runs,
            "without plan reuse the values of {runs} dictionary runs were searched only \
             {searches_without_reuse} times, so the counter does not see each run's search"
        );
        assert!(
            searches_with_reuse * 3 <= searches_without_reuse,
            "{runs} dictionary runs: {searches_with_reuse} searches with plan reuse, \
             {searches_without_reuse} without"
        );
        assert!(
            file_with_reuse.len() * 100 <= file_without_reuse.len() * 105,
            "the reusing write is {} bytes against {} for searching every run",
            file_with_reuse.len(),
            file_without_reuse.len()
        );
        assert_eq!(read_file(file_with_reuse, &batch).await, batch);
        assert_eq!(read_file(file_without_reuse, &batch).await, batch);
    }

    #[tokio::test]
    async fn a_full_write_limits_dictionary_runs_to_one_mib() {
        // A repetitive first block selects dictionary encoding. Each distinct entry costs
        // 112 bytes plus a 16-byte view, so 32,768 entries fill exactly four 1 MiB runs.
        let values = arrow::array::StringArray::from_iter_values(
            (0..8192)
                .map(|row| row % 3)
                .chain(0..32_768)
                .map(|id| format!("{id:0112}")),
        );
        let batch = RecordBatch::try_from_iter([("ServiceName", Arc::new(values) as ArrayRef)])
            .expect("build dictionary probe");
        let (file, _) = write_file(
            Some(full_strategy_builder_for(&CompressionStrategy::Btrblocks)),
            &batch,
        )
        .await;
        assert_eq!(dictionary_runs(file.clone()), 4);
        assert_eq!(read_file(file, &batch).await, batch);
    }

    /// The lengths of the samples [`RecordingBitPacking`] compressed, in order.
    static BIT_PACKED_SAMPLES: std::sync::Mutex<Vec<usize>> = std::sync::Mutex::new(Vec::new());

    /// Bit-packing, which is chosen by a trial on a sample, recording the samples it compresses.
    #[derive(Debug)]
    struct RecordingBitPacking;

    impl vortex::compressor::Scheme for RecordingBitPacking {
        fn scheme_name(&self) -> &'static str {
            "spice.test.recording_bit_packing"
        }

        fn matches(&self, canonical: &vortex::array::Canonical) -> bool {
            integer::BitPackingScheme::v1().matches(canonical)
        }

        fn produced_encodings(&self) -> Vec<vortex::array::ArrayId> {
            integer::BitPackingScheme::v1().produced_encodings()
        }

        fn expected_compression_ratio(
            &self,
            _data: &vortex_btrblocks::ArrayAndStats,
            _compress_ctx: vortex_btrblocks::CompressorContext,
            _exec_ctx: &mut ExecutionCtx,
        ) -> vortex_compressor::scheme::CompressionEstimate {
            vortex_compressor::scheme::CompressionEstimate::Deferred(
                vortex_compressor::scheme::DeferredEstimate::Sample,
            )
        }

        fn encode(
            &self,
            data: &vortex_btrblocks::ArrayAndStats,
            compress_ctx: &vortex_btrblocks::CompressorContext,
            exec_ctx: &mut ExecutionCtx,
        ) -> VortexResult<vortex_btrblocks::Encoded> {
            if compress_ctx.is_sample() {
                BIT_PACKED_SAMPLES
                    .lock()
                    .expect("no compression panicked")
                    .push(data.array().len());
            }
            integer::BitPackingScheme::v1().encode(data, compress_ctx, exec_ctx)
        }
    }

    /// Choosing an encoding compresses each sample with a candidate once: inside a sample, the
    /// trial of the candidate that wins is also its result. The bytes are the same either way,
    /// so only the count shows a second compression.
    #[test]
    fn a_samples_winning_encoding_compresses_it_once() {
        use vortex::array::VortexSessionExecute;
        use vortex::array::arrays::VarBinViewArray;

        // The smallest sample a trial takes of a longer array (`SAMPLE_SIZE * SAMPLE_COUNT` of
        // `vortex-compressor`, private to it).
        const SAMPLE: usize = 1024;

        // 8 to 23 bytes, so FSST's child of string lengths packs from 8 bits into 5.
        let strings = VarBinViewArray::from_iter_str(
            (0..8 * SAMPLE).map(|row| format!("spice-ai{}", &"-spice-ai-spice"[..row * 7 % 16])),
        )
        .into_array();
        let encodings = builder_with_schemes(&[string::FSSTScheme.id()])
            .with_new_scheme(&RecordingBitPacking)
            .build()
            .compress(&strings, &mut WRITE_SESSION.create_execution_ctx())
            .expect("FSST and bit-packing should compress the strings")
            .display_tree_encodings_only()
            .to_string();
        assert!(
            encodings.starts_with("root: vortex.fsst(")
                && encodings.contains("fastlanes.bitpacked"),
            "FSST with a bit-packed child: {encodings}"
        );

        // FSST has two integer children: a length per string, and one more offset than strings.
        // The first two are the children of its own sample, the last two samples of the children
        // of the whole array.
        assert_eq!(
            *BIT_PACKED_SAMPLES.lock().expect("no compression panicked"),
            [SAMPLE, SAMPLE + 1, SAMPLE, SAMPLE],
            "rows of each sample compressed. An extra entry can be a sample compressed twice; other \
             sizes or another order can come from a change of Vortex's smallest sample ({SAMPLE} \
             rows) or of the order FSST compresses its children in"
        );
    }

    /// How many dictionaries the columns of `file` are written with.
    fn dictionary_runs(file: vortex::buffer::ByteBuffer) -> usize {
        use vortex::file::OpenOptionsSessionExt;

        write_session()
            .open_options()
            .open_buffer(file)
            .expect("open the probe table")
            .footer()
            .layout()
            .depth_first_traversal()
            .map(|layout| layout.expect("read the layout tree"))
            .filter(|layout| layout.encoding_id().as_ref() == "vortex.dict")
            .count()
    }

    /// The rows of each string array [`RecordedFsst`] compressed, other than samples.
    static STRING_COMPRESSIONS: std::sync::Mutex<Vec<usize>> = std::sync::Mutex::new(Vec::new());

    /// FSST, chosen for every string array, that records what it compresses.
    #[derive(Debug)]
    struct RecordedFsst;

    impl vortex::compressor::Scheme for RecordedFsst {
        fn scheme_name(&self) -> &'static str {
            "spice.test.recorded_fsst"
        }

        fn matches(&self, canonical: &vortex::array::Canonical) -> bool {
            matches!(canonical, vortex::array::Canonical::VarBinView(_))
        }

        fn produced_encodings(&self) -> Vec<vortex::array::ArrayId> {
            vortex::compressor::Scheme::produced_encodings(&string::FSSTScheme)
        }

        fn num_children(&self) -> usize {
            vortex::compressor::Scheme::num_children(&string::FSSTScheme)
        }

        fn expected_compression_ratio(
            &self,
            _data: &vortex_btrblocks::ArrayAndStats,
            _compress_ctx: vortex_btrblocks::CompressorContext,
            _exec_ctx: &mut ExecutionCtx,
        ) -> vortex_compressor::scheme::CompressionEstimate {
            // AlwaysUse competes on a sample. The recorder must win on every string block.
            vortex_compressor::scheme::CompressionEstimate::Verdict(
                vortex_compressor::scheme::EstimateVerdict::Ratio(f64::MAX),
            )
        }

        fn encode(
            &self,
            data: &vortex_btrblocks::ArrayAndStats,
            compress_ctx: &vortex_btrblocks::CompressorContext,
            exec_ctx: &mut ExecutionCtx,
        ) -> VortexResult<vortex_btrblocks::Encoded> {
            if !compress_ctx.is_sample() {
                STRING_COMPRESSIONS
                    .lock()
                    .expect("no compression panicked")
                    .push(data.array().len());
            }
            vortex::compressor::Scheme::encode(&string::FSSTScheme, data, compress_ctx, exec_ctx)
        }
    }

    /// A column searches again after 8 replays. When the search picks the encoding that was just
    /// replayed, the write keeps the replayed block instead of compressing it a second time (the
    /// Vortex fork's fix to its plan reuse: `docs/dev/fork_patches.md`, vortex). A write that
    /// searches every block compresses each once, so reuse must not compress more than it does.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_maintenance_write_compresses_no_data_block_again_for_reusing_its_encoding() {
        let blocks = 20;
        let batch = keyed_strings(blocks * 8192, 200);
        let mut compressions = Vec::new();
        for reuse in [false, true] {
            let mut strategy = write_strategy(
                full_compressor_for(&CompressionStrategy::Btrblocks).with_new_scheme(&RecordedFsst),
            );
            if !reuse {
                strategy = strategy.with_plan_reuse(None);
            }
            let (file, _) = write_file(Some(strategy), &batch).await;
            assert_eq!(read_file(file, &batch).await, batch);
            let mut rows =
                std::mem::take(&mut *STRING_COMPRESSIONS.lock().expect("no compression panicked"));
            rows.sort_unstable();
            compressions.push(rows);
        }
        let [searching, reusing] = &compressions[..] else {
            unreachable!("one entry per write")
        };
        assert!(
            searching.iter().filter(|rows| **rows == 8192).count() >= blocks,
            "the write that searches must compress each of the {blocks} data blocks: {searching:?}"
        );
        assert_eq!(
            reusing, searching,
            "rows of every string array compressed, with and without reuse"
        );
    }

    /// Reads a file written by [`write_file`] back as one batch with `like`'s schema.
    async fn read_file(
        file: vortex::buffer::ByteBuffer,
        like: &arrow::array::RecordBatch,
    ) -> arrow::array::RecordBatch {
        use vortex::array::stream::ArrayStreamExt;
        use vortex::arrow::ExecuteArrowExt;
        use vortex::file::OpenOptionsSessionExt;

        let session = write_session();
        let read = session
            .open_options()
            .open_buffer(file)
            .expect("open")
            .scan()
            .expect("scan")
            .into_array_stream()
            .expect("stream")
            .read_all()
            .await
            .expect("read back");
        let mut ctx = vortex::array::VortexSessionExecute::create_execution_ctx(&session);
        let target = arrow::datatypes::Field::new_struct("", like.schema().fields().clone(), false);
        let read = read
            .execute_arrow(Some(&target), &mut ctx)
            .expect("to arrow");
        arrow::array::RecordBatch::from(arrow::array::AsArray::as_struct(read.as_ref()).clone())
    }

    /// One `Utf8` column of 8,192 distinct values that share long runs of text: no
    /// dictionary helps, but an entropy coder shrinks the shared text.
    fn compressible_strings() -> arrow::array::RecordBatch {
        let values: Vec<String> = (0..8192)
            .map(|i| format!("customer-{i:08}-segment-wholesale-region-north-america-padding"))
            .collect();
        arrow::array::RecordBatch::try_from_iter([(
            "s",
            std::sync::Arc::new(arrow::array::StringArray::from(values)) as arrow::array::ArrayRef,
        )])
        .expect("build the probe batch")
    }

    /// The size of the file `batch` is written to through the strategy `level` resolves
    /// to; a full level writes with the session-default cascade.
    async fn encoded_file_size(level: u8, batch: &arrow::array::RecordBatch) -> usize {
        write_file(strategy_builder_for_level(level), batch)
            .await
            .0
            .len()
    }
}
