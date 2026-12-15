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
//! | 2 | string `Zstd` only — the `auto` light level (one entropy pass over the string residual; numerics stay canonical until compaction) |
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

use std::sync::LazyLock;

use vortex::VortexSessionDefault;
use vortex::file::WriteStrategyBuilder;
use vortex::utils::aliases::hash_set::HashSet;
use vortex_btrblocks::schemes::{float, integer, string};
use vortex_btrblocks::{BtrBlocksCompressorBuilder, CompressionSessionExt, SchemeExt, SchemeId};
use vortex_session::VortexSession;

/// The session every Cayenne write uses, built once: the default encodings,
/// compression schemes and editions.
///
/// A Vortex writer accepts only the encodings of its session's enabled editions,
/// and fails the write on any other (`Serialized array ID … not permitted by
/// ctx`). Every compressor below starts from this session, which keeps only the
/// schemes whose encodings those editions permit.
static WRITE_SESSION: LazyLock<VortexSession> = LazyLock::new(VortexSession::default);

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
/// power-of-two row counts; encodings are still chosen once per 8,192 rows. At 4 MiB a ~3 KB/row
/// column reads ~7.5x fewer bytes per lookup for ~7% more bytes on disk; a column whose blocks
/// are under the cap (rows under 512 bytes) is written exactly as without it.
const DATA_BLOCK_MAX_BYTES: u64 = 4 << 20;

/// A write strategy that compresses with `compressor`.
fn write_strategy(compressor: BtrBlocksCompressorBuilder) -> WriteStrategyBuilder {
    WriteStrategyBuilder::from_session(&WRITE_SESSION)
        .with_btrblocks_builder(compressor)
        .with_data_block_max_bytes(Some(DATA_BLOCK_MAX_BYTES))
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

/// Map the table's [`CompressionStrategy`] to the FULL-tier write strategy —
/// the session-level strategy the base `VortexFormat` carries, used by
/// maintenance writes and by delta writes that resolve to a full level.
///
/// `Btrblocks` is the `BtrBlocks` cascade the Vortex writer defaults to, with
/// [`DATA_BLOCK_MAX_BYTES`] applied. `Zstd` replaces the default's FSST and `OnPair`
/// string schemes with Zstd: dictionaries still encode low-cardinality strings, and
/// the cascade picks Zstd for the rest without training a symbol table per chunk.
pub(crate) fn full_strategy_builder_for(strategy: &CompressionStrategy) -> WriteStrategyBuilder {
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
    /// Takes none: the whole-table reclaim of an `auto` table, at any size and on
    /// either kind of delete (see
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
    /// Encode shards this write may run at most, whatever the table's write
    /// concurrency asks for. `None` leaves the fan-out to the table.
    pub(crate) max_shards: Option<usize>,
    /// The caller's stream is already in the table's configured sort order, so
    /// each file the write produces is a sorted run and is attested as one
    /// (see `CayenneTableProvider::sorted_file_order`). A delta write sorts its
    /// own input and needs no declaration.
    pub(crate) sorted_input: bool,
    /// The write's files hold rows no published NDV sketch holds, and its
    /// caller records its statistics: each file is committed as unsketched and
    /// named in the statistics accumulator, so the record that publishes the
    /// sketches clears it ([`crate::metadata::TableStatistics::sketched_files`]).
    /// A rewrite of rows already sketched marks nothing; the metastore marks
    /// its files when it replaces unsketched ones.
    pub(crate) marks_unsketched: bool,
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
        max_shards: None,
        sorted_input: false,
        marks_unsketched: true,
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
        max_shards: None,
        sorted_input: false,
        marks_unsketched: false,
    };

    /// A maintenance rewrite that must emit ONE sequence of files, whatever the
    /// table is configured for. See [`crate::provider::table::EncodeFanOut`].
    pub(crate) const MAINTENANCE_SERIAL: Self = Self {
        class: WriteClass::Maintenance,
        fan_out: crate::provider::table::EncodeFanOut::Serial,
        encode_budget: EncodeBudgetUse::Shared,
        routing: ShardRouting::Key,
        max_shards: None,
        sorted_input: false,
        marks_unsketched: false,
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
pub(crate) const FULL_LEVEL: u8 = DELTA_ENCODING_FULL_LEVEL;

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
pub(crate) const AUTO_LIGHT_LEVEL: u8 = 2;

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
        // 2 (the `auto` light level): string Zstd only. One entropy-coding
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

    /// Reads a file written by [`write_file`] back as one batch with `like`'s schema.
    async fn read_file(
        file: vortex::buffer::ByteBuffer,
        like: &arrow::array::RecordBatch,
    ) -> arrow::array::RecordBatch {
        use vortex::array::stream::ArrayStreamExt;
        use vortex::arrow::ArrowSessionExt;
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
        let read = session
            .arrow()
            .execute_arrow(read, Some(&target), &mut ctx)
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
