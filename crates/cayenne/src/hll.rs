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

//! A small, mergeable [`HyperLogLog`] cardinality sketch maintained incrementally
//! on the Cayenne write path, plus a [`NdvSketches`] container that holds one
//! sketch per NDV-tracked column (integer, string, or temporal) and (de)serializes
//! them for the metastore.
//!
//! Why a purpose-built sketch: `DataFusion`'s `approx_distinct` `HyperLogLog` is
//! private to its aggregate executor and not importable, and no other HLL crate
//! is in the dependency graph. The estimate only needs to be accurate enough to
//! *size distributed joins and group-bys* on keys whose distinct count diverges
//! sharply from their min/max range (e.g. CDC `o_custkey` spanning ~1e9 with ~1M
//! distinct, or string group keys like `n_name`), so a standard register-array
//! HLL at precision [`PRECISION`] (≈1.6% standard error) is more than sufficient.
//!
//! Mergeability is the reason this is incremental rather than recomputed: HLL is
//! a register-wise max, so a write's sketch folds into the metastore aggregate
//! exactly the way min/max already do, and slices accumulate across writes with
//! no full-table rescan. Deletes are not represented (HLL can't remove elements),
//! which leaves the NDV a *superset* under deletes — the safe direction for join
//! sizing (it only loosens the effective-max range). Reset on table overwrite.

use std::borrow::Cow;
use std::collections::BTreeMap;
use std::io::Read as _;

use snafu::{OptionExt as _, ResultExt as _, Snafu, ensure};

/// Number of register-index bits. `m = 2^PRECISION` registers. At 12 bits that
/// is 4096 one-byte registers (4 KiB) per column with ~1.6% standard error
/// (`1.04 / sqrt(m)`) — ample to distinguish ~1M / ~15M / ~60M distinct keys and
/// to keep the per-column metastore blob small enough to merge on every commit.
const PRECISION: u8 = 12;

/// The serialization version [`NdvSketches::serialize`] writes: the v1 header
/// with the column records zstd-compressed. A reader dispatches on the leading
/// version byte and refuses one it does not know, so a later sketch with
/// another layout is a new version, never misread as this one.
const SKETCH_FORMAT_VERSION: u8 = 2;
/// `[version][precision][num_columns u32][(col_idx u32, registers[m])*]`, the
/// records uncompressed. Still read: `SQLite` metastores hold sketches in it.
const SKETCH_FORMAT_V1: u8 = 1;
/// The zstd level of v2 records. Registers are low-entropy (most ranks fall in
/// a few values), so a low level already gets most of the saving.
const SKETCH_ZSTD_LEVEL: i32 = 3;
/// Bytes before a sketch's column records: version, precision, column count.
const SKETCH_HEADER_LEN: usize = 6;

/// How far, in percent of its published estimate, a column's estimate moves
/// before a statistics record publishes new sketches
/// ([`NdvSketches::moved_from`]). The estimates size joins and filters to
/// within orders of magnitude, and the estimator's own error is a few percent.
pub const NDV_PUBLISH_CHANGE_PERCENT: u64 = 10;

/// How long a statistics record keeps republishing the published sketches
/// while newer writes' sketches wait unpublished below
/// [`NDV_PUBLISH_CHANGE_PERCENT`]. Bounds how much of that drift a crash can
/// lose on a table that keeps writing.
pub const NDV_PUBLISH_MAX_AGE: std::time::Duration = std::time::Duration::from_mins(10);

/// Why serialized NDV sketches could not be read.
#[derive(Debug, Snafu)]
pub enum NdvSketchError {
    /// Written by a build with a format this one does not know.
    #[snafu(display(
        "the NDV sketches use format version {version}, which this build cannot read"
    ))]
    UnknownVersion {
        /// The leading version byte.
        version: u8,
    },
    /// A header or payload that does not parse.
    #[snafu(display("the NDV sketches are malformed: {reason}"))]
    Malformed {
        /// What does not parse.
        reason: &'static str,
    },
    /// A v2 payload zstd could not decompress.
    #[snafu(display("the NDV sketches could not be decompressed: {source}"))]
    Decompress {
        /// The decompression error.
        source: std::io::Error,
    },
}

/// A `HyperLogLog` sketch over 64-bit hashed values.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HyperLogLog {
    /// Index bits (`m = 1 << precision`). Stored so a deserialized sketch only
    /// merges with another of the same precision.
    precision: u8,
    /// `m` one-byte registers holding the max observed rank per bucket.
    registers: Vec<u8>,
}

impl HyperLogLog {
    /// Create an empty sketch at the default [`PRECISION`].
    #[must_use]
    pub fn new() -> Self {
        Self::with_precision(PRECISION)
    }

    #[must_use]
    fn with_precision(precision: u8) -> Self {
        let m = 1usize << precision;
        Self {
            precision,
            registers: vec![0u8; m],
        }
    }

    /// Number of registers, `m = 2^precision`.
    fn m(&self) -> usize {
        1usize << self.precision
    }

    /// Fold a precomputed 64-bit hash into the sketch.
    ///
    /// The top `precision` bits select the register; the remaining bits' leading
    /// zero count (+1) is the rank. With a 64-bit hash the max meaningful rank is
    /// `64 - precision + 1`, so no large-range correction is needed.
    #[expect(
        clippy::cast_possible_truncation,
        reason = "idx < 2^precision and rank <= 64 - precision + 1 are both small and in range"
    )]
    pub fn add_hash(&mut self, hash: u64) {
        let p = u32::from(self.precision);
        let idx = (hash >> (64 - p)) as usize;
        // Place the remaining (64 - p) bits at the top so leading_zeros counts
        // only them; an all-zero remainder yields the capped max rank.
        let remaining = hash << p;
        let rank = (remaining.leading_zeros() + 1).min(64 - p + 1) as u8;
        if rank > self.registers[idx] {
            self.registers[idx] = rank;
        }
    }

    /// Add a raw integer value (sign-extended to `i128` so all integer widths
    /// share one stable hashing path).
    pub fn add_i128(&mut self, value: i128) {
        // Explicit byte hashing (not `Hash`) so the mapping is stable across
        // runs and builds — the sketch is persisted and merged over time.
        // One-shot XXH3 (not the streaming hasher) since every value is a
        // single 16-byte part — byte-identical, but skips constructing a
        // fresh streaming hasher per value on this hot fold loop; pinned by
        // `hash_key_bytes_oneshot_matches_streaming` in `hash-index`.
        let hash = hash_index::hash_key_bytes_oneshot(&value.to_le_bytes());
        self.add_hash(hash);
    }

    /// Add a raw byte value (e.g. a UTF-8 string or binary key). Uses the same
    /// stable, explicit byte hashing as [`add_i128`](Self::add_i128) so the
    /// mapping is consistent across runs and builds for the persisted sketch.
    pub fn add_bytes(&mut self, value: &[u8]) {
        let hash = hash_index::hash_key_bytes_oneshot(value);
        self.add_hash(hash);
    }

    /// Merge another sketch into this one (register-wise max). No-op on a
    /// precision mismatch (treated as incompatible rather than panicking).
    pub fn merge(&mut self, other: &Self) {
        if self.precision != other.precision || self.registers.len() != other.registers.len() {
            tracing::warn!(
                "HyperLogLog::merge: precision/size mismatch ({}/{} vs {}/{}); skipping",
                self.precision,
                self.registers.len(),
                other.precision,
                other.registers.len(),
            );
            return;
        }
        for (dst, src) in self.registers.iter_mut().zip(other.registers.iter()) {
            if *src > *dst {
                *dst = *src;
            }
        }
    }

    /// Estimate the distinct cardinality.
    #[must_use]
    #[expect(
        clippy::cast_precision_loss,
        clippy::cast_possible_truncation,
        clippy::cast_sign_loss,
        reason = "register/zero counts <= 2^18 are exact in f64; the estimate is rounded and clamped >= 0 before the u64 cast"
    )]
    pub fn estimate(&self) -> u64 {
        let m = self.m();
        let m_f = m as f64;

        let mut sum = 0.0_f64;
        let mut zeros = 0usize;
        for &r in &self.registers {
            sum += 2.0_f64.powi(-i32::from(r));
            if r == 0 {
                zeros += 1;
            }
        }

        // alpha_m constant (Flajolet et al.).
        let alpha = match m {
            16 => 0.673,
            32 => 0.697,
            64 => 0.709,
            _ => 0.7213 / (1.0 + 1.079 / m_f),
        };

        let raw = alpha * m_f * m_f / sum;

        // Small-range correction: linear counting when registers are mostly empty.
        let estimate = if raw <= 2.5 * m_f && zeros > 0 {
            m_f * (m_f / zeros as f64).ln()
        } else {
            raw
        };

        // 64-bit hashes make the large-range (2^32) correction unnecessary.
        estimate.round().max(0.0) as u64
    }

    /// True if no value has been added.
    fn is_empty(&self) -> bool {
        self.registers.iter().all(|&r| r == 0)
    }
}

impl Default for HyperLogLog {
    fn default() -> Self {
        Self::new()
    }
}

/// Per-column NDV sketches, keyed by column index in the table schema. Only
/// NDV-tracked columns (integers, strings, temporal) get a sketch.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct NdvSketches {
    columns: BTreeMap<u32, HyperLogLog>,
}

impl NdvSketches {
    /// Create an empty container with no per-column sketches.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// True if no column has a sketch.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.columns.is_empty()
    }

    /// Get (creating if absent) the sketch for `column_index`.
    pub fn entry(&mut self, column_index: u32) -> &mut HyperLogLog {
        self.columns.entry(column_index).or_default()
    }

    /// The sketch for `column_index`, if there is one.
    #[must_use]
    pub fn get(&self, column_index: u32) -> Option<&HyperLogLog> {
        self.columns.get(&column_index)
    }

    /// The estimated distinct count for `column_index`, if a sketch exists and is
    /// non-empty.
    #[must_use]
    pub fn estimate(&self, column_index: u32) -> Option<u64> {
        let hll = self.columns.get(&column_index)?;
        if hll.is_empty() {
            return None;
        }
        Some(hll.estimate())
    }

    /// Whether publishing `self` in place of `published` would change what a
    /// reader estimates: some column's estimate differs from its published one
    /// by [`NDV_PUBLISH_CHANGE_PERCENT`] or more, or has none published.
    #[must_use]
    pub fn moved_from(&self, published: &Self) -> bool {
        self.columns.iter().any(|(idx, hll)| {
            if hll.is_empty() {
                return false;
            }
            let now = hll.estimate();
            match published.estimate(*idx) {
                None => true,
                Some(before) => {
                    now.abs_diff(before).saturating_mul(100)
                        >= before.max(1).saturating_mul(NDV_PUBLISH_CHANGE_PERCENT)
                }
            }
        })
    }

    /// Whether every column `self` has a value for holds exactly the
    /// registers `published` has for it: `self`, merged onto `published`,
    /// adds nothing a reader would see. Empty columns are ignored, as
    /// [`Self::serialize`] drops them.
    #[must_use]
    pub fn adds_nothing_to(&self, published: &Self) -> bool {
        self.columns
            .iter()
            .filter(|(_, hll)| !hll.is_empty())
            .all(|(idx, hll)| published.columns.get(idx) == Some(hll))
    }

    /// Merge `other` into `self` (per-column register-wise max; union of columns).
    pub fn merge(&mut self, other: &Self) {
        for (idx, hll) in &other.columns {
            self.columns
                .entry(*idx)
                .and_modify(|existing| existing.merge(hll))
                .or_insert_with(|| hll.clone());
        }
    }

    /// Serialize to a compact blob:
    /// `[version u8 = 2][precision u8][num_columns u32][zstd((col_idx u32, registers[m]) *)]`.
    /// Empty (all-zero) columns are dropped; an all-empty set returns `None` so
    /// callers can store SQL `NULL`.
    #[must_use]
    pub fn serialize(&self) -> Option<Vec<u8>> {
        // Non-empty columns only (don't persist all-zero registers).
        let mut cols: Vec<(&u32, &HyperLogLog)> =
            self.columns.iter().filter(|(_, h)| !h.is_empty()).collect();
        if cols.is_empty() {
            return None;
        }
        // The header carries one precision; keep only columns that match it (all
        // do in practice — every sketch is built at `PRECISION`).
        let precision = cols[0].1.precision;
        let m = 1usize << precision;
        cols.retain(|(_, h)| h.registers.len() == m);
        if cols.is_empty() {
            return None;
        }

        let num_columns = u32::try_from(cols.len()).ok()?;
        let mut records = Vec::with_capacity(cols.len() * (4 + m));
        for (idx, hll) in cols {
            records.extend_from_slice(&idx.to_le_bytes());
            records.extend_from_slice(&hll.registers);
        }
        let compressed = match zstd::bulk::compress(&records, SKETCH_ZSTD_LEVEL) {
            Ok(compressed) => compressed,
            Err(error) => {
                // Compressing an in-memory buffer fails only on allocation;
                // the caller then records no sketches, so NDV is unknown
                // rather than wrong.
                tracing::debug!("Failed to compress NDV sketches: {error}");
                return None;
            }
        };
        let mut out = Vec::with_capacity(SKETCH_HEADER_LEN + compressed.len());
        out.push(SKETCH_FORMAT_VERSION);
        out.push(precision);
        out.extend_from_slice(&num_columns.to_le_bytes());
        out.extend_from_slice(&compressed);
        Some(out)
    }

    /// Parse a serialized blob: its precision and its column records, each
    /// `4 + m` bytes (column index, then registers). A v1 blob's records are
    /// borrowed from `bytes`; a v2 blob's are decompressed, reading no more
    /// than its header's column count allows.
    ///
    /// # Errors
    ///
    /// An unknown version, a malformed header or a payload of the wrong length.
    fn parse_records(bytes: &[u8]) -> Result<(u8, usize, Cow<'_, [u8]>), NdvSketchError> {
        let header = bytes.get(..SKETCH_HEADER_LEN).context(MalformedSnafu {
            reason: "shorter than its header",
        })?;
        let version = header[0];
        ensure!(
            version == SKETCH_FORMAT_V1 || version == SKETCH_FORMAT_VERSION,
            UnknownVersionSnafu { version }
        );
        let precision = header[1];
        ensure!(
            (1..=18).contains(&precision),
            MalformedSnafu {
                reason: "precision out of range",
            }
        );
        let record = 4 + (1usize << precision);
        let num_columns = usize::try_from(u32::from_le_bytes([
            header[2], header[3], header[4], header[5],
        ]))
        .ok()
        .context(MalformedSnafu {
            reason: "column count out of range",
        })?;
        let expected = num_columns.checked_mul(record).context(MalformedSnafu {
            reason: "column count out of range",
        })?;
        let body = &bytes[SKETCH_HEADER_LEN..];
        let records = if version == SKETCH_FORMAT_V1 {
            Cow::Borrowed(body)
        } else {
            // Read at most one byte past the declared size, so a corrupt or
            // hostile header cannot make this allocate more than the payload
            // decompresses to, and extra output shows as a wrong length.
            let limit = u64::try_from(expected)
                .unwrap_or(u64::MAX)
                .saturating_add(1);
            let mut records = Vec::new();
            zstd::stream::read::Decoder::new(body)
                .context(DecompressSnafu)?
                .take(limit)
                .read_to_end(&mut records)
                .context(DecompressSnafu)?;
            Cow::Owned(records)
        };
        ensure!(
            records.len() == expected,
            MalformedSnafu {
                reason: "payload length does not match its column count",
            }
        );
        Ok((precision, record, records))
    }

    /// Deserialize a blob produced by [`Self::serialize`], in either version.
    ///
    /// # Errors
    ///
    /// An unknown version or malformed input; callers fall back to no NDV.
    pub fn deserialize(bytes: &[u8]) -> Result<Self, NdvSketchError> {
        let (precision, record, records) = Self::parse_records(bytes)?;
        let columns = records
            .chunks_exact(record)
            .map(|rec| {
                (
                    u32::from_le_bytes([rec[0], rec[1], rec[2], rec[3]]),
                    HyperLogLog {
                        precision,
                        registers: rec[4..].to_vec(),
                    },
                )
            })
            .collect();
        Ok(Self { columns })
    }

    /// Merge a serialized blob into `self` in place (register-wise union),
    /// mirroring `merge_serialized_stats` for min/max.
    ///
    /// Folds each column's register bytes straight from the blob's records into
    /// the per-column accumulator: one buffer for a v2 blob's decompressed
    /// records (none for v1), rather than materializing a transient
    /// [`NdvSketches`] via [`deserialize`](Self::deserialize) (a fresh 4 KiB
    /// `Vec` + `BTreeMap` node per column plus a second pass). The
    /// `ndv_cumulative_rebuild` bench measures this ~16-20x faster than
    /// deserialize-then-[`merge`](Self::merge) over many files — and this is the
    /// write-time aggregate-merge path, so the win applies on every commit.
    ///
    /// An unreadable blob changes nothing and is returned as the error. Per column,
    /// this matches deserialize-then-[`merge`](Self::merge) exactly: a column
    /// already present at a matching register width is folded in place; one at a
    /// *different* width (an incompatible precision) is skipped, leaving the
    /// existing registers untouched (mirrors [`HyperLogLog::merge`]'s precision
    /// guard); a column not yet in the accumulator is adopted as-is (a union with
    /// the empty sketch is the sketch itself). Nothing is inserted for a
    /// would-be-skipped column.
    ///
    /// # Errors
    ///
    /// An unknown version or malformed input, before anything is merged.
    pub fn merge_serialized(&mut self, existing_blob: &[u8]) -> Result<(), NdvSketchError> {
        let (precision, record, records) = Self::parse_records(existing_blob)?;
        for rec in records.chunks_exact(record) {
            let idx = u32::from_le_bytes([rec[0], rec[1], rec[2], rec[3]]);
            let src = &rec[4..];
            match self.columns.get_mut(&idx) {
                Some(hll) if hll.registers.len() == src.len() => {
                    // Register-wise max in a single pass; `(*dst).max(*s)`
                    // autovectorizes to packed unsigned-max (`pmaxub`/`vpmaxub` on
                    // x86, `umax` on NEON) — see the `ndv_cumulative_rebuild` bench.
                    for (dst, s) in hll.registers.iter_mut().zip(src) {
                        *dst = (*dst).max(*s);
                    }
                }
                // Present but incompatible width — leave it untouched, don't insert.
                Some(_) => {}
                // Absent — adopt the incoming column directly (no empty-then-skip).
                None => {
                    self.columns.insert(
                        idx,
                        HyperLogLog {
                            precision,
                            registers: src.to_vec(),
                        },
                    );
                }
            }
        }
        Ok(())
    }
}

#[cfg(test)]
#[expect(clippy::cast_precision_loss)]
mod tests {
    use super::*;

    fn build(distinct: u64) -> HyperLogLog {
        let mut hll = HyperLogLog::new();
        for v in 0..distinct {
            hll.add_i128(i128::from(v));
        }
        hll
    }

    fn within_error(estimate: u64, actual: u64, rel: f64) -> bool {
        let diff = (estimate as f64 - actual as f64).abs();
        diff <= rel * actual as f64
    }

    #[test]
    fn empty_estimate_is_zero() {
        assert_eq!(HyperLogLog::new().estimate(), 0);
        assert!(HyperLogLog::new().is_empty());
    }

    #[test]
    fn small_cardinality_linear_counting_is_accurate() {
        for &n in &[1u64, 5, 50, 500] {
            let est = build(n).estimate();
            assert!(
                within_error(est, n, 0.10),
                "n={n} est={est} outside 10% (small range / linear counting)"
            );
        }
    }

    #[test]
    fn large_cardinality_within_standard_error() {
        // ~1.6% standard error at PRECISION=12; allow generous slack for the test.
        for &n in &[100_000u64, 1_000_000] {
            let est = build(n).estimate();
            assert!(within_error(est, n, 0.05), "n={n} est={est} outside 5%");
        }
    }

    #[test]
    fn duplicates_do_not_inflate() {
        let mut hll = HyperLogLog::new();
        for _ in 0..10_000 {
            hll.add_i128(42);
        }
        let est = hll.estimate();
        assert!(
            est <= 3,
            "duplicate-only sketch estimated {est}, expected ~1"
        );
    }

    #[test]
    fn add_bytes_counts_distinct_strings() {
        let mut hll = HyperLogLog::new();
        for v in 0..10_000u64 {
            // Distinct strings; repeat each a few times to confirm dedup.
            let s = format!("name-{v}");
            for _ in 0..3 {
                hll.add_bytes(s.as_bytes());
            }
        }
        let est = hll.estimate();
        assert!(
            within_error(est, 10_000, 0.05),
            "string est={est} outside 5% of 10,000"
        );
    }

    #[test]
    fn merge_equals_union() {
        // Two disjoint halves merged ≈ full set.
        let mut a = HyperLogLog::new();
        let mut b = HyperLogLog::new();
        for v in 0..500_000i128 {
            a.add_i128(v);
        }
        for v in 500_000..1_000_000i128 {
            b.add_i128(v);
        }
        a.merge(&b);
        let est = a.estimate();
        assert!(
            within_error(est, 1_000_000, 0.05),
            "merged est={est} outside 5% of 1,000,000"
        );
    }

    #[test]
    fn merge_idempotent_on_same_sketch() {
        // Re-merging the same sketch (e.g. an inline-checkpoint re-persist) must
        // not change the estimate.
        let a = build(200_000);
        let before = a.estimate();
        let mut merged = a.clone();
        merged.merge(&a);
        assert_eq!(merged.estimate(), before);
    }

    #[test]
    fn sketches_serialize_roundtrip_and_merge() {
        let mut s = NdvSketches::new();
        for v in 0..100_000i128 {
            s.entry(2).add_i128(v);
            s.entry(5).add_i128(v * 7);
        }
        let blob = s.serialize().expect("non-empty");
        let back = NdvSketches::deserialize(&blob).expect("roundtrip");
        assert_eq!(s, back);
        assert!(within_error(
            back.estimate(2).expect("col 2 estimate present"),
            100_000,
            0.05
        ));
        // Column with no sketch -> None.
        assert_eq!(back.estimate(9), None);

        // merge_serialized accumulates a second disjoint half into column 2.
        let mut s2 = NdvSketches::new();
        for v in 100_000..200_000i128 {
            s2.entry(2).add_i128(v);
        }
        s2.merge_serialized(&blob).expect("merge the first half");
        assert!(
            within_error(
                s2.estimate(2).expect("col 2 estimate present"),
                200_000,
                0.05
            ),
            "merged column 2 est={:?}",
            s2.estimate(2)
        );
    }

    #[test]
    fn merge_serialized_equals_deserialize_then_merge() {
        // Multi-column base accumulator (the "existing aggregate").
        let mut base = NdvSketches::new();
        for c in 0..4u32 {
            let h = base.entry(c);
            for v in 0..1_000i128 {
                h.add_i128(v + i128::from(c) * 7);
            }
        }
        // Incoming blob overlaps some columns, extends the ranges, adds col 4.
        let mut incoming = NdvSketches::new();
        for c in 0..5u32 {
            let h = incoming.entry(c);
            for v in 500..1_500i128 {
                h.add_i128(v + i128::from(c) * 7);
            }
        }
        let blob = incoming.serialize().expect("non-empty");

        // Path A: allocation-free merge_serialized (the code under test).
        let mut via_slice = base.clone();
        via_slice.merge_serialized(&blob).expect("merge");

        // Path B: deserialize then register-wise merge (the prior behavior).
        let mut via_deserialize = base.clone();
        via_deserialize.merge(&NdvSketches::deserialize(&blob).expect("roundtrip"));

        assert_eq!(
            via_slice, via_deserialize,
            "allocation-free merge must equal deserialize-then-merge register-for-register"
        );
    }

    /// The v1 records of `sketches`, as builds before v2 wrote them and
    /// `SQLite` metastores still hold them.
    fn v1_blob(sketches: &NdvSketches) -> Vec<u8> {
        let mut out = vec![SKETCH_FORMAT_V1, PRECISION];
        let columns: Vec<_> = sketches
            .columns
            .iter()
            .filter(|(_, h)| !h.is_empty())
            .collect();
        out.extend_from_slice(
            &u32::try_from(columns.len())
                .expect("few columns")
                .to_le_bytes(),
        );
        for (idx, hll) in columns {
            out.extend_from_slice(&idx.to_le_bytes());
            out.extend_from_slice(&hll.registers);
        }
        out
    }

    /// A v1 blob reads as the same sketches as the v2 blob of the same
    /// registers, whether deserialized or merged.
    #[test]
    fn v1_blobs_still_read() {
        let mut s = NdvSketches::new();
        for v in 0..50_000i128 {
            s.entry(0).add_i128(v);
            s.entry(4).add_bytes(format!("k{}", v % 3_000).as_bytes());
        }
        let v1 = v1_blob(&s);
        assert_eq!(v1[0], 1);
        let v2 = s.serialize().expect("non-empty");
        assert_eq!(v2[0], 2);
        assert_eq!(NdvSketches::deserialize(&v1).expect("v1 reads"), s);
        assert_eq!(NdvSketches::deserialize(&v2).expect("v2 reads"), s);
        let mut merged = NdvSketches::new();
        merged.merge_serialized(&v1).expect("merge v1");
        assert_eq!(merged, s);
    }

    /// v2 compresses the registers: two columns of 4,096 registers, one at
    /// 50,000 distinct values and one at 3,000, come to well under half of
    /// their 8,198 raw bytes.
    #[test]
    fn v2_is_compressed() {
        let mut s = NdvSketches::new();
        for v in 0..50_000i128 {
            s.entry(0).add_i128(v);
            s.entry(4).add_bytes(format!("k{}", v % 3_000).as_bytes());
        }
        let raw = v1_blob(&s).len();
        let compressed = s.serialize().expect("non-empty").len();
        assert_eq!(raw, 6 + 2 * (4 + 4096));
        assert!(
            compressed * 2 < raw,
            "v2 is {compressed} bytes against {raw} raw"
        );
    }

    #[test]
    fn merge_serialized_refuses_unreadable_blobs_and_changes_nothing() {
        let mut base = NdvSketches::new();
        base.entry(1).add_i128(42);
        let before = base.clone();
        let mut good = NdvSketches::new();
        good.entry(1).add_i128(7);
        let good = good.serialize().expect("serialize");
        let mut truncated = good.clone();
        truncated.truncate(truncated.len() - 10);
        // A v2 header declaring one column over a payload that decompresses
        // to two: refused without reading the second.
        let mut oversized = good;
        oversized.truncate(SKETCH_HEADER_LEN);
        let mut records = Vec::new();
        for idx in 0..2u32 {
            records.extend_from_slice(&idx.to_le_bytes());
            records.extend_from_slice(&[1u8; 4096]);
        }
        oversized.extend(zstd::bulk::compress(&records, 3).expect("compress"));
        for (blob, expected) in [
            (&[][..], "malformed"),
            (&[99, 12, 0, 0, 0, 0][..], "version 99"),
            (&truncated[..], "decompressed"),
            (&oversized[..], "malformed"),
        ] {
            let error = base
                .merge_serialized(blob)
                .expect_err("an unreadable blob is refused")
                .to_string();
            assert!(error.contains(expected), "{error}");
            assert_eq!(base, before, "a refused blob changes nothing");
        }
    }

    #[test]
    fn merge_serialized_incompatible_width_preserves_existing_and_adopts_absent() {
        // Existing aggregate: column 0 sketched at PRECISION with real data.
        let mut base = NdvSketches::new();
        for v in 0..500i128 {
            base.entry(0).add_i128(v);
        }
        let before = base.clone();

        // A well-formed blob for column 0 at a DIFFERENT precision (10 → 1024
        // registers). merge_serialized must skip the incompatible width and leave
        // the existing sketch untouched — never insert-then-skip or wipe to NULL.
        let m = 1usize << 10;
        let mut blob = vec![SKETCH_FORMAT_V1, 10u8];
        blob.extend_from_slice(&1u32.to_le_bytes()); // num_columns
        blob.extend_from_slice(&0u32.to_le_bytes()); // column index 0
        blob.resize(blob.len() + m, 7u8); // 1024 registers, rank 7
        base.merge_serialized(&blob).expect("a well-formed blob");
        assert_eq!(
            base, before,
            "an incompatible-width column must leave the existing sketch untouched"
        );

        // A column absent from the accumulator is adopted (union with empty).
        let mut incoming = NdvSketches::new();
        for v in 0..300i128 {
            incoming.entry(3).add_i128(v);
        }
        base.merge_serialized(&incoming.serialize().expect("non-empty"))
            .expect("merge");
        assert!(
            base.estimate(3).is_some(),
            "an absent column should be adopted from the blob"
        );
        assert!(base.estimate(0).is_some(), "column 0 must still be present");
    }

    #[test]
    fn deserialize_rejects_bad_input() {
        assert!(matches!(
            NdvSketches::deserialize(&[]),
            Err(NdvSketchError::Malformed {
                reason: "shorter than its header"
            })
        ));
        assert!(matches!(
            NdvSketches::deserialize(&[99, 12, 0, 0, 0, 0]),
            Err(NdvSketchError::UnknownVersion { version: 99 })
        ));
        let mut s = NdvSketches::new();
        s.entry(0).add_i128(1);
        let mut blob = s.serialize().expect("serialize non-empty sketch");
        blob.truncate(blob.len() - 10); // corrupt length
        let refused = NdvSketches::deserialize(&blob);
        assert!(
            matches!(
                refused,
                Err(NdvSketchError::Decompress { .. }
                    | NdvSketchError::Malformed {
                        reason: "payload length does not match its column count"
                    })
            ),
            "a truncated payload is refused: {refused:?}"
        );
    }

    #[test]
    fn empty_sketches_serialize_to_none() {
        let s = NdvSketches::new();
        assert!(s.serialize().is_none());
        let mut s2 = NdvSketches::new();
        // touch a column but add nothing -> still empty registers
        let _ = s2.entry(3);
        assert!(s2.serialize().is_none());
    }
}
