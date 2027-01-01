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

//! Multi-column clustering key (Hilbert curve) for warm and datalake files.
//!
//! Warm rewrites and datalake promotion produce read-optimized Vortex files. To
//! make a file's per-column zone maps (footer min/max) tight on
//! *every* clustering dimension at once — so a selective predicate on any of
//! them prunes most cold files — the rows are sorted along a **space-filling
//! curve** over the clustering columns (liquid-clustering-style multi-dimensional
//! locality), rather than a single-column lexicographic sort that only tightens
//! the leading column.
//!
//! ## How it works
//!
//! 1. **Order-preserving key.** Each clustering column value maps to an
//!    order-preserving unsigned key: comparing two keys as unsigned integers
//!    reproduces the column's natural ordering (NULLs sort first).
//! 2. **Normalized coordinate.** The key is rescaled onto the full
//!    [`CURVE_BITS`]-wide coordinate space using the column's `[min, max]` from
//!    the table's maintained statistics aggregate. This is the step that makes
//!    the curve work at all, and it is worth stating why.
//!
//!    A curve interleaves the columns bit by bit from the most significant end,
//!    so a column only starts discriminating rows once the interleave reaches
//!    its first *varying* bit. Raw values put that bit wherever the column's
//!    magnitude happens to fall: a microsecond timestamp varies around bit 50,
//!    a small tenant id around bit 9. Interleaving those raw bits spends its
//!    first ~40 rounds on the timestamp alone, by which point a microsecond
//!    timestamp has already separated every row — so the key degenerates to the
//!    widest-range column's ordering and clusters nothing else. Rescaling each
//!    column onto the same dense coordinate space puts every column's first
//!    varying bit at the top, which is what makes the interleave a genuine
//!    multi-dimensional layout instead of a disguised single-column sort.
//!
//!    The bounds come from the whole-table aggregate at promotion time rather
//!    than from the rows being promoted, so every file written in that
//!    promotion shares one coordinate space. The aggregate widens as later
//!    writes merge new extrema, and clean cold files are carried forward
//!    without rewrite, so a later promotion may normalize onto a different
//!    scale. Values outside the current bounds clamp to the end cells.
//!    Clustering is a layout-quality property and never a correctness one, so
//!    a stale, widened, or missing bound costs pruning, never rows.
//!
//!    A column with *no* bound falls back to its type's full key domain, i.e.
//!    its raw key. Be clear about what that costs: raw keys are precisely the
//!    case described above, so the curve collapses back onto the widest-range
//!    column and a predicate on a narrow one prunes nothing at all. The fallback
//!    is a floor, not a mild degradation — see
//!    `missing_bounds_leave_the_narrow_column_unclustered`.
//! 3. **Hilbert index.** The per-column coordinates go through Skilling's
//!    transform (*Programming the Hilbert curve*, AIP Conf. Proc. 707, 2004),
//!    then interleave most-significant-bit-first into one `8*K`-byte key.
//!    Sorting those keys ascending as plain bytes walks the Hilbert curve.
//!    Hilbert is preferred over the Morton (Z-order) interleave because
//!    consecutive points on it are always adjacent in space — Morton's curve
//!    jumps across the domain at every quadrant boundary, and each jump is a
//!    zone map stretched over the whole range it jumped.
//!
//! Datalake promotion rescales by the bounds as above. Compaction measures each
//! column in cells instead ([`ClusterFunction`]): powers of two just wide enough
//! for the column's range, at fixed places in its key space. Every column's
//! first varying bit is again near the top, and the function changes only when
//! a column's width crosses a power of two, so the files one pass writes can be
//! merged by the next instead of sorted again.
//!
//! The key is a pure kernel ([`cluster_keys`], [`KeyScale`]), wrapped as a physical
//! expression ([`ClusterKeyExpr`]). A rewrite projects it as a transient column
//! over its scan ([`with_cluster_key`]), so the key is computed in every scan
//! partition concurrently, sorts on it, then projects it away again
//! ([`without_cluster_key`], or [`strip_cluster_key_column`] per batch) — so the
//! key is never materialized into a written file. A single clustering column
//! needs no key: a rewrite sorts on the column itself
//! ([`single_column_ordering`]).

use std::sync::Arc;

use arrow::array::{Array, ArrayRef, AsArray, BinaryArray, RecordBatch};
use arrow::compute::{SortOptions, cast};
use arrow::datatypes::{Decimal128Type, Float64Type, Int64Type, UInt64Type};
use arrow_schema::{DataType, Schema, SchemaRef};
use datafusion_common::{DataFusionError, Result as DFResult, ScalarValue};
use datafusion_expr::ColumnarValue;
use datafusion_physical_expr::expressions::Column;
use datafusion_physical_expr::projection::ProjectionExpr;
use datafusion_physical_expr::{LexOrdering, PhysicalExpr, PhysicalSortExpr};
use datafusion_physical_plan::ExecutionPlan;
use datafusion_physical_plan::projection::ProjectionExec;
use range_rescale::Rescaler;

/// Width, in bits, of the normalized coordinate each clustering column
/// contributes to the curve. 64 bits captures the full precision of every
/// integer/temporal type without rescaling loss, so a column whose statistics
/// are missing degrades to exactly its raw order-preserving key rather than to
/// a truncation of it.
const CURVE_BITS: u32 = u64::BITS;

/// Largest normalized coordinate; the dense code range is `0..=MAX_CODE`.
#[cfg(test)]
const MAX_CODE: u64 = u64::MAX;

/// Key bytes contributed per clustering column — the byte width of one
/// [`CURVE_BITS`]-wide coordinate, which is a `u64`.
const BYTES_PER_COLUMN: usize = size_of::<u64>();

/// Inclusive top of the key space for arms whose values fit in 64 bits.
const U64_KEY_DOMAIN: u128 = 0xFFFF_FFFF_FFFF_FFFF;

/// Inclusive top of the key space for arms that use the full 128-bit width
/// (`Decimal128`, and the 16-byte prefix taken from the string/binary family).
const U128_KEY_DOMAIN: u128 = u128::MAX;

/// Name of the transient clustering key column appended before the sort and
/// stripped immediately after — it is NEVER written into a cold file.
pub const CLUSTER_KEY_COLUMN_NAME: &str = "__cayenne_cluster_key";

/// Per-column `[min, max]` in the [`column_order_keys`] key space, or `None`
/// when the table's statistics carry no usable bound for that column.
///
/// `pub` rather than `pub(crate)` because it appears in [`cluster_keys`]'s
/// signature, which the benchmark re-export makes publicly reachable.
pub type ColumnBounds = Option<(u128, u128)>;

/// Map a signed integer to an order-preserving key (flip the sign bit so the
/// most-negative value maps to `0` and the most-positive to `u64::MAX`).
#[inline]
fn key_from_i64(v: i64) -> u128 {
    // Reinterpret the two's-complement bits as unsigned (no value change), then
    // flip the sign bit so the ordering becomes unsigned-monotonic.
    u128::from(v.cast_unsigned() ^ (1u64 << 63))
}

/// Unsigned integers are already order-preserving.
#[inline]
fn key_from_u64(v: u64) -> u128 {
    u128::from(v)
}

/// Total-ordering transform for IEEE-754 doubles: negatives get all bits
/// flipped, non-negatives get just the sign bit flipped. The result compares as
/// an unsigned integer in the same order as the floats (NaN sorts at the high
/// end, which is acceptable for clustering).
#[inline]
fn key_from_f64(v: f64) -> u128 {
    let bits = v.to_bits();
    let transformed = if bits >> 63 == 1 {
        !bits
    } else {
        bits ^ (1u64 << 63)
    };
    u128::from(transformed)
}

/// Sign-bit flip at 128-bit width, for `Decimal128`'s unscaled value. A decimal
/// column has one fixed scale, so ordering the unscaled integers orders the
/// decimals.
#[inline]
fn key_from_i128(v: i128) -> u128 {
    v.cast_unsigned() ^ (1u128 << 127)
}

/// Lexicographic prefix key for variable-length bytes/strings: the first 16
/// bytes, right-padded with zeros.
#[inline]
fn key_from_bytes(s: &[u8]) -> u128 {
    let mut key = [0u8; 16];
    let n = s.len().min(16);
    key[..n].copy_from_slice(&s[..n]);
    u128::from_be_bytes(key)
}

/// `(0..n)` → per-row key, mapping NULL rows (a `None` from `key`) to the zero
/// "sorts-first" key. Owns the null/range/collect boilerplate shared by every
/// [`column_order_keys`] arm so each arm is just its downcast + key fn.
fn keys_with_nulls(n: usize, key: impl Fn(usize) -> Option<u128>) -> Vec<u128> {
    (0..n).map(|i| key(i).unwrap_or(0)).collect()
}

/// Top of the key space [`column_order_keys`] maps `data_type` into, i.e. the
/// normalization range to use when statistics carry no bound for the column.
///
/// Derived from the type alone, so a caller can resolve the range before
/// touching a single row.
fn key_domain_max(data_type: &DataType) -> u128 {
    match data_type {
        // 16-byte keys: the unscaled decimal, and the string/binary prefix.
        DataType::Decimal128(_, _)
        | DataType::Utf8
        | DataType::LargeUtf8
        | DataType::Utf8View
        | DataType::Binary
        | DataType::LargeBinary
        | DataType::BinaryView => U128_KEY_DOMAIN,
        // Every other arm with a value encoding fits its key in 64 bits.
        other if is_clusterable(other) => U64_KEY_DOMAIN,
        // No arm: every key is the reserved zero, so the coordinate is constant
        // too and a zero span is the honest range.
        _ => 0,
    }
}

/// Compute one order-preserving key per row of `array`.
///
/// NULLs (and any unsupported column type) map to the zero key, which sorts
/// first — the "reserved minimal code". Supported types: all signed/unsigned
/// integers, floats, booleans, dates, times, timestamps, durations,
/// `Decimal128`, and the utf8/binary families (incl. their `View`/`Large`
/// variants).
fn column_order_keys(array: &dyn Array) -> DFResult<Vec<u128>> {
    let n = array.len();

    let keys = match array.data_type() {
        DataType::Boolean => {
            let a = array.as_boolean();
            keys_with_nulls(n, |i| {
                (!a.is_null(i)).then(|| key_from_i64(i64::from(a.value(i))))
            })
        }
        DataType::Int8
        | DataType::Int16
        | DataType::Int32
        | DataType::Int64
        | DataType::Date32
        | DataType::Date64
        | DataType::Time32(_)
        | DataType::Time64(_)
        | DataType::Timestamp(_, _)
        | DataType::Duration(_) => {
            let arr = cast(array, &DataType::Int64)?;
            let a = arr.as_primitive::<Int64Type>();
            keys_with_nulls(n, |i| (!a.is_null(i)).then(|| key_from_i64(a.value(i))))
        }
        DataType::UInt8 | DataType::UInt16 | DataType::UInt32 | DataType::UInt64 => {
            let arr = cast(array, &DataType::UInt64)?;
            let a = arr.as_primitive::<UInt64Type>();
            keys_with_nulls(n, |i| (!a.is_null(i)).then(|| key_from_u64(a.value(i))))
        }
        DataType::Float16 | DataType::Float32 | DataType::Float64 => {
            let arr = cast(array, &DataType::Float64)?;
            let a = arr.as_primitive::<Float64Type>();
            keys_with_nulls(n, |i| (!a.is_null(i)).then(|| key_from_f64(a.value(i))))
        }
        // Read the unscaled `i128` directly: casting a decimal to `Int64` would
        // divide out the scale, collapsing every value that shares an integer
        // part onto one key.
        DataType::Decimal128(_, _) => {
            let a = array.as_primitive::<Decimal128Type>();
            keys_with_nulls(n, |i| (!a.is_null(i)).then(|| key_from_i128(a.value(i))))
        }
        // String/binary families read the value's byte prefix directly per
        // offset width — no cast to the `i32`-offset variant, which would fail
        // (or truncate) once a `Large`/`View` array's data exceeds `i32::MAX`.
        DataType::Utf8 => {
            let a = array.as_string::<i32>();
            keys_with_nulls(n, |i| {
                (!a.is_null(i)).then(|| key_from_bytes(a.value(i).as_bytes()))
            })
        }
        DataType::LargeUtf8 => {
            let a = array.as_string::<i64>();
            keys_with_nulls(n, |i| {
                (!a.is_null(i)).then(|| key_from_bytes(a.value(i).as_bytes()))
            })
        }
        DataType::Utf8View => {
            let a = array.as_string_view();
            keys_with_nulls(n, |i| {
                (!a.is_null(i)).then(|| key_from_bytes(a.value(i).as_bytes()))
            })
        }
        DataType::Binary => {
            let a = array.as_binary::<i32>();
            keys_with_nulls(n, |i| (!a.is_null(i)).then(|| key_from_bytes(a.value(i))))
        }
        DataType::LargeBinary => {
            let a = array.as_binary::<i64>();
            keys_with_nulls(n, |i| (!a.is_null(i)).then(|| key_from_bytes(a.value(i))))
        }
        DataType::BinaryView => {
            let a = array.as_binary_view();
            keys_with_nulls(n, |i| (!a.is_null(i)).then(|| key_from_bytes(a.value(i))))
        }
        // Unsupported type: contribute nothing to the curve (all rows equal on
        // this dimension) rather than failing the whole promotion. Its
        // [`key_domain_max`] is zero, so the coordinate is constant too.
        _ => vec![0u128; n],
    };

    Ok(keys)
}

/// Whether `data_type` has a dedicated value-encoding arm in
/// [`column_order_keys`], so its clustering keys vary with the column's values
/// and the curve can cluster on it. A type without an arm falls to the catch-all
/// and maps *every* value to the reserved zero key — no clustering is ever
/// possible — which is exactly what this guard excludes (notably `Decimal256`,
/// `Map`, and nested types). A supported type may still encode an individual
/// value (e.g. the column minimum) to the zero key; that is expected and does
/// not change whether the type can cluster. MUST stay in sync with the `match`
/// arms in [`column_order_keys`].
pub(crate) fn is_clusterable(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Boolean
            | DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::Date32
            | DataType::Date64
            | DataType::Time32(_)
            | DataType::Time64(_)
            | DataType::Timestamp(_, _)
            | DataType::Duration(_)
            | DataType::UInt8
            | DataType::UInt16
            | DataType::UInt32
            | DataType::UInt64
            | DataType::Float16
            | DataType::Float32
            | DataType::Float64
            | DataType::Decimal128(_, _)
            | DataType::Utf8
            | DataType::LargeUtf8
            | DataType::Utf8View
            | DataType::Binary
            | DataType::LargeBinary
            | DataType::BinaryView
    )
}

/// The order-preserving key for one statistics bound, in the same space
/// [`column_order_keys`] maps `column_type` into.
///
/// Going through the column kernel rather than re-deriving the transform is what
/// guarantees the bound and the data land in the same space: there is one
/// encoding, not two that must be kept in step. Returns `None` when the scalar
/// is NULL, its type disagrees with the column's, or the type cannot cluster.
pub(crate) fn bound_key(scalar: &ScalarValue, column_type: &DataType) -> Option<u128> {
    if scalar.is_null() || !is_clusterable(column_type) || scalar.data_type() != *column_type {
        return None;
    }
    let array = scalar.to_array().ok()?;
    column_order_keys(array.as_ref()).ok()?.first().copied()
}

#[cfg(test)]
fn normalize(key: u128, lo: u128, hi: u128) -> u64 {
    Rescaler::new(lo, hi).rescale(key)
}

/// Rows [`hilbert_transpose`] processes per block: small enough that one
/// block of every axis stays in L1 while the 63 bit-plane passes run over it.
const TRANSPOSE_BLOCK_ROWS: usize = 256;

/// Skilling's in-place axes-to-transpose transform for the Hilbert curve
/// (*Programming the Hilbert curve*, AIP Conf. Proc. 707, 2004).
///
/// Each axis holds a column of normalized coordinates. On return axis `i`
/// holds every `i`-th bit of each row's Hilbert index, most significant first.
/// In one dimension the transform is the identity.
///
/// Transform independent rows in cache-sized blocks. Each inner loop has no
/// data-dependent branches and can vectorize across rows. Exchanges still run
/// in dimension order: every dimension observes the updated head coordinate.
fn hilbert_transpose(coords: &mut [Vec<u64>]) {
    let Some((head, tail)) = coords.split_first_mut() else {
        return;
    };
    // In one dimension the transform is the identity, so skip the passes.
    if tail.is_empty() {
        return;
    }
    let mut last = vec![0; TRANSPOSE_BLOCK_ROWS];
    for start in (0..head.len()).step_by(TRANSPOSE_BLOCK_ROWS) {
        let end = (start + TRANSPOSE_BLOCK_ROWS).min(head.len());
        let head = &mut head[start..end];
        let mut q = 1u64 << (CURVE_BITS - 1);
        while q > 1 {
            let p = q - 1;
            for h in head.iter_mut() {
                *h ^= 0u64.wrapping_sub(u64::from(*h & q != 0)) & p;
            }
            for axis in tail.iter_mut() {
                for (h, x) in head.iter_mut().zip(&mut axis[start..end]) {
                    let mask = 0u64.wrapping_sub(u64::from(*x & q != 0));
                    let exchange = (*h ^ *x) & p & !mask;
                    *h ^= exchange ^ (mask & p);
                    *x ^= exchange;
                }
            }
            q >>= 1;
        }
        let last = &mut last[..end - start];
        last.copy_from_slice(head);
        for axis in tail.iter_mut() {
            for (x, previous) in axis[start..end].iter_mut().zip(last.iter_mut()) {
                *x ^= *previous;
                *previous = *x;
            }
        }
        // XOR of the masks (q - 1) selected by the final axis is its suffix
        // parity, excluding the least significant input bit.
        for value in last.iter_mut() {
            *value >>= 1;
            for shift in [1, 2, 4, 8, 16, 32] {
                *value ^= *value >> shift;
            }
        }
        for (h, t) in head.iter_mut().zip(last.iter()) {
            *h ^= t;
        }
        for axis in tail.iter_mut() {
            for (x, t) in axis[start..end].iter_mut().zip(last.iter()) {
                *x ^= t;
            }
        }
    }
}

/// Spread a byte into every K-th bit, leaving room for the other axes.
const fn spread_table<const K: usize>() -> [u64; 256] {
    let mut table = [0; 256];
    let mut byte = 0;
    while byte < 256 {
        let mut bit = 0;
        while bit < 8 {
            table[byte] |= ((byte as u64 >> bit) & 1) << (bit * K);
            bit += 1;
        }
        byte += 1;
    }
    table
}

/// Interleave the transposed axes most-significant-bit-first into `flat`:
/// output bit `j` of a row takes bit `CURVE_BITS - 1 - j / K` of axis `j % K`,
/// so lexicographic byte order over the packed rows equals Hilbert index order.
/// Each input byte of every axis covers `K` output bytes, which the spread
/// table fills in one lookup per axis. A spread byte spans `8 * K` bits of a
/// `u64`, so `K` is at most 8.
fn interleave<const K: usize>(coords: &[Vec<u64>], flat: &mut [u8]) {
    const { assert!(K >= 1 && K <= 8, "a spread byte must fit in a u64") };
    let table = spread_table::<K>();
    for (r, out) in flat.chunks_exact_mut(8 * K).enumerate() {
        for byte in 0..8 {
            let mut packed = 0u64;
            for (dim, axis) in coords.iter().enumerate() {
                let value = axis[r].to_be_bytes()[byte];
                packed |= table[usize::from(value)] << (K - 1 - dim);
            }
            out[byte * K..(byte + 1) * K].copy_from_slice(&packed.to_be_bytes()[8 - K..]);
        }
    }
}

/// Compute the interleaved Hilbert clustering key for each row across `columns`.
///
/// `bounds` carries the per-column `[min, max]` (in [`column_order_keys`] key
/// space) the coordinates are normalized against — see the module docs for why
/// normalizing matters. It must be empty (no statistics for any column) or have
/// one entry per column; an absent entry falls back to the column type's full
/// key domain, which for the fixed-width types is the raw key unchanged — and
/// so gives up multi-dimensional clustering on that column entirely, rather
/// than degrading gently.
///
/// Returns a [`BinaryArray`] of `8 * columns.len()`-byte keys; sorting it
/// ascending walks the Hilbert curve over the columns. All `columns` must be the
/// same length.
///
/// # Errors
///
/// Returns an error if `columns` is empty, `bounds` is neither empty nor
/// column-length, the columns differ in length, or a supported column fails to
/// cast to its canonical key type.
pub fn cluster_keys(columns: &[ArrayRef], bounds: &[ColumnBounds]) -> DFResult<BinaryArray> {
    let k = columns.len();
    if k == 0 {
        return Err(DataFusionError::Internal(
            "cluster_keys requires at least one clustering column".to_string(),
        ));
    }
    if !bounds.is_empty() && bounds.len() != k {
        return Err(DataFusionError::Internal(format!(
            "cluster_keys got {} bounds for {k} clustering columns",
            bounds.len()
        )));
    }
    let n = columns[0].len();

    // Per-column normalized coordinates, column-major (`[dim][row]`).
    let mut coords: Vec<Vec<u64>> = Vec::with_capacity(k);
    for (dim, c) in columns.iter().enumerate() {
        let keys = column_order_keys(c.as_ref())?;
        let (lo, hi) = bounds
            .get(dim)
            .copied()
            .flatten()
            .unwrap_or((0, key_domain_max(c.data_type())));
        // Rescales onto the dense `0..=u64::MAX` coordinate space; see
        // `Rescaler` for the exact formula, including how ranges wider than
        // `2^CURVE_BITS` drop their low bits.
        let rescaler = Rescaler::new(lo, hi);
        coords.push(keys.iter().map(|&key| rescaler.rescale(key)).collect());
    }
    curve_keys(coords, n)
}

/// The Hilbert keys of `n` rows whose coordinates, one column per dimension,
/// are `coords`.
fn curve_keys(mut coords: Vec<Vec<u64>>, n: usize) -> DFResult<BinaryArray> {
    let k = coords.len();
    if coords.iter().any(|axis| axis.len() != n) {
        return Err(DataFusionError::Internal(
            "clustering columns must all have the same length".to_string(),
        ));
    }
    let width = BYTES_PER_COLUMN * k;
    let mut flat = vec![0u8; width * n];

    hilbert_transpose(&mut coords);
    match k {
        1 => interleave::<1>(&coords, &mut flat),
        2 => interleave::<2>(&coords, &mut flat),
        3 => interleave::<3>(&coords, &mut flat),
        4 => interleave::<4>(&coords, &mut flat),
        5 => interleave::<5>(&coords, &mut flat),
        6 => interleave::<6>(&coords, &mut flat),
        7 => interleave::<7>(&coords, &mut flat),
        8 => interleave::<8>(&coords, &mut flat),
        _ => {
            for (r, out) in flat.chunks_mut(width).enumerate() {
                let mut j = 0;
                for shift in (0..CURVE_BITS).rev() {
                    for axis in &coords {
                        if (axis[r] >> shift) & 1 == 1 {
                            out[j / 8] |= 1 << (7 - (j % 8));
                        }
                        j += 1;
                    }
                }
            }
        }
    }
    let offsets = arrow::buffer::OffsetBuffer::from_lengths(std::iter::repeat_n(width, n));
    Ok(BinaryArray::new(
        offsets,
        arrow::buffer::Buffer::from_vec(flat),
        None,
    ))
}

/// The name for the transient clustering key column of `base`:
/// [`CLUSTER_KEY_COLUMN_NAME`], numbered when a table column already has that
/// name. The sort that follows resolves its key by name, so a shared name
/// would sort by the table's column instead of the key.
#[must_use]
pub fn cluster_key_column_name(base: &Schema) -> String {
    let mut name = CLUSTER_KEY_COLUMN_NAME.to_string();
    let mut suffix = 0_usize;
    while base.column_with_name(&name).is_some() {
        suffix += 1;
        name = format!("{CLUSTER_KEY_COLUMN_NAME}_{suffix}");
    }
    name
}

/// The Hilbert clustering key of the columns `columns` evaluate to, as the
/// `Binary` array [`cluster_keys`] computes.
///
/// `scale` is resolved once, by whoever builds the expression, and shared by
/// every batch — in every partition — the expression evaluates: per-batch
/// bounds would put each batch on its own coordinate scale, and keys from
/// different scales do not order against each other.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) struct ClusterKeyExpr {
    columns: Vec<Arc<dyn PhysicalExpr>>,
    scale: KeyScale,
}

impl std::fmt::Display for ClusterKeyExpr {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "cluster_key(")?;
        for (i, column) in self.columns.iter().enumerate() {
            if i > 0 {
                write!(f, ", ")?;
            }
            write!(f, "{column}")?;
        }
        write!(f, ")")
    }
}

impl PhysicalExpr for ClusterKeyExpr {
    fn data_type(&self, _input_schema: &Schema) -> DFResult<DataType> {
        Ok(DataType::Binary)
    }

    fn nullable(&self, _input_schema: &Schema) -> DFResult<bool> {
        Ok(false)
    }

    fn evaluate(&self, batch: &RecordBatch) -> DFResult<ColumnarValue> {
        let rows = batch.num_rows();
        let columns = self
            .columns
            .iter()
            .map(|c| c.evaluate(batch)?.into_array(rows))
            .collect::<DFResult<Vec<_>>>()?;
        Ok(ColumnarValue::Array(
            Arc::new(self.scale.keys(&columns)?) as ArrayRef
        ))
    }

    fn children(&self) -> Vec<&Arc<dyn PhysicalExpr>> {
        self.columns.iter().collect()
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn PhysicalExpr>>,
    ) -> DFResult<Arc<dyn PhysicalExpr>> {
        if children.len() != self.columns.len() {
            return Err(DataFusionError::Internal(format!(
                "cluster_key expects {} children, got {}",
                self.columns.len(),
                children.len()
            )));
        }
        Ok(Arc::new(Self {
            columns: children,
            scale: self.scale.clone(),
        }))
    }

    fn fmt_sql(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{self}")
    }
}

/// Version of what a clustered file's footer key attests: the key encoding of
/// each type ([`column_order_keys`]), its coordinate, and the curve.
/// A change to any of them needs a new version, which leaves files written
/// under the old one to be sorted.
const CLUSTERED_FILE_KEY_PREFIX: &str = "spice.clustered.v1.";

/// Bits of a coordinate above its cell ([`cell_coordinate`]).
const CELL_INDEX_BITS: u32 = 2;

/// The number of low key bits a column's coordinate starts at: those of its
/// cell, the smallest power of two that is at least the width of `bounds`, and
/// [`CELL_INDEX_BITS`] above it where the keys of `data_type` have them.
/// Without usable bounds, all the bits of its keys.
fn cell_bits(bounds: ColumnBounds, data_type: &DataType) -> u32 {
    let domain = key_domain_max(data_type).bit_width();
    bounds
        .and_then(|(lo, hi)| hi.checked_sub(lo))
        .map_or(domain, |width| {
            // The ceiling of the width's binary logarithm.
            let cell = width.saturating_sub(1).bit_width();
            (cell + CELL_INDEX_BITS).min(domain)
        })
}

/// The coordinate of `key`: its low `bits` bits, moved to the top.
///
/// `bits` holds a cell and the low [`CELL_INDEX_BITS`] bits of the cell's index
/// ([`cell_bits`]). A column's data is at most one cell wide, so it spans at
/// most two, which those bits tell apart. The coordinate depends on no bound
/// but the cell's width, so a range that moves without growing keeps every key
/// it had. Rows far outside the bounds share coordinates with rows inside them,
/// which costs pruning on their files only.
#[inline]
#[expect(
    clippy::cast_possible_truncation,
    reason = "the bits above the kept cell index are dropped on purpose"
)]
fn cell_coordinate(key: u128, bits: u32) -> u64 {
    if bits >= u64::BITS {
        (key >> (bits - u64::BITS)) as u64
    } else {
        (key as u64).checked_shl(u64::BITS - bits).unwrap_or(0)
    }
}

/// One column of a [`ClusterFunction`], spelled out as
/// `<name length>:<name> <type length>:<type> <cell bits>;`.
fn describe_column(name: &str, data_type: &DataType, cell: u32) -> String {
    let data_type = data_type.to_string();
    format!(
        "{}:{name} {}:{data_type} {cell};",
        name.len(),
        data_type.len()
    )
}

/// The function that maps a row to its place on the curve: the clustering
/// columns and the cell each is measured in ([`cell_coordinate`]). Rows keyed by
/// one function order against each other; rows keyed by two do not.
///
/// A rewrite fixes one for all it reads and writes, and each file it writes
/// records it, so that a later rewrite by the same function merges the file. It
/// follows from the width of each column's range to the next power of two, not
/// from where the range lies, so it stays the same as time advances, whether or
/// not old rows are deleted.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ClusterFunction {
    indices: Vec<usize>,
    cells: Arc<[u32]>,
    /// The columns' names and types and their cells, spelled out.
    description: Arc<str>,
    metadata_key: Arc<str>,
}

impl ClusterFunction {
    /// The function over the columns of `schema` at `indices`, whose values
    /// span `bounds`.
    ///
    /// # Errors
    ///
    /// Returns an error if an index is outside `schema` or `bounds` does not
    /// hold a range for each of `indices`.
    pub(crate) fn try_new(
        schema: &Schema,
        indices: Vec<usize>,
        bounds: &[ColumnBounds],
    ) -> DFResult<Self> {
        if bounds.len() != indices.len() {
            return Err(DataFusionError::Internal(format!(
                "a clustering function got {} ranges for {} columns",
                bounds.len(),
                indices.len()
            )));
        }
        let mut cells = Vec::with_capacity(indices.len());
        let mut description = String::new();
        for (&index, bound) in indices.iter().zip(bounds) {
            let field = schema.fields().get(index).ok_or_else(|| {
                DataFusionError::Internal(format!(
                    "clustering column index {index} is outside a {}-column schema",
                    schema.fields().len()
                ))
            })?;
            let cell = cell_bits(*bound, field.data_type());
            description.push_str(&describe_column(field.name(), field.data_type(), cell));
            cells.push(cell);
        }
        let hash = twox_hash::XxHash3_64::oneshot(description.as_bytes());
        Ok(Self {
            indices,
            cells: cells.into(),
            description: description.into(),
            metadata_key: format!("{CLUSTERED_FILE_KEY_PREFIX}{hash:016x}").into(),
        })
    }

    pub(crate) fn indices(&self) -> &[usize] {
        &self.indices
    }

    /// Whether this function's columns have the names and types they were given
    /// with in `schema` too. A column widened since can encode a value as another
    /// key, so rows of the new type are not in the order of the old one's.
    pub(crate) fn describes(&self, schema: &Schema) -> bool {
        let same = self
            .indices
            .iter()
            .zip(self.cells.iter())
            .map(|(&index, &cell)| {
                let field = schema.fields().get(index)?;
                Some(describe_column(field.name(), field.data_type(), cell))
            })
            .collect::<Option<String>>();
        same.as_deref() == Some(&*self.description)
    }

    /// The scale of this function's keys, for [`with_cluster_key`].
    pub(crate) fn scale(&self) -> KeyScale {
        KeyScale::Cells(Arc::clone(&self.cells))
    }
}

/// How a clustering column's keys become coordinates on the curve.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) enum KeyScale {
    /// Each column rescaled from its range onto the whole coordinate space.
    Ranges(Arc<[ColumnBounds]>),
    /// Each column in cells of a power of two of its keys ([`cell_coordinate`]).
    Cells(Arc<[u32]>),
}

impl KeyScale {
    /// The curve keys of the rows of `columns`.
    pub(crate) fn keys(&self, columns: &[ArrayRef]) -> DFResult<BinaryArray> {
        match self {
            Self::Ranges(bounds) => cluster_keys(columns, bounds),
            Self::Cells(cells) => {
                if columns.is_empty() || cells.len() != columns.len() {
                    return Err(DataFusionError::Internal(format!(
                        "a clustering function of {} columns got {}",
                        cells.len(),
                        columns.len()
                    )));
                }
                let coords = columns
                    .iter()
                    .zip(cells.iter())
                    .map(|(column, &cell)| {
                        Ok(column_order_keys(column.as_ref())?
                            .into_iter()
                            .map(|key| cell_coordinate(key, cell))
                            .collect())
                    })
                    .collect::<DFResult<Vec<_>>>()?;
                curve_keys(coords, columns[0].len())
            }
        }
    }
}

impl vortex_datafusion::FileRowOrder for ClusterFunction {
    fn metadata_key(&self) -> &str {
        &self.metadata_key
    }

    fn describe(&self) -> String {
        self.description.to_string()
    }

    fn checker(&self, schema: &Schema) -> DFResult<Box<dyn vortex_datafusion::RowOrderChecker>> {
        if let Some(index) = self
            .indices
            .iter()
            .find(|&&index| index >= schema.fields().len())
        {
            return Err(DataFusionError::Internal(format!(
                "clustering column index {index} is outside a {}-column schema",
                schema.fields().len()
            )));
        }
        Ok(Box::new(ClusterOrderChecker {
            function: self.clone(),
            last: Vec::new(),
        }))
    }
}

/// Checks that rows arrive in the order of their [`ClusterFunction`] keys.
struct ClusterOrderChecker {
    function: ClusterFunction,
    /// The key of the last row checked; empty before the first.
    last: Vec<u8>,
}

impl vortex_datafusion::RowOrderChecker for ClusterOrderChecker {
    fn check(&mut self, batch: &RecordBatch) -> DFResult<()> {
        if batch.num_rows() == 0 {
            return Ok(());
        }
        let columns: Vec<ArrayRef> = self
            .function
            .indices
            .iter()
            .map(|&index| Arc::clone(batch.column(index)))
            .collect();
        let keys = self.function.scale().keys(&columns)?;
        let mut previous = self.last.as_slice();
        for row in 0..keys.len() {
            let key = keys.value(row);
            if key < previous {
                return Err(DataFusionError::Execution(format!(
                    "Failed to write a clustered file: row {row} of a batch is before the row it follows on the clustering curve"
                )));
            }
            previous = key;
        }
        self.last = previous.to_vec();
        Ok(())
    }
}

/// The order a rewrite clustered on the one column at `index` sorts in: that
/// column ascending, NULLs last. A one-dimensional curve is the column's own
/// order, and the curve key would merge strings that share their first 16 bytes
/// and clamp values outside the bounds.
///
/// # Errors
///
/// Returns an error if `index` is outside `schema`.
pub(crate) fn single_column_ordering(schema: &Schema, index: usize) -> DFResult<LexOrdering> {
    let field = schema.fields().get(index).ok_or_else(|| {
        DataFusionError::Internal(format!(
            "clustering column index {index} is outside a {}-column schema",
            schema.fields().len()
        ))
    })?;
    Ok(LexOrdering::from([PhysicalSortExpr {
        expr: Arc::new(Column::new(field.name(), index)),
        options: SortOptions {
            descending: false,
            nulls_first: false,
        },
    }]))
}

/// Project `input`'s columns plus its Hilbert clustering key over the columns
/// at `clustering_indices`, as a trailing `Binary` column. Returns the plan and
/// the key column's name ([`cluster_key_column_name`]); sorting the plan by that
/// column ascending clusters its rows along the curve.
///
/// A projection runs in each of `input`'s partitions, so the key is computed in
/// all of them concurrently. `scale` positionally matches `clustering_indices`.
///
/// # Errors
///
/// Returns an error if an index is outside `input`'s schema or the projection
/// cannot be built.
pub(crate) fn with_cluster_key(
    input: Arc<dyn ExecutionPlan>,
    clustering_indices: &[usize],
    scale: KeyScale,
) -> DFResult<(Arc<dyn ExecutionPlan>, String)> {
    let schema = input.schema();
    let key_name = cluster_key_column_name(&schema);
    let column = |i: usize| -> DFResult<Arc<dyn PhysicalExpr>> {
        let field = schema.fields().get(i).ok_or_else(|| {
            DataFusionError::Internal(format!(
                "clustering column index {i} is outside a {}-column schema",
                schema.fields().len()
            ))
        })?;
        Ok(Arc::new(Column::new(field.name(), i)))
    };
    let key = ClusterKeyExpr {
        columns: clustering_indices
            .iter()
            .map(|&i| column(i))
            .collect::<DFResult<_>>()?,
        scale,
    };
    let mut exprs = (0..schema.fields().len())
        .map(|i| Ok(ProjectionExpr::new(column(i)?, schema.field(i).name())))
        .collect::<DFResult<Vec<_>>>()?;
    exprs.push(ProjectionExpr::new(Arc::new(key), key_name.clone()));
    Ok((Arc::new(ProjectionExec::try_new(exprs, input)?), key_name))
}

/// Project away the trailing key column [`with_cluster_key`] added, keeping
/// the first `columns` columns.
///
/// # Errors
///
/// Returns an error if the projection cannot be built.
pub(crate) fn without_cluster_key(
    keyed: Arc<dyn ExecutionPlan>,
    columns: usize,
) -> DFResult<Arc<dyn ExecutionPlan>> {
    let schema = keyed.schema();
    let exprs = schema
        .fields()
        .iter()
        .take(columns)
        .enumerate()
        .map(|(i, field)| {
            ProjectionExpr::new(
                Arc::new(Column::new(field.name(), i)) as Arc<dyn PhysicalExpr>,
                field.name(),
            )
        })
        .collect::<Vec<_>>();
    Ok(Arc::new(ProjectionExec::try_new(exprs, keyed)?))
}

/// Drop the trailing clustering key column, returning a batch in `original`
/// schema.
///
/// # Errors
///
/// Returns an error if batch construction fails.
pub fn strip_cluster_key_column(
    batch: &RecordBatch,
    original: &SchemaRef,
) -> DFResult<RecordBatch> {
    let n = original.fields().len();
    let arrays = batch.columns()[..n].to_vec();
    RecordBatch::try_new(Arc::clone(original), arrays).map_err(DataFusionError::from)
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{Decimal128Array, Int64Array, StringArray, UInt64Array};
    use arrow_schema::Field;
    use std::collections::HashSet;

    const DIFFERENTIAL_SEED: u64 = 0x69e2_113a_b47d_908f;

    fn random(state: &mut u64) -> u64 {
        *state ^= *state << 13;
        *state ^= *state >> 7;
        *state ^= *state << 17;
        *state
    }

    fn random_wide(state: &mut u64) -> u128 {
        (u128::from(random(state)) << 64) | u128::from(random(state))
    }

    #[test]
    fn clustering_normalize_differential() {
        eprintln!("seed={DIFFERENTIAL_SEED:#x}");
        let mut state = DIFFERENTIAL_SEED;
        let mut ranges = vec![(0, 0), (1, 0), (0, u128::MAX), (0, u128::from(u64::MAX))];
        for bit in 0..128 {
            let power = 1u128 << bit;
            for span in [power - 1, power, power.saturating_add(1)] {
                ranges.push((0, span));
                ranges.push((u128::MAX - span, u128::MAX));
            }
        }
        for _ in 0..2000 {
            let lo = random_wide(&mut state);
            let span = random_wide(&mut state);
            ranges.push((lo, lo.saturating_add(span)));
            ranges.push((lo, lo.saturating_add(u128::from(random(&mut state)))));
        }
        for (lo, hi) in ranges {
            let mut values = vec![
                0,
                1,
                u128::MAX,
                lo,
                hi,
                lo.saturating_sub(1),
                hi.saturating_add(1),
                hi.saturating_sub(1),
                u128::from(u64::MAX - 1),
                u128::from(u64::MAX),
                u128::from(u64::MAX) + 1,
                lo.saturating_add(u128::from(u64::MAX - 1)),
                lo.saturating_add(u128::from(u64::MAX)),
            ];
            for bit in 0..128 {
                let power = 1u128 << bit;
                for delta in [power - 1, power, power.saturating_add(1)] {
                    values.push(lo.saturating_add(delta));
                }
            }
            values.extend((0..32).map(|_| random_wide(&mut state)));
            if hi > lo {
                values.extend((0..32).map(|_| lo + random_wide(&mut state) % (hi - lo)));
            }
            for key in values {
                assert_eq!(
                    normalize(key, lo, hi),
                    reference::normalize(key, lo, hi),
                    "seed={DIFFERENTIAL_SEED:#x}, key={key}, lo={lo}, hi={hi}"
                );
            }
        }
    }

    fn differential_arrays(n: usize, state: &mut u64) -> Vec<ArrayRef> {
        use arrow::array::{BooleanArray, Float64Array};
        use arrow_schema::TimeUnit;
        let signed: ArrayRef = Arc::new(Int64Array::from_iter((0..n).map(|i| {
            let value = match i % 11 {
                0 => i64::MIN,
                1 => i64::MAX,
                2 => -128,
                3 => 127,
                4 => 0,
                5 => random(state).cast_signed() % 127,
                _ => random(state).cast_signed(),
            };
            (i % 13 != 0).then_some(value)
        })));
        let unsigned: ArrayRef = Arc::new(UInt64Array::from_iter((0..n).map(|i| {
            (i % 13 != 0).then(|| match i % 11 {
                0 => 0,
                1 => u64::MAX,
                2 => 255,
                3 => random(state) % 256,
                4 => 1,
                _ => random(state),
            })
        })));
        let mut arrays = vec![Arc::clone(&signed), Arc::clone(&unsigned)];
        for ty in [
            DataType::Int8,
            DataType::Int16,
            DataType::Int32,
            DataType::Date32,
            DataType::Date64,
            DataType::Time32(TimeUnit::Second),
            DataType::Time32(TimeUnit::Millisecond),
            DataType::Time64(TimeUnit::Microsecond),
            DataType::Time64(TimeUnit::Nanosecond),
            DataType::Timestamp(TimeUnit::Second, None),
            DataType::Timestamp(TimeUnit::Millisecond, Some("UTC".into())),
            DataType::Timestamp(TimeUnit::Microsecond, None),
            DataType::Timestamp(TimeUnit::Nanosecond, None),
            DataType::Duration(TimeUnit::Second),
            DataType::Duration(TimeUnit::Millisecond),
            DataType::Duration(TimeUnit::Microsecond),
            DataType::Duration(TimeUnit::Nanosecond),
        ] {
            if matches!(ty, DataType::Int8 | DataType::Int16 | DataType::Int32) {
                arrays.push(cast(signed.as_ref(), &ty).expect("signed cast"));
                continue;
            }
            let storage = match ty {
                DataType::Date32 | DataType::Time32(_) => {
                    cast(signed.as_ref(), &DataType::Int32).expect("32-bit storage")
                }
                _ => Arc::clone(&signed),
            };
            arrays.push(arrow::array::make_array(
                storage
                    .to_data()
                    .into_builder()
                    .data_type(ty)
                    .build()
                    .expect("temporal data"),
            ));
        }
        for ty in [DataType::UInt8, DataType::UInt16, DataType::UInt32] {
            arrays.push(cast(unsigned.as_ref(), &ty).expect("unsigned cast"));
        }
        let floats: ArrayRef = Arc::new(Float64Array::from_iter(
            (0..n).map(|i| (i % 13 != 0).then(|| f64::from_bits(random(state)))),
        ));
        for ty in [DataType::Float16, DataType::Float32, DataType::Float64] {
            arrays.push(cast(floats.as_ref(), &ty).expect("float cast"));
        }
        arrays.push(Arc::new(BooleanArray::from_iter(
            (0..n).map(|i| (i % 13 != 0).then(|| random(state) & 1 != 0)),
        )));
        arrays.push(Arc::new(Decimal128Array::from_iter((0..n).map(|i| {
            (i % 13 != 0).then(|| match i % 11 {
                0 => i128::MIN,
                1 => i128::MAX,
                _ => random_wide(state).cast_signed(),
            })
        }))));
        let strings: ArrayRef = Arc::new(StringArray::from_iter((0..n).map(|i| {
            (i % 13 != 0).then(|| match i % 7 {
                0 => String::new(),
                1 => "\0".into(),
                2 => "é🦀".into(),
                _ => format!("{:032x}", random_wide(state)),
            })
        })));
        for ty in [
            DataType::Utf8,
            DataType::LargeUtf8,
            DataType::Utf8View,
            DataType::Binary,
            DataType::LargeBinary,
            DataType::BinaryView,
        ] {
            arrays.push(cast(strings.as_ref(), &ty).expect("string cast"));
        }
        arrays
    }

    #[test]
    fn clustering_randomized_differential() {
        eprintln!("seed={DIFFERENTIAL_SEED:#x}");
        let mut state = DIFFERENTIAL_SEED;
        for batch in 0..14 {
            let n = [0, 1, 7, 255, 256, 257, 519][batch % 7];
            let arrays: Vec<_> = differential_arrays(n, &mut state)
                .into_iter()
                .map(|array| {
                    if batch % 2 == 0 && n > 0 {
                        array.slice(1, n - 1)
                    } else {
                        array
                    }
                })
                .collect();
            // Rotate every supported type through every dimensionality and
            // exercise bounds independently for each dimension.
            for first in 0..arrays.len() {
                // 1..=8 cover the spread-table interleave; 9 takes the
                // bitwise fallback.
                for k in 1..=9 {
                    let columns: Vec<_> = (0..k)
                        .map(|d| Arc::clone(&arrays[(first + d) % arrays.len()]))
                        .collect();
                    // One bounds shape per call, rotated so that every batch, every
                    // `k`, and every (type, `k`) pair still meets all seven shapes,
                    // each pair at two row counts. The second pass over the row
                    // counts is shifted by three shapes so that the batches with
                    // at most one non-NULL row (0, 1, 7, 8) never take the same
                    // shape for a pair: each (type, `k`, shape) meets a batch of at
                    // least 255 rows. A pair is not guaranteed to meet a shape on
                    // both a sliced and an unsliced array; slicing reaches only
                    // `column_order_keys`, which the reference shares. Every shape
                    // on every call would take 7x the time.
                    let mode = (first + k + batch + 3 * (batch / 7)) % 7;
                    let bounds: Vec<_> = if mode == 0 {
                        vec![]
                    } else {
                        columns
                            .iter()
                            .enumerate()
                            .map(|(dim, column)| {
                                let keys = column_order_keys(column.as_ref()).expect("order keys");
                                let lo = keys.iter().copied().min().unwrap_or(0);
                                let hi = keys.iter().copied().max().unwrap_or(0);
                                match (mode + dim) % 6 {
                                    0 => None,
                                    1 => Some((lo, hi)),
                                    2 => Some((lo + (hi - lo) / 3, hi - (hi - lo) / 3)),
                                    3 => Some((hi, hi)),
                                    4 => Some((hi, lo)),
                                    _ => Some((0, random_wide(&mut state))),
                                }
                            })
                            .collect()
                    };
                    let actual = cluster_keys(&columns, &bounds).expect("keys");
                    let expected =
                        reference::cluster_keys(&columns, &bounds).expect("reference keys");
                    assert_eq!(
                        actual, expected,
                        "seed={DIFFERENTIAL_SEED:#x}, batch={batch}, first={first}, k={k}, mode={mode}"
                    );
                }
            }
        }
        // Dimensions outside the specialized interleavers use the same layout.
        for k in 6..=9 {
            let columns: Vec<ArrayRef> = (0..k)
                .map(|_| {
                    Arc::new(UInt64Array::from_iter_values(
                        (0..300).map(|_| random(&mut state)),
                    )) as ArrayRef
                })
                .collect();
            assert_eq!(
                cluster_keys(&columns, &[]).expect("keys"),
                reference::cluster_keys(&columns, &[]).expect("reference keys"),
                "seed={DIFFERENTIAL_SEED:#x}, k={k}"
            );
        }
    }

    /// Bounds that make [`normalize`] the identity, so a `UInt64` column's
    /// values *are* its curve coordinates and a test can address curve cells
    /// directly.
    const IDENTITY_BOUNDS: ColumnBounds = Some((0, U64_KEY_DOMAIN));

    /// Argsort: indices that would sort `keys` ascending lexicographically.
    fn argsort(keys: &BinaryArray) -> Vec<usize> {
        let mut idx: Vec<usize> = (0..keys.len()).collect();
        idx.sort_by(|&a, &b| keys.value(a).cmp(keys.value(b)));
        idx
    }

    /// `[min, max]` of an `Int64` column in key space, as the engine takes them
    /// from the maintained statistics aggregate.
    fn i64_bounds(values: &[i64]) -> ColumnBounds {
        let lo = values.iter().copied().min()?;
        let hi = values.iter().copied().max()?;
        Some((key_from_i64(lo), key_from_i64(hi)))
    }

    #[test]
    fn single_column_preserves_order_including_negatives() {
        let col: ArrayRef = Arc::new(Int64Array::from(vec![3, -1, 2, 0, -5]));
        let keys = cluster_keys(&[col], &[]).expect("keys");
        let order = argsort(&keys);
        // Sorted by key == ascending by value: -5, -1, 0, 2, 3 → original idx 4,1,3,2,0
        assert_eq!(order, vec![4, 1, 3, 2, 0]);
    }

    #[test]
    fn single_column_preserves_order_under_normalization() {
        // The 1-D Hilbert transform is the identity, and normalization is
        // monotone, so a one-column key stays a plain ascending sort even once
        // statistics rescale it.
        let values = vec![3i64, -1, 2, 0, -5];
        let col: ArrayRef = Arc::new(Int64Array::from(values.clone()));
        let keys = cluster_keys(&[col], &[i64_bounds(&values)]).expect("keys");
        assert_eq!(argsort(&keys), vec![4, 1, 3, 2, 0]);
    }

    #[test]
    fn key_width_is_eight_times_column_count() {
        let a: ArrayRef = Arc::new(Int64Array::from(vec![1, 2]));
        let b: ArrayRef = Arc::new(StringArray::from(vec!["x", "y"]));
        let keys = cluster_keys(&[a, b], &[]).expect("keys");
        assert_eq!(keys.len(), 2);
        assert_eq!(keys.value(0).len(), BYTES_PER_COLUMN * 2);
    }

    #[test]
    fn nulls_sort_first() {
        let col: ArrayRef = Arc::new(Int64Array::from(vec![Some(5), None, Some(-3)]));
        let keys = cluster_keys(&[col], &[]).expect("keys");
        let order = argsort(&keys);
        // null → zero key → first; then -3, then 5.
        assert_eq!(order, vec![1, 2, 0]);
    }

    #[test]
    fn empty_columns_is_error() {
        let err = cluster_keys(&[], &[]).expect_err("must reject empty");
        assert!(err.to_string().contains("at least one"));
    }

    #[test]
    fn bounds_length_must_match_columns() {
        let a: ArrayRef = Arc::new(Int64Array::from(vec![1, 2]));
        let b: ArrayRef = Arc::new(Int64Array::from(vec![3, 4]));
        let err = cluster_keys(&[a, b], &[None]).expect_err("must reject a short bounds list");
        assert!(err.to_string().contains("1 bounds for 2"));
    }

    /// The defining property of a Hilbert curve, and the reason it is preferred
    /// over Morton: consecutive points are always neighbours in space. A Morton
    /// (Z-order) interleave fails this at every quadrant boundary — the curve
    /// jumps the width of the quadrant, and each jump is a zone map stretched
    /// over everything it jumped.
    #[test]
    fn curve_visits_the_grid_in_unit_steps() {
        const SIDE: u64 = 8;
        let (mut xs, mut ys) = (Vec::new(), Vec::new());
        for x in 0..SIDE {
            for y in 0..SIDE {
                xs.push(x);
                ys.push(y);
            }
        }
        let cols: Vec<ArrayRef> = vec![
            Arc::new(UInt64Array::from(xs.clone())),
            Arc::new(UInt64Array::from(ys.clone())),
        ];
        let keys = cluster_keys(&cols, &[IDENTITY_BOUNDS, IDENTITY_BOUNDS]).expect("keys");
        let order = argsort(&keys);

        assert_eq!(
            order.len(),
            xs.len(),
            "the curve must visit every cell exactly once"
        );
        for pair in order.windows(2) {
            let (a, b) = (pair[0], pair[1]);
            let step = xs[a].abs_diff(xs[b]) + ys[a].abs_diff(ys[b]);
            assert_eq!(
                step, 1,
                "({}, {}) → ({}, {}) is not a unit step",
                xs[a], ys[a], xs[b], ys[b]
            );
        }
    }

    #[test]
    fn curve_index_is_a_bijection() {
        const SIDE: u64 = 16;
        let (mut xs, mut ys) = (Vec::new(), Vec::new());
        for x in 0..SIDE {
            for y in 0..SIDE {
                xs.push(x);
                ys.push(y);
            }
        }
        let cells = xs.len();
        let cols: Vec<ArrayRef> = vec![
            Arc::new(UInt64Array::from(xs)),
            Arc::new(UInt64Array::from(ys)),
        ];
        let keys = cluster_keys(&cols, &[IDENTITY_BOUNDS, IDENTITY_BOUNDS]).expect("keys");
        let distinct: std::collections::HashSet<&[u8]> =
            (0..keys.len()).map(|i| keys.value(i)).collect();
        assert_eq!(
            distinct.len(),
            cells,
            "every grid cell must get its own curve index"
        );
    }

    /// Per-block `[min, max]` on `dim` under `order` — the zone map a
    /// listing-time pruner reads. Computed once so a probe sweep stays cheap.
    fn block_ranges(order: &[usize], dim: &[i64], blocks: usize) -> Vec<(i64, i64)> {
        let per_block = order.len() / blocks;
        (0..blocks)
            .map(|b| {
                let rows = &order[b * per_block..(b + 1) * per_block];
                let lo = rows.iter().map(|&r| dim[r]).min().unwrap_or(i64::MAX);
                let hi = rows.iter().map(|&r| dim[r]).max().unwrap_or(i64::MIN);
                (lo, hi)
            })
            .collect()
    }

    /// Blocks a point query on `probe` has to open.
    fn blocks_touched(ranges: &[(i64, i64)], probe: i64) -> usize {
        ranges
            .iter()
            .filter(|(lo, hi)| probe >= *lo && probe <= *hi)
            .count()
    }

    /// Worst-case blocks opened across every value in `probes`. A single probe
    /// position is a poor summary: how many blocks a point query opens varies
    /// across the range, so one sample can land on an unrepresentative best case.
    fn worst_blocks_touched(ranges: &[(i64, i64)], probes: impl Iterator<Item = i64>) -> usize {
        probes.map(|p| blocks_touched(ranges, p)).max().unwrap_or(0)
    }

    const UNEQUAL_ROWS: i64 = 4096;
    const UNEQUAL_BLOCKS: usize = 64;
    const UNEQUAL_TENANTS: i64 = 16;

    /// The shape this kernel's normalization step exists for: a microsecond
    /// timestamp beside a small, uncorrelated tenant id.
    fn unequal_range_fixture() -> (Vec<i64>, Vec<i64>) {
        // Strictly increasing microseconds — the ingest-order shape that makes
        // a degenerate key indistinguishable from arrival order.
        let base_ts = 1_700_000_000_000_000i64;
        let ts: Vec<i64> = (0..UNEQUAL_ROWS).map(|i| base_ts + i * 1_000).collect();
        // Deterministic and well spread, so a tenant probe is a fair test.
        let tenants: Vec<i64> = (0..UNEQUAL_ROWS)
            .map(|i| (i * 7) % UNEQUAL_TENANTS)
            .collect();
        (ts, tenants)
    }

    fn unequal_range_order(ts: &[i64], tenants: &[i64], bounds: &[ColumnBounds]) -> Vec<usize> {
        let cols: Vec<ArrayRef> = vec![
            Arc::new(Int64Array::from(ts.to_vec())),
            Arc::new(Int64Array::from(tenants.to_vec())),
        ];
        argsort(&cluster_keys(&cols, bounds).expect("keys"))
    }

    /// Regression guard for the defect the normalization step exists to fix:
    /// with columns of very different magnitude, interleaving the *raw* value
    /// bits spends every high-order round on the wide column, so the key
    /// degenerates to that column's ordering and a predicate on the narrow one
    /// has to read every block. Normalized coordinates give both columns the
    /// same significance, so both prune.
    #[test]
    fn unequal_column_ranges_cluster_on_both_dimensions() {
        let (ts, tenants) = unequal_range_fixture();
        let bounds = [i64_bounds(&ts), i64_bounds(&tenants)];
        let order = unequal_range_order(&ts, &tenants, &bounds);

        // The narrow column is the discriminating one, so hold it to a tight
        // bound: the raw-bit key opens every block here, and improving the
        // layout only drives this number down.
        let tenant_ranges = block_ranges(&order, &tenants, UNEQUAL_BLOCKS);
        let worst_tenant = worst_blocks_touched(&tenant_ranges, 0..UNEQUAL_TENANTS);
        assert!(
            worst_tenant < UNEQUAL_BLOCKS / 4,
            "the worst tenant probe opened {worst_tenant} of {UNEQUAL_BLOCKS} blocks: the \
             clustering key is not separating the narrow column"
        );

        // The wide column must not have been sacrificed to buy that. This is a
        // loose ceiling on purpose. It excludes a layout that clustered only the
        // narrow column, which would open every block here — but it says nothing
        // about the raw-bit key, which orders by `ts` and so prunes a timestamp
        // probe perfectly while failing the assertion above. It is deliberately
        // not tight, because a genuine improvement in multi-dimensional
        // clustering trades some `ts` locality away and drives this number up.
        let ts_ranges = block_ranges(&order, &ts, UNEQUAL_BLOCKS);
        let worst_ts = worst_blocks_touched(&ts_ranges, ts.iter().copied());
        assert!(
            worst_ts < UNEQUAL_BLOCKS / 2,
            "the worst timestamp probe opened {worst_ts} of {UNEQUAL_BLOCKS} blocks"
        );
    }

    /// Pins a known limitation so that removing it is a deliberate act rather
    /// than an unnoticed one. With no statistics there is no range to rescale
    /// against, the coordinates fall back to raw keys, and the curve collapses
    /// onto the wide column exactly as the pre-normalization key did: a tenant
    /// predicate reads every block. Only layout quality is lost, never rows —
    /// but it is lost completely, not gradually.
    #[test]
    fn missing_bounds_leave_the_narrow_column_unclustered() {
        let (ts, tenants) = unequal_range_fixture();
        let order = unequal_range_order(&ts, &tenants, &[None, None]);

        let ranges = block_ranges(&order, &tenants, UNEQUAL_BLOCKS);
        let worst = worst_blocks_touched(&ranges, 0..UNEQUAL_TENANTS);
        assert_eq!(
            worst, UNEQUAL_BLOCKS,
            "without statistics the worst tenant probe opens every block; if this now prunes, \
             the fallback has improved and this test should be updated to match"
        );
    }

    /// A `Decimal128` column used to fall through to the catch-all arm and map
    /// every value to the reserved zero key: configured as a clustering column
    /// it silently produced no clustering at all.
    #[test]
    fn decimal_values_cluster() {
        // Unscaled cents, i.e. Decimal128(10, 2) values -20.48 … 20.47, in a
        // scrambled order so an ordering the input already had proves nothing.
        let unscaled: Vec<i128> = (0..4096i128).map(|i| (i * 1237) % 4096 - 2048).collect();
        let col: ArrayRef = Arc::new(
            Decimal128Array::from(unscaled.clone())
                .with_precision_and_scale(10, 2)
                .expect("decimal array"),
        );
        assert!(
            is_clusterable(col.data_type()),
            "Decimal128 must be reported as clusterable"
        );
        let bounds = Some((
            key_from_i128(*unscaled.iter().min().expect("non-empty")),
            key_from_i128(*unscaled.iter().max().expect("non-empty")),
        ));
        let keys = cluster_keys(&[col], &[bounds]).expect("keys");
        // Single column: the key must reproduce the decimal ordering exactly, and
        // tell every distinct value apart.
        let mut expected: Vec<usize> = (0..unscaled.len()).collect();
        expected.sort_by_key(|&row| unscaled[row]);
        assert_eq!(argsort(&keys), expected);
        let distinct: std::collections::HashSet<&[u8]> =
            (0..keys.len()).map(|row| keys.value(row)).collect();
        assert_eq!(distinct.len(), unscaled.len());
    }

    #[test]
    fn bound_key_rejects_mismatched_and_null_scalars() {
        assert!(
            bound_key(&ScalarValue::Int64(Some(7)), &DataType::Int64).is_some(),
            "a matching, non-null bound is usable"
        );
        assert!(
            bound_key(&ScalarValue::Int64(None), &DataType::Int64).is_none(),
            "a NULL bound carries no range"
        );
        assert!(
            bound_key(&ScalarValue::Int32(Some(7)), &DataType::Int64).is_none(),
            "a bound of a different type would land in a different key space"
        );
    }

    #[test]
    fn bound_key_agrees_with_the_column_encoding() {
        // The bound and the data must be encoded identically, or normalization
        // would rescale against a range the values do not live in.
        let values = vec![-9i64, 0, 41];
        let col: ArrayRef = Arc::new(Int64Array::from(values.clone()));
        let keys = column_order_keys(col.as_ref()).expect("column keys");
        for (value, key) in values.iter().zip(keys) {
            assert_eq!(
                bound_key(&ScalarValue::Int64(Some(*value)), &DataType::Int64),
                Some(key)
            );
        }
    }

    #[test]
    fn out_of_range_values_clamp_rather_than_wrap() {
        // Statistics lag writes, so a promotion can carry values outside the
        // bounds it normalizes against. They must pin to the end cells, keeping
        // the coordinate monotone.
        let lo = key_from_i64(0);
        let hi = key_from_i64(100);
        assert_eq!(normalize(key_from_i64(-5), lo, hi), 0);
        assert_eq!(normalize(key_from_i64(0), lo, hi), 0);
        assert_eq!(normalize(key_from_i64(100), lo, hi), MAX_CODE);
        assert_eq!(normalize(key_from_i64(5_000), lo, hi), MAX_CODE);
        // Monotone in between.
        assert!(normalize(key_from_i64(25), lo, hi) < normalize(key_from_i64(75), lo, hi));
    }

    #[test]
    fn widening_bounds_move_the_same_value_on_the_curve() {
        // The maintained aggregate widens as later writes merge new extrema,
        // and clean cold files keep the layout they were written with. The
        // same value therefore lands on a different coordinate once the
        // bounds change — the space is shared within one promotion, not
        // across them.
        let value = key_from_i64(50);
        let first = normalize(value, key_from_i64(0), key_from_i64(100));
        let widened = normalize(value, key_from_i64(-100), key_from_i64(100));
        assert_eq!(first, 0x7fff_ffff_ffff_ffff);
        assert_eq!(widened, 0xbfff_ffff_ffff_ffff);
        assert_ne!(first, widened);
    }

    #[test]
    fn constant_range_normalizes_to_a_constant_coordinate() {
        let lo = key_from_i64(7);
        assert_eq!(normalize(key_from_i64(7), lo, lo), 0);
        assert_eq!(normalize(key_from_i64(9), lo, lo), 0);
    }

    #[test]
    fn full_width_range_normalizes_without_overflow() {
        // The 128-bit key domain is the widest span `normalize` must handle; it
        // reduces to the top CURVE_BITS of the key.
        assert_eq!(normalize(0, 0, U128_KEY_DOMAIN), 0);
        assert_eq!(normalize(U128_KEY_DOMAIN, 0, U128_KEY_DOMAIN), MAX_CODE);
        assert_eq!(normalize(1u128 << 64, 0, U128_KEY_DOMAIN), 1);
    }

    #[test]
    fn missing_bounds_fall_back_to_the_raw_key() {
        // Without statistics a fixed-width column must keep its exact raw key,
        // so clustering never degrades below what the bounds-free path gave.
        let values = vec![3i64, -1, 2, 0, -5];
        let col: ArrayRef = Arc::new(Int64Array::from(values.clone()));
        let with_none = cluster_keys(&[Arc::clone(&col)], &[None]).expect("keys");
        let without = cluster_keys(&[col], &[]).expect("keys");
        for i in 0..values.len() {
            assert_eq!(with_none.value(i), without.value(i));
        }
    }

    #[test]
    fn a_cell_is_the_smallest_power_of_two_that_holds_the_range() {
        let bits = |lo: u128, width: u128, data_type: DataType| {
            cell_bits(Some((lo, lo + width)), &data_type)
        };
        for (width, exponent) in [(0, 0), (1, 0), (2, 1), (3, 2), (4, 2), (5, 3), (1024, 10)] {
            assert_eq!(bits(0, width, DataType::Int64), exponent + 2, "{width}");
            assert_eq!(
                bits(1 << 60, width, DataType::Int64),
                exponent + 2,
                "{width}"
            );
        }
        assert_eq!(bits(0, 1025, DataType::Int64), 13);
        // No more bits than the type's keys have.
        assert_eq!(bits(0, 1 << 63, DataType::Int64), 64);
        assert_eq!(bits(0, 1 << 63, DataType::Utf8), 65);
        assert_eq!(bits(0, u128::MAX, DataType::Utf8), 128);
        assert_eq!(cell_bits(None, &DataType::Int64), 64);
        assert_eq!(cell_bits(None, &DataType::Utf8), 128);
    }

    /// Without bounds, a 64-bit key keeps every bit it has.
    #[test]
    fn a_column_without_bounds_keeps_its_whole_key() {
        for key in 0..4_u64 {
            assert_eq!(cell_coordinate(u128::from(key), 64), key);
        }
    }

    /// Keys of two neighbouring cells keep their order in coordinates, except
    /// where the kept cell index wraps to zero.
    #[test]
    fn cell_coordinates_keep_the_order_of_keys_in_neighbouring_cells() {
        for cell in [3_u32, 10, 60, 61, 62, 63, 64, 100, 124] {
            let width = 1_u128 << cell;
            for index in 0..4_u128 {
                for start in [0, width / 2, width - 1] {
                    let start = (4 + index) * width + start;
                    let keys: Vec<u128> = (0..=8).map(|step| start + width / 8 * step).collect();
                    let coordinates: Vec<u64> = keys
                        .iter()
                        .map(|&key| cell_coordinate(key, cell + 2))
                        .collect();
                    let wraps = index == 3 && start % (4 * width) + width >= 4 * width;
                    let drops = coordinates
                        .windows(2)
                        .filter(|pair| pair[0] > pair[1])
                        .count();
                    let case = format!("cell {cell}, index {index}, start {start}");
                    assert_eq!(drops, usize::from(wraps), "{case}");
                    let distinct: HashSet<u64> = coordinates.iter().copied().collect();
                    assert_eq!(distinct.len(), 9, "{case}: none share a coordinate");
                }
            }
        }
    }

    fn two_column_schema() -> Schema {
        Schema::new(vec![
            Field::new("x", DataType::Int64, false),
            Field::new("y", DataType::Int64, false),
        ])
    }

    /// A day of microseconds that advances an hour at a time keeps one function,
    /// and so does a tenant range that stays as wide. A column that outgrows its
    /// cell, and a column of another name or type, give another.
    #[test]
    fn the_function_changes_only_when_a_column_outgrows_its_cell() {
        use vortex_datafusion::FileRowOrder;
        let schema = two_column_schema();
        let hour = 3_600_000_000_i64;
        let at = |start: i64, width: i64, tenants: i64| {
            let bounds = [
                i64_bounds(&[0, tenants]),
                i64_bounds(&[start, start + width]),
            ];
            ClusterFunction::try_new(&schema, vec![0, 1], &bounds).expect("function")
        };
        let start = 1_798_000_000_000_000_i64;
        let first = at(start, 24 * hour, 1000);
        for hours in 1..2_000 {
            let later = at(start + hours * hour, 24 * hour, 1000);
            assert_eq!(first, later, "after {hours} hours");
        }
        assert_eq!(first, at(start, 24 * hour, 1024), "the cell still holds it");
        let wider = at(start, 24 * hour, 1025);
        assert_ne!(first.metadata_key(), wider.metadata_key());

        let bounds = [
            i64_bounds(&[0, 1000]),
            i64_bounds(&[start, start + 24 * hour]),
        ];
        let renamed = Schema::new(vec![
            Field::new("z", DataType::Int64, false),
            Field::new("y", DataType::Int64, false),
        ]);
        let retyped = Schema::new(vec![
            Field::new("x", DataType::Int32, false),
            Field::new("y", DataType::Int64, false),
        ]);
        for other in [renamed, retyped] {
            let other = ClusterFunction::try_new(&other, vec![0, 1], &bounds).expect("function");
            assert_ne!(first.metadata_key(), other.metadata_key());
        }
        assert!(first.describes(&schema));
        assert!(!first.describes(&Schema::new(vec![
            Field::new("x", DataType::Int64, false),
            Field::new("y", DataType::Decimal128(38, 0), false),
        ])));
        let swapped = ClusterFunction::try_new(&schema, vec![1, 0], &[bounds[1], bounds[0]])
            .expect("function");
        assert_ne!(first.metadata_key(), swapped.metadata_key());
    }

    /// Sorted by its keys, a full grid is one walk of unit steps where it fills
    /// a cell, wherever that cell lies. Where it lies across the corner of four
    /// cells it is one such walk in each.
    #[test]
    fn rows_in_cells_follow_the_curve() {
        let side = 32_i64;
        for (offset, walks) in [
            (0, 1),
            (320, 1),
            (-32, 1),
            (16, 4),
            (-16, 4),
            (1_000_016, 4),
        ] {
            let mut xs = Vec::new();
            let mut ys = Vec::new();
            for x in 0..side {
                for y in 0..side {
                    xs.push(offset + x);
                    ys.push(offset + y);
                }
            }
            let bounds = [i64_bounds(&xs), i64_bounds(&ys)];
            let function = ClusterFunction::try_new(&two_column_schema(), vec![0, 1], &bounds)
                .expect("function");
            let keys = function
                .scale()
                .keys(&[
                    Arc::new(Int64Array::from(xs.clone())) as ArrayRef,
                    Arc::new(Int64Array::from(ys.clone())),
                ])
                .expect("keys");
            let jumps = argsort(&keys)
                .windows(2)
                .filter(|pair| {
                    let (a, b) = (pair[0], pair[1]);
                    xs[a].abs_diff(xs[b]) + ys[a].abs_diff(ys[b]) != 1
                })
                .count();
            assert!(
                jumps < walks,
                "offset {offset}: {jumps} jumps, {walks} walks"
            );
        }
    }

    /// The write's check refuses a row before the last one, in its own batch or
    /// the batch before it.
    #[test]
    fn the_order_check_refuses_rows_out_of_curve_order() {
        use vortex_datafusion::FileRowOrder;
        let schema = Arc::new(two_column_schema());
        let xs: Vec<i64> = (0..64).map(|i| i % 8).collect();
        let ys: Vec<i64> = (0..64).map(|i| i / 8).collect();
        let bounds = [i64_bounds(&xs), i64_bounds(&ys)];
        let function = ClusterFunction::try_new(&schema, vec![0, 1], &bounds).expect("function");
        let batch = |rows: &[usize]| {
            let pick = |values: &[i64]| -> ArrayRef {
                Arc::new(Int64Array::from_iter_values(
                    rows.iter().map(|&row| values[row]),
                ))
            };
            RecordBatch::try_new(Arc::clone(&schema), vec![pick(&xs), pick(&ys)]).expect("batch")
        };
        let all: Vec<usize> = (0..64).collect();
        let keys = function.scale().keys(batch(&all).columns()).expect("keys");
        let order = argsort(&keys);
        let (first, second) = order.split_at(40);

        let mut checker = function.checker(&schema).expect("checker");
        checker.check(&batch(first)).expect("in order");
        checker.check(&batch(&[])).expect("no rows");
        checker.check(&batch(second)).expect("in order");

        let mut checker = function.checker(&schema).expect("checker");
        checker.check(&batch(second)).expect("in order");
        checker
            .check(&batch(first))
            .expect_err("before the batch it follows");

        let mut swapped = first.to_vec();
        swapped.swap(10, 11);
        let mut checker = function.checker(&schema).expect("checker");
        checker
            .check(&batch(&swapped))
            .expect_err("before the row it follows");
    }

    #[test]
    fn cluster_key_expr_clusters_and_strip_roundtrips() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("x", DataType::Int64, false),
            Field::new("y", DataType::Int64, false),
        ]));
        let xs = vec![1i64, 0, 1, 0];
        let ys = vec![1i64, 1, 0, 0];
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from(xs.clone())) as ArrayRef,
                Arc::new(Int64Array::from(ys.clone())) as ArrayRef,
            ],
        )
        .expect("batch");

        let bounds = vec![i64_bounds(&xs), i64_bounds(&ys)];
        let expr = ClusterKeyExpr {
            columns: vec![
                Arc::new(Column::new("x", 0)) as Arc<dyn PhysicalExpr>,
                Arc::new(Column::new("y", 1)),
            ],
            scale: KeyScale::Ranges(bounds.clone().into()),
        };
        assert_eq!(expr.to_string(), "cluster_key(x@0, y@1)");
        let key = expr
            .evaluate(&batch)
            .and_then(|v| v.into_array(batch.num_rows()))
            .expect("key evaluates");
        let key = key
            .as_any()
            .downcast_ref::<BinaryArray>()
            .expect("binary key");
        assert_eq!(
            key,
            &cluster_keys(
                &[Arc::clone(batch.column(0)), Arc::clone(batch.column(1))],
                &bounds
            )
            .expect("kernel"),
            "the expression is the kernel over its columns"
        );

        // The four corners of the unit cell come back in unit steps.
        let order = argsort(key);
        for pair in order.windows(2) {
            let (a, b) = (pair[0], pair[1]);
            assert_eq!(xs[a].abs_diff(xs[b]) + ys[a].abs_diff(ys[b]), 1);
        }

        // Stripping the trailing key restores the original schema and columns.
        let key_name = cluster_key_column_name(&schema);
        assert_eq!(key_name, CLUSTER_KEY_COLUMN_NAME);
        let mut fields: Vec<Arc<Field>> = schema.fields().iter().map(Arc::clone).collect();
        fields.push(Arc::new(Field::new(&key_name, DataType::Binary, false)));
        let mut columns = batch.columns().to_vec();
        columns.push(Arc::new(key.clone()) as ArrayRef);
        let augmented =
            RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).expect("augmented batch");
        let stripped = strip_cluster_key_column(&augmented, &schema).expect("strip");
        assert_eq!(stripped, batch);
    }
}

#[cfg(test)]
mod reference {
    use super::*;

    /// Rescale an order-preserving key onto the dense `0..=MAX_CODE` coordinate
    /// space spanned by `[lo, hi]`, clamping values outside it.
    ///
    /// Runs once per value per clustering column, so it is inlined: `lo`/`hi` are
    /// fixed for a whole promotion and the prologue below hoists out of the row
    /// loop once the call is inlined.
    #[inline]
    pub(super) fn normalize(key: u128, lo: u128, hi: u128) -> u64 {
        let span = hi.saturating_sub(lo);
        if span == 0 {
            // A constant (or inverted) range carries no information to spread.
            return 0;
        }
        let x = key.clamp(lo, hi) - lo;
        // `x * MAX_CODE` has to stay inside `u128`, which needs `span < 2^CURVE_BITS`.
        // When it does not, drop the low bits of `x` and `span` together: they sit
        // below the resolution a CURVE_BITS-wide coordinate can represent anyway, and
        // shifting both preserves the ratio.
        let shift = span.bit_width().saturating_sub(CURVE_BITS);
        let (x, span) = (x >> shift, span >> shift);
        u64::try_from(x * u128::from(MAX_CODE) / span).unwrap_or(MAX_CODE)
    }

    fn hilbert_transpose(x: &mut [u64]) {
        // `split_first_mut` gives the algorithm's `X[0]` accumulator and the rest
        // without indexing. Its `i == 0` step reduces to the `head ^= p` below:
        // the exchange branch would compute `t = (X[0] ^ X[0]) & p`, i.e. zero.
        let Some((head, tail)) = x.split_first_mut() else {
            return;
        };
        let top = 1u64 << (CURVE_BITS - 1);

        // Undo the excess work: walk the bit planes from the top, reflecting and
        // rotating the sub-cube each plane selects.
        let mut q = top;
        while q > 1 {
            let p = q - 1;
            if *head & q != 0 {
                *head ^= p;
            }
            for xi in tail.iter_mut() {
                if *xi & q != 0 {
                    *head ^= p;
                } else {
                    let t = (*head ^ *xi) & p;
                    *head ^= t;
                    *xi ^= t;
                }
            }
            q >>= 1;
        }

        // Gray-encode: each axis takes the running XOR of the ones before it.
        let mut last = *head;
        for xi in tail.iter_mut() {
            *xi ^= last;
            last = *xi;
        }

        let mut t = 0u64;
        let mut q = top;
        while q > 1 {
            if last & q != 0 {
                t ^= q - 1;
            }
            q >>= 1;
        }
        *head ^= t;
        for xi in tail.iter_mut() {
            *xi ^= t;
        }
    }

    pub fn cluster_keys(columns: &[ArrayRef], bounds: &[ColumnBounds]) -> DFResult<BinaryArray> {
        let k = columns.len();
        if k == 0 {
            return Err(DataFusionError::Internal(
                "cluster_keys requires at least one clustering column".to_string(),
            ));
        }
        if !bounds.is_empty() && bounds.len() != k {
            return Err(DataFusionError::Internal(format!(
                "cluster_keys got {} bounds for {k} clustering columns",
                bounds.len()
            )));
        }
        let n = columns[0].len();

        // Per-column normalized coordinates, column-major (`[dim][row]`).
        let mut coords: Vec<Vec<u64>> = Vec::with_capacity(k);
        for (dim, c) in columns.iter().enumerate() {
            if c.len() != n {
                return Err(DataFusionError::Internal(
                    "cluster_keys columns must all have the same length".to_string(),
                ));
            }
            let keys = column_order_keys(c.as_ref())?;
            let (lo, hi) = bounds
                .get(dim)
                .copied()
                .flatten()
                .unwrap_or((0, key_domain_max(c.data_type())));
            coords.push(keys.iter().map(|&key| normalize(key, lo, hi)).collect());
        }

        let width = BYTES_PER_COLUMN * k;
        let mut flat = vec![0u8; width * n];

        // The output is row-major while `coords` is column-major, so iterate the
        // output row chunks and gather each row's coordinates across dimensions.
        // `row` is reused across rows to avoid a per-row heap allocation on
        // multi-million-row cold rewrites.
        let mut row = vec![0u64; k];
        for (r, out) in flat.chunks_mut(width).enumerate() {
            for (dim, x) in row.iter_mut().enumerate() {
                *x = coords[dim][r];
            }
            hilbert_transpose(&mut row);
            // Interleave most-significant-bit-first: output bit `j` takes bit
            // `CURVE_BITS - 1 - j / k` of dimension `j % k`. Lexicographic byte
            // order over the packed output then equals Hilbert index order.
            let mut j = 0usize;
            for round in 0..CURVE_BITS {
                let shift = CURVE_BITS - 1 - round;
                for x in &row {
                    if (x >> shift) & 1 == 1 {
                        out[j / 8] |= 1 << (7 - (j % 8));
                    }
                    j += 1;
                }
            }
        }

        Ok(BinaryArray::from_iter_values(
            (0..n).map(|r| &flat[r * width..(r + 1) * width]),
        ))
    }
}
