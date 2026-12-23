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

//! Conversion utilities between `DataFusion` and Vortex statistics.
//!
//! Provides serialization/deserialization of Vortex [`FileStatistics`] and
//! conversion between `DataFusion` [`ColumnStatistics`] and Vortex [`StatsSet`].

use std::fmt::Debug;
use std::sync::{Arc, LazyLock};

use arrow::datatypes::i256 as ArrowI256;
use arrow_schema::{DataType, Schema};
use datafusion_common::stats::Precision;
use datafusion_common::{ColumnStatistics, ScalarValue, Statistics};
use vortex::VortexSessionDefault;
use vortex::array::stats::StatsSet;
use vortex::arrow::{ArrowSession, ToArrowDatum};
use vortex::buffer::ByteBuffer;
use vortex::dtype::{DType, DecimalDType, Nullability, i256 as VortexI256};
use vortex::error::VortexResult;
use vortex::expr::stats::{Precision as VortexPrecision, Stat};
use vortex::file::FileStatistics;
use vortex::flatbuffers::WriteFlatBufferExt;
use vortex::layout::layouts::file_stats::{AggregateStat, AggregateStats};
use vortex::scalar::{DecimalValue, Scalar};

/// Convert a `DataFusion` [`ScalarValue`] to a Vortex [`vortex::scalar::ScalarValue`].
///
/// Returns `None` for null values or unsupported types. Dictionary scalars are
/// unwrapped to the inner value: Vortex has no dictionary dtype, and the bound
/// is the dictionary's value.
fn df_scalar_to_vortex(sv: &ScalarValue) -> Option<vortex::scalar::ScalarValue> {
    if let ScalarValue::Dictionary(_, inner) = sv {
        return df_scalar_to_vortex(inner);
    }
    let vortex_scalar: Scalar = match sv {
        ScalarValue::Boolean(Some(v)) => (*v).into(),
        ScalarValue::Int8(Some(v)) => (*v).into(),
        ScalarValue::Int16(Some(v)) => (*v).into(),
        ScalarValue::Int32(Some(v)) => (*v).into(),
        ScalarValue::Int64(Some(v)) => (*v).into(),
        ScalarValue::UInt8(Some(v)) => (*v).into(),
        ScalarValue::UInt16(Some(v)) => (*v).into(),
        ScalarValue::UInt32(Some(v)) => (*v).into(),
        ScalarValue::UInt64(Some(v)) => (*v).into(),
        ScalarValue::Float16(Some(v)) => (*v).into(),
        ScalarValue::Float32(Some(v)) => (*v).into(),
        ScalarValue::Float64(Some(v)) => (*v).into(),
        ScalarValue::Utf8(Some(v))
        | ScalarValue::LargeUtf8(Some(v))
        | ScalarValue::Utf8View(Some(v)) => v.as_str().into(),
        // Carry the column's DECLARED precision/scale through rather than
        // deriving one from the value: the reverse conversion rebuilds the
        // DataFusion width from the Arrow schema, and a width that disagrees
        // with the column's would be rejected downstream as a different type.
        ScalarValue::Decimal32(Some(v), precision, scale) => Scalar::decimal(
            DecimalValue::I32(*v),
            DecimalDType::new(*precision, *scale),
            Nullability::Nullable,
        ),
        ScalarValue::Decimal64(Some(v), precision, scale) => Scalar::decimal(
            DecimalValue::I64(*v),
            DecimalDType::new(*precision, *scale),
            Nullability::Nullable,
        ),
        ScalarValue::Decimal128(Some(v), precision, scale) => Scalar::decimal(
            DecimalValue::I128(*v),
            DecimalDType::new(*precision, *scale),
            Nullability::Nullable,
        ),
        ScalarValue::Decimal256(Some(v), precision, scale) => Scalar::decimal(
            DecimalValue::I256(VortexI256::from_le_bytes(v.to_le_bytes())),
            DecimalDType::new(*precision, *scale),
            Nullability::Nullable,
        ),
        // Vortex has one binary dtype, so the offset width is not preserved
        // in the blob. Restore tags the bound from the Arrow schema.
        ScalarValue::Binary(Some(v))
        | ScalarValue::LargeBinary(Some(v))
        | ScalarValue::BinaryView(Some(v))
        | ScalarValue::FixedSizeBinary(_, Some(v)) => {
            Scalar::binary(ByteBuffer::from(v.clone()), Nullability::Nullable)
        }
        ScalarValue::Date32(Some(v))
        | ScalarValue::Time32Second(Some(v))
        | ScalarValue::Time32Millisecond(Some(v)) => {
            let dtype = ARROW_SESSION
                .from_arrow_datatype(&sv.data_type(), Nullability::Nullable)
                .ok()?;
            Scalar::try_new(dtype, Some(vortex::scalar::ScalarValue::from(*v))).ok()?
        }
        ScalarValue::Date64(Some(v))
        | ScalarValue::Time64Microsecond(Some(v))
        | ScalarValue::Time64Nanosecond(Some(v))
        | ScalarValue::TimestampSecond(Some(v), _)
        | ScalarValue::TimestampMillisecond(Some(v), _)
        | ScalarValue::TimestampMicrosecond(Some(v), _)
        | ScalarValue::TimestampNanosecond(Some(v), _) => {
            let dtype = ARROW_SESSION
                .from_arrow_datatype(&sv.data_type(), Nullability::Nullable)
                .ok()?;
            Scalar::try_new(dtype, Some(vortex::scalar::ScalarValue::from(*v))).ok()?
        }
        _ => return None,
    };
    vortex_scalar.into_value()
}

/// Convert a Vortex stat scalar value to a `DataFusion` [`ScalarValue`].
///
/// Uses the Vortex [`Scalar`] type to perform the conversion via the `DType`.
/// Min/max are then tagged with `column_type` so a bound collapsed by Vortex
/// (one Utf8, one Binary, one Decimal) comes back as the column's Arrow type.
fn vortex_stat_to_df(
    sv: &vortex::scalar::ScalarValue,
    stat: Stat,
    col_dtype: &DType,
    column_type: Option<&DataType>,
) -> Option<ScalarValue> {
    let stat_dtype = stat.dtype(col_dtype)?;
    let scalar = Scalar::try_new(stat_dtype, Some(sv.clone())).ok()?;
    let df = scalar_to_df(&scalar)?;
    match (stat, column_type) {
        (Stat::Min | Stat::Max, Some(arrow_type)) => retag_bound_to_column(df, arrow_type),
        _ => Some(df),
    }
}

/// Convert a Vortex [`Scalar`] to a `DataFusion` [`ScalarValue`].
fn scalar_to_df(scalar: &Scalar) -> Option<ScalarValue> {
    match scalar.dtype() {
        DType::Bool(_) => {
            let v: bool = scalar.try_into().ok()?;
            Some(ScalarValue::Boolean(Some(v)))
        }
        DType::Primitive(ptype, _) => {
            use vortex::dtype::PType;
            match ptype {
                PType::I8 => Some(ScalarValue::Int8(Some(scalar.try_into().ok()?))),
                PType::I16 => Some(ScalarValue::Int16(Some(scalar.try_into().ok()?))),
                PType::I32 => Some(ScalarValue::Int32(Some(scalar.try_into().ok()?))),
                PType::I64 => Some(ScalarValue::Int64(Some(scalar.try_into().ok()?))),
                PType::U8 => Some(ScalarValue::UInt8(Some(scalar.try_into().ok()?))),
                PType::U16 => Some(ScalarValue::UInt16(Some(scalar.try_into().ok()?))),
                PType::U32 => Some(ScalarValue::UInt32(Some(scalar.try_into().ok()?))),
                PType::U64 => Some(ScalarValue::UInt64(Some(scalar.try_into().ok()?))),
                PType::F16 => Some(ScalarValue::Float16(Some(scalar.try_into().ok()?))),
                PType::F32 => Some(ScalarValue::Float32(Some(scalar.try_into().ok()?))),
                PType::F64 => Some(ScalarValue::Float64(Some(scalar.try_into().ok()?))),
            }
        }
        DType::Utf8(_) => {
            let v: String = scalar.try_into().ok()?;
            Some(ScalarValue::Utf8(Some(v)))
        }
        DType::Decimal(decimal_type, _) => {
            // Prefer Decimal128: that is what Spice maps NUMERIC into, and
            // picking the narrowest width that fits the precision would turn a
            // `Decimal128(10, 2)` bound into `Decimal32(10, 2)`. Values that
            // do not fit in i128 (a `Decimal256` column) keep the 256-bit
            // width. Restore then retags from the Arrow schema so an explicit
            // `Decimal32`/`Decimal64`/`Decimal256` column gets its own variant.
            let value = scalar.as_decimal().decimal_value()?;
            let precision = decimal_type.precision();
            let scale = decimal_type.scale();
            // Vortex `SUM` widens precision by 10, capped at 76. A small
            // `Decimal128(38, 2)` sum is still an i128, but precision 48 is
            // not a valid `Decimal128`. Keep values that fit in 38 digits as
            // `Decimal128`; anything wider is `Decimal256`.
            if precision <= 38 {
                if let Some(v128) = value.cast::<i128>() {
                    Some(ScalarValue::Decimal128(Some(v128), precision, scale))
                } else {
                    let v256 = value.cast::<VortexI256>()?;
                    Some(ScalarValue::Decimal256(
                        Some(ArrowI256::from_le_bytes(v256.to_le_bytes())),
                        precision,
                        scale,
                    ))
                }
            } else {
                let v256 = value.cast::<VortexI256>()?;
                Some(ScalarValue::Decimal256(
                    Some(ArrowI256::from_le_bytes(v256.to_le_bytes())),
                    precision,
                    scale,
                ))
            }
        }
        DType::Binary(_) => {
            let bytes = scalar.as_binary().value().cloned()?;
            Some(ScalarValue::Binary(Some(bytes.as_slice().to_vec())))
        }
        DType::Extension(_) => {
            // Temporal types (Date/Time/Timestamp) are represented as Vortex
            // extension types. Round-trip through Arrow so DataFusion
            // `ScalarValue` gets the correct logical type (preserving time
            // unit / time zone).
            let datum = scalar.to_arrow_datum().ok()?;
            let (array, _is_scalar) = datum.get();
            ScalarValue::try_from_array(array, 0).ok()
        }
        _ => None,
    }
}

/// Tag a restored min/max with the column's Arrow type.
///
/// Vortex collapses several Arrow families to one dtype (Utf8, Binary,
/// Decimal). A bound whose variant disagrees with the column is discarded by
/// pruning and clustering, so restore copies the column's tag onto the same
/// payload. Returns `None` when the value cannot be represented as that type
/// (a `Decimal256` bound that does not fit `Decimal32`).
fn retag_bound_to_column(sv: ScalarValue, column_type: &DataType) -> Option<ScalarValue> {
    if sv.data_type() == *column_type {
        return Some(sv);
    }
    match column_type {
        DataType::Dictionary(key, value) => {
            let inner = retag_bound_to_column(sv, value)?;
            Some(ScalarValue::Dictionary(key.clone(), Box::new(inner)))
        }
        DataType::Utf8 => match sv {
            ScalarValue::Utf8(v) | ScalarValue::LargeUtf8(v) | ScalarValue::Utf8View(v) => {
                Some(ScalarValue::Utf8(v))
            }
            other => Some(other),
        },
        DataType::LargeUtf8 => match sv {
            ScalarValue::Utf8(v) | ScalarValue::LargeUtf8(v) | ScalarValue::Utf8View(v) => {
                Some(ScalarValue::LargeUtf8(v))
            }
            other => Some(other),
        },
        DataType::Utf8View => match sv {
            ScalarValue::Utf8(v) | ScalarValue::LargeUtf8(v) | ScalarValue::Utf8View(v) => {
                Some(ScalarValue::Utf8View(v))
            }
            other => Some(other),
        },
        DataType::Binary => match sv {
            ScalarValue::Binary(v)
            | ScalarValue::LargeBinary(v)
            | ScalarValue::BinaryView(v)
            | ScalarValue::FixedSizeBinary(_, v) => Some(ScalarValue::Binary(v)),
            other => Some(other),
        },
        DataType::LargeBinary => match sv {
            ScalarValue::Binary(v)
            | ScalarValue::LargeBinary(v)
            | ScalarValue::BinaryView(v)
            | ScalarValue::FixedSizeBinary(_, v) => Some(ScalarValue::LargeBinary(v)),
            other => Some(other),
        },
        DataType::BinaryView => match sv {
            ScalarValue::Binary(v)
            | ScalarValue::LargeBinary(v)
            | ScalarValue::BinaryView(v)
            | ScalarValue::FixedSizeBinary(_, v) => Some(ScalarValue::BinaryView(v)),
            other => Some(other),
        },
        DataType::FixedSizeBinary(n) => match sv {
            ScalarValue::Binary(v)
            | ScalarValue::LargeBinary(v)
            | ScalarValue::BinaryView(v)
            | ScalarValue::FixedSizeBinary(_, v) => Some(ScalarValue::FixedSizeBinary(*n, v)),
            other => Some(other),
        },
        DataType::Decimal32(precision, scale) => {
            decimal_bound_as_width(&sv, DecimalWidth::ThirtyTwo, *precision, *scale)
        }
        DataType::Decimal64(precision, scale) => {
            decimal_bound_as_width(&sv, DecimalWidth::SixtyFour, *precision, *scale)
        }
        DataType::Decimal128(precision, scale) => {
            decimal_bound_as_width(&sv, DecimalWidth::OneTwentyEight, *precision, *scale)
        }
        DataType::Decimal256(precision, scale) => {
            decimal_bound_as_width(&sv, DecimalWidth::TwoFiftySix, *precision, *scale)
        }
        _ => Some(sv),
    }
}

#[derive(Clone, Copy)]
enum DecimalWidth {
    ThirtyTwo,
    SixtyFour,
    OneTwentyEight,
    TwoFiftySix,
}

fn decimal_bound_as_i256(sv: &ScalarValue) -> Option<ArrowI256> {
    match sv {
        ScalarValue::Decimal32(Some(v), _, _) => Some(ArrowI256::from_i128(i128::from(*v))),
        ScalarValue::Decimal64(Some(v), _, _) => Some(ArrowI256::from_i128(i128::from(*v))),
        ScalarValue::Decimal128(Some(v), _, _) => Some(ArrowI256::from_i128(*v)),
        ScalarValue::Decimal256(Some(v), _, _) => Some(*v),
        _ => None,
    }
}

fn decimal_scale(sv: &ScalarValue) -> Option<i8> {
    match sv {
        ScalarValue::Decimal32(_, _, scale)
        | ScalarValue::Decimal64(_, _, scale)
        | ScalarValue::Decimal128(_, _, scale)
        | ScalarValue::Decimal256(_, _, scale) => Some(*scale),
        _ => None,
    }
}

/// Multiply (or refuse to divide) an unscaled decimal so it represents the
/// same value at `to_scale`. Schema evolution never shrinks scale, and a
/// shrink would drop fractional digits, so that direction returns `None`.
fn rescale_unscaled_decimal(value: ArrowI256, from_scale: i8, to_scale: i8) -> Option<ArrowI256> {
    if from_scale == to_scale {
        return Some(value);
    }
    let delta = i32::from(to_scale) - i32::from(from_scale);
    if delta < 0 {
        return None;
    }
    let times = u32::try_from(delta).ok()?;
    let ten = ArrowI256::from_i128(10);
    let mut scaled = value;
    for _ in 0..times {
        scaled = scaled.checked_mul(ten)?;
    }
    Some(scaled)
}

fn decimal_bound_as_width(
    sv: &ScalarValue,
    width: DecimalWidth,
    precision: u8,
    scale: i8,
) -> Option<ScalarValue> {
    let value = rescale_unscaled_decimal(decimal_bound_as_i256(sv)?, decimal_scale(sv)?, scale)?;
    match width {
        DecimalWidth::ThirtyTwo => Some(ScalarValue::Decimal32(
            Some(i32::try_from(value.to_i128()?).ok()?),
            precision,
            scale,
        )),
        DecimalWidth::SixtyFour => Some(ScalarValue::Decimal64(
            Some(i64::try_from(value.to_i128()?).ok()?),
            precision,
            scale,
        )),
        DecimalWidth::OneTwentyEight => Some(ScalarValue::Decimal128(
            Some(value.to_i128()?),
            precision,
            scale,
        )),
        DecimalWidth::TwoFiftySix => Some(ScalarValue::Decimal256(Some(value), precision, scale)),
    }
}

/// Convert a Vortex [`VortexPrecision`] to a `DataFusion` [`Precision`].
fn vortex_precision_to_df<T: Debug + Clone + PartialEq + Eq + PartialOrd>(
    p: VortexPrecision<T>,
) -> Precision<T> {
    match p {
        VortexPrecision::Exact(v) => Precision::Exact(v),
        VortexPrecision::Inexact(v) => Precision::Inexact(v),
        VortexPrecision::Absent => Precision::Absent,
    }
}

/// Build a Vortex [`StatsSet`] from a `DataFusion` [`ColumnStatistics`].
///
/// Converts min/max/`null_count` from `DataFusion` precision types to Vortex stats.
pub(crate) fn column_stats_to_stats_set(cs: &ColumnStatistics) -> StatsSet {
    let mut stats = StatsSet::default();

    if let Some(sv) = cs.min_value.get_value()
        && let Some(vortex_sv) = df_scalar_to_vortex(sv)
    {
        let precision = if cs.min_value.is_exact() == Some(true) {
            VortexPrecision::Exact(vortex_sv)
        } else {
            VortexPrecision::Inexact(vortex_sv)
        };
        stats.set(Stat::Min, precision);
    }

    if let Some(sv) = cs.max_value.get_value()
        && let Some(vortex_sv) = df_scalar_to_vortex(sv)
    {
        let precision = if cs.max_value.is_exact() == Some(true) {
            VortexPrecision::Exact(vortex_sv)
        } else {
            VortexPrecision::Inexact(vortex_sv)
        };
        stats.set(Stat::Max, precision);
    }

    // Persist the column sum so whole-table `SUM`/`AVG` can be answered from
    // metadata. The value is already widened to the sum dtype upstream by
    // `infer_stats` in the Vortex persistent format (via `Stat::Sum.dtype`:
    // signed -> Int64, unsigned -> UInt64, float -> Float64), matching
    // `Sum::return_dtype` so it round-trips through `stats_set_to_column_stats`.
    // Cross-batch/cross-file combination is handled additively by Vortex's
    // `StatsSet::merge_unordered` (`merge_sum`).
    if let Some(sv) = cs.sum_value.get_value()
        && let Some(vortex_sv) = df_scalar_to_vortex(sv)
    {
        let precision = if cs.sum_value.is_exact() == Some(true) {
            VortexPrecision::Exact(vortex_sv)
        } else {
            VortexPrecision::Inexact(vortex_sv)
        };
        stats.set(Stat::Sum, precision);
    }

    // Persist the column's uncompressed byte size so a scan served from this blob
    // reports the same size the Vortex footer reports. `JoinSelection` compares
    // `total_byte_size` before anything else, so a column that loses its size here
    // changes which side of a join is built (spiceai/spiceai#13829).
    if let Some(size) = cs.byte_size.get_value() {
        // `usize -> u64` is lossless on every supported target; `try_from` keeps a
        // hypothetical wider pointer from truncating to a wrong size, in which case
        // the stat is skipped rather than persisted wrong.
        match u64::try_from(*size) {
            Ok(size_u64) => {
                let vortex_sv = vortex::scalar::ScalarValue::from(size_u64);
                if cs.byte_size.is_exact() == Some(true) {
                    stats.set(
                        Stat::UncompressedSizeInBytes,
                        VortexPrecision::Exact(vortex_sv),
                    );
                } else {
                    stats.set(
                        Stat::UncompressedSizeInBytes,
                        VortexPrecision::Inexact(vortex_sv),
                    );
                }
            }
            Err(_) => {
                tracing::warn!(
                    "column_stats_to_stats_set: byte_size {} exceeds u64::MAX; skipping stat",
                    size,
                );
            }
        }
    }

    // A float column's bounds and sum are only ever produced for a column that
    // holds no NaN (`ColumnStatsAccumulator::float64_min_max`,
    // `VortexFormat::infer_stats`), so record that alongside them: the reader
    // trusts float stats only when the blob says the column holds no NaN, which
    // a blob written before NaN was accounted for does not.
    let is_float = |value: &Precision<ScalarValue>| {
        value
            .get_value()
            .is_some_and(|v| v.data_type().is_floating())
    };
    if is_float(&cs.min_value) || is_float(&cs.max_value) || is_float(&cs.sum_value) {
        stats.set(
            Stat::NaNCount,
            VortexPrecision::Exact(vortex::scalar::ScalarValue::from(0_u64)),
        );
    }

    if let Some(count) = cs.null_count.get_value() {
        // `usize -> u64` is lossless on all currently supported targets
        // (cayenne requires \u2265 64-bit pointers per project policy), but use
        // `try_from` so that a future >64-bit pointer width either succeeds
        // exactly or skips persisting the stat rather than silently
        // truncating to a wrong value.
        let Ok(count_u64) = u64::try_from(*count) else {
            tracing::warn!(
                "column_stats_to_stats_set: null_count {} exceeds u64::MAX; skipping stat",
                count,
            );
            return stats;
        };
        let vortex_sv = vortex::scalar::ScalarValue::from(count_u64);
        if cs.null_count.is_exact() == Some(true) {
            stats.set(Stat::NullCount, VortexPrecision::Exact(vortex_sv));
        } else {
            stats.set(Stat::NullCount, VortexPrecision::Inexact(vortex_sv));
        }
    }

    stats
}

/// Convert a Vortex [`StatsSet`] and column [`DType`] to `DataFusion` [`ColumnStatistics`].
///
/// `column_type` is the Arrow type of the column these stats describe. Min/max
/// are tagged with it after the Vortex round-trip, which otherwise collapses
/// the utf8, binary, and decimal families.
pub(crate) fn stats_set_to_column_stats(
    stats: &StatsSet,
    dtype: &DType,
    column_type: Option<&DataType>,
) -> ColumnStatistics {
    // Float bounds and sums leave NaN out; see `bounds_account_for_nan`.
    let bounds_usable = vortex_datafusion::bounds_account_for_nan(stats, dtype);
    let bound = |stat: Stat, column_type: Option<&DataType>| {
        if !bounds_usable {
            return Precision::Absent;
        }
        vortex_precision_to_df(
            stats
                .get(stat)
                .and_then(|v| vortex_stat_to_df(&v, stat, dtype, column_type)),
        )
    };
    let min_value = bound(Stat::Min, column_type);
    let max_value = bound(Stat::Max, column_type);

    let null_count = vortex_precision_to_df(
        stats
            .get_as::<u64>(Stat::NullCount, &vortex::dtype::PType::U64.into())
            .and_then(|count| usize::try_from(count).ok()),
    );

    // `Stat::Sum` is stored in the sum's widened dtype (signed -> I64,
    // unsigned -> U64, float -> F64; see `Sum::return_dtype`), and
    // `vortex_stat_to_df` reconstructs that via `Stat::Sum.dtype(dtype)`. This
    // lets the metadata-only `SUM`/`AVG` fold (`crate::stats_aggregate`) answer
    // whole-table sums without a scan.
    let sum_value = bound(Stat::Sum, None);

    // The uncompressed size the footer reported when this blob was written. A blob
    // written before this stat was persisted has none, which `file_statistics_to_df`
    // reads as a stale blob.
    let byte_size = vortex_precision_to_df(
        stats
            .get_as::<u64>(
                Stat::UncompressedSizeInBytes,
                &vortex::dtype::PType::U64.into(),
            )
            .and_then(|size| usize::try_from(size).ok()),
    );

    let distinct_count =
        vortex_datafusion::singleton_distinct_count(&min_value, &max_value, &null_count)
            .unwrap_or(Precision::Absent);
    ColumnStatistics {
        null_count,
        max_value,
        min_value,
        sum_value,
        distinct_count,
        byte_size,
    }
}

/// Convert a Vortex [`FileStatistics`] to `DataFusion` [`Statistics`].
///
/// Maps per-column Vortex stats to `DataFusion` column statistics and uses the
/// caller-provided `num_rows` as the total row count. `schema` tags restored
/// min/max with the column's Arrow type, so Vortex's single `Utf8`, `Binary`,
/// and `Decimal` dtypes come back as `Utf8View` / `Decimal32` / … rather than a
/// collapsed sibling that pruning would discard.
///
/// `num_rows` must be the exact total row count for the file represented by
/// `file_stats`. Negative values (which can occur if an upstream writer failed
/// to track row counts correctly) are reported as `Precision::Absent` rather
/// than silently wrapped into a bogus `usize`.
#[must_use]
pub fn file_statistics_to_df(
    file_stats: &FileStatistics,
    schema: &Schema,
    num_rows: i64,
) -> Statistics {
    column_stats_sets_to_df(&column_stats_sets(file_stats, schema), schema, num_rows)
}

/// [`file_statistics_to_df`] over columns already looked up with [`column_stats_sets`].
fn column_stats_sets_to_df(
    columns: &[(StatsSet, DType)],
    schema: &Schema,
    num_rows: i64,
) -> Statistics {
    let column_statistics: Vec<ColumnStatistics> = columns
        .iter()
        .zip(schema.fields())
        .map(|((stats, dtype), field)| {
            stats_set_to_column_stats(stats, dtype, Some(field.data_type()))
        })
        .collect();

    let num_rows = usize::try_from(num_rows).map_or(Precision::Absent, Precision::Exact);

    // Sum the per-column sizes the way the footer path does
    // (`VortexFormat::infer_stats`, whose Vortex `Precision::zip` absorbs `Absent`
    // identically), so the same file reports the same `total_byte_size` whichever
    // source served it. `Precision::add` is absorbing: one column without a size
    // makes the whole total `Absent` and keeps it there. That is deliberate — a
    // blob written before the size was persisted has none on any column, and a
    // total summed from only the columns that happen to carry one would report a
    // file as a fraction of its real size rather than as unknown.
    let total_byte_size = column_statistics
        .iter()
        .fold(Precision::Exact(0_usize), |acc, col| {
            acc.add(&col.byte_size)
        });

    Statistics {
        num_rows,
        total_byte_size,
        column_statistics,
    }
}

/// Serialize `DataFusion` scan statistics to a persisted Vortex blob.
///
/// Returns `None` when any column cannot be converted or serialization fails.
///
/// Public so a test can seed a `cayenne_snapshot_file_statistics` row with a blob
/// of its choosing — in particular one carrying no per-column byte sizes, which is
/// what rows written before those sizes were persisted look like. It is the
/// serializing counterpart of the already-public `deserialize_file_statistics` and
/// `file_statistics_to_df`.
#[must_use]
pub fn statistics_to_persisted_blob(stats: &Statistics, schema: &Schema) -> Option<Vec<u8>> {
    if stats.column_statistics.len() != schema.fields().len() {
        return None;
    }
    let column_stats: Vec<StatsSet> = stats
        .column_statistics
        .iter()
        .zip(schema.fields())
        .map(|(cs, field)| {
            column_stats_to_stats_set(&align_column_stats_to_schema(cs, field.data_type()))
        })
        .collect();
    let file_stats = build_file_statistics(&column_stats, schema).ok()?;
    serialize_file_statistics(&file_stats).ok()
}

/// Copy min/max onto `column_type`, rescaling decimal unscaled values when
/// the bound's scale is narrower. A bound that cannot be represented as
/// `column_type` is dropped rather than persisted at the wrong scale.
///
/// `sum_value` is not retagged onto the column type (Vortex `SUM` widens
/// precision by 10). A decimal sum whose scale disagrees with the column is
/// dropped: the blob stores unscaled integers and decode uses the schema
/// scale, so a scale-4 sum persisted against a scale-2 column would restore
/// as 100× too large.
fn align_column_stats_to_schema(cs: &ColumnStatistics, column_type: &DataType) -> ColumnStatistics {
    let align = |bound: &Precision<ScalarValue>| -> Precision<ScalarValue> {
        let Some(value) = bound.get_value() else {
            return bound.clone();
        };
        match retag_bound_to_column(value.clone(), column_type) {
            Some(aligned) if bound.is_exact() == Some(true) => Precision::Exact(aligned),
            Some(aligned) => Precision::Inexact(aligned),
            None => Precision::Absent,
        }
    };
    let sum_value = match (cs.sum_value.get_value(), column_decimal_scale(column_type)) {
        (Some(sum), Some(column_scale)) if decimal_scale(sum) != Some(column_scale) => {
            Precision::Absent
        }
        _ => cs.sum_value.clone(),
    };
    ColumnStatistics {
        min_value: align(&cs.min_value),
        max_value: align(&cs.max_value),
        sum_value,
        ..cs.clone()
    }
}

fn column_decimal_scale(data_type: &DataType) -> Option<i8> {
    match data_type {
        DataType::Decimal32(_, scale)
        | DataType::Decimal64(_, scale)
        | DataType::Decimal128(_, scale)
        | DataType::Decimal256(_, scale) => Some(*scale),
        _ => None,
    }
}

/// Restore `DataFusion` scan statistics from a persisted Vortex blob.
pub(crate) fn statistics_from_persisted_blob(
    blob: &[u8],
    schema: &Schema,
    num_rows: i64,
) -> Option<Arc<Statistics>> {
    restore_persisted_statistics(blob, schema, num_rows).map(|restored| restored.statistics)
}

/// Scan statistics restored from a persisted blob, with whether the blob
/// accounts for NaN in every float column it bounds.
pub(crate) struct RestoredStatistics {
    pub(crate) statistics: Arc<Statistics>,
    /// `false` for a blob written before NaN was accounted for: it carries a float
    /// column's NaN-excluding bounds and no NaN count. Those bounds are never used
    /// (see `stats_set_to_column_stats`), so such a blob is stale, and
    /// re-inferring the file's statistics from its footer, which records the NaN
    /// count, restores them.
    pub(crate) accounts_for_nan: bool,
}

/// Restore `DataFusion` scan statistics from a persisted Vortex blob, decoding it
/// once for both the statistics and [`RestoredStatistics::accounts_for_nan`].
pub(crate) fn restore_persisted_statistics(
    blob: &[u8],
    schema: &Schema,
    num_rows: i64,
) -> Option<RestoredStatistics> {
    let file_stats = deserialize_file_statistics(blob, schema).ok()?;
    let columns = column_stats_sets(&file_stats, schema);
    let accounts_for_nan = columns.iter().all(|(stats, dtype)| {
        let bounded = stats
            .iter()
            .any(|(stat, _)| matches!(stat, Stat::Min | Stat::Max | Stat::Sum));
        !bounded || vortex_datafusion::bounds_account_for_nan(stats, dtype)
    });
    Some(RestoredStatistics {
        statistics: Arc::new(column_stats_sets_to_df(&columns, schema, num_rows)),
        accounts_for_nan,
    })
}

/// The identity of `schema` that recorded file statistics carry: the first
/// eight bytes of the BLAKE3 digest of its fields' Arrow IPC serialization, the
/// serialization and digest the metastore stores a table schema under. The
/// columns' metadata is cleared first: it cannot change statistics, and its
/// map order is not stable. `None` when the schema does not serialize.
#[must_use]
pub(crate) fn schema_identity(schema: &Schema) -> Option<u64> {
    let fields: Vec<arrow_schema::Field> = schema
        .fields()
        .iter()
        .map(|field| {
            field
                .as_ref()
                .clone()
                .with_metadata(std::collections::HashMap::new())
        })
        .collect();
    let ipc = crate::cayenne_catalog::serialize_schema_ipc_base64(&Schema::new(fields)).ok()?;
    let digest = cayenne_metastore_actions::ObjRef::of(ipc.as_bytes()).digest;
    Some(u64::from_le_bytes(digest.get(..8)?.try_into().ok()?))
}

/// Whether a restored blob was written by a build that persists per-column byte
/// sizes.
///
/// Such a build writes `Stat::UncompressedSizeInBytes` for every column the file
/// carries, so one sized column is enough to recognise it; a blob written before
/// those sizes were persisted carries none on any column.
///
/// This is deliberately not `total_byte_size != Absent`. That total is summed with
/// an absorbing [`Precision::add`], so one column without a size makes it `Absent`
/// — and a column the file does not carry never has one. A table widened after a
/// file was written therefore has a total that can never be restored, and reading
/// the total as the freshness signal would reject those files' blobs on every cold
/// scan for the life of the file (spiceai/spiceai#13829).
pub(crate) fn blob_carries_per_column_byte_sizes(statistics: &Statistics) -> bool {
    statistics
        .column_statistics
        .iter()
        .any(|column| column.byte_size != Precision::Absent)
}

/// Serialize a Vortex [`FileStatistics`] to bytes.
///
/// # Errors
///
/// Returns an error when a statistic cannot be encoded as a flatbuffer.
pub fn serialize_file_statistics(stats: &FileStatistics) -> VortexResult<Vec<u8>> {
    let fb = stats.write_flatbuffer_bytes()?;
    Ok(fb.as_slice().to_vec())
}

/// Deserialize a Vortex [`FileStatistics`] from bytes.
///
/// The `schema` is used to derive Vortex [`DType`]s for proper scalar deserialization.
///
/// # Errors
///
/// Returns an error if the flatbuffer bytes are malformed or do not match the
/// expected schema.
pub fn deserialize_file_statistics(bytes: &[u8], schema: &Schema) -> VortexResult<FileStatistics> {
    let struct_dtype = vortex_struct_dtype_from_schema(schema)?;
    let fb_stats = flatbuffers::root::<vortex::file::flatbuffers::footer::FileStatistics>(bytes)?;
    FileStatistics::from_flatbuffer(&fb_stats, &struct_dtype, &STATISTICS_SESSION)
}

/// The session statistics blobs decode with, built once rather than per decode
/// (building a default session registers every encoding). Decoding only reads
/// it (scalar values look their types up), so one shared session serves every
/// caller.
static STATISTICS_SESSION: LazyLock<vortex_session::VortexSession> =
    LazyLock::new(vortex_session::VortexSession::default);

/// The Arrow/Vortex type conversions statistics use: the same default session
/// the Vortex writer converts a table's schema with, so a statistics blob is typed
/// like the file it describes.
pub(crate) static ARROW_SESSION: LazyLock<ArrowSession> = LazyLock::new(ArrowSession::default);

/// Convert an Arrow [`Schema`] to a Vortex struct [`DType`].
///
/// # Errors
///
/// Returns an error for an Arrow type Vortex cannot represent.
pub(crate) fn vortex_struct_dtype_from_schema(schema: &Schema) -> VortexResult<DType> {
    ARROW_SESSION.from_arrow_schema(schema)
}

/// Build a [`FileStatistics`] from per-column [`StatsSet`] entries and the table schema.
///
/// # Errors
///
/// Returns an error for an Arrow type Vortex cannot represent.
pub fn build_file_statistics(
    column_stats: &[StatsSet],
    schema: &Schema,
) -> VortexResult<FileStatistics> {
    let struct_dtype = vortex_struct_dtype_from_schema(schema)?;
    let Some(fields) = struct_dtype.as_struct_fields_opt() else {
        vortex::error::vortex_bail!("a table schema converts to a struct dtype");
    };
    vortex::error::vortex_ensure!(
        column_stats.len() == fields.nfields(),
        "{} column statistics for {} columns",
        column_stats.len(),
        fields.nfields()
    );
    let aggregates: Arc<[AggregateStats]> = column_stats
        .iter()
        .zip(fields.fields())
        .map(|(stats, dtype)| aggregate_stats_from_stats_set(stats, &dtype))
        .collect();
    // Only the top-level layout the footer has always carried, so a build that predates
    // nested file statistics reads a blob this one writes.
    Ok(FileStatistics::new_legacy_only(aggregates, &struct_dtype))
}

/// Each column's statistics as a [`StatsSet`], with its Vortex type, in `schema`'s order.
///
/// Columns are looked up by name: a blob or footer that carries nested statistics stores
/// them in post-order over every field, so a position is not a top-level column. A column
/// with no entry gets no statistics.
#[must_use]
pub fn column_stats_sets(file_stats: &FileStatistics, schema: &Schema) -> Vec<(StatsSet, DType)> {
    schema
        .fields()
        .iter()
        .map(|field| {
            vortex_datafusion::column_stats(file_stats, field.name()).unwrap_or_else(|| {
                (
                    StatsSet::default(),
                    ARROW_SESSION.from_arrow_field(field).unwrap_or(DType::Null),
                )
            })
        })
        .collect()
}

/// The aggregates a [`StatsSet`] over a column of `dtype` records, for statistics the
/// footer stores as aggregates. A statistic with no aggregate function, or whose value
/// is not a valid scalar of its type, is left out.
fn aggregate_stats_from_stats_set(stats: &StatsSet, dtype: &DType) -> AggregateStats {
    AggregateStats::new(
        stats
            .iter()
            .filter_map(|(stat, value)| {
                let aggregate_fn = stat.aggregate_fn()?;
                let stat_dtype = stat.dtype(dtype)?;
                let value = value
                    .clone()
                    .map(|value| Scalar::try_new(stat_dtype.clone(), Some(value)).ok());
                let value = match value {
                    VortexPrecision::Exact(Some(value)) => VortexPrecision::Exact(value),
                    VortexPrecision::Inexact(Some(value)) => VortexPrecision::Inexact(value),
                    VortexPrecision::Exact(None)
                    | VortexPrecision::Inexact(None)
                    | VortexPrecision::Absent => return None,
                };
                Some(AggregateStat::from_value(aggregate_fn, value))
            })
            .collect(),
    )
}

/// `blob`, an aggregate recorded at `from`, restated at `to`, the schema an in-place
/// change sets (`MetadataCatalog::update_table_schema`): a blob decodes only at the
/// types it was recorded at, so the commit that sets `to` carries the aggregate
/// restated at it.
///
/// A column `to` shares with `from` keeps each statistic whose value converts to
/// its type at `to` and back unchanged, so a widening keeps every bound; any other
/// statistic is left out, as is a retyped column's byte size, which counts the
/// values at their stored width. A column `to` adds has none. A blob that does
/// not decode at `from`, such as one an earlier build left at a narrower width,
/// restates as one with no column statistics: bounds it cannot read are unknown,
/// never another write's. `None` only when no aggregate encodes at `to`.
pub(crate) fn restate_serialized_stats(blob: &[u8], from: &Schema, to: &Schema) -> Option<Vec<u8>> {
    let Ok(recorded) = deserialize_file_statistics(blob, from) else {
        return serialized_stats_without_bounds(to);
    };
    let recorded = column_stats_sets(&recorded, from);
    let to_dtype = vortex_struct_dtype_from_schema(to).ok()?;
    let to_fields = to_dtype.as_struct_fields_opt()?;
    let restated: Vec<StatsSet> = to
        .fields()
        .iter()
        .zip(to_fields.fields())
        .map(|(field, to_dtype)| {
            from.index_of(field.name())
                .ok()
                .and_then(|index| recorded.get(index))
                .map_or_else(StatsSet::default, |(stats, from_dtype)| {
                    restate_stats_set(stats, from_dtype, &to_dtype)
                })
        })
        .collect();
    serialize_file_statistics(&build_file_statistics(&restated, to).ok()?).ok()
}

/// An aggregate over `schema` that records no column statistics: what a table's
/// statistics hold for columns whose bounds over some stored rows are unknown.
pub(crate) fn serialized_stats_without_bounds(schema: &Schema) -> Option<Vec<u8>> {
    let unknown: Vec<StatsSet> = schema
        .fields()
        .iter()
        .map(|_| StatsSet::default())
        .collect();
    serialize_file_statistics(&build_file_statistics(&unknown, schema).ok()?).ok()
}

/// The warning a table logs when a write's statistics cannot be merged into its
/// aggregate, which it then replaces with one that holds no column bounds.
pub(crate) fn unmergeable_statistics_warning(table: &str) -> String {
    format!(
        "Failed to merge a write's column statistics into table '{table}', so query planning has no column bounds for it until its rows are replaced. Cause: the table's stored statistics do not decode at its column types. See: https://spiceai.org/docs/components/data-accelerators/cayenne"
    )
}

/// `stats`, recorded over a column of `from`, at `to`; see [`restate_serialized_stats`].
fn restate_stats_set(stats: &StatsSet, from: &DType, to: &DType) -> StatsSet {
    if from == to {
        return stats.clone();
    }
    let mut restated = StatsSet::default();
    for (stat, value) in stats.iter() {
        if matches!(stat, Stat::UncompressedSizeInBytes) {
            continue;
        }
        let (Some(from_stat), Some(to_stat)) = (stat.dtype(from), stat.dtype(to)) else {
            continue;
        };
        // Kept only when it converts back unchanged: a narrowing or a rounding
        // would leave a bound that no longer bounds the stored values.
        let value = value.clone().map(|value| {
            let recorded = Scalar::try_new(from_stat.clone(), Some(value)).ok()?;
            let converted = recorded.cast(&to_stat).ok()?;
            let back = converted.cast(&from_stat).ok()?;
            (back == recorded).then(|| converted.into_value()).flatten()
        });
        match value {
            VortexPrecision::Exact(Some(value)) => {
                restated.set(*stat, VortexPrecision::Exact(value));
            }
            VortexPrecision::Inexact(Some(value)) => {
                restated.set(*stat, VortexPrecision::Inexact(value));
            }
            VortexPrecision::Exact(None)
            | VortexPrecision::Inexact(None)
            | VortexPrecision::Absent => {}
        }
    }
    restated
}

/// Merge an existing serialized [`FileStatistics`] blob with new per-column
/// [`StatsSet`]s and return the merged, serialized blob.
///
/// Uses Vortex's commutative `merge_unordered` per column so the caller does
/// not need to worry about ordering. `None` is returned, so callers can fall
/// back to writing the new stats alone, when the existing blob cannot be read
/// against `schema` (a blob written for a different set of columns, such as one
/// from before a column was added, does not deserialize against it), or when
/// `new_column_stats` does not hold one entry per `schema` column.
///
/// This preserves data correctness across multi-write sequences: once a row's
/// min/max/null-count has been incorporated it stays incorporated, and the
/// merged `num_rows` reflects the full table when `existing_num_rows` is
/// passed in correctly by the caller.
pub(crate) fn merge_serialized_stats(
    existing_blob: &[u8],
    new_column_stats: &[StatsSet],
    dtypes: &[DType],
    schema: &Schema,
) -> Option<Vec<u8>> {
    if new_column_stats.len() != dtypes.len() {
        tracing::warn!(
            "merge_serialized_stats: new_column_stats len {} != dtypes len {}",
            new_column_stats.len(),
            dtypes.len(),
        );
        return None;
    }

    let existing = match deserialize_file_statistics(existing_blob, schema) {
        Ok(fs) => fs,
        Err(e) => {
            tracing::warn!(
                "merge_serialized_stats: failed to deserialize existing stats blob: {e}"
            );
            return None;
        }
    };

    let existing_sets: Vec<StatsSet> = column_stats_sets(&existing, schema)
        .into_iter()
        .map(|(set, _)| set)
        .collect();

    if new_column_stats.len() != schema.fields().len() {
        tracing::warn!(
            "merge_serialized_stats: new stats cover {} columns, the schema {}; skipping merge",
            new_column_stats.len(),
            schema.fields().len(),
        );
        return None;
    }

    let merged: Vec<StatsSet> = existing_sets
        .into_iter()
        .zip(new_column_stats.iter())
        .zip(dtypes.iter())
        .map(|((existing, new), dtype)| existing.merge_unordered(new, dtype))
        .collect();

    match build_file_statistics(&merged, schema)
        .and_then(|file_stats| serialize_file_statistics(&file_stats))
    {
        Ok(bytes) => Some(bytes),
        Err(e) => {
            tracing::warn!("merge_serialized_stats: failed to serialize merged stats: {e}");
            None
        }
    }
}

/// `existing_blob` with each column's minimum and maximum widened to take in
/// `new_column_stats`, and everything else as it is: for rows the existing
/// statistics already count, whose nulls [`merge_serialized_stats`] would add
/// a second time.
///
/// A bound widens only when both sides state it. Where the new rows state
/// none (a column that is all null in them), the existing bound stands; where
/// the existing statistics state none, none is added, since the rows they
/// describe may lie outside the new rows' bound. `None` as
/// [`merge_serialized_stats`] returns it.
pub(crate) fn widen_serialized_bounds(
    existing_blob: &[u8],
    new_column_stats: &[StatsSet],
    dtypes: &[DType],
    schema: &Schema,
) -> Option<Vec<u8>> {
    if new_column_stats.len() != dtypes.len() || new_column_stats.len() != schema.fields().len() {
        return None;
    }
    let existing = deserialize_file_statistics(existing_blob, schema).ok()?;
    let widened: Vec<StatsSet> = column_stats_sets(&existing, schema)
        .into_iter()
        .map(|(set, _)| set)
        .zip(new_column_stats.iter())
        .zip(dtypes.iter())
        .map(|((mut existing, new), dtype)| {
            for bound in [Stat::Min, Stat::Max] {
                let merged = StatsSet::of(bound, existing.get(bound))
                    .merge_unordered(&StatsSet::of(bound, new.get(bound)), dtype)
                    .get(bound);
                if !matches!(merged, VortexPrecision::Absent) {
                    existing.set(bound, merged);
                }
            }
            existing
        })
        .collect();
    build_file_statistics(&widened, schema)
        .and_then(|file_stats| serialize_file_statistics(&file_stats))
        .ok()
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::datatypes::{DataType, Field, Schema, TimeUnit, i256};
    use datafusion_common::{
        ColumnStatistics, ScalarValue, Statistics, stats::Precision as DfPrecision,
    };
    use std::sync::Arc;

    /// Statistics are found by column name when nested fields come first. The footer stores
    /// them in post-order over every field, so `n` and `t` are not its second and third
    /// entries. Each scalar column keeps its min, max, sum and null count, read from a real
    /// file's footer and again from the blob Cayenne persists and restores, and a column the
    /// file lacks gets no statistics.
    #[tokio::test]
    async fn nested_fields_before_scalar_columns_keep_each_columns_statistics() {
        use arrow::array::{
            ArrayRef, Int32Array, Int64Array, RecordBatch, StringArray, StructArray,
        };
        use vortex::array::stream::ArrayStreamAdapter;
        use vortex::arrow::ArrowSessionExt;
        use vortex::buffer::ByteBufferMut;
        use vortex::file::{OpenOptionsSessionExt, WriteOptionsSessionExt};

        let x = Arc::new(Field::new("x", DataType::Int32, false));
        let y = Arc::new(Field::new("y", DataType::Utf8, false));
        let nested = StructArray::from(vec![
            (
                Arc::clone(&x),
                Arc::new(Int32Array::from(vec![1, 2, 3])) as ArrayRef,
            ),
            (
                Arc::clone(&y),
                Arc::new(StringArray::from(vec!["a", "b", "c"])) as ArrayRef,
            ),
        ]);
        let schema = Arc::new(Schema::new(vec![
            Field::new("s", DataType::Struct(vec![x, y].into()), false),
            Field::new("n", DataType::Int64, true),
            Field::new("t", DataType::Utf8, true),
        ]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(nested),
                Arc::new(Int64Array::from(vec![Some(10), None, Some(30)])),
                Arc::new(StringArray::from(vec![Some("p"), Some("q"), None])),
            ],
        )
        .expect("batch");

        // Written as Cayenne writes a file: its session, with the column sums it asks for.
        let session = crate::provider::delta_encoding::write_session();
        let arrow = session.arrow();
        let dtype = arrow.from_arrow_schema(&schema).expect("dtype");
        let chunk = arrow.from_arrow_record_batch(batch, &schema);
        drop(arrow);
        let mut file = ByteBufferMut::empty();
        session
            .write_options()
            .with_additional_file_statistics(Stat::Sum.aggregate_fn().into_iter().collect())
            .write(
                &mut file,
                ArrayStreamAdapter::new(dtype, futures::stream::iter([chunk])),
            )
            .await
            .expect("write");
        let file = session
            .open_options()
            .open_buffer(file.freeze())
            .expect("open");
        let footer = file
            .footer()
            .statistics()
            .expect("the file records statistics")
            .clone();

        let mut fields = schema.fields().to_vec();
        fields.push(Arc::new(Field::new("missing", DataType::Int64, true)));
        let read_schema = Schema::new(fields);

        let check = |file_stats: &FileStatistics, stage: &str| {
            let stats = column_stats_sets_to_df(
                &column_stats_sets(file_stats, &read_schema),
                &read_schema,
                3,
            );
            let [_, n, t, missing] = stats.column_statistics.as_slice() else {
                panic!(
                    "{stage}: one entry per column, got {}",
                    stats.column_statistics.len()
                );
            };
            assert_eq!(
                n.min_value,
                DfPrecision::Exact(ScalarValue::Int64(Some(10))),
                "{stage}: n min"
            );
            assert_eq!(
                n.max_value,
                DfPrecision::Exact(ScalarValue::Int64(Some(30))),
                "{stage}: n max"
            );
            assert_eq!(
                n.sum_value,
                DfPrecision::Exact(ScalarValue::Int64(Some(40))),
                "{stage}: n sum"
            );
            assert_eq!(n.null_count, DfPrecision::Exact(1), "{stage}: n nulls");
            assert_eq!(
                t.min_value.get_value(),
                Some(&ScalarValue::Utf8(Some("p".to_string()))),
                "{stage}: t min"
            );
            assert_eq!(
                t.max_value.get_value(),
                Some(&ScalarValue::Utf8(Some("q".to_string()))),
                "{stage}: t max"
            );
            assert_eq!(t.null_count, DfPrecision::Exact(1), "{stage}: t nulls");
            assert_eq!(
                missing.min_value,
                DfPrecision::Absent,
                "{stage}: missing min"
            );
            assert_eq!(
                missing.max_value,
                DfPrecision::Absent,
                "{stage}: missing max"
            );
            assert_eq!(
                missing.sum_value,
                DfPrecision::Absent,
                "{stage}: missing sum"
            );
        };
        check(&footer, "footer");

        let sets: Vec<StatsSet> = column_stats_sets(&footer, &schema)
            .into_iter()
            .map(|(set, _)| set)
            .collect();
        let blob =
            serialize_file_statistics(&build_file_statistics(&sets, &schema).expect("build"))
                .expect("serialize");
        let restored = deserialize_file_statistics(&blob, &schema).expect("deserialize");
        check(&restored, "restored");
    }

    /// A stored blob merges with a write's statistics when both describe the table's columns,
    /// and is not merged when it was written for other columns, here before one was added:
    /// it does not deserialize against the current schema, so the caller falls back.
    /// A restated aggregate keeps a bound only where the new type holds the same value: a
    /// widening keeps every one, a narrowing leaves out the bound it would change, an added
    /// column has none, and an aggregate that does not decode at the old schema (one an
    /// earlier build left at a column's old type) keeps no column bounds. The expected
    /// values are the ones the input records.
    #[test]
    fn a_restated_aggregate_keeps_only_the_bounds_the_new_types_hold_unchanged() {
        use DataType::{Float32, Float64, Int32, Int64, Utf8};
        let bounds = |min: ScalarValue, max: ScalarValue| ColumnStatistics {
            null_count: DfPrecision::Exact(1),
            min_value: DfPrecision::Exact(min),
            max_value: DfPrecision::Exact(max),
            sum_value: DfPrecision::Absent,
            distinct_count: DfPrecision::Absent,
            byte_size: DfPrecision::Absent,
        };
        let schema = |fields: &[(&str, DataType)]| {
            Schema::new(
                fields
                    .iter()
                    .map(|(name, data_type)| Field::new(*name, data_type.clone(), true))
                    .collect::<Vec<_>>(),
            )
        };
        let restored = |blob: &[u8], schema: &Schema| {
            restore_persisted_statistics(blob, schema, 3)
                .expect("restore")
                .statistics
                .column_statistics
                .clone()
        };
        let recorded = schema(&[("x", Float32), ("n", Int64)]);
        let blob = statistics_to_persisted_blob(
            &Statistics {
                num_rows: DfPrecision::Exact(3),
                total_byte_size: DfPrecision::Absent,
                column_statistics: vec![
                    bounds(
                        ScalarValue::Float32(Some(-7.5)),
                        ScalarValue::Float32(Some(100.25)),
                    ),
                    bounds(
                        ScalarValue::Int64(Some(1)),
                        ScalarValue::Int64(Some(3_000_000_000)),
                    ),
                ],
            },
            &recorded,
        )
        .expect("stored blob");

        let widened = schema(&[("x", Float64), ("n", Int64), ("c", Utf8)]);
        let restated = restate_serialized_stats(&blob, &recorded, &widened).expect("restated");
        let [x, n, c] = restored(&restated, &widened)
            .try_into()
            .expect("three columns");
        assert_eq!(
            (x.min_value, x.max_value, x.null_count),
            (
                DfPrecision::Exact(ScalarValue::Float64(Some(-7.5))),
                DfPrecision::Exact(ScalarValue::Float64(Some(100.25))),
                DfPrecision::Exact(1)
            )
        );
        assert_eq!(
            (n.min_value, n.max_value),
            (
                DfPrecision::Exact(ScalarValue::Int64(Some(1))),
                DfPrecision::Exact(ScalarValue::Int64(Some(3_000_000_000)))
            )
        );
        assert_eq!(
            (c.min_value, c.max_value),
            (DfPrecision::Absent, DfPrecision::Absent),
            "an added column"
        );

        let narrowed = schema(&[("x", Float32), ("n", Int32)]);
        let restated = restate_serialized_stats(&blob, &recorded, &narrowed).expect("restated");
        let [_, n] = restored(&restated, &narrowed)
            .try_into()
            .expect("two columns");
        assert_eq!(
            (n.min_value, n.max_value),
            (
                DfPrecision::Exact(ScalarValue::Int32(Some(1))),
                DfPrecision::Absent
            ),
            "a bound an Int32 cannot hold"
        );

        // Converted, but not to the same value: 0.1 has no Float32.
        let rounded_from = schema(&[("f", Float64)]);
        let rounded_blob = statistics_to_persisted_blob(
            &Statistics {
                num_rows: DfPrecision::Exact(3),
                total_byte_size: DfPrecision::Absent,
                column_statistics: vec![bounds(
                    ScalarValue::Float64(Some(0.1)),
                    ScalarValue::Float64(Some(2.5)),
                )],
            },
            &rounded_from,
        )
        .expect("stored blob");
        let rounded_to = schema(&[("f", Float32)]);
        let restated =
            restate_serialized_stats(&rounded_blob, &rounded_from, &rounded_to).expect("restated");
        let [f] = restored(&restated, &rounded_to)
            .try_into()
            .expect("one column");
        assert_eq!(
            (f.min_value, f.max_value),
            (
                DfPrecision::Absent,
                DfPrecision::Exact(ScalarValue::Float32(Some(2.5)))
            ),
            "a bound a Float32 rounds"
        );

        let read_as_widened = schema(&[("x", Float64), ("n", Int64)]);
        let restated =
            restate_serialized_stats(&blob, &read_as_widened, &widened).expect("restated");
        for column in restored(&restated, &widened) {
            assert_eq!(
                (column.min_value, column.max_value),
                (DfPrecision::Absent, DfPrecision::Absent),
                "an aggregate that does not decode at the schema it is said to be recorded at"
            );
        }
    }

    #[test]
    fn the_unmergeable_statistics_warning_names_the_table_its_impact_and_cause() {
        assert_eq!(
            unmergeable_statistics_warning("sales.orders"),
            "Failed to merge a write's column statistics into table 'sales.orders', so query planning has no column bounds for it until its rows are replaced. Cause: the table's stored statistics do not decode at its column types. See: https://spiceai.org/docs/components/data-accelerators/cayenne"
        );
    }

    #[test]
    fn a_stored_blob_merges_only_against_the_columns_it_was_written_for() {
        let column = |min: i64, max: i64, nulls: usize| ColumnStatistics {
            null_count: DfPrecision::Exact(nulls),
            min_value: DfPrecision::Exact(ScalarValue::Int64(Some(min))),
            max_value: DfPrecision::Exact(ScalarValue::Int64(Some(max))),
            sum_value: DfPrecision::Absent,
            distinct_count: DfPrecision::Absent,
            byte_size: DfPrecision::Absent,
        };
        let stored_for = |schema: &Schema, columns: Vec<ColumnStatistics>| {
            statistics_to_persisted_blob(
                &Statistics {
                    num_rows: DfPrecision::Exact(2),
                    total_byte_size: DfPrecision::Absent,
                    column_statistics: columns,
                },
                schema,
            )
            .expect("stored blob")
        };
        let dtypes = |schema: &Schema| -> Vec<DType> {
            schema
                .fields()
                .iter()
                .map(|field| ARROW_SESSION.from_arrow_field(field).expect("dtype"))
                .collect()
        };
        let before = Schema::new(vec![Field::new("a", DataType::Int64, true)]);
        let after = Schema::new(vec![
            Field::new("a", DataType::Int64, true),
            Field::new("b", DataType::Int64, true),
        ]);
        let new_sets: Vec<StatsSet> = [column(3, 9, 1), column(10, 20, 0)]
            .iter()
            .map(column_stats_to_stats_set)
            .collect();

        let same = stored_for(&after, vec![column(1, 5, 0), column(12, 30, 2)]);
        let merged = merge_serialized_stats(&same, &new_sets, &dtypes(&after), &after)
            .expect("a blob for the same columns merges");
        let merged = restore_persisted_statistics(&merged, &after, 4)
            .expect("restore")
            .statistics;
        let [a, b] = merged.column_statistics.as_slice() else {
            panic!("two columns");
        };
        assert_eq!(a.min_value, DfPrecision::Exact(ScalarValue::Int64(Some(1))));
        assert_eq!(a.max_value, DfPrecision::Exact(ScalarValue::Int64(Some(9))));
        assert_eq!(a.null_count, DfPrecision::Exact(1));
        assert_eq!(
            b.min_value,
            DfPrecision::Exact(ScalarValue::Int64(Some(10)))
        );
        assert_eq!(
            b.max_value,
            DfPrecision::Exact(ScalarValue::Int64(Some(30)))
        );
        assert_eq!(b.null_count, DfPrecision::Exact(2));

        let narrower = stored_for(&before, vec![column(1, 5, 0)]);
        assert!(
            merge_serialized_stats(&narrower, &new_sets, &dtypes(&after), &after).is_none(),
            "a blob written before b was added is not merged"
        );
        assert!(
            merge_serialized_stats(&same, &new_sets[..1], &dtypes(&after)[..1], &after).is_none(),
            "statistics for only some of the columns are not merged"
        );
    }

    /// An inexact statistic stays inexact through the per-file blob a scan persists from a
    /// footer, and an exact one stays exact. `Precision::is_exact` is `Some(false)` for an
    /// inexact value, so testing it with `is_some()` persisted every inexact bound, null
    /// count, sum and size as exact: after a restart a string column's 64-byte footer bound
    /// answered `MIN`/`MAX` as if it were the value.
    #[test]
    fn inexact_column_statistics_stay_inexact_through_the_persisted_blob() {
        let schema = Schema::new(vec![
            Field::new("t", DataType::Utf8, true),
            Field::new("n", DataType::Int64, true),
        ]);
        let bound = |c: char| ScalarValue::Utf8(Some(c.to_string().repeat(64)));
        for (label, wrap) in [
            (
                "inexact",
                DfPrecision::Inexact as fn(ScalarValue) -> DfPrecision<ScalarValue>,
            ),
            (
                "exact",
                DfPrecision::Exact as fn(ScalarValue) -> DfPrecision<ScalarValue>,
            ),
        ] {
            let count = |n: usize| {
                if label == "exact" {
                    DfPrecision::Exact(n)
                } else {
                    DfPrecision::Inexact(n)
                }
            };
            let stats = Statistics {
                num_rows: DfPrecision::Exact(3),
                total_byte_size: DfPrecision::Exact(30),
                column_statistics: vec![
                    ColumnStatistics {
                        null_count: count(1),
                        min_value: wrap(bound('a')),
                        max_value: wrap(bound('z')),
                        sum_value: DfPrecision::Absent,
                        distinct_count: DfPrecision::Absent,
                        byte_size: count(20),
                    },
                    ColumnStatistics {
                        null_count: count(0),
                        min_value: wrap(ScalarValue::Int64(Some(1))),
                        max_value: wrap(ScalarValue::Int64(Some(3))),
                        sum_value: wrap(ScalarValue::Int64(Some(6))),
                        distinct_count: DfPrecision::Absent,
                        byte_size: count(10),
                    },
                ],
            };
            let blob = statistics_to_persisted_blob(&stats, &schema).expect("blob");
            let restored = restore_persisted_statistics(&blob, &Arc::new(schema.clone()), 3)
                .expect("restore")
                .statistics;
            let [t, n] = restored.column_statistics.as_slice() else {
                panic!("{label}: two columns");
            };
            assert_eq!(t.min_value, wrap(bound('a')), "{label}: t min");
            assert_eq!(t.max_value, wrap(bound('z')), "{label}: t max");
            // A count Vortex keeps only when exact comes back absent rather than inexact,
            // which is as safe: it is never served as exact.
            let counted = |restored: &DfPrecision<usize>, expected: usize| {
                if label == "exact" {
                    *restored == DfPrecision::Exact(expected)
                } else {
                    !matches!(restored, DfPrecision::Exact(_))
                }
            };
            assert!(
                counted(&t.null_count, 1),
                "{label}: t nulls {:?}",
                t.null_count
            );
            assert!(
                counted(&t.byte_size, 20),
                "{label}: t size {:?}",
                t.byte_size
            );
            assert_eq!(
                n.min_value,
                wrap(ScalarValue::Int64(Some(1))),
                "{label}: n min"
            );
            assert_eq!(
                n.max_value,
                wrap(ScalarValue::Int64(Some(3))),
                "{label}: n max"
            );
            if label == "exact" {
                assert_eq!(
                    n.sum_value,
                    wrap(ScalarValue::Int64(Some(6))),
                    "exact: n sum"
                );
            } else {
                assert!(
                    !matches!(n.sum_value, DfPrecision::Exact(_)),
                    "inexact: n sum {:?}",
                    n.sum_value
                );
            }
        }
    }

    fn restored_column(
        data_type: DataType,
        min: ScalarValue,
        max: ScalarValue,
    ) -> ColumnStatistics {
        assert!(
            df_scalar_to_vortex(&min).is_some(),
            "min {min:?} must convert to a Vortex scalar value"
        );
        assert!(
            df_scalar_to_vortex(&max).is_some(),
            "max {max:?} must convert to a Vortex scalar value"
        );
        let schema = Schema::new(vec![Field::new("c", data_type, true)]);
        let stats = Statistics {
            num_rows: DfPrecision::Exact(2),
            total_byte_size: DfPrecision::Absent,
            column_statistics: vec![ColumnStatistics {
                null_count: DfPrecision::Exact(0),
                min_value: DfPrecision::Exact(min),
                max_value: DfPrecision::Exact(max),
                sum_value: DfPrecision::Absent,
                distinct_count: DfPrecision::Absent,
                byte_size: DfPrecision::Absent,
            }],
        };
        let blob = statistics_to_persisted_blob(&stats, &schema).expect("blob serializes");
        let restored = statistics_from_persisted_blob(&blob, &schema, 2).expect("blob restores");
        restored.column_statistics[0].clone()
    }

    /// The size a scan reports must survive the blob, or the same file answers
    /// one size from its footer and another from the blob written off that very
    /// footer — which is what decides a join's build side (#13829).
    #[test]
    fn per_column_byte_size_survives_the_persisted_blob() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("name", DataType::Utf8, true),
        ]));
        let stats = Statistics {
            num_rows: DfPrecision::Exact(4),
            total_byte_size: DfPrecision::Exact(96),
            column_statistics: vec![
                ColumnStatistics {
                    null_count: DfPrecision::Exact(0),
                    min_value: DfPrecision::Absent,
                    max_value: DfPrecision::Absent,
                    sum_value: DfPrecision::Absent,
                    distinct_count: DfPrecision::Absent,
                    byte_size: DfPrecision::Exact(32),
                },
                ColumnStatistics {
                    null_count: DfPrecision::Exact(1),
                    min_value: DfPrecision::Absent,
                    max_value: DfPrecision::Absent,
                    sum_value: DfPrecision::Absent,
                    distinct_count: DfPrecision::Absent,
                    byte_size: DfPrecision::Exact(64),
                },
            ],
        };

        let blob = statistics_to_persisted_blob(&stats, &schema).expect("blob serializes");
        let restored = statistics_from_persisted_blob(&blob, &schema, 4).expect("blob restores");

        assert_eq!(
            restored.column_statistics[0].byte_size,
            DfPrecision::Exact(32),
            "fixed-width column keeps its byte size"
        );
        assert_eq!(
            restored.column_statistics[1].byte_size,
            DfPrecision::Exact(64),
            "variable-width column keeps its byte size"
        );
        // Summed the way `VortexFormat::infer_stats` sums them, so the two
        // sources agree on the total and not merely on the parts.
        assert_eq!(
            restored.total_byte_size,
            DfPrecision::Exact(96),
            "total is the sum of the per-column sizes"
        );
    }

    /// A blob written before byte sizes were persisted has none, and a total
    /// summed from only the columns that happen to carry one would be wrong
    /// rather than missing. Freshness is decided by
    /// [`blob_carries_per_column_byte_sizes`] rather than by this total, which a
    /// widened table's file can never restore.
    #[test]
    fn a_missing_column_byte_size_leaves_the_total_absent() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("name", DataType::Utf8, true),
        ]));
        let sized = ColumnStatistics {
            null_count: DfPrecision::Exact(0),
            min_value: DfPrecision::Absent,
            max_value: DfPrecision::Absent,
            sum_value: DfPrecision::Absent,
            distinct_count: DfPrecision::Absent,
            byte_size: DfPrecision::Exact(32),
        };
        let unsized_column = ColumnStatistics {
            byte_size: DfPrecision::Absent,
            ..sized.clone()
        };

        // A legacy blob: no column carries a size.
        let legacy = Statistics {
            num_rows: DfPrecision::Exact(4),
            total_byte_size: DfPrecision::Absent,
            column_statistics: vec![unsized_column.clone(), unsized_column.clone()],
        };
        let blob = statistics_to_persisted_blob(&legacy, &schema).expect("blob serializes");
        let restored = statistics_from_persisted_blob(&blob, &schema, 4).expect("blob restores");
        assert_eq!(
            restored.total_byte_size,
            DfPrecision::Absent,
            "a blob with no sizes reports no total"
        );

        // The partial case is the dangerous one: summing 32 here would report a
        // table a third of its real size and skew every join that reads it.
        let partial = Statistics {
            num_rows: DfPrecision::Exact(4),
            total_byte_size: DfPrecision::Absent,
            column_statistics: vec![sized, unsized_column],
        };
        let blob = statistics_to_persisted_blob(&partial, &schema).expect("blob serializes");
        let restored = statistics_from_persisted_blob(&blob, &schema, 4).expect("blob restores");
        assert_eq!(
            restored.total_byte_size,
            DfPrecision::Absent,
            "one column without a size makes the total absent, not a partial sum"
        );
    }

    /// The freshness signal has to separate "written before sizes were persisted"
    /// from "written after, for a file that does not carry every column of the
    /// table" — the second is what a widening schema evolution leaves behind, and
    /// both restore a total of `Absent` (spiceai/spiceai#13829).
    #[test]
    fn one_sized_column_is_enough_to_recognise_a_blob_that_carries_sizes() {
        let sized = ColumnStatistics {
            null_count: DfPrecision::Exact(0),
            min_value: DfPrecision::Absent,
            max_value: DfPrecision::Absent,
            sum_value: DfPrecision::Absent,
            distinct_count: DfPrecision::Absent,
            byte_size: DfPrecision::Exact(32),
        };
        let unsized_column = ColumnStatistics {
            byte_size: DfPrecision::Absent,
            ..sized.clone()
        };
        let statistics = |columns: Vec<ColumnStatistics>| Statistics {
            num_rows: DfPrecision::Exact(4),
            total_byte_size: DfPrecision::Absent,
            column_statistics: columns,
        };

        assert!(
            !blob_carries_per_column_byte_sizes(&statistics(vec![
                unsized_column.clone(),
                unsized_column.clone()
            ])),
            "a blob with no size on any column predates them and must be re-inferred"
        );
        assert!(
            blob_carries_per_column_byte_sizes(&statistics(vec![sized.clone(), unsized_column])),
            "a file missing one of the table's columns still carries sizes for the rest, \
             and its blob must be served rather than re-read on every scan"
        );
        assert!(
            blob_carries_per_column_byte_sizes(&statistics(vec![sized.clone(), sized])),
            "a blob with every column sized carries sizes"
        );
        assert!(
            !blob_carries_per_column_byte_sizes(&statistics(vec![])),
            "a blob with no columns carries no sizes"
        );
    }

    #[test]
    fn utf8_min_max_roundtrip_through_file_statistics() {
        let schema = Arc::new(Schema::new(vec![Field::new("name", DataType::Utf8, false)]));
        let cs = ColumnStatistics {
            null_count: DfPrecision::Exact(0),
            min_value: DfPrecision::Exact(ScalarValue::Utf8(Some("apple".into()))),
            max_value: DfPrecision::Exact(ScalarValue::Utf8(Some("cherry".into()))),
            sum_value: DfPrecision::Absent,
            distinct_count: DfPrecision::Absent,
            byte_size: DfPrecision::Absent,
        };
        let set = column_stats_to_stats_set(&cs);
        // Pre-serialize sanity: StatsSet has Utf8 min/max.
        assert!(
            matches!(
                set.get(Stat::Min),
                VortexPrecision::Exact(_) | VortexPrecision::Inexact(_)
            ),
            "min present in StatsSet"
        );
        assert!(
            matches!(
                set.get(Stat::Max),
                VortexPrecision::Exact(_) | VortexPrecision::Inexact(_)
            ),
            "max present in StatsSet"
        );

        let file_stats = build_file_statistics(&[set], &schema).expect("statistics types convert");
        let bytes = serialize_file_statistics(&file_stats).expect("serialize ok");
        let rt = deserialize_file_statistics(&bytes, &schema).expect("deserialize ok");

        let df = file_statistics_to_df(&rt, &schema, 3);
        let col = &df.column_statistics[0];
        assert_eq!(col.null_count, DfPrecision::Exact(0));
        assert_eq!(
            col.min_value,
            DfPrecision::Exact(ScalarValue::Utf8(Some("apple".into())))
        );
        assert_eq!(
            col.max_value,
            DfPrecision::Exact(ScalarValue::Utf8(Some("cherry".into())))
        );
    }

    /// A float column's bounds leave its NaNs out, so they are used only when the
    /// blob records that the column holds none; a blob written before that was
    /// recorded is stale (spiceai/spiceai#14719).
    #[test]
    fn float_bounds_are_used_only_when_the_blob_records_no_nan() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("k", DataType::Float64, true),
            Field::new("id", DataType::Int64, false),
        ]));
        let float_stats = ColumnStatistics {
            null_count: DfPrecision::Exact(0),
            min_value: DfPrecision::Exact(ScalarValue::Float64(Some(-2.5))),
            max_value: DfPrecision::Exact(ScalarValue::Float64(Some(7.5))),
            sum_value: DfPrecision::Exact(ScalarValue::Float64(Some(5.0))),
            distinct_count: DfPrecision::Absent,
            byte_size: DfPrecision::Absent,
        };
        let int_stats = ColumnStatistics {
            null_count: DfPrecision::Exact(0),
            min_value: DfPrecision::Exact(ScalarValue::Int64(Some(1))),
            max_value: DfPrecision::Exact(ScalarValue::Int64(Some(3))),
            sum_value: DfPrecision::Absent,
            distinct_count: DfPrecision::Absent,
            byte_size: DfPrecision::Absent,
        };
        let blob = |float_set: StatsSet| {
            let file_stats =
                build_file_statistics(&[float_set, column_stats_to_stats_set(&int_stats)], &schema)
                    .expect("statistics types convert");
            serialize_file_statistics(&file_stats).expect("serialize ok")
        };

        let current = blob(column_stats_to_stats_set(&float_stats));
        let restored = restore_persisted_statistics(&current, &schema, 3).expect("blob restores");
        assert!(restored.accounts_for_nan);
        let restored = restored.statistics;
        assert_eq!(
            restored.column_statistics[0].min_value,
            float_stats.min_value
        );
        assert_eq!(
            restored.column_statistics[0].max_value,
            float_stats.max_value
        );
        assert_eq!(
            restored.column_statistics[0].sum_value,
            float_stats.sum_value
        );

        let mut legacy_set = column_stats_to_stats_set(&float_stats);
        legacy_set.clear(Stat::NaNCount);
        let legacy = blob(legacy_set);
        let restored = restore_persisted_statistics(&legacy, &schema, 3).expect("blob restores");
        assert!(!restored.accounts_for_nan);
        let restored = restored.statistics;
        let float_column = &restored.column_statistics[0];
        assert_eq!(float_column.min_value, DfPrecision::Absent);
        assert_eq!(float_column.max_value, DfPrecision::Absent);
        assert_eq!(float_column.sum_value, DfPrecision::Absent);
        assert_eq!(float_column.null_count, DfPrecision::Exact(0));
        // A column that cannot hold a NaN keeps its bounds either way.
        assert_eq!(restored.column_statistics[1].min_value, int_stats.min_value);
        assert_eq!(restored.column_statistics[1].max_value, int_stats.max_value);
    }

    #[test]
    fn serialized_statistics_merge_preserves_cross_write_min_max() {
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, true)]));
        let first_stats = ColumnStatistics {
            null_count: DfPrecision::Exact(1),
            min_value: DfPrecision::Exact(ScalarValue::Int64(Some(10))),
            max_value: DfPrecision::Exact(ScalarValue::Int64(Some(20))),
            sum_value: DfPrecision::Absent,
            distinct_count: DfPrecision::Absent,
            byte_size: DfPrecision::Absent,
        };
        let second_stats = ColumnStatistics {
            null_count: DfPrecision::Exact(2),
            min_value: DfPrecision::Exact(ScalarValue::Int64(Some(1))),
            max_value: DfPrecision::Exact(ScalarValue::Int64(Some(30))),
            sum_value: DfPrecision::Absent,
            distinct_count: DfPrecision::Absent,
            byte_size: DfPrecision::Absent,
        };
        let first_set = column_stats_to_stats_set(&first_stats);
        let second_set = column_stats_to_stats_set(&second_stats);
        let first_file_stats =
            build_file_statistics(&[first_set], &schema).expect("statistics types convert");
        let first_blob = serialize_file_statistics(&first_file_stats).expect("serialize ok");
        let dtypes = vec![
            ARROW_SESSION
                .from_arrow_datatype(schema.field(0).data_type(), Nullability::Nullable)
                .expect("supported type"),
        ];

        let merged_blob = merge_serialized_stats(&first_blob, &[second_set], &dtypes, &schema)
            .expect("statistics should merge");
        let merged_stats =
            deserialize_file_statistics(&merged_blob, &schema).expect("deserialize ok");
        let df = file_statistics_to_df(&merged_stats, &schema, 6);
        let col = &df.column_statistics[0];

        assert_eq!(df.num_rows, DfPrecision::Exact(6));
        assert_eq!(col.null_count, DfPrecision::Exact(3));
        assert_eq!(
            col.min_value,
            DfPrecision::Exact(ScalarValue::Int64(Some(1)))
        );
        assert_eq!(
            col.max_value,
            DfPrecision::Exact(ScalarValue::Int64(Some(30)))
        );
    }

    /// Statistics of rows the record already counts widen its bounds and add
    /// no nulls. A bound the new rows do not state (a column all null in them)
    /// leaves the record's standing, and a bound the record does not state
    /// stays absent: the rows it describes may lie outside the new rows'.
    #[test]
    fn widening_bounds_takes_new_rows_in_and_keeps_every_other_statistic() {
        let schema = Schema::new(vec![
            Field::new("widened", DataType::Int64, true),
            Field::new("all_null_in_new_rows", DataType::Int64, true),
            Field::new("unbounded_in_record", DataType::Int64, true),
        ]);
        let stats = |nulls: usize, bounds: Option<(i64, i64)>| ColumnStatistics {
            null_count: DfPrecision::Exact(nulls),
            min_value: bounds.map_or(DfPrecision::Absent, |(min, _)| {
                DfPrecision::Exact(ScalarValue::Int64(Some(min)))
            }),
            max_value: bounds.map_or(DfPrecision::Absent, |(_, max)| {
                DfPrecision::Exact(ScalarValue::Int64(Some(max)))
            }),
            sum_value: DfPrecision::Absent,
            distinct_count: DfPrecision::Absent,
            byte_size: DfPrecision::Absent,
        };
        let sets = |columns: [ColumnStatistics; 3]| -> Vec<StatsSet> {
            columns.iter().map(column_stats_to_stats_set).collect()
        };
        let record = serialize_file_statistics(
            &build_file_statistics(
                &sets([
                    stats(1, Some((10, 20))),
                    stats(2, Some((10, 20))),
                    stats(3, None),
                ]),
                &schema,
            )
            .expect("statistics types convert"),
        )
        .expect("serialize ok");
        let new_rows = sets([
            stats(4, Some((1, 30))),
            stats(5, None),
            stats(6, Some((1, 30))),
        ]);
        let dtypes: Vec<DType> = schema
            .fields()
            .iter()
            .map(|field| {
                ARROW_SESSION
                    .from_arrow_datatype(field.data_type(), Nullability::Nullable)
                    .expect("supported type")
            })
            .collect();

        let widened = widen_serialized_bounds(&record, &new_rows, &dtypes, &schema)
            .expect("the bounds widen");
        let widened = file_statistics_to_df(
            &deserialize_file_statistics(&widened, &schema).expect("deserialize ok"),
            &schema,
            6,
        );
        let read: Vec<_> = widened
            .column_statistics
            .iter()
            .map(|column| {
                (
                    column.null_count,
                    column.min_value.clone(),
                    column.max_value.clone(),
                )
            })
            .collect();
        let bound = |value: i64| DfPrecision::Exact(ScalarValue::Int64(Some(value)));
        assert_eq!(
            read,
            vec![
                (DfPrecision::Exact(1), bound(1), bound(30)),
                (DfPrecision::Exact(2), bound(10), bound(20)),
                (
                    DfPrecision::Exact(3),
                    DfPrecision::Absent,
                    DfPrecision::Absent
                ),
            ]
        );

        // The whole merge, for the same rows, counts their nulls again.
        let merged = merge_serialized_stats(&record, &new_rows, &dtypes, &schema)
            .expect("the statistics merge");
        let merged = file_statistics_to_df(
            &deserialize_file_statistics(&merged, &schema).expect("deserialize ok"),
            &schema,
            6,
        );
        assert_eq!(
            merged.column_statistics[0].null_count,
            DfPrecision::Exact(5)
        );
    }

    /// A `Decimal128` bound must survive the Vortex round-trip with its
    /// precision, scale, and 128-bit width intact.
    ///
    /// Before this arm existed, `df_scalar_to_vortex` fell through to
    /// `_ => return None` and the min/max never reached the stats blob at all.
    /// Restore must not pick the narrowest width that fits the precision: a
    /// `Decimal128(10, 2)` bound coming back as `Decimal32(10, 2)` is discarded
    /// as a type mismatch.
    #[test]
    fn decimal128_bounds_survive_the_vortex_round_trip() {
        let min = ScalarValue::Decimal128(Some(12_345), 10, 2);
        let max = ScalarValue::Decimal128(Some(67_890), 10, 2);
        let col = restored_column(DataType::Decimal128(10, 2), min.clone(), max.clone());
        assert_eq!(
            col.min_value,
            DfPrecision::Exact(min),
            "a Decimal128(10, 2) column must not come back as a narrower decimal width"
        );
        assert_eq!(col.max_value, DfPrecision::Exact(max));
    }

    #[test]
    fn decimal32_and_decimal64_bounds_keep_their_width() {
        let d32_min = ScalarValue::Decimal32(Some(101), 5, 2);
        let d32_max = ScalarValue::Decimal32(Some(909), 5, 2);
        let col = restored_column(DataType::Decimal32(5, 2), d32_min.clone(), d32_max.clone());
        assert_eq!(col.min_value, DfPrecision::Exact(d32_min));
        assert_eq!(col.max_value, DfPrecision::Exact(d32_max));

        let d64_min = ScalarValue::Decimal64(Some(101), 10, 2);
        let d64_max = ScalarValue::Decimal64(Some(909), 10, 2);
        let col = restored_column(DataType::Decimal64(10, 2), d64_min.clone(), d64_max.clone());
        assert_eq!(col.min_value, DfPrecision::Exact(d64_min));
        assert_eq!(col.max_value, DfPrecision::Exact(d64_max));
    }

    #[test]
    fn decimal256_bounds_survive_the_vortex_round_trip() {
        let min = ScalarValue::Decimal256(Some(i256::from_i128(101)), 40, 2);
        let max = ScalarValue::Decimal256(Some(i256::from_i128(909)), 40, 2);
        let col = restored_column(DataType::Decimal256(40, 2), min.clone(), max.clone());
        assert_eq!(col.min_value, DfPrecision::Exact(min));
        assert_eq!(col.max_value, DfPrecision::Exact(max));
    }

    /// A bound computed at scale 2 and persisted against a scale-4 schema must
    /// be rewritten so 123.45 stays 123.45, not 1.2345.
    #[test]
    fn persisting_decimal_bounds_against_a_wider_scale_rescales() {
        let schema = Schema::new(vec![Field::new("c", DataType::Decimal128(14, 4), true)]);
        let stats = Statistics {
            num_rows: DfPrecision::Exact(2),
            total_byte_size: DfPrecision::Absent,
            column_statistics: vec![ColumnStatistics {
                null_count: DfPrecision::Exact(0),
                min_value: DfPrecision::Exact(ScalarValue::Decimal128(Some(12_345), 10, 2)),
                max_value: DfPrecision::Exact(ScalarValue::Decimal128(Some(67_890), 10, 2)),
                sum_value: DfPrecision::Absent,
                distinct_count: DfPrecision::Absent,
                byte_size: DfPrecision::Absent,
            }],
        };
        let blob = statistics_to_persisted_blob(&stats, &schema).expect("blob serializes");
        let restored = statistics_from_persisted_blob(&blob, &schema, 2).expect("blob restores");
        assert_eq!(
            restored.column_statistics[0].min_value,
            DfPrecision::Exact(ScalarValue::Decimal128(Some(1_234_500), 14, 4)),
            "123.45 at scale 2 must become 123.4500 at scale 4"
        );
        assert_eq!(
            restored.column_statistics[0].max_value,
            DfPrecision::Exact(ScalarValue::Decimal128(Some(6_789_000), 14, 4))
        );
    }

    #[test]
    fn a_decimal_sum_wider_than_decimal128_restores_as_decimal256() {
        let scalar = Scalar::decimal(
            DecimalValue::I128(90),
            DecimalDType::new(48, 2),
            Nullability::Nullable,
        );
        assert_eq!(
            scalar_to_df(&scalar),
            Some(ScalarValue::Decimal256(Some(i256::from_i128(90)), 48, 2)),
            "Vortex SUM precision 48 is not a valid Decimal128"
        );
    }

    /// A `Binary` bound must survive the round-trip byte-for-byte, tagged with
    /// the column's offset width. Vortex has a single binary dtype; restore
    /// copies the tag from the Arrow schema.
    #[test]
    fn binary_bounds_survive_the_vortex_round_trip() {
        let bytes = vec![0xDE_u8, 0xAD, 0xBE, 0xEF];
        // Vortex has no FixedSizeBinary column dtype, so it cannot live in a
        // stats blob schema — but the write-path min is still converted.
        assert!(
            df_scalar_to_vortex(&ScalarValue::FixedSizeBinary(4, Some(bytes.clone()))).is_some(),
            "FixedSizeBinary min must convert even though Cayenne rejects the column type"
        );
        for (data_type, min, max) in [
            (
                DataType::Binary,
                ScalarValue::Binary(Some(bytes.clone())),
                ScalarValue::Binary(Some(bytes.clone())),
            ),
            (
                DataType::LargeBinary,
                ScalarValue::LargeBinary(Some(bytes.clone())),
                ScalarValue::LargeBinary(Some(bytes.clone())),
            ),
            (
                DataType::BinaryView,
                ScalarValue::BinaryView(Some(bytes.clone())),
                ScalarValue::BinaryView(Some(bytes)),
            ),
        ] {
            let col = restored_column(data_type, min.clone(), max.clone());
            assert_eq!(col.min_value, DfPrecision::Exact(min));
            assert_eq!(col.max_value, DfPrecision::Exact(max));
        }
    }

    #[test]
    fn utf8view_bounds_come_back_tagged_utf8view() {
        let min = ScalarValue::Utf8View(Some("apple".into()));
        let max = ScalarValue::Utf8View(Some("cherry".into()));
        let col = restored_column(DataType::Utf8View, min.clone(), max.clone());
        assert_eq!(col.min_value, DfPrecision::Exact(min));
        assert_eq!(col.max_value, DfPrecision::Exact(max));
    }

    #[test]
    fn time32_and_time64_bounds_survive_the_vortex_round_trip() {
        let cases = [
            (
                DataType::Time32(TimeUnit::Second),
                ScalarValue::Time32Second(Some(1)),
                ScalarValue::Time32Second(Some(9)),
            ),
            (
                DataType::Time32(TimeUnit::Millisecond),
                ScalarValue::Time32Millisecond(Some(1)),
                ScalarValue::Time32Millisecond(Some(9)),
            ),
            (
                DataType::Time64(TimeUnit::Microsecond),
                ScalarValue::Time64Microsecond(Some(1)),
                ScalarValue::Time64Microsecond(Some(9)),
            ),
            (
                DataType::Time64(TimeUnit::Nanosecond),
                ScalarValue::Time64Nanosecond(Some(1)),
                ScalarValue::Time64Nanosecond(Some(9)),
            ),
        ];
        for (data_type, min, max) in cases {
            let col = restored_column(data_type, min.clone(), max.clone());
            assert_eq!(col.min_value, DfPrecision::Exact(min), "time min");
            assert_eq!(col.max_value, DfPrecision::Exact(max), "time max");
        }
    }

    #[test]
    fn dictionary_utf8_bounds_unwrap_and_restore_as_dictionary() {
        let min = ScalarValue::Dictionary(
            Box::new(DataType::Int32),
            Box::new(ScalarValue::Utf8(Some("aa".into()))),
        );
        let max = ScalarValue::Dictionary(
            Box::new(DataType::Int32),
            Box::new(ScalarValue::Utf8(Some("zz".into()))),
        );
        let col = restored_column(
            DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8)),
            min.clone(),
            max.clone(),
        );
        assert_eq!(col.min_value, DfPrecision::Exact(min));
        assert_eq!(col.max_value, DfPrecision::Exact(max));
    }

    /// The write path produces `Decimal128` mins via `compute_column_stats`;
    /// those must persist, not only hand-built `ScalarValue`s.
    #[test]
    fn decimal128_array_min_survives_the_blob() {
        use crate::provider::column_stats::ColumnStatsAccumulator;
        use arrow::array::Decimal128Array;

        let col = Decimal128Array::from(vec![Some(12_345), Some(67_890)])
            .with_precision_and_scale(10, 2)
            .expect("decimal array");
        let cs = ColumnStatsAccumulator::compute_column_stats(&col);
        let schema = Schema::new(vec![Field::new(
            "amount",
            DataType::Decimal128(10, 2),
            true,
        )]);
        let stats = Statistics {
            num_rows: DfPrecision::Exact(2),
            total_byte_size: DfPrecision::Absent,
            column_statistics: vec![cs],
        };
        let blob = statistics_to_persisted_blob(&stats, &schema).expect("blob serializes");
        let restored = statistics_from_persisted_blob(&blob, &schema, 2).expect("blob restores");
        assert_eq!(
            restored.column_statistics[0].min_value,
            DfPrecision::Exact(ScalarValue::Decimal128(Some(12_345), 10, 2))
        );
        assert_eq!(
            restored.column_statistics[0].max_value,
            DfPrecision::Exact(ScalarValue::Decimal128(Some(67_890), 10, 2))
        );
    }

    /// The write path produces `Time32` mins via `compute_column_stats`; those
    /// must persist, not only hand-built `ScalarValue`s.
    #[test]
    fn time32_array_min_survives_the_blob() {
        use crate::provider::column_stats::ColumnStatsAccumulator;
        use arrow::array::Time32SecondArray;

        let col = Time32SecondArray::from(vec![Some(1), Some(9)]);
        let cs = ColumnStatsAccumulator::compute_column_stats(&col);
        let schema = Schema::new(vec![Field::new(
            "t",
            DataType::Time32(TimeUnit::Second),
            true,
        )]);
        let stats = Statistics {
            num_rows: DfPrecision::Exact(2),
            total_byte_size: DfPrecision::Absent,
            column_statistics: vec![cs],
        };
        let blob = statistics_to_persisted_blob(&stats, &schema).expect("blob serializes");
        let restored = statistics_from_persisted_blob(&blob, &schema, 2).expect("blob restores");
        assert_eq!(
            restored.column_statistics[0].min_value,
            DfPrecision::Exact(ScalarValue::Time32Second(Some(1)))
        );
        assert_eq!(
            restored.column_statistics[0].max_value,
            DfPrecision::Exact(ScalarValue::Time32Second(Some(9)))
        );
    }

    /// A live scale widening infers footer stats at the new scale, then this
    /// helper used to persist them against the frozen open-time schema. Vortex
    /// stores unscaled integers; restoring that blob at scale 2 turned
    /// 123.4500 (unscaled `1_234_500`) into 12345.00. Drop the sum rather than
    /// let `SUM`/`AVG` fold the mis-scaled value.
    #[test]
    fn decimal_sum_is_dropped_when_persisted_against_a_narrower_scale() {
        let live = Schema::new(vec![Field::new(
            "amount",
            DataType::Decimal128(14, 4),
            true,
        )]);
        let frozen = Schema::new(vec![Field::new(
            "amount",
            DataType::Decimal128(10, 2),
            true,
        )]);
        let stats = Statistics {
            num_rows: DfPrecision::Exact(1),
            total_byte_size: DfPrecision::Absent,
            column_statistics: vec![ColumnStatistics {
                null_count: DfPrecision::Exact(0),
                min_value: DfPrecision::Exact(ScalarValue::Decimal128(Some(1_234_500), 14, 4)),
                max_value: DfPrecision::Exact(ScalarValue::Decimal128(Some(1_234_500), 14, 4)),
                sum_value: DfPrecision::Exact(ScalarValue::Decimal128(Some(1_234_500), 14, 4)),
                distinct_count: DfPrecision::Absent,
                byte_size: DfPrecision::Absent,
            }],
        };
        let blob = statistics_to_persisted_blob(&stats, &frozen).expect("blob serializes");
        let restored = statistics_from_persisted_blob(&blob, &frozen, 1).expect("blob restores");
        assert_eq!(
            restored.column_statistics[0].sum_value,
            DfPrecision::Absent,
            "a scale-4 sum persisted against a scale-2 schema must not restore as 12345.00"
        );
        assert_ne!(
            restored.column_statistics[0].sum_value,
            DfPrecision::Exact(ScalarValue::Decimal128(Some(1_234_500), 10, 2)),
            "the unscaled integer 1234500 at scale 2 is 12345.00, not 123.45"
        );

        let matched = statistics_to_persisted_blob(&stats, &live).expect("live blob serializes");
        let live_restored =
            statistics_from_persisted_blob(&matched, &live, 1).expect("live blob restores");
        assert!(
            matches!(
                &live_restored.column_statistics[0].sum_value,
                DfPrecision::Exact(ScalarValue::Decimal128(Some(1_234_500), _, 4))
            ),
            "the unscaled sum must survive at scale 4 when persist and restore use the live schema, got {:?}",
            live_restored.column_statistics[0].sum_value
        );
    }

    #[test]
    fn sum_roundtrips_through_file_statistics() {
        let schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Int64, true)]));
        let cs = ColumnStatistics {
            null_count: DfPrecision::Exact(0),
            min_value: DfPrecision::Exact(ScalarValue::Int64(Some(1))),
            max_value: DfPrecision::Exact(ScalarValue::Int64(Some(3))),
            sum_value: DfPrecision::Exact(ScalarValue::Int64(Some(6))),
            distinct_count: DfPrecision::Absent,
            byte_size: DfPrecision::Absent,
        };
        let set = column_stats_to_stats_set(&cs);
        assert!(
            matches!(set.get(Stat::Sum), VortexPrecision::Exact(_)),
            "sum present in StatsSet"
        );

        let file_stats = build_file_statistics(&[set], &schema).expect("statistics types convert");
        let bytes = serialize_file_statistics(&file_stats).expect("serialize ok");
        let rt = deserialize_file_statistics(&bytes, &schema).expect("deserialize ok");

        let df = file_statistics_to_df(&rt, &schema, 3);
        assert_eq!(
            df.column_statistics[0].sum_value,
            DfPrecision::Exact(ScalarValue::Int64(Some(6))),
            "exact sum must survive the metastore blob roundtrip"
        );
    }

    #[test]
    fn serialized_statistics_merge_adds_sum_across_writes() {
        let schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Int64, true)]));
        let mk_sum = |sum: i64| ColumnStatistics {
            null_count: DfPrecision::Exact(0),
            min_value: DfPrecision::Absent,
            max_value: DfPrecision::Absent,
            sum_value: DfPrecision::Exact(ScalarValue::Int64(Some(sum))),
            distinct_count: DfPrecision::Absent,
            byte_size: DfPrecision::Absent,
        };
        let first_set = column_stats_to_stats_set(&mk_sum(60));
        let second_set = column_stats_to_stats_set(&mk_sum(30));
        let first_blob = serialize_file_statistics(
            &build_file_statistics(&[first_set], &schema).expect("statistics types convert"),
        )
        .expect("serialize ok");
        let dtypes = vec![
            ARROW_SESSION
                .from_arrow_datatype(schema.field(0).data_type(), Nullability::Nullable)
                .expect("supported type"),
        ];

        let merged_blob = merge_serialized_stats(&first_blob, &[second_set], &dtypes, &schema)
            .expect("statistics should merge");
        let merged = deserialize_file_statistics(&merged_blob, &schema).expect("deserialize ok");

        let df = file_statistics_to_df(&merged, &schema, 9);
        assert_eq!(
            df.column_statistics[0].sum_value,
            DfPrecision::Exact(ScalarValue::Int64(Some(90))),
            "sums must add additively across writes/files (Vortex merge_sum)"
        );
    }
}
