/*
Copyright 2024-2025 The Spice.ai OSS Authors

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

use std::sync::Arc;

use crate::oracle::FailedToConvertBigDecimalToI128Snafu;
use crate::oracle::FailedToConvertNaiveDateTimeToNanosSnafu;
use crate::oracle::FailedToParseBigDecimalSnafu;
use arrow::array::BinaryBuilder;
use arrow::array::Date32Builder;
use arrow::array::Int64Builder;
use arrow::array::LargeBinaryBuilder;
use arrow::array::TimestampNanosecondBuilder;
use arrow::array::TimestampSecondBuilder;
use arrow::datatypes::Date32Type;
use arrow::datatypes::TimeUnit;
use arrow::{
    array::{
        ArrayBuilder, ArrayRef, BooleanBuilder, Decimal128Builder, Float32Builder, Float64Builder,
        LargeStringBuilder, RecordBatch, RecordBatchOptions, StringBuilder, make_builder,
    },
    datatypes::{DataType, SchemaRef},
};
use bigdecimal::BigDecimal;
use chrono::FixedOffset;
use oracle::Row;
use oracle::sql_type::OracleType;
use snafu::OptionExt;
use snafu::ResultExt;

/// Oracle Built-in Data Types
/// `<https://docs.oracle.com/en/database/oracle/oracle-database/19/sqlrf/Data-Types.html#GUID-7B72E154-677A-4342-A1EA-C74C1EA928E6>`
pub(crate) fn map_oracle_type_to_arrow_type(
    data_type: &str,
    precision: Option<u8>,
    scale: Option<i8>,
) -> Option<arrow::datatypes::DataType> {
    let data_type = data_type.trim().to_uppercase();

    // Example: TIMESTAMP(6) WITH TIME ZONE
    if data_type.starts_with("TIMESTAMP") {
        let precision = scale.unwrap_or(6);
        let time_unit = match precision {
            0 => TimeUnit::Second,
            _ => TimeUnit::Nanosecond,
        };
        let tz =
            if data_type.contains("WITH TIME ZONE") || data_type.contains("WITH LOCAL TIME ZONE") {
                Some(Arc::<str>::from("UTC"))
            } else {
                None
            };
        return Some(DataType::Timestamp(time_unit, tz));
    }

    match data_type.as_str() {
        // Oracle types below max size is 32767 bytes
        "ROWID" | "CHAR" | "NCHAR" | "VARCHAR2" | "NVARCHAR2" | "LONG" => Some(DataType::Utf8),
        "CLOB" | "NCLOB" => Some(DataType::LargeUtf8),
        "NUMBER" => {
            // "The absence of precision and scale designators specifies the maximum range and precision for an Oracle number"
            let p = precision.unwrap_or(38); // Oracle-defined max precision
            let s = scale.unwrap_or(20); // Spice-default scale when not specified

            // Integer types in Oracle are represented as NUMBER with 0 scale.
            // Prefer Int64 over Decimal128 for integer types as it is much more efficient (including accelerators).
            if s == 0 && p <= 18 {
                return Some(DataType::Int64);
            }

            Some(DataType::Decimal128(p, s))
        }
        // Oracle's DATE stores century, year, month, day, hour, minute and second, so it is a
        // datetime with 1-second resolution rather than a date-only type. Mapping it to Date32
        // would make the time-of-day unrepresentable and silently truncate every value to
        // midnight, so it shares the mapping used for TIMESTAMP(0).
        "DATE" => Some(DataType::Timestamp(TimeUnit::Second, None)),
        "BINARY_FLOAT" => Some(DataType::Float32),
        // A subtype of the NUMBER data type having precision p. A FLOAT value is represented internally as NUMBER.
        // The precision p can range from 1 to 126 binary digits.
        "FLOAT" => {
            // If <=24: Float32, >24: Float64
            match precision {
                Some(p) if p <= 24 => Some(DataType::Float32),
                _ => Some(DataType::Float64),
            }
        }
        "BINARY_DOUBLE" => Some(DataType::Float64),
        "BOOLEAN" => Some(DataType::Boolean),
        // Up to 2 GB
        "RAW" | "LONG RAW" => Some(DataType::Binary),

        // Up to 4 GB
        "BLOB" => Some(DataType::LargeBinary),

        // INTERVAL YEAR and INTERVAL DAY are not currently supported
        _ => None,
    }
}

macro_rules! handle_primitive_type {
    ($builder:expr, $col:expr, $type:expr, $builder_ty:ty, $value_ty:ty, $row:expr, $index:expr, $convert:expr) => {
        let Some(builder) = $builder.as_any_mut().downcast_mut::<$builder_ty>() else {
            return super::FailedToDowncastBuilderSnafu {
                native_type: format!("{:?}", $type),
                column: $col.to_string(),
            }
            .fail();
        };

        let v = match $row.get::<usize, Option<$value_ty>>($index) {
            Ok(val) => val,
            Err(e) => {
                return Err(super::Error::FailedToRetrieveValue {
                    native_type: format!("{:?}", $type),
                    column: $col.to_string(),
                    source: e.into(),
                });
            }
        };

        match v {
            Some(v) => builder.append_value($convert(v)?),
            None => builder.append_null(),
        }
    };
}
pub(crate) fn rows_to_arrow(rows: &[Row], schema: &SchemaRef) -> super::Result<RecordBatch> {
    let mut arrow_columns_builders = vec![];
    for field in schema.fields() {
        let builder = make_builder(field.data_type(), rows.len());
        arrow_columns_builders.push(builder);
    }

    for row in rows {
        for (idx, field) in schema.fields.iter().enumerate() {
            let builder = &mut arrow_columns_builders[idx];

            let Some(col) = row.column_info().get(idx) else {
                return Err(super::Error::NoColumnForIndex { index: idx });
            };
            let native_type = col.oracle_type();

            match (field.data_type(), col.oracle_type()) {
                (DataType::Utf8, _) => {
                    handle_primitive_type!(
                        builder,
                        col,
                        native_type,
                        StringBuilder,
                        String,
                        row,
                        idx,
                        Result::Ok
                    );
                }
                (DataType::LargeUtf8, _) => {
                    handle_primitive_type!(
                        builder,
                        col,
                        native_type,
                        LargeStringBuilder,
                        String,
                        row,
                        idx,
                        Result::Ok
                    );
                }
                (DataType::Decimal128(_precision, scale), _) => {
                    handle_primitive_type!(
                        builder,
                        col,
                        native_type,
                        Decimal128Builder,
                        String,
                        row,
                        idx,
                        |v: String| {
                            let decimal = v
                                .parse::<BigDecimal>()
                                .context(FailedToParseBigDecimalSnafu { value: v.clone() })?;

                            big_decimal_to_i128(&decimal, *scale).context(
                                FailedToConvertBigDecimalToI128Snafu {
                                    big_decimal: decimal.clone(),
                                },
                            )
                        }
                    );
                }
                (DataType::Float32, _) => {
                    handle_primitive_type!(
                        builder,
                        native_type,
                        col,
                        Float32Builder,
                        f32,
                        row,
                        idx,
                        Result::Ok
                    );
                }
                (DataType::Float64, _) => {
                    handle_primitive_type!(
                        builder,
                        native_type,
                        col,
                        Float64Builder,
                        f64,
                        row,
                        idx,
                        Result::Ok
                    );
                }
                (DataType::Int64, _) => {
                    handle_primitive_type!(
                        builder,
                        native_type,
                        col,
                        Int64Builder,
                        i64,
                        row,
                        idx,
                        Result::Ok
                    );
                }
                (DataType::Boolean, _) => {
                    handle_primitive_type!(
                        builder,
                        native_type,
                        col,
                        BooleanBuilder,
                        bool,
                        row,
                        idx,
                        Result::Ok
                    );
                }
                (DataType::Date32, _) => {
                    handle_primitive_type!(
                        builder,
                        native_type,
                        col,
                        Date32Builder,
                        chrono::NaiveDate,
                        row,
                        idx,
                        |v: chrono::NaiveDate| {
                            Ok::<_, super::Error>(Date32Type::from_naive_date(v))
                        }
                    );
                }
                // If TIMESTAMP WITH LOCAL TIME ZONE or TIMESTAMP WITHOUT TIME ZONE (seconds precision)
                (DataType::Timestamp(TimeUnit::Second, _), OracleType::TimestampLTZ(_))
                | (DataType::Timestamp(TimeUnit::Second, None), _) => {
                    handle_primitive_type!(
                        builder,
                        field,
                        col,
                        TimestampSecondBuilder,
                        chrono::NaiveDateTime,
                        row,
                        idx,
                        |v: chrono::NaiveDateTime| {
                            // Assumes input is in session/local time and should be interpreted as UTC
                            let t = v.and_utc().timestamp();
                            Ok::<_, super::Error>(t)
                        }
                    );
                }
                // TIMESTAMP WITH TIME ZONE (seconds precision)
                (DataType::Timestamp(TimeUnit::Second, Some(_)), _) => {
                    handle_primitive_type!(
                        builder,
                        field,
                        col,
                        TimestampSecondBuilder,
                        chrono::DateTime<FixedOffset>,
                        row,
                        idx,
                        |v: chrono::DateTime<FixedOffset>| {
                            // Normalize to UTC before converting to epoch seconds
                            let utc_value = v.with_timezone(&chrono::Utc);
                            Ok::<_, super::Error>(utc_value.timestamp())
                        }
                    );
                }
                // If TIMESTAMP WITH LOCAL TIME ZONE or TIMESTAMP WITHOUT TIME ZONE (nanoseconds precision)
                (DataType::Timestamp(TimeUnit::Nanosecond, _), OracleType::TimestampLTZ(_))
                | (DataType::Timestamp(TimeUnit::Nanosecond, None), _) => {
                    handle_primitive_type!(
                        builder,
                        field,
                        col,
                        TimestampNanosecondBuilder,
                        chrono::NaiveDateTime,
                        row,
                        idx,
                        |v: chrono::NaiveDateTime| {
                            // Assumes input is in session/local time and should be interpreted as UTC
                            v.and_utc()
                                .timestamp_nanos_opt()
                                .context(FailedToConvertNaiveDateTimeToNanosSnafu { v })
                        }
                    );
                }
                // TIMESTAMP WITH TIME ZONE (nanoseconds precision)
                (DataType::Timestamp(TimeUnit::Nanosecond, Some(_)), _) => {
                    handle_primitive_type!(
                        builder,
                        field,
                        col,
                        TimestampNanosecondBuilder,
                        chrono::DateTime<FixedOffset>,
                        row,
                        idx,
                        fixed_offset_to_nanos
                    );
                }
                (DataType::Binary, _) => {
                    handle_primitive_type!(
                        builder,
                        native_type,
                        col,
                        BinaryBuilder,
                        Vec<u8>,
                        row,
                        idx,
                        Result::Ok
                    );
                }
                (DataType::LargeBinary, _) => {
                    handle_primitive_type!(
                        builder,
                        native_type,
                        col,
                        LargeBinaryBuilder,
                        Vec<u8>,
                        row,
                        idx,
                        Result::Ok
                    );
                }
                _ => {
                    return super::UnsupportedTypeSnafu {
                        data_type: format!("{native_type:?}"),
                        column: col.to_string(),
                    }
                    .fail();
                }
            }
        }
    }

    let columns = arrow_columns_builders
        .iter_mut()
        .map(arrow::array::ArrayBuilder::finish)
        .collect::<Vec<ArrayRef>>();

    let options = &RecordBatchOptions::new().with_row_count(Some(rows.len()));
    RecordBatch::try_new_with_options(Arc::clone(schema), columns, options)
        .map_err(|err| super::Error::FailedToBuildRecordBatch { source: err })
}

/// The unscaled value of `decimal` at `scale`, or `None` when it does not fit in an `i128`.
///
/// The power of ten is applied to the digits, never through a float: `f32` holds powers of ten
/// exactly only up to 10^10, and Oracle's scales run from -84 to 127. Digits beyond `scale` round
/// half away from zero, as Oracle's `CAST(x AS NUMBER(p, s))` does. Only a `NUMBER` declared
/// without a scale can have them.
fn big_decimal_to_i128(decimal: &BigDecimal, scale: i8) -> Option<i128> {
    use bigdecimal::{RoundingMode, ToPrimitive};

    let (unscaled, _) = decimal
        .with_scale_round(i64::from(scale), RoundingMode::HalfUp)
        .into_bigint_and_exponent();
    unscaled.to_i128()
}

/// Convert an Oracle `TIMESTAMP WITH TIME ZONE` value to nanoseconds since epoch (UTC).
/// Returns an error if the value is outside the i64 nanosecond range (~1677-2262).
/// Previously used `unwrap_or_default()` which silently converted out-of-range
/// timestamps to epoch 0 (1970-01-01 UTC), corrupting query results.
fn fixed_offset_to_nanos(v: chrono::DateTime<FixedOffset>) -> super::Result<i64> {
    let utc_value = v.with_timezone(&chrono::Utc);
    utc_value
        .timestamp_nanos_opt()
        .context(FailedToConvertNaiveDateTimeToNanosSnafu {
            v: utc_value.naive_utc(),
        })
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::datatypes::{DataType, TimeUnit};

    #[test]
    fn test_common_oracle_types_mappings() {
        // Test a typical Oracle table schema
        let columns_and_expected = vec![
            (("ID", "NUMBER", Some(10), Some(0)), DataType::Int64),
            (("NAME", "VARCHAR2", None, None), DataType::Utf8),
            (
                ("SALARY", "NUMBER", Some(10), Some(2)),
                DataType::Decimal128(10, 2),
            ),
            (
                ("HIRE_DATE", "DATE", None, None),
                DataType::Timestamp(TimeUnit::Second, None),
            ),
            (
                ("CREATED_AT", "TIMESTAMP", None, Some(6)),
                DataType::Timestamp(TimeUnit::Nanosecond, None),
            ),
            (
                ("PROFILE_PICTURE", "BLOB", None, None),
                DataType::LargeBinary,
            ),
            // Decimal edge cases
            (
                ("BIG_DECIMAL", "NUMBER", Some(38), Some(10)),
                DataType::Decimal128(38, 10),
            ),
            (
                ("DEFAULT_DECIMAL", "NUMBER", None, None),
                DataType::Decimal128(38, 20),
            ),
            // Float
            (("FLOAT32", "FLOAT", Some(10), None), DataType::Float32),
            (("FLOAT64", "FLOAT", Some(30), None), DataType::Float64),
            (
                ("BINARY_FLOAT", "BINARY_FLOAT", None, None),
                DataType::Float32,
            ),
            (
                ("BINARY_DOUBLE", "BINARY_DOUBLE", None, None),
                DataType::Float64,
            ),
            // Timestamp with and without time zone
            (
                ("TS_NANO", "TIMESTAMP(9)", None, Some(9)),
                DataType::Timestamp(TimeUnit::Nanosecond, None),
            ),
            (
                ("TS_SEC", "TIMESTAMP(0)", None, Some(0)),
                DataType::Timestamp(TimeUnit::Second, None),
            ),
            (
                ("TS_TZ", "TIMESTAMP(6) WITH TIME ZONE", None, Some(6)),
                DataType::Timestamp(TimeUnit::Nanosecond, Some(Arc::<str>::from("UTC"))),
            ),
            (
                (
                    "TS_LOCAL_TZ",
                    "TIMESTAMP(3) WITH LOCAL TIME ZONE",
                    None,
                    Some(3),
                ),
                DataType::Timestamp(TimeUnit::Nanosecond, Some(Arc::<str>::from("UTC"))),
            ),
        ];

        for ((name, oracle_type, precision, scale), expected) in columns_and_expected {
            let result = map_oracle_type_to_arrow_type(oracle_type, precision, scale);
            assert_eq!(
                result,
                Some(expected.clone()),
                "Failed mapping for column {name}: {oracle_type} -> {expected:?}",
            );
        }
    }

    /// Regression test for #12096.
    ///
    /// Oracle's `DATE` carries hour, minute and second, so it must not map to a date-only Arrow
    /// type: `Date32` cannot represent the time-of-day and the `Date32` read path fetches the
    /// column as `chrono::NaiveDate`, which drops it. A truncated `DATE` silently corrupts query
    /// results and stalls `refresh_mode: append` (every row of a day collapses onto that day's
    /// midnight, so `value > max_seen` is never true again for the rest of the day).
    #[test]
    fn oracle_date_maps_to_a_type_that_can_hold_the_time_of_day() {
        let mapped =
            map_oracle_type_to_arrow_type("DATE", None, None).expect("DATE should be supported");

        assert_eq!(
            mapped,
            DataType::Timestamp(TimeUnit::Second, None),
            "Oracle DATE has 1-second resolution, so it should map to Timestamp(Second, None)"
        );

        assert!(
            !matches!(mapped, DataType::Date32 | DataType::Date64),
            "Oracle DATE must not map to a date-only Arrow type: {mapped} discards the time-of-day"
        );
    }

    /// Expected values are the decimal digits themselves, shifted by the scale.
    #[test]
    fn decimals_keep_every_digit_at_every_scale() {
        for scale in -20_i8..=38 {
            // 10^20 at scale -20 is 1, and 10^-38 at scale 38 is 1.
            let one_unit = format!("1E{}", -i32::from(scale));
            for (text, expected) in [(one_unit.clone(), 1), (format!("-{one_unit}"), -1)] {
                let decimal = text.parse::<BigDecimal>().expect("a decimal");
                assert_eq!(
                    big_decimal_to_i128(&decimal, scale),
                    Some(expected),
                    "{text} at scale {scale}"
                );
            }
        }

        for (text, scale, expected) in [
            ("0", 20, Some(0)),
            ("1", 11, Some(100_000_000_000)),
            ("1", 20, Some(100_000_000_000_000_000_000)),
            ("-123.45", 20, Some(-12_345_000_000_000_000_000_000)),
            (
                "123456789012345678",
                20,
                Some(12_345_678_901_234_567_800_000_000_000_000_000_000),
            ),
            ("12300", -2, Some(123)),
            // Digits past the scale round half away from zero.
            ("0.000000000000000000005", 20, Some(1)),
            ("-0.000000000000000000005", 20, Some(-1)),
            ("0.0000000000000000000049", 20, Some(0)),
            // 10^19 at scale 20 needs 39 digits and is over `i128::MAX`.
            ("10000000000000000000", 20, None),
        ] {
            let decimal = text.parse::<BigDecimal>().expect("a decimal");
            assert_eq!(
                big_decimal_to_i128(&decimal, scale),
                expected,
                "{text} at scale {scale}"
            );
        }
    }

    #[test]
    fn test_fixed_offset_to_nanos_in_range() {
        use chrono::TimeZone;

        let offset = FixedOffset::east_opt(3600).expect("valid offset");
        let v = offset
            .with_ymd_and_hms(2020, 1, 1, 12, 34, 56)
            .single()
            .expect("valid datetime");
        let nanos = fixed_offset_to_nanos(v).expect("in-range timestamp should convert");
        assert_eq!(
            nanos,
            v.with_timezone(&chrono::Utc)
                .timestamp_nanos_opt()
                .expect("chrono nanos")
        );
    }

    #[test]
    fn test_fixed_offset_to_nanos_overflow_errors_not_silent() {
        use chrono::TimeZone;

        // Year 2300 overflows i64 nanoseconds. Previously `unwrap_or_default()`
        // silently returned 0 (epoch 1970-01-01), corrupting query results for
        // Oracle `TIMESTAMP WITH TIME ZONE` values outside ~1677-2262.
        let offset = FixedOffset::east_opt(3600).expect("valid offset");
        let v = offset
            .with_ymd_and_hms(2300, 6, 15, 12, 0, 0)
            .single()
            .expect("valid datetime");

        let result = fixed_offset_to_nanos(v);

        match result {
            Err(super::super::Error::FailedToConvertNaiveDateTimeToNanos { v: offending }) => {
                assert_eq!(
                    offending.date().format("%Y").to_string(),
                    "2300",
                    "error should carry the offending value"
                );
            }
            Err(other) => panic!("expected FailedToConvertNaiveDateTimeToNanos, got {other:?}"),
            Ok(nanos) => panic!(
                "expected error for year-2300 TIMESTAMP WITH TIME ZONE, but got \
                 nanos={nanos} (this indicates the bug has regressed — \
                 out-of-range timestamps are silently converting to epoch 0)"
            ),
        }
    }
}
