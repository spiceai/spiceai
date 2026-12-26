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

use chrono::{DateTime, NaiveDate, NaiveDateTime, NaiveTime};
use datafusion_table_providers::sql::arrow_sql_gen::arrow::map_data_type_to_array_builder;
use snafu::OptionExt;
use tiberius::{ColumnType, Row, numeric::Numeric, xml::XmlData};
use uuid::Uuid;

use arrow::{
    array::{
        ArrayBuilder, ArrayRef, BinaryBuilder, BooleanBuilder, Date32Builder, Decimal128Builder,
        Float32Builder, Float64Builder, Int16Builder, Int32Builder, Int64Builder, NullBuilder,
        RecordBatch, RecordBatchOptions, StringBuilder, Time64NanosecondBuilder,
        TimestampMillisecondBuilder, TimestampNanosecondBuilder, UInt8Builder,
    },
    datatypes::{DataType, Date32Type, SchemaRef, TimeUnit},
};

use chrono::Timelike;

use super::SourceColumns;

macro_rules! handle_primitive_type {
    ($builder:expr, $type:expr, $builder_ty:ty, $value_ty:ty, $row:expr, $index:expr) => {{
        let Some(builder) = $builder.as_any_mut().downcast_mut::<$builder_ty>() else {
            return super::FailedToDowncastBuilderSnafu {
                mssql_type: format!("{:?}", $type),
            }
            .fail();
        };
        let v = $row.get::<$value_ty, usize>($index);
        match v {
            Some(v) => builder.append_value(v),
            None => builder.append_null(),
        }
    }};
}
/// `columns` holds the SQL Server types `schema` does not keep.
pub(crate) fn rows_to_arrow(
    rows: &[Row],
    schema: &SchemaRef,
    columns: &SourceColumns,
) -> super::Result<RecordBatch> {
    let mut arrow_columns_builders: Vec<Box<dyn ArrayBuilder>> = Vec::new();
    let mut utf8_char: Vec<bool> = Vec::new();
    let mut mssql_types: Vec<ColumnType> = Vec::new();
    let mut column_names: Vec<String> = Vec::new();

    if !rows.is_empty() {
        let row = &rows[0];
        for column in row.columns() {
            let column_name = column.name();
            let column_type = column.column_type();
            let (decimal_precision, decimal_scale) = match column_type {
                ColumnType::Decimaln | ColumnType::Numericn => {
                    // use 38, 10 as default precision and scale for decimal types
                    let (precision, scale) =
                        get_column_precision_and_scale(column_name, schema).unwrap_or((38, 10));
                    (Some(precision), Some(scale))
                }
                _ => (None, None),
            };
            let data_type =
                map_column_type_to_arrow_type(column_type, decimal_precision, decimal_scale);

            arrow_columns_builders.push(map_data_type_to_array_builder(&data_type));
            mssql_types.push(column_type);
            utf8_char.push(columns.is_utf8_char(column_name));
            column_names.push(column_name.to_string());
        }
    }

    for row in rows {
        for (i, mssql_type) in mssql_types.iter().enumerate() {
            let Some(builder) = arrow_columns_builders.get_mut(i) else {
                return super::NoBuilderForIndexSnafu { index: i }.fail();
            };
            match *mssql_type {
                ColumnType::Null => {
                    let Some(builder) = builder.as_any_mut().downcast_mut::<NullBuilder>() else {
                        return super::FailedToDowncastBuilderSnafu {
                            mssql_type: format!("{mssql_type:?}"),
                        }
                        .fail();
                    };
                    builder.append_null();
                }
                ColumnType::Int4 => {
                    handle_primitive_type!(builder, ColumnType::Int4, Int32Builder, i32, row, i);
                }
                ColumnType::Int1 => {
                    handle_primitive_type!(builder, ColumnType::Int1, UInt8Builder, u8, row, i);
                }
                ColumnType::Int2 => {
                    handle_primitive_type!(builder, ColumnType::Int2, Int16Builder, i16, row, i);
                }
                ColumnType::Int8 => {
                    handle_primitive_type!(builder, ColumnType::Int8, Int64Builder, i64, row, i);
                }
                ColumnType::Float4 => {
                    handle_primitive_type!(
                        builder,
                        ColumnType::Float4,
                        Float32Builder,
                        f32,
                        row,
                        i
                    );
                }
                ColumnType::Float8 | ColumnType::Money | ColumnType::Money4 => {
                    handle_primitive_type!(builder, *mssql_type, Float64Builder, f64, row, i);
                }
                ColumnType::Bit | ColumnType::Bitn => {
                    handle_primitive_type!(builder, *mssql_type, BooleanBuilder, bool, row, i);
                }
                ColumnType::Datetime | ColumnType::Datetimen | ColumnType::Datetime4 => {
                    let Some(builder) = builder
                        .as_any_mut()
                        .downcast_mut::<TimestampMillisecondBuilder>()
                    else {
                        return super::FailedToDowncastBuilderSnafu {
                            mssql_type: format!("{mssql_type:?}"),
                        }
                        .fail();
                    };
                    let v = row.get::<NaiveDateTime, usize>(i);
                    match v {
                        Some(v) => builder.append_value(datetime_to_millis(v)),
                        None => builder.append_null(),
                    }
                }
                ColumnType::Datetime2 => {
                    let Some(builder) = builder
                        .as_any_mut()
                        .downcast_mut::<TimestampNanosecondBuilder>()
                    else {
                        return super::FailedToDowncastBuilderSnafu {
                            mssql_type: format!("{mssql_type:?}"),
                        }
                        .fail();
                    };
                    let v = row.get::<NaiveDateTime, usize>(i);
                    match v {
                        Some(v) => {
                            // DATETIME2 supports years 0001-9999, but Arrow's nanosecond
                            // timestamps only cover ~1677-2262. Error on overflow rather
                            // than silently defaulting to epoch 0.
                            builder.append_value(naive_datetime_to_nanos(v)?);
                        }
                        None => builder.append_null(),
                    }
                }
                ColumnType::DatetimeOffsetn => {
                    let Some(builder) = builder
                        .as_any_mut()
                        .downcast_mut::<TimestampNanosecondBuilder>()
                    else {
                        return super::FailedToDowncastBuilderSnafu {
                            mssql_type: format!("{mssql_type:?}"),
                        }
                        .fail();
                    };

                    let v = row.get::<DateTime<chrono::FixedOffset>, usize>(i);
                    match v {
                        Some(v) => {
                            // See DATETIME2 comment: DATETIMEOFFSET also supports
                            // years 0001-9999, so we reject overflow instead of silently
                            // returning epoch 0.
                            builder.append_value(datetime_to_nanos(v)?);
                        }
                        None => builder.append_null(),
                    }
                }
                ColumnType::Daten => {
                    let Some(builder) = builder.as_any_mut().downcast_mut::<Date32Builder>() else {
                        return super::FailedToDowncastBuilderSnafu {
                            mssql_type: format!("{mssql_type:?}"),
                        }
                        .fail();
                    };
                    let v = row.get::<NaiveDate, usize>(i);
                    match v {
                        Some(v) => builder.append_value(Date32Type::from_naive_date(v)),
                        None => builder.append_null(),
                    }
                }
                ColumnType::Timen => {
                    let Some(builder) = builder
                        .as_any_mut()
                        .downcast_mut::<Time64NanosecondBuilder>()
                    else {
                        return super::FailedToDowncastBuilderSnafu {
                            mssql_type: format!("{mssql_type:?}"),
                        }
                        .fail();
                    };
                    let v = row.get::<NaiveTime, usize>(i);
                    match v {
                        Some(v) => {
                            let timestamp: i64 = i64::from(v.num_seconds_from_midnight())
                                * 1_000_000_000
                                + i64::from(v.nanosecond());
                            builder.append_value(timestamp);
                        }
                        None => builder.append_null(),
                    }
                }
                ColumnType::Decimaln | ColumnType::Numericn => {
                    let Some(builder) = builder.as_any_mut().downcast_mut::<Decimal128Builder>()
                    else {
                        return super::FailedToDowncastBuilderSnafu {
                            mssql_type: format!("{mssql_type:?}"),
                        }
                        .fail();
                    };
                    let v = row.get::<Numeric, usize>(i);
                    match v {
                        Some(v) => builder.append_value(v.value()),
                        None => builder.append_null(),
                    }
                }
                ColumnType::Guid => {
                    let Some(builder) = builder.as_any_mut().downcast_mut::<StringBuilder>() else {
                        return super::FailedToDowncastBuilderSnafu {
                            mssql_type: format!("{mssql_type:?}"),
                        }
                        .fail();
                    };
                    let v = row.get::<Uuid, usize>(i);
                    match v {
                        Some(v) => builder.append_value(v.to_string()),
                        None => builder.append_null(),
                    }
                }
                ColumnType::Xml => {
                    let Some(builder) = builder.as_any_mut().downcast_mut::<StringBuilder>() else {
                        return super::FailedToDowncastBuilderSnafu {
                            mssql_type: format!("{mssql_type:?}"),
                        }
                        .fail();
                    };
                    let v = row.get::<&XmlData, usize>(i);
                    match v {
                        Some(v) => builder.append_value(v),
                        None => builder.append_null(),
                    }
                }
                ColumnType::Image | ColumnType::BigVarBin | ColumnType::BigBinary => {
                    let Some(builder) = builder.as_any_mut().downcast_mut::<BinaryBuilder>() else {
                        return super::FailedToDowncastBuilderSnafu {
                            mssql_type: format!("{mssql_type:?}"),
                        }
                        .fail();
                    };
                    let v = row.get::<&[u8], usize>(i);
                    match v {
                        Some(v) => builder.append_value(v),
                        None => builder.append_null(),
                    }
                }
                ColumnType::BigVarChar
                | ColumnType::BigChar
                | ColumnType::NVarchar
                | ColumnType::NChar
                | ColumnType::Udt
                | ColumnType::Text
                | ColumnType::NText
                | ColumnType::SSVariant => {
                    let Some(builder) = builder.as_any_mut().downcast_mut::<StringBuilder>() else {
                        return super::FailedToDowncastBuilderSnafu {
                            mssql_type: format!("{mssql_type:?}"),
                        }
                        .fail();
                    };
                    let v = row.get::<&str, usize>(i);
                    match v {
                        Some(v) => {
                            // MS SQL returns space-padded chars to the length of the char.
                            // Memory execution does not trim them in WHERE clauses, but MS SQL
                            // does - trim incoming CHARs to replicate this behavior.
                            if matches!(mssql_type, ColumnType::BigChar | ColumnType::NChar)
                                || utf8_char.get(i).copied().unwrap_or(false)
                            {
                                builder.append_value(v.trim_end_matches(' '));
                            } else {
                                builder.append_value(v);
                            }
                        }
                        None => builder.append_null(),
                    }
                }
                _ => {
                    return super::UnsupportedTypeSnafu {
                        data_type: format!("{mssql_type:?}"),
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

/// Milliseconds since epoch, rounded: SQL Server stores a `DATETIME` in 1/300 s and shows it
/// as .000, .003 or .007, so 2/300 s is 7 ms, not 6.
fn datetime_to_millis(v: NaiveDateTime) -> i64 {
    let v = v.and_utc();
    v.timestamp_millis() + i64::from(v.timestamp_subsec_nanos() % 1_000_000 >= 500_000)
}

/// Convert a [`NaiveDateTime`] (interpreted as UTC) to nanoseconds since epoch.
/// Returns [`super::Error::FailedToConvertTimestampToNanos`] if the value is outside
/// the i64 nanosecond range (~1677-2262).
fn naive_datetime_to_nanos(v: NaiveDateTime) -> super::Result<i64> {
    v.and_utc()
        .timestamp_nanos_opt()
        .context(super::FailedToConvertTimestampToNanosSnafu { v: v.to_string() })
}

/// Convert a [`DateTime`] with a fixed offset to nanoseconds since epoch (UTC).
/// Returns [`super::Error::FailedToConvertTimestampToNanos`] if the value is outside
/// the i64 nanosecond range (~1677-2262).
fn datetime_to_nanos(v: DateTime<chrono::FixedOffset>) -> super::Result<i64> {
    v.with_timezone(&chrono::Utc)
        .timestamp_nanos_opt()
        .context(super::FailedToConvertTimestampToNanosSnafu { v: v.to_string() })
}

pub(crate) fn map_column_type_to_arrow_type(
    column_type: ColumnType,
    decimal_precision: Option<u8>,
    decimal_scale: Option<i8>,
) -> DataType {
    match column_type {
        ColumnType::Null => DataType::Null,
        // https://learn.microsoft.com/en-us/sql/t-sql/data-types/int-bigint-smallint-and-tinyint-transact-sql
        ColumnType::Int1 => DataType::UInt8,
        ColumnType::Int2 => DataType::Int16,
        ColumnType::Int4 => DataType::Int32,
        ColumnType::Int8 | ColumnType::Intn => DataType::Int64,
        ColumnType::Float4 => DataType::Float32,
        ColumnType::Float8 | ColumnType::Floatn | ColumnType::Money | ColumnType::Money4 => {
            DataType::Float64
        }
        ColumnType::Datetime4 | ColumnType::Datetime | ColumnType::Datetimen => {
            DataType::Timestamp(TimeUnit::Millisecond, None)
        }
        ColumnType::Datetime2 => DataType::Timestamp(TimeUnit::Nanosecond, None),
        ColumnType::DatetimeOffsetn => {
            DataType::Timestamp(TimeUnit::Nanosecond, Some("UTC".into()))
        }
        ColumnType::Decimaln | ColumnType::Numericn => {
            let precision = decimal_precision.unwrap_or(38);
            let scale = decimal_scale.unwrap_or(10);
            DataType::Decimal128(precision, scale)
        }
        ColumnType::Daten => DataType::Date32,
        ColumnType::Timen => DataType::Time64(TimeUnit::Nanosecond),
        ColumnType::Image | ColumnType::BigVarBin | ColumnType::BigBinary => DataType::Binary,
        ColumnType::Guid
        | ColumnType::BigVarChar
        | ColumnType::BigChar
        | ColumnType::NVarchar
        | ColumnType::NChar
        | ColumnType::Xml
        | ColumnType::Udt
        | ColumnType::Text
        | ColumnType::NText
        | ColumnType::SSVariant => DataType::Utf8,
        ColumnType::Bit | ColumnType::Bitn => DataType::Boolean,
    }
}

pub(crate) fn map_type_name_to_column_type(data_type: &str) -> Option<ColumnType> {
    // https://github.com/prisma/tiberius/blob/51f0cbb3e430db74ba0ea4830b236e89f1b1e03f/src/tds/codec/token/token_col_metadata.rs#L26
    // Data types (Transact-SQL): https://learn.microsoft.com/en-us/sql/t-sql/data-types/data-types-transact-sql
    let column_type = match data_type.to_lowercase().as_str() {
        "int" => ColumnType::Int4,
        "bigint" => ColumnType::Int8,
        "smallint" => ColumnType::Int2,
        "tinyint" => ColumnType::Int1,
        "float" => ColumnType::Float8,
        "real" => ColumnType::Float4,
        "decimal" | "numeric" => ColumnType::Decimaln,
        "char" | "varchar" | "text" => ColumnType::BigVarChar,
        "nchar" | "nvarchar" | "ntext" => ColumnType::NVarchar,
        "uniqueidentifier" => ColumnType::Guid,
        "binary" | "timestamp" | "rowversion" => ColumnType::BigBinary, // Timestamp is not a typical ISO timestamp in MS SQL - it's a binary synonym for rowversion
        "varbinary" | "image" => ColumnType::BigVarBin,
        "xml" => ColumnType::Xml,
        "money" => ColumnType::Money,
        "smallmoney" => ColumnType::Money4,
        "date" => ColumnType::Daten,
        "time" => ColumnType::Timen,
        "datetime" => ColumnType::Datetime,
        "smalldatetime" => ColumnType::Datetime4,
        "datetime2" => ColumnType::Datetime2,
        "datetimeoffset" => ColumnType::DatetimeOffsetn,
        "bit" => ColumnType::Bit,
        // ColumnType::Udt types such as Spatial/geography are not supported by Tiberius
        _ => {
            return None;
        }
    };

    Some(column_type)
}

fn get_column_precision_and_scale(
    column_name: &str,
    projected_schema: &SchemaRef,
) -> Option<(u8, i8)> {
    let field = projected_schema.field_with_name(column_name).ok()?;
    match field.data_type() {
        DataType::Decimal128(precision, scale) => Some((*precision, *scale)),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::{FixedOffset, NaiveDate, TimeZone};

    #[test]
    fn a_datetime_is_rounded_to_the_millisecond_sql_server_shows() {
        // 1/300 s ticks as the driver decodes them, before and after 1970.
        for (year, base) in [(1970, 0), (1969, -31_536_000_000_i64)] {
            for (ticks, millis) in [(0_i64, 0), (1, 3), (2, 7), (299, 997), (300, 1000)] {
                let v = NaiveDate::from_ymd_opt(year, 1, 1)
                    .and_then(|d| d.and_hms_opt(0, 0, 0))
                    .expect("valid datetime")
                    + chrono::Duration::nanoseconds(ticks * 1_000_000_000 / 300);
                assert_eq!(
                    datetime_to_millis(v),
                    base + millis,
                    "{ticks} ticks in {year}"
                );
            }
        }
    }

    #[test]
    fn test_naive_datetime_to_nanos_in_range() {
        // Year 2020 is well within the i64 nanosecond range.
        let v = NaiveDate::from_ymd_opt(2020, 1, 1)
            .expect("valid date")
            .and_hms_opt(12, 34, 56)
            .expect("valid time");
        let nanos = naive_datetime_to_nanos(v).expect("in-range timestamp should convert");
        assert_eq!(
            nanos,
            v.and_utc().timestamp_nanos_opt().expect("chrono nanos")
        );
    }

    #[test]
    fn test_naive_datetime_to_nanos_overflow_errors_not_silent() {
        // Year 2300 overflows the i64 nanosecond range. Previously `unwrap_or_default()`
        // silently returned 0 (epoch 1970-01-01), corrupting query results. The fix
        // returns an error instead.
        let v = NaiveDate::from_ymd_opt(2300, 1, 1)
            .expect("valid date")
            .and_hms_opt(0, 0, 0)
            .expect("valid time");

        let result = naive_datetime_to_nanos(v);

        match result {
            Err(super::super::Error::FailedToConvertTimestampToNanos { v: msg }) => {
                assert!(
                    msg.contains("2300"),
                    "error should mention the offending value, got: {msg}"
                );
            }
            Err(other) => panic!("expected FailedToConvertTimestampToNanos, got {other:?}"),
            Ok(nanos) => panic!(
                "expected error for year-2300 timestamp, but got nanos={nanos} \
                 (this indicates the bug has regressed — out-of-range timestamps \
                 are silently converting to epoch 0 again)"
            ),
        }
    }

    #[test]
    fn test_datetime_to_nanos_in_range() {
        let offset = FixedOffset::east_opt(3600).expect("valid offset");
        let v = offset
            .with_ymd_and_hms(2020, 1, 1, 12, 34, 56)
            .single()
            .expect("valid datetime");
        let nanos = datetime_to_nanos(v).expect("in-range timestamp should convert");
        assert_eq!(
            nanos,
            v.with_timezone(&chrono::Utc)
                .timestamp_nanos_opt()
                .expect("chrono nanos")
        );
    }

    #[test]
    fn test_datetime_to_nanos_overflow_errors_not_silent() {
        // Year 2300 with a non-zero offset still overflows i64 nanoseconds.
        let offset = FixedOffset::east_opt(3600).expect("valid offset");
        let v = offset
            .with_ymd_and_hms(2300, 1, 1, 0, 0, 0)
            .single()
            .expect("valid datetime");

        let result = datetime_to_nanos(v);

        match result {
            Err(super::super::Error::FailedToConvertTimestampToNanos { v: msg }) => {
                assert!(
                    msg.contains("2300"),
                    "error should mention the offending value, got: {msg}"
                );
            }
            Err(other) => panic!("expected FailedToConvertTimestampToNanos, got {other:?}"),
            Ok(nanos) => panic!(
                "expected error for year-2300 DATETIMEOFFSET, but got nanos={nanos} \
                 (this indicates the bug has regressed — out-of-range timestamps \
                 are silently converting to epoch 0 again)"
            ),
        }
    }
}
