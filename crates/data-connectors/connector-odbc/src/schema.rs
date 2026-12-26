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

//! The Arrow schema of an ODBC result set, with each column read into a type
//! that holds its values.

use arrow::datatypes::{DataType, Field, Schema, TimeUnit};
use arrow_odbc::arrow_schema_from;
use datafusion_table_providers::sql::db_connection_pool::dbconnection::GenericError;
use odbc_api::{ColumnDescription, Connection, DataType as OdbcDataType, ResultSetMetadata};

/// Whether `connection` reaches `SQLite`, whose columns hold values that the
/// type its driver reports does not.
pub(crate) fn is_sqlite(connection: &Connection<'_>) -> Result<bool, odbc_api::Error> {
    Ok(connection
        .database_management_system_name()?
        .to_ascii_lowercase()
        .contains("sqlite"))
}

pub(crate) fn result_set_schema(
    result_set: &mut impl ResultSetMetadata,
    sqlite: bool,
) -> Result<Schema, GenericError> {
    let schema = arrow_schema_from(result_set, None, false)?;
    let mut description = ColumnDescription::default();
    let mut fields = Vec::with_capacity(schema.fields().len());
    for (index, field) in schema.fields().iter().enumerate() {
        let column = u16::try_from(index + 1)?;
        result_set.describe_col(column, &mut description)?;
        let unsigned = matches!(
            description.data_type,
            OdbcDataType::SmallInt | OdbcDataType::Integer | OdbcDataType::BigInt
        ) && result_set.column_is_unsigned(column)?;
        fields.push(
            match lossless_type(description.data_type, unsigned, sqlite) {
                Some(data_type) => Field::new(field.name(), data_type, field.is_nullable()),
                None => field.as_ref().clone(),
            },
        );
    }
    Ok(Schema::new(fields))
}

/// The type to read a column as where the one `arrow-odbc` picks loses values,
/// or `None` where that one is right.
fn lossless_type(source: OdbcDataType, unsigned: bool, sqlite: bool) -> Option<DataType> {
    match source {
        // The precision is in bits, but the `PostgreSQL` driver reports decimal
        // digits: 17 for a `double precision`, which reads as a 32-bit float.
        OdbcDataType::Float { .. } => Some(DataType::Float64),
        // An `SQLite` integer has up to 64 bits, whatever type its column declares.
        OdbcDataType::TinyInt
        | OdbcDataType::SmallInt
        | OdbcDataType::Integer
        | OdbcDataType::BigInt
            if sqlite =>
        {
            Some(DataType::Int64)
        }
        OdbcDataType::SmallInt if unsigned => Some(DataType::Int32),
        OdbcDataType::Integer if unsigned => Some(DataType::Int64),
        // `arrow-odbc` does not read `UInt64`.
        OdbcDataType::BigInt if unsigned => Some(DataType::Decimal128(20, 0)),
        // The `SQLite` driver reports no fractional digits, but returns up to nine.
        // A value outside the nanosecond range is an error.
        OdbcDataType::Timestamp { .. } if sqlite => {
            Some(DataType::Timestamp(TimeUnit::Nanosecond, None))
        }
        // Drivers report this type for values of other lengths: `MariaDB` for a
        // `BIT(8)`, `SQLite` for every `BLOB`. A value over the reported length is an
        // error.
        OdbcDataType::Binary { .. } => Some(DataType::Binary),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::num::NonZeroUsize;

    #[test]
    fn columns_whose_reported_type_loses_values_are_read_wider() {
        let nanoseconds = DataType::Timestamp(TimeUnit::Nanosecond, None);
        for (source, unsigned, sqlite, expected) in [
            (
                OdbcDataType::Float { precision: 17 },
                false,
                false,
                Some(DataType::Float64),
            ),
            (OdbcDataType::Real, false, false, None),
            (OdbcDataType::Double, false, false, None),
            (OdbcDataType::TinyInt, true, false, None),
            (OdbcDataType::SmallInt, false, false, None),
            (OdbcDataType::SmallInt, true, false, Some(DataType::Int32)),
            (OdbcDataType::Integer, false, false, None),
            (OdbcDataType::Integer, true, false, Some(DataType::Int64)),
            (OdbcDataType::BigInt, false, false, None),
            (
                OdbcDataType::BigInt,
                true,
                false,
                Some(DataType::Decimal128(20, 0)),
            ),
            (OdbcDataType::Integer, false, true, Some(DataType::Int64)),
            (OdbcDataType::BigInt, true, true, Some(DataType::Int64)),
            (OdbcDataType::Timestamp { precision: 0 }, false, false, None),
            (
                OdbcDataType::Timestamp { precision: 0 },
                false,
                true,
                Some(nanoseconds),
            ),
            (
                OdbcDataType::Binary {
                    length: NonZeroUsize::new(8),
                },
                false,
                false,
                Some(DataType::Binary),
            ),
        ] {
            assert_eq!(
                lossless_type(source, unsigned, sqlite),
                expected,
                "{source:?}, unsigned: {unsigned}, SQLite: {sqlite}"
            );
        }
    }
}
