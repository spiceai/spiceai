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

//! The ADBC database Spice's connection pools open.
//!
//! It passes every call to the driver, and checks what `DuckDB` returns.
//! `DuckDB` exports `HUGEINT` and `UHUGEINT` to Arrow as `Decimal128(38, 0)`
//! without checking that a value fits: one of 39 digits prints with a digit
//! missing, and a `UHUGEINT` of 2^127 or more arrives as a negative number. A
//! query that returns such a value fails here instead
//! (<https://github.com/spiceai/spiceai/issues/15869>).

use std::collections::HashSet;
use std::sync::Arc;

use adbc_core::error::Result;
use adbc_core::options::{
    InfoCode, ObjectDepth, OptionConnection, OptionDatabase, OptionStatement, OptionValue,
};
use adbc_core::{CancelHandle, Connection, Database, Optionable, PartitionedResult, Statement};
use adbc_driver_manager::{ManagedConnection, ManagedDatabase, ManagedStatement};
use arrow::array::{Array, AsArray, RecordBatch, RecordBatchReader};
use arrow::datatypes::{DataType, Decimal128Type, Field, Schema, SchemaRef};
use arrow::error::ArrowError;
use datafusion_table_providers::sql::db_connection_pool::dbconnection::adbcconn::CancellableStatement;
use parking_lot::Mutex;
use snafu::prelude::*;

use crate::adbc_helpers::DUCKDB_DRIVER;

type Reader = Box<dyn RecordBatchReader + Send + 'static>;

const MAX_38_DIGITS: i128 = 10_i128.pow(38) - 1;

#[derive(Debug, Snafu)]
#[snafu(display(
    "Column '{column}' holds an integer of more than 38 digits, the most Spice can read as a number. Read the column as text, with `CAST({} AS VARCHAR)`, or store it in DuckDB as VARCHAR. For details, visit: https://spiceai.org/docs/components/data-connectors/duckdb",
    quoted(column)
))]
struct IntegerTooWide {
    column: String,
}

fn quoted(column: &str) -> String {
    format!("\"{}\"", column.replace('"', "\"\""))
}

/// Which `DuckDB` type a `Decimal128(38, 0)` was exported from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Exported {
    /// `HUGEINT` or `DECIMAL(38, 0)`, which hold negative numbers.
    Signed,
    /// `UHUGEINT`, where a negative number is a value of 2^127 or more.
    Unsigned,
    /// Not known, so a negative number may be either.
    Unknown,
}

impl Exported {
    fn holds(self, value: i128) -> bool {
        match self {
            Self::Signed => (-MAX_38_DIGITS..=MAX_38_DIGITS).contains(&value),
            Self::Unsigned | Self::Unknown => (0..=MAX_38_DIGITS).contains(&value),
        }
    }
}

fn is_wide_integer(data_type: &DataType) -> bool {
    matches!(data_type, DataType::Decimal128(38, 0))
}

/// Calls `visit` on every field that has no child fields, depth first: the
/// order in which [`first_misfit`] reaches the arrays.
fn visit_leaves<'a>(field: &'a Field, visit: &mut impl FnMut(&'a Field)) {
    match field.data_type() {
        DataType::List(child)
        | DataType::LargeList(child)
        | DataType::ListView(child)
        | DataType::LargeListView(child)
        | DataType::FixedSizeList(child, _)
        | DataType::Map(child, _) => visit_leaves(child, visit),
        DataType::Struct(children) => {
            for child in children {
                visit_leaves(child, visit);
            }
        }
        DataType::Union(children, _) => {
            for (_, child) in children.iter() {
                visit_leaves(child, visit);
            }
        }
        _ => visit(field),
    }
}

fn leaves(field: &Field) -> Vec<&Field> {
    let mut leaves = Vec::new();
    visit_leaves(field, &mut |leaf| leaves.push(leaf));
    leaves
}

fn has_wide_integer(schema: &Schema) -> bool {
    schema.fields().iter().any(|field| {
        leaves(field)
            .iter()
            .any(|leaf| is_wide_integer(leaf.data_type()))
    })
}

/// The wide integers of each column, in the order of [`visit_leaves`].
/// `lossless` is the schema the same query has under
/// `arrow_lossless_conversion`, which names the `DuckDB` type.
fn exported_types(schema: &Schema, lossless: Option<&Schema>) -> Vec<Vec<Exported>> {
    schema
        .fields()
        .iter()
        .enumerate()
        .map(|(index, field)| {
            let leaves_here = leaves(field);
            let named = lossless
                .and_then(|schema| schema.fields().get(index))
                .map(|field| leaves(field))
                .filter(|named| named.len() == leaves_here.len());
            leaves_here
                .iter()
                .enumerate()
                .filter(|(_, leaf)| is_wide_integer(leaf.data_type()))
                .map(|(leaf, _)| {
                    named
                        .as_ref()
                        .map_or(Exported::Unknown, |named| exported_from(named[leaf]))
                })
                .collect()
        })
        .collect()
}

fn exported_from(lossless: &Field) -> Exported {
    if is_wide_integer(lossless.data_type()) {
        return Exported::Signed;
    }
    let type_name = lossless
        .metadata()
        .get("ARROW:extension:metadata")
        .and_then(|metadata| serde_json::from_str::<serde_json::Value>(metadata).ok())
        .and_then(|metadata| Some(metadata.get("type_name")?.as_str()?.to_ascii_lowercase()));
    match type_name.as_deref() {
        Some("hugeint") => Exported::Signed,
        Some("uhugeint") => Exported::Unsigned,
        _ => Exported::Unknown,
    }
}

/// Whether a wide integer in `array` does not fit. `exported` yields the type
/// of each one, in the order of [`visit_leaves`].
fn has_misfit(array: &dyn Array, exported: &mut impl Iterator<Item = Exported>) -> bool {
    if is_wide_integer(array.data_type()) {
        let exported = exported.next().unwrap_or(Exported::Unknown);
        let array = array.as_primitive::<Decimal128Type>();
        // Whatever is stored under a NULL only costs the second look.
        let fits = array
            .values()
            .iter()
            .fold(true, |fits, value| fits & exported.holds(*value));
        return !fits && array.iter().flatten().any(|value| !exported.holds(value));
    }
    if !array.data_type().is_nested() {
        return false;
    }
    array
        .to_data()
        .child_data()
        .iter()
        .fold(false, |misfit, child| {
            // Every child is visited, so that `exported` stays in step.
            has_misfit(&arrow::array::make_array(child.clone()), exported) | misfit
        })
}

/// Fails on the first batch that holds an integer `DuckDB` exported wrongly.
struct CheckedReader {
    inner: Reader,
    exported: Vec<Vec<Exported>>,
}

impl CheckedReader {
    fn check(&self, batch: &RecordBatch) -> std::result::Result<(), IntegerTooWide> {
        for ((column, field), exported) in batch
            .columns()
            .iter()
            .zip(batch.schema_ref().fields())
            .zip(&self.exported)
        {
            ensure!(
                exported.is_empty() || !has_misfit(column, &mut exported.iter().copied()),
                IntegerTooWideSnafu {
                    column: field.name()
                }
            );
        }
        Ok(())
    }
}

impl Iterator for CheckedReader {
    type Item = std::result::Result<RecordBatch, ArrowError>;

    fn next(&mut self) -> Option<Self::Item> {
        Some(self.inner.next()?.and_then(|batch| {
            self.check(&batch)
                .map_err(|error| ArrowError::ExternalError(Box::new(error)))?;
            Ok(batch)
        }))
    }
}

impl RecordBatchReader for CheckedReader {
    fn schema(&self) -> SchemaRef {
        self.inner.schema()
    }
}

/// A driver's database. See the [module documentation](self).
pub struct AdbcDatabase {
    inner: ManagedDatabase,
    is_duckdb: bool,
}

impl AdbcDatabase {
    /// `driver_name` is the name the driver was loaded by.
    #[must_use]
    pub fn new(inner: ManagedDatabase, driver_name: &str) -> Self {
        Self {
            inner,
            is_duckdb: driver_name == DUCKDB_DRIVER,
        }
    }

    fn connection(&self, inner: ManagedConnection) -> AdbcConnection {
        AdbcConnection {
            inner,
            is_duckdb: self.is_duckdb,
            described: Arc::default(),
        }
    }
}

/// A statement's text, and the wide integers its result has.
type Described = Option<(String, Vec<Vec<Exported>>)>;

pub struct AdbcConnection {
    inner: ManagedConnection,
    is_duckdb: bool,
    /// The statement whose schema was asked for last. A read asks for it with
    /// one statement and runs the query with another.
    described: Arc<Mutex<Described>>,
}

pub struct AdbcStatement {
    inner: ManagedStatement,
    connection: ManagedConnection,
    is_duckdb: bool,
    sql: String,
    described: Arc<Mutex<Described>>,
}

impl AdbcStatement {
    fn exported_types(&mut self, schema: &Schema) -> Result<Vec<Vec<Exported>>> {
        if !has_wide_integer(schema) {
            return Ok(Vec::new());
        }
        let lossless = lossless_schema(&mut self.connection, &self.sql)?;
        Ok(exported_types(schema, lossless.as_ref()))
    }
}

/// The schema of `sql` with every `DuckDB` type named, or `None` when `DuckDB`
/// cannot describe it.
///
/// # Errors
/// When the connection's setting could not be read, changed, or put back.
fn lossless_schema(connection: &mut ManagedConnection, sql: &str) -> Result<Option<Schema>> {
    let mut run = |sql: &str| -> Result<ManagedStatement> {
        let mut statement = connection.new_statement()?;
        statement.set_sql_query(sql)?;
        Ok(statement)
    };
    let already_lossless = run("SELECT 1 WHERE current_setting('arrow_lossless_conversion')")?
        .execute()?
        .try_fold(0, |rows, batch| batch.map(|batch| rows + batch.num_rows()))?
        > 0;
    let mut describe = run(sql)?;
    if already_lossless {
        return Ok(describe.execute_schema().ok());
    }
    run("SET SESSION arrow_lossless_conversion = true")?.execute_update()?;
    let schema = describe.execute_schema().ok();
    run("SET SESSION arrow_lossless_conversion = false")?.execute_update()?;
    Ok(schema)
}

macro_rules! forward_options {
    ($type:ty, $option:ty) => {
        impl Optionable for $type {
            type Option = $option;

            fn set_option(&mut self, key: Self::Option, value: OptionValue) -> Result<()> {
                self.inner.set_option(key, value)
            }

            fn get_option_string(&self, key: Self::Option) -> Result<String> {
                self.inner.get_option_string(key)
            }

            fn get_option_bytes(&self, key: Self::Option) -> Result<Vec<u8>> {
                self.inner.get_option_bytes(key)
            }

            fn get_option_int(&self, key: Self::Option) -> Result<i64> {
                self.inner.get_option_int(key)
            }

            fn get_option_double(&self, key: Self::Option) -> Result<f64> {
                self.inner.get_option_double(key)
            }
        }
    };
}

forward_options!(AdbcDatabase, OptionDatabase);
forward_options!(AdbcConnection, OptionConnection);
forward_options!(AdbcStatement, OptionStatement);

impl Database for AdbcDatabase {
    type ConnectionType = AdbcConnection;

    fn new_connection(&self) -> Result<Self::ConnectionType> {
        Ok(self.connection(self.inner.new_connection()?))
    }

    fn new_connection_with_opts(
        &self,
        opts: impl IntoIterator<Item = (OptionConnection, OptionValue)>,
    ) -> Result<Self::ConnectionType> {
        Ok(self.connection(self.inner.new_connection_with_opts(opts)?))
    }

    fn get_cancel_handle(&self) -> Box<dyn CancelHandle> {
        self.inner.get_cancel_handle()
    }
}

impl Connection for AdbcConnection {
    type StatementType = AdbcStatement;

    fn new_statement(&mut self) -> Result<Self::StatementType> {
        Ok(AdbcStatement {
            inner: self.inner.new_statement()?,
            connection: self.inner.clone(),
            is_duckdb: self.is_duckdb,
            sql: String::new(),
            described: Arc::clone(&self.described),
        })
    }

    fn get_cancel_handle(&self) -> Box<dyn CancelHandle> {
        self.inner.get_cancel_handle()
    }

    fn get_info(&self, codes: Option<HashSet<InfoCode>>) -> Result<Reader> {
        self.inner.get_info(codes)
    }

    fn get_objects(
        &self,
        depth: ObjectDepth,
        catalog: Option<&str>,
        db_schema: Option<&str>,
        table_name: Option<&str>,
        table_type: Option<Vec<&str>>,
        column_name: Option<&str>,
    ) -> Result<Reader> {
        self.inner.get_objects(
            depth,
            catalog,
            db_schema,
            table_name,
            table_type,
            column_name,
        )
    }

    fn get_table_schema(
        &self,
        catalog: Option<&str>,
        db_schema: Option<&str>,
        table_name: &str,
    ) -> Result<Schema> {
        self.inner.get_table_schema(catalog, db_schema, table_name)
    }

    fn get_table_types(&self) -> Result<Reader> {
        self.inner.get_table_types()
    }

    fn get_statistic_names(&self) -> Result<Reader> {
        self.inner.get_statistic_names()
    }

    fn get_statistics(
        &self,
        catalog: Option<&str>,
        db_schema: Option<&str>,
        table_name: Option<&str>,
        approximate: bool,
    ) -> Result<Reader> {
        self.inner
            .get_statistics(catalog, db_schema, table_name, approximate)
    }

    fn commit(&mut self) -> Result<()> {
        self.inner.commit()
    }

    fn rollback(&mut self) -> Result<()> {
        self.inner.rollback()
    }

    fn read_partition(&self, partition: impl AsRef<[u8]>) -> Result<Reader> {
        self.inner.read_partition(partition)
    }
}

impl Statement for AdbcStatement {
    fn bind(&mut self, batch: RecordBatch) -> Result<()> {
        self.inner.bind(batch)
    }

    fn bind_stream(&mut self, reader: Box<dyn RecordBatchReader + Send>) -> Result<()> {
        self.inner.bind_stream(reader)
    }

    fn execute(&mut self) -> Result<Reader> {
        if !self.is_duckdb {
            return self.inner.execute();
        }
        let described = self
            .described
            .lock()
            .take()
            .filter(|(sql, _)| *sql == self.sql)
            .map(|(_, exported)| exported);
        // Before the query runs: another statement on the connection would end
        // the result it is still sending.
        let exported = match described {
            Some(exported) => exported,
            None => match self.inner.execute_schema() {
                Ok(schema) => self.exported_types(&schema)?,
                Err(_) => Vec::new(),
            },
        };
        let inner = self.inner.execute()?;
        let schema = inner.schema();
        if !has_wide_integer(&schema) {
            return Ok(inner);
        }
        let exported = if exported.len() == schema.fields().len() {
            exported
        } else {
            exported_types(&schema, None)
        };
        Ok(Box::new(CheckedReader { inner, exported }))
    }

    fn execute_update(&mut self) -> Result<Option<i64>> {
        self.inner.execute_update()
    }

    fn execute_schema(&mut self) -> Result<Schema> {
        let schema = self.inner.execute_schema()?;
        if self.is_duckdb {
            let exported = self.exported_types(&schema)?;
            *self.described.lock() = Some((self.sql.clone(), exported));
        }
        Ok(schema)
    }

    fn execute_partitions(&mut self) -> Result<PartitionedResult> {
        self.inner.execute_partitions()
    }

    fn get_parameter_schema(&self) -> Result<Schema> {
        self.inner.get_parameter_schema()
    }

    fn prepare(&mut self) -> Result<()> {
        self.inner.prepare()
    }

    fn set_sql_query(&mut self, query: impl AsRef<str>) -> Result<()> {
        query.as_ref().clone_into(&mut self.sql);
        self.inner.set_sql_query(query)
    }

    fn set_substrait_plan(&mut self, plan: impl AsRef<[u8]>) -> Result<()> {
        self.inner.set_substrait_plan(plan)
    }

    fn get_cancel_handle(&self) -> Box<dyn CancelHandle> {
        self.inner.get_cancel_handle()
    }
}

impl CancellableStatement for AdbcStatement {
    type CancelHandle = ManagedStatement;

    fn cancel_handle(&self) -> Self::CancelHandle {
        self.inner.clone()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{ArrayRef, Decimal128Array, ListArray, MapArray, StructArray, UnionArray};
    use arrow::buffer::{NullBuffer, OffsetBuffer, ScalarBuffer};
    use arrow::datatypes::{Fields, UnionFields, UnionMode};
    use std::collections::HashMap;

    const WIDE: DataType = DataType::Decimal128(38, 0);
    /// What `DuckDB` exports the `UHUGEINT` 2^128 - 1 as.
    const LARGEST_UHUGEINT: i128 = -1;

    fn wide(values: impl IntoIterator<Item = Option<i128>>) -> ArrayRef {
        Arc::new(
            values
                .into_iter()
                .collect::<Decimal128Array>()
                .with_data_type(WIDE),
        )
    }

    fn lossless(name: &str, type_name: &str) -> Field {
        Field::new(name, DataType::FixedSizeBinary(16), true).with_metadata(HashMap::from([
            ("ARROW:extension:name".into(), "arrow.opaque".into()),
            (
                "ARROW:extension:metadata".into(),
                format!(r#"{{"type_name":"{type_name}","vendor_name":"DuckDB"}}"#),
            ),
        ]))
    }

    fn misfit(array: &ArrayRef, exported: &[Exported]) -> bool {
        has_misfit(array, &mut exported.iter().copied())
    }

    #[test]
    fn an_integer_fits_up_to_38_digits() {
        let cases = [
            (MAX_38_DIGITS, [true, true, true]),
            (MAX_38_DIGITS + 1, [false, false, false]),
            (0, [true, true, true]),
            (-1, [true, false, false]),
            (-MAX_38_DIGITS, [true, false, false]),
            (-MAX_38_DIGITS - 1, [false, false, false]),
            (i128::MAX, [false, false, false]),
            (i128::MIN, [false, false, false]),
        ];
        for (value, fits) in cases {
            for (exported, fits) in [Exported::Signed, Exported::Unsigned, Exported::Unknown]
                .into_iter()
                .zip(fits)
            {
                let array = wide([Some(1), None, Some(value)]);
                assert_eq!(misfit(&array, &[exported]), !fits, "{exported:?} {value}");
            }
        }
    }

    #[test]
    fn a_value_stored_under_a_null_is_ignored() {
        let array: ArrayRef = Arc::new(
            Decimal128Array::new(
                ScalarBuffer::from(vec![1, i128::MAX]),
                Some(NullBuffer::from(vec![true, false])),
            )
            .with_data_type(WIDE),
        );
        assert!(!misfit(&array, &[Exported::Signed]));
        assert!(!misfit(&wide([]), &[Exported::Unsigned]));
    }

    /// `STRUCT(s HUGEINT, u UHUGEINT)`, one row.
    fn pair(signed: i128, unsigned: i128) -> StructArray {
        StructArray::new(
            Fields::from(vec![
                Field::new("s", WIDE, true),
                Field::new("u", WIDE, true),
            ]),
            vec![wide([Some(signed)]), wide([Some(unsigned)])],
            None,
        )
    }

    #[test]
    fn nested_integers_are_each_checked_as_their_own_type() {
        let types = [Exported::Signed, Exported::Unsigned];
        for (signed, unsigned, expected) in [
            (-1, 1, false),
            (-1, LARGEST_UHUGEINT, true),
            (i128::MAX, 1, true),
            (i128::MAX, LARGEST_UHUGEINT, true),
        ] {
            let pair = pair(signed, unsigned);
            let entry = Arc::new(Field::new("e", pair.data_type().clone(), true));
            let offsets = OffsetBuffer::from_lengths([1]);
            let list = ListArray::new(entry, offsets.clone(), Arc::new(pair.clone()), None);
            let key_and_value = StructArray::new(
                Fields::from(vec![
                    Field::new("s", WIDE, false),
                    Field::new("u", WIDE, true),
                ]),
                pair.columns().to_vec(),
                None,
            );
            let entries = Field::new("entries", key_and_value.data_type().clone(), false);
            let map = MapArray::new(Arc::new(entries), offsets, key_and_value, None, false);
            let union = UnionArray::try_new(
                UnionFields::from_fields(vec![
                    Field::new("s", WIDE, true),
                    Field::new("u", WIDE, true),
                ]),
                ScalarBuffer::from(vec![0_i8]),
                None,
                pair.columns().to_vec(),
            )
            .expect("build the union");
            assert!(matches!(
                union.data_type(),
                DataType::Union(_, UnionMode::Sparse)
            ));
            let nested: [ArrayRef; 4] = [
                Arc::new(pair),
                Arc::new(list),
                Arc::new(map),
                Arc::new(union),
            ];
            for array in nested {
                assert_eq!(
                    misfit(&array, &types),
                    expected,
                    "{signed} {unsigned} in {}",
                    array.data_type()
                );
            }
        }
    }

    #[test]
    fn the_lossless_schema_names_each_type() {
        let exported = Schema::new(vec![
            Field::new("id", DataType::Int32, true),
            Field::new("d", WIDE, true),
            Field::new(
                "n",
                DataType::Struct(Fields::from(vec![
                    Field::new("b", DataType::Boolean, true),
                    Field::new("u", WIDE, true),
                    Field::new("h", WIDE, true),
                ])),
                true,
            ),
        ]);
        let named = Schema::new(vec![
            Field::new("id", DataType::Int32, true),
            Field::new("d", WIDE, true),
            Field::new(
                "n",
                DataType::Struct(Fields::from(vec![
                    Field::new("b", DataType::Int8, true),
                    lossless("u", "uhugeint"),
                    lossless("h", "hugeint"),
                ])),
                true,
            ),
        ]);
        assert_eq!(
            exported_types(&exported, Some(&named)),
            [
                vec![],
                vec![Exported::Signed],
                vec![Exported::Unsigned, Exported::Signed]
            ]
        );
        assert_eq!(
            exported_types(&exported, None),
            [
                vec![],
                vec![Exported::Unknown],
                vec![Exported::Unknown, Exported::Unknown]
            ]
        );
    }

    #[test]
    fn the_message_names_the_column_and_the_fix() {
        assert_eq!(
            IntegerTooWide {
                column: "To\"tal".into()
            }
            .to_string(),
            "Column 'To\"tal' holds an integer of more than 38 digits, the most Spice can read as a number. Read the column as text, with `CAST(\"To\"\"tal\" AS VARCHAR)`, or store it in DuckDB as VARCHAR. For details, visit: https://spiceai.org/docs/components/data-connectors/duckdb"
        );
    }
}
