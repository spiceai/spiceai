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
//! It passes every call to the driver, except that a query `DuckDB` answers
//! with a `HUGEINT` or `UHUGEINT` has `DuckDB` cast it to `DECIMAL(38, 0)`.
//! `DuckDB` exports both to Arrow as that type without checking that a value
//! fits: one of 39 digits prints with a digit missing, and a `UHUGEINT` of
//! 2^127 or more arrives as a negative number. The cast changes no value that
//! fits, and fails the query on one that does not
//! (<https://github.com/spiceai/spiceai/issues/15869>).

use std::collections::HashSet;
use std::fmt::Write as _;
use std::sync::Arc;

use adbc_core::error::{Error, Result, Status};
use adbc_core::options::{
    InfoCode, ObjectDepth, OptionConnection, OptionDatabase, OptionStatement, OptionValue,
};
use adbc_core::{CancelHandle, Connection, Database, Optionable, PartitionedResult, Statement};
use adbc_driver_manager::{ManagedConnection, ManagedDatabase, ManagedStatement};
use arrow::array::{AsArray, RecordBatch, RecordBatchReader};
use arrow::datatypes::{DataType, Schema, SchemaRef};
use arrow::error::ArrowError;
use datafusion_table_providers::sql::db_connection_pool::dbconnection::adbcconn::CancellableStatement;
use parking_lot::Mutex;

use crate::adbc_helpers::DUCKDB_DRIVER;

type Reader = Box<dyn RecordBatchReader + Send + 'static>;

/// Names the columns of the query inside [`Checked::sql`]. `DuckDB`'s error
/// repeats the name of the column it could not cast.
const COLUMN: &str = "__spice_column_";

fn is_wide_integer(data_type: &DataType) -> bool {
    matches!(data_type, DataType::Decimal128(38, 0))
}

/// Whether `data_type` is what `DuckDB` exports a wide integer as, or holds one.
fn holds_wide_integer(data_type: &DataType) -> bool {
    match data_type {
        DataType::List(child)
        | DataType::LargeList(child)
        | DataType::ListView(child)
        | DataType::LargeListView(child)
        | DataType::FixedSizeList(child, _)
        | DataType::Map(child, _) => holds_wide_integer(child.data_type()),
        DataType::Struct(children) => children
            .iter()
            .any(|child| holds_wide_integer(child.data_type())),
        DataType::Union(children, _) => children
            .iter()
            .any(|(_, child)| holds_wide_integer(child.data_type())),
        data_type => is_wide_integer(data_type),
    }
}

/// A `DuckDB` type with each `HUGEINT` and `UHUGEINT` in it made `DECIMAL(38, 0)`.
fn narrowed(data_type: &str) -> String {
    let mut narrowed = String::with_capacity(data_type.len());
    // For each open parenthesis, whether it lists named fields.
    let mut named_fields: Vec<bool> = Vec::new();
    let mut word_before = "";
    let mut at_name = false;
    let mut rest = data_type;
    while let Some(first) = rest.chars().next() {
        let length = match first {
            // A quote inside is doubled, so it reads as two quoted parts.
            '"' | '\'' => rest[1..].find(first).map_or(rest.len(), |end| end + 2),
            c if c.is_alphanumeric() || c == '_' => rest
                .find(|c: char| !c.is_alphanumeric() && c != '_')
                .unwrap_or(rest.len()),
            c => c.len_utf8(),
        };
        let (token, after) = rest.split_at(length);
        rest = after;
        match token {
            "(" => {
                at_name = matches!(word_before, "STRUCT" | "UNION");
                named_fields.push(at_name);
            }
            ")" => {
                named_fields.pop();
            }
            "," => at_name = named_fields.last() == Some(&true),
            " " => at_name = at_name && matches!(word_before, "" | ","),
            "HUGEINT" | "UHUGEINT" if !at_name => {
                narrowed.push_str("DECIMAL(38, 0)");
                word_before = token;
                continue;
            }
            _ => {}
        }
        narrowed.push_str(token);
        if token != " " {
            word_before = token;
        }
    }
    narrowed
}

fn quoted(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

/// Casts column `index` to `to` if its type is one of `types`. The type is
/// checked in the statement that reads the column, because it can have changed
/// since the query was described, and a cast could round a value of another type.
/// The functions are qualified because a source can define macros of these names.
fn cast_while(index: usize, types: &str, to: &str) -> String {
    format!(
        "CASE WHEN system.main.typeof({COLUMN}{index}) IN ({types}) THEN CAST({COLUMN}{index} AS {to}) ELSE system.main.error('{TYPES_CHANGED}') END"
    )
}

/// A query whose wide integers `DuckDB` checks.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Checked {
    sql: String,
    columns: Vec<String>,
    /// The schema `sql` was written for.
    schema: Schema,
    /// The columns that hold wide integers inside another type.
    nested: Vec<String>,
}

impl Checked {
    /// `types` are the `DuckDB` types of the columns, needed only where a
    /// column holds wide integers inside another type.
    fn new(sql: &str, schema: &Schema, types: &[String]) -> Result<Self> {
        let mut nested = Vec::new();
        let mut selected = String::new();
        for (index, field) in schema.fields().iter().enumerate() {
            let separator = if index == 0 { "" } else { ", " };
            let name = quoted(field.name());
            let column = if is_wide_integer(field.data_type()) {
                cast_while(
                    index,
                    "'HUGEINT', 'UHUGEINT', 'DECIMAL(38,0)'",
                    "DECIMAL(38, 0)",
                )
            } else if holds_wide_integer(field.data_type()) {
                nested.push(field.name().clone());
                let data_type = types.get(index).ok_or_else(changed)?;
                let literal = format!("'{}'", data_type.replace('\'', "''"));
                cast_while(index, &literal, &narrowed(data_type))
            } else {
                format!("{COLUMN}{index}")
            };
            let _ = write!(selected, "{separator}{column} AS {name}");
        }
        let names: Vec<_> = (0..schema.fields().len())
            .map(|index| format!("{COLUMN}{index}"))
            .collect();
        Ok(Self {
            sql: format!(
                "SELECT {selected} FROM ({sql}\n) AS __spice_query({})",
                names.join(", ")
            ),
            columns: schema.fields().iter().map(|f| f.name().clone()).collect(),
            schema: schema.clone(),
            nested,
        })
    }

    /// Says which column a failed cast is about, and what to do. `None` when
    /// `message` is about something else, such as a cast in the query itself.
    fn explain(&self, message: &str) -> Option<String> {
        if !message.contains("Could not cast value") || !message.contains("DECIMAL(38,0)") {
            return None;
        }
        let named = message.split_once(&format!("from source column {COLUMN}"));
        let columns = match named {
            Some((_, after)) => {
                let digits = after.chars().take_while(char::is_ascii_digit).count();
                let index = after[..digits].parse::<usize>().ok()?;
                std::slice::from_ref(self.columns.get(index)?)
            }
            None if message.contains("from source column") => return None,
            // DuckDB names no column when the value is inside another type.
            None => self.nested.as_slice(),
        };
        let subject = match columns {
            [] => return None,
            [column] => format!("Column '{column}'"),
            columns => format!("One of the columns '{}'", columns.join("', '")),
        };
        Some(format!(
            "{subject} holds an integer of more than 38 digits, the most Spice can read as a number. Read the column as text, with `CAST({} AS VARCHAR)`, or store it in DuckDB as VARCHAR. For details, visit: https://spiceai.org/docs/components/data-connectors/duckdb",
            match columns {
                [column] => quoted(column),
                _ => "<column>".into(),
            }
        ))
    }
}

const TYPES_CHANGED: &str =
    "The types of the columns changed in DuckDB while the query was starting. Run the query again";

fn changed() -> Error {
    Error::with_message_and_status(TYPES_CHANGED, Status::InvalidState)
}

/// Fails if the type of a column that holds wide integers, in the result or in
/// the `described` schema, is not the same in both. A type can change after the
/// query was described, and the column would then not be checked.
fn ensure_as_described(reader: &Reader, described: &Schema) -> Result<()> {
    let schema = reader.schema();
    let same = schema.fields().len() == described.fields().len()
        && schema
            .fields()
            .iter()
            .zip(described.fields())
            .map(|(field, described)| (field.data_type(), described.data_type()))
            .all(|(is, was)| is == was || !(holds_wide_integer(is) || holds_wide_integer(was)));
    if same { Ok(()) } else { Err(changed()) }
}

struct CheckedReader {
    inner: Reader,
    checked: Checked,
}

impl Iterator for CheckedReader {
    type Item = std::result::Result<RecordBatch, ArrowError>;

    fn next(&mut self) -> Option<Self::Item> {
        Some(
            self.inner
                .next()?
                .map_err(|error| match self.checked.explain(&error.to_string()) {
                    Some(message) => ArrowError::ExternalError(message.into()),
                    None => error,
                }),
        )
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

/// A query, and what to run in its place if it returns wide integers.
type Described = Option<(String, Option<Checked>)>;

pub struct AdbcConnection {
    inner: ManagedConnection,
    is_duckdb: bool,
    /// The query whose schema was asked for last. A read asks for it with one
    /// statement and runs the query with another.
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
    fn checked(&mut self, schema: &Schema) -> Result<Option<Checked>> {
        let mut types = schema.fields().iter().map(|field| field.data_type());
        if !types.clone().any(holds_wide_integer) {
            return Ok(None);
        }
        let duckdb_types = if types.any(|t| holds_wide_integer(t) && !is_wide_integer(t)) {
            self.described_columns("column_type")?
        } else {
            Vec::new()
        };
        Checked::new(&self.sql, schema, &duckdb_types).map(Some)
    }

    /// The `column_name` or `column_type` of each column the query returns.
    fn described_columns(&mut self, attribute: &str) -> Result<Vec<String>> {
        let mut statement = self.connection.new_statement()?;
        statement.set_sql_query(format!("SELECT {attribute} FROM (DESCRIBE {}\n)", self.sql))?;
        let mut columns = Vec::new();
        for batch in statement.execute()? {
            let batch = batch?;
            let column = batch.column(0).as_string_opt::<i32>().ok_or_else(changed)?;
            columns.extend(column.iter().flatten().map(ToString::to_string));
        }
        Ok(columns)
    }

    /// The schema of the query, which is not run.
    fn describe(&mut self) -> Result<Schema> {
        match self.inner.execute_schema() {
            // The driver of `DuckDB` 1.5.2, the oldest supported, has no such call.
            Err(error) if error.status == Status::NotImplemented => self.describe_by_query(),
            described => described,
        }
    }

    /// What [`Self::describe`] returns, from a query for none of the rows.
    fn describe_by_query(&mut self) -> Result<Schema> {
        let mut statement = self.connection.new_statement()?;
        statement.set_sql_query(format!("SELECT * FROM ({}\n) LIMIT 0", self.sql))?;
        let schema = statement.execute()?.schema();
        // `DuckDB` renames a repeated column of a subquery: a second `id` to `id_1`.
        let may_be_renamed = |name: &str| {
            name.rsplit_once('_')
                .is_some_and(|(_, n)| !n.is_empty() && n.bytes().all(|b| b.is_ascii_digit()))
        };
        if !schema.fields().iter().any(|f| may_be_renamed(f.name())) {
            return Ok(schema.as_ref().clone());
        }
        let names = self.described_columns("column_name")?;
        if names.len() != schema.fields().len() {
            return Err(changed());
        }
        Ok(Schema::new_with_metadata(
            schema
                .fields()
                .iter()
                .zip(names)
                .map(|(field, name)| field.as_ref().clone().with_name(name))
                .collect::<Vec<_>>(),
            schema.metadata().clone(),
        ))
    }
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
            .filter(|(sql, _)| *sql == self.sql);
        let checked = match described {
            Some((_, checked)) => checked,
            // A statement that has no schema is left for `execute` to refuse.
            None => match self.describe() {
                Ok(schema) => self.checked(&schema)?,
                Err(_) => None,
            },
        };
        let Some(checked) = checked else {
            let reader = self.inner.execute()?;
            let wide = reader
                .schema()
                .fields()
                .iter()
                .any(|field| holds_wide_integer(field.data_type()));
            return if wide { Err(changed()) } else { Ok(reader) };
        };
        self.inner.set_sql_query(&checked.sql)?;
        let inner = self.inner.execute().map_err(|mut error| {
            if let Some(message) = checked.explain(&error.message) {
                error.message = message;
            }
            error
        })?;
        ensure_as_described(&inner, &checked.schema)?;
        Ok(Box::new(CheckedReader { inner, checked }))
    }

    fn execute_update(&mut self) -> Result<Option<i64>> {
        self.inner.execute_update()
    }

    fn execute_schema(&mut self) -> Result<Schema> {
        if !self.is_duckdb {
            return self.inner.execute_schema();
        }
        let schema = self.describe()?;
        let checked = self.checked(&schema)?;
        *self.described.lock() = Some((self.sql.clone(), checked));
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

    const MAX: &str = "99999999999999999999999999999999999999";
    const OVER_MAX: &str = "100000000000000000000000000000000000000";
    const MAX_HUGEINT: &str = "170141183460469231731687303715884105727";
    const MAX_UHUGEINT: &str = "340282366920938463463374607431768211455";

    #[test]
    fn a_type_is_narrowed_and_its_names_are_kept() {
        for (data_type, expected) in [
            ("HUGEINT[]", "DECIMAL(38, 0)[]"),
            ("UHUGEINT[2]", "DECIMAL(38, 0)[2]"),
            (
                "MAP(UHUGEINT, STRUCT(h HUGEINT))",
                "MAP(DECIMAL(38, 0), STRUCT(h DECIMAL(38, 0)))",
            ),
            (
                r#"STRUCT(HUGEINT UHUGEINT, "a "" HUGEINT, b" DECIMAL(38,0), UHUGEINT INTEGER)"#,
                r#"STRUCT(HUGEINT DECIMAL(38, 0), "a "" HUGEINT, b" DECIMAL(38,0), UHUGEINT INTEGER)"#,
            ),
            (
                "STRUCT(e ENUM('x', 'HUGEINT', 'it''s, UHUGEINT'), l HUGEINT[][], é HUGEINT)",
                "STRUCT(e ENUM('x', 'HUGEINT', 'it''s, UHUGEINT'), l DECIMAL(38, 0)[][], é DECIMAL(38, 0))",
            ),
            (
                "UNION(HUGEINT HUGEINT, STRUCT STRUCT(a DECIMAL(10,2), UHUGEINT UHUGEINT))",
                "UNION(HUGEINT DECIMAL(38, 0), STRUCT STRUCT(a DECIMAL(10,2), UHUGEINT DECIMAL(38, 0)))",
            ),
        ] {
            assert_eq!(narrowed(data_type), expected);
        }
    }

    /// The installed `DuckDB`, which `make nextest` provides.
    fn duckdb() -> AdbcConnection {
        let database = crate::adbc_helpers::load_adbc_database(
            DUCKDB_DRIVER,
            crate::adbc_helpers::driver_entrypoint(DUCKDB_DRIVER),
            crate::adbc_helpers::managed_duckdb_options(":memory:", false),
        )
        .expect("open the installed DuckDB");
        AdbcDatabase::new(database, DUCKDB_DRIVER)
            .new_connection()
            .expect("connect")
    }

    fn statement(connection: &mut AdbcConnection, sql: &str) -> AdbcStatement {
        let mut statement = connection.new_statement().expect("create a statement");
        statement.set_sql_query(sql).expect("set the SQL");
        statement
    }

    /// The rows of `sql` as text, with the names and types of its columns.
    fn read(connection: &mut AdbcConnection, sql: &str) -> std::result::Result<String, String> {
        let reader = statement(connection, sql)
            .execute()
            .map_err(|error| error.to_string())?;
        let mut text = reader
            .schema()
            .fields()
            .iter()
            .map(|field| format!("{} {}", field.name(), field.data_type()))
            .collect::<Vec<_>>()
            .join(", ");
        for batch in reader {
            let batch = batch.map_err(|error| error.to_string())?;
            for row in 0..batch.num_rows() {
                for column in batch.columns() {
                    let value = arrow::util::display::array_value_to_string(column, row)
                        .expect("format the value");
                    let _ = write!(text, " | {value}");
                }
            }
        }
        Ok(text)
    }

    #[test]
    fn duckdb_returns_an_integer_of_up_to_38_digits_or_fails() {
        let mut connection = duckdb();
        let failed = |column: &str| {
            Err(format!(
                "Column '{column}' holds an integer of more than 38 digits, the most Spice can read as a number. Read the column as text, with `CAST(\"{column}\" AS VARCHAR)`"
            ))
        };
        let wide = |values: &str| Ok(format!("v Decimal128(38, 0) | {values}"));
        for (sql, expected) in [
            (format!("SELECT {MAX}::HUGEINT AS v"), wide(MAX)),
            (
                format!("SELECT (-{MAX})::HUGEINT AS v"),
                wide(&format!("-{MAX}")),
            ),
            (format!("SELECT {MAX}::UHUGEINT AS v"), wide(MAX)),
            ("SELECT sum((-1)::BIGINT) AS v".into(), wide("-1")),
            (
                format!("SELECT (-{MAX})::DECIMAL(38, 0) AS v"),
                wide(&format!("-{MAX}")),
            ),
            ("SELECT NULL::UHUGEINT AS v".into(), wide("")),
            (
                format!("SELECT {OVER_MAX}::HUGEINT AS v WHERE false"),
                Ok("v Decimal128(38, 0)".into()),
            ),
            (
                "SELECT 1 AS id, 2::HUGEINT AS id -- a comment".into(),
                Ok("id Int32, id Decimal128(38, 0) | 1 | 2".into()),
            ),
            (format!("SELECT {OVER_MAX}::HUGEINT AS v"), failed("v")),
            (format!("SELECT (-{OVER_MAX})::HUGEINT AS v"), failed("v")),
            (format!("SELECT {MAX_HUGEINT}::HUGEINT AS v"), failed("v")),
            (format!("SELECT {OVER_MAX}::UHUGEINT AS v"), failed("v")),
            (
                format!("SELECT 1::HUGEINT AS a, {MAX_UHUGEINT}::UHUGEINT AS \"B b\""),
                failed("B b"),
            ),
            (
                format!("SELECT [{MAX_UHUGEINT}::UHUGEINT] AS l"),
                failed("l"),
            ),
            (
                format!("SELECT {{'hugeint': 1::HUGEINT, 'u': {MAX_UHUGEINT}::UHUGEINT}} AS s"),
                failed("s"),
            ),
            (
                format!("SELECT map([1], [{OVER_MAX}::HUGEINT]) AS m"),
                failed("m"),
            ),
            (format!("SELECT [1::HUGEINT] AS ok, [{OVER_MAX}::HUGEINT] AS bad"), Err("One of the columns 'ok', 'bad' holds an integer of more than 38 digits, the most Spice can read as a number. Read the column as text, with `CAST(<column> AS VARCHAR)`".into())),
            (format!("SELECT [1::HUGEINT] AS ok, {OVER_MAX}::HUGEINT AS bad"), failed("bad")),
            // A cast of the query's own keeps DuckDB's message.
            (
                format!(
                    "SELECT 1::HUGEINT AS v, x::DECIMAL(38, 0) AS y FROM (SELECT {OVER_MAX}::HUGEINT AS x)"
                ),
                Err("Could not cast value".into()),
            ),
        ] {
            // A read asks for the schema with one statement and runs another.
            for describe_first in [true, false] {
                if describe_first {
                    statement(&mut connection, &sql)
                        .execute_schema()
                        .expect("describe the query");
                }
                match (read(&mut connection, &sql), &expected) {
                    (Ok(rows), Ok(expected)) => assert_eq!(&rows, expected, "{sql}"),
                    (Err(error), Err(expected)) => {
                        assert!(error.contains(expected.as_str()), "{sql}: {error}");
                    }
                    (result, _) => panic!("{sql}: {result:?}"),
                }
            }
        }
        assert_eq!(
            read(
                &mut connection,
                "SELECT {'hugeint': (-1)::HUGEINT, 'l': [1::UHUGEINT], 'e': 'a'::ENUM('a', 'HUGEINT')} AS s"
            )
            .expect("read a struct")
            .rsplit_once(" | ")
            .map(|(_, row)| row.to_string()),
            Some("{hugeint: -1, l: [1], e: a}".into())
        );
    }

    fn create_view(connection: &mut AdbcConnection, columns: &str) {
        let sql = format!("CREATE OR REPLACE VIEW c AS SELECT {columns}");
        statement(connection, &sql)
            .execute_update()
            .expect("create the view");
    }

    #[test]
    fn a_type_that_changes_after_the_query_was_described_is_no_wrong_value() {
        let mut connection = duckdb();
        for (first, then, expected) in [
            ("1::HUGEINT AS h", "@::UHUGEINT AS h", "more than 38 digits"),
            ("1::BIGINT AS h", "@::UHUGEINT AS h", "Run the query again"),
            (
                "1::HUGEINT AS a, 1::BIGINT AS h",
                "1::HUGEINT AS a, @::UHUGEINT AS h",
                "Run the query again",
            ),
            (
                "{'u': 1::HUGEINT} AS s, 1::BIGINT AS h",
                "{'u': 1::HUGEINT} AS s, [@::UHUGEINT] AS h",
                "Run the query again",
            ),
            (
                "1::HUGEINT AS h",
                "1.5::DECIMAL(38, 1) AS h",
                "Run the query again",
            ),
            (
                "{'u': 1::HUGEINT} AS s",
                "{'u': 1::HUGEINT, 'added': 1} AS s",
                "Run the query again",
            ),
        ] {
            let query = "SELECT * FROM c";
            create_view(&mut connection, first);
            statement(&mut connection, query)
                .execute_schema()
                .expect("describe the query");
            create_view(&mut connection, &then.replace('@', MAX_UHUGEINT));
            let error = read(&mut connection, query).expect_err("refuse the value");
            assert!(error.contains(expected), "{first} to {then}: {error}");
        }
    }

    /// `DuckDB` 1.5.2 is described by a query; later releases by their driver.
    #[test]
    fn a_query_is_described_as_it_is_returned() {
        let mut connection = duckdb();
        for sql in [
            "SELECT 1 AS id, 2::HUGEINT AS id -- a comment",
            "SELECT 1 AS id, 2::HUGEINT AS \"ID\", 3 AS id_1, 4 AS id, 5 AS \"id_é\"",
            "SELECT sum(i) AS \"S s\", [1::UHUGEINT] AS l, {'h': 1::HUGEINT} AS s FROM range(3) r(i)",
            "WITH c AS (SELECT 1.5::DECIMAL(10, 2) AS d) SELECT d, 'a' AS t FROM c ORDER BY d LIMIT 1",
            "VALUES (1::HUGEINT, TIMESTAMPTZ '2026-01-01 00:00:00+00')",
        ] {
            let returned = statement(&mut connection, sql)
                .inner
                .execute()
                .expect("run the query")
                .schema();
            let mut statement = statement(&mut connection, sql);
            let by_query = statement.describe_by_query().expect("describe by query");
            assert_eq!(by_query, *returned, "{sql}");
            assert_eq!(statement.describe().expect("describe"), *returned, "{sql}");
        }
        statement(&mut connection, "CREATE TABLE made (i INTEGER)")
            .describe_by_query()
            .expect_err("describing a CREATE TABLE statement must fail");
        assert_eq!(
            read(&mut connection, "SELECT count(*) AS n FROM duckdb_tables()"),
            Ok("n Int64 | 0".into())
        );
    }

    #[test]
    fn describing_a_query_does_not_run_it() {
        let mut connection = duckdb();
        statement(&mut connection, "CREATE SEQUENCE s")
            .execute_update()
            .expect("create the sequence");
        let next = "SELECT nextval('s')::HUGEINT AS v";
        statement(&mut connection, next)
            .execute_schema()
            .expect("describe the query");
        statement(&mut connection, next)
            .describe_by_query()
            .expect("describe with a query");
        for value in 1..=2 {
            assert_eq!(
                read(&mut connection, next),
                Ok(format!("v Decimal128(38, 0) | {value}"))
            );
        }
    }

    /// A view can also change between the two statements that describe it.
    #[test]
    fn types_that_changed_while_the_query_was_described_are_refused() {
        let mut connection = duckdb();
        let query = "SELECT * FROM c";
        create_view(&mut connection, "{'a': 1::HUGEINT} AS s, 1::BIGINT AS h");
        let schema = statement(&mut connection, query)
            .execute_schema()
            .expect("describe the query");
        create_view(
            &mut connection,
            &format!("{{'a': 1::INTEGER}} AS s, {MAX_UHUGEINT}::UHUGEINT AS h"),
        );
        let types = ["STRUCT(a INTEGER)".into(), "UHUGEINT".into()];
        let checked = Checked::new(query, &schema, &types).expect("write the query");
        *connection.described.lock() = Some((query.into(), Some(checked)));
        let error = read(&mut connection, query).expect_err("refuse the result");
        assert!(error.contains("Run the query again"), "{error}");
    }

    #[test]
    fn a_macro_of_the_source_does_not_replace_the_check() {
        let mut connection = duckdb();
        for sql in [
            "CREATE MACRO typeof(x) AS 'INTEGER'",
            "CREATE MACRO error(message) AS NULL",
        ] {
            statement(&mut connection, sql)
                .execute_update()
                .expect("create the macro");
        }
        assert_eq!(
            read(&mut connection, "SELECT 1::HUGEINT AS v"),
            Ok("v Decimal128(38, 0) | 1".into())
        );
    }

    /// Spice relies on `DuckDB` for the order of a sorted query it sends whole.
    #[test]
    fn a_sorted_query_stays_sorted() {
        let mut connection = duckdb();
        let reader = statement(
            &mut connection,
            "SELECT (hash(i) % 1000003)::HUGEINT AS h FROM range(500000) r(i) ORDER BY h DESC",
        )
        .execute()
        .expect("run the query");
        let mut before = i128::MAX;
        let mut rows = 0;
        for batch in reader {
            let batch = batch.expect("read a batch");
            let column = batch
                .column(0)
                .as_primitive::<arrow::datatypes::Decimal128Type>();
            for value in column.values() {
                assert!(*value <= before, "{value} came after {before}");
                before = *value;
            }
            rows += batch.num_rows();
        }
        assert_eq!(rows, 500_000);
    }
}
