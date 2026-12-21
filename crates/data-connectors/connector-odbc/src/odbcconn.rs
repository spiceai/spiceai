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

use std::any::Any;
use std::collections::HashMap;
use std::sync::Arc;

use arrow::array::{ArrayRef, AsArray};
use arrow::datatypes::{
    DataType, Field, Schema, SchemaRef, TimeUnit, TimestampMicrosecondType,
    TimestampMillisecondType, TimestampNanosecondType, TimestampSecondType,
};
use arrow::record_batch::RecordBatch;
use arrow_odbc::OdbcReader;
use arrow_odbc::OdbcReaderBuilder;
use arrow_odbc::arrow_schema_from;
use async_stream::stream;
use async_trait::async_trait;
use datafusion::common::TableReference;
use datafusion::error::DataFusionError;
use datafusion::execution::SendableRecordBatchStream;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion_table_providers::sql::db_connection_pool::{
    DbConnectionPool,
    dbconnection::{self, AsyncDbConnection, DbConnection, GenericError},
};
use dyn_clone::DynClone;
use futures::lock::Mutex;
use odbc_api::Cursor;
use odbc_api::CursorImpl;
use odbc_api::handles::AsStatementRef;
use odbc_api::handles::SqlResult;
use odbc_api::handles::Statement;
use odbc_api::handles::StatementImpl;
use odbc_api::handles::{Diagnostics, Record};
use odbc_api::parameter::InputParameter;
use secrecy::{ExposeSecret, SecretBox, SecretString};
use snafu::Snafu;
use snafu::prelude::*;
use tokio::runtime::Handle;

use odbc_api::Connection;
use tokio::sync::mpsc::Sender;
use util::shutdown_signal;

type Result<T, E = GenericError> = std::result::Result<T, E>;

/// The [`TYPE_MAPPING_REVISION`](arrow_tools::type_mapping::TYPE_MAPPING_REVISION) from
/// which ODBC reads a PostgreSQL `timestamptz` as a UTC instant and a `double precision`
/// as a `Float64`.
pub const RETYPED_AT: u32 = 1;

/// Whether a column stored as `data_type` before [`RETYPED_AT`] can be one ODBC now reads
/// as another type ([`ResultSchema::retyped_columns`]): a timestamp without a zone, as a
/// `timestamptz` was read, or a `Float32`, as a `double precision` was.
#[must_use]
pub fn may_be_retyped(data_type: &DataType) -> bool {
    matches!(data_type, DataType::Timestamp(_, None) | DataType::Float32)
}

pub trait ODBCSyncParameter: InputParameter + Sync + Send + DynClone {
    fn as_input_parameter(&self) -> &dyn InputParameter;
}

impl<T: InputParameter + Sync + Send + DynClone> ODBCSyncParameter for T {
    fn as_input_parameter(&self) -> &dyn InputParameter {
        self
    }
}

dyn_clone::clone_trait_object!(ODBCSyncParameter);

pub type ODBCParameter = Box<dyn ODBCSyncParameter>;
pub type ODBCDbConnection<'a> = dyn DbConnection<Connection<'a>, ODBCParameter>;
pub type ODBCDbConnectionPool<'a> =
    dyn DbConnectionPool<Connection<'a>, ODBCParameter> + Sync + Send;

#[derive(Debug, Snafu)]
pub enum Error {
    #[snafu(display("Failed to convert query result to Arrow: {source}"))]
    ArrowError { source: arrow::error::ArrowError },
    #[snafu(display("Failed to read ODBC Arrow batch: {source}"))]
    ODBCArrowReadError {
        source: arrow_odbc::arrow::error::ArrowError,
    },
    #[snafu(display("ODBC driver error: {source}"))]
    ArrowODBCError { source: arrow_odbc::Error },
    #[snafu(display("ODBC connection error: {source}"))]
    ODBCAPIError { source: odbc_api::Error },
    #[snafu(display("{message}"))]
    ODBCAPIErrorNoSource { message: String },
    #[snafu(display("Failed to convert query result to Arrow: {source}"))]
    TryFromError { source: std::num::TryFromIntError },
    #[snafu(display("Unable to bind integer parameter: {source}"))]
    UnableToBindIntParameter { source: std::num::TryFromIntError },
    #[snafu(display("Internal communication channel error: {message}"))]
    ChannelError { message: String },
    #[snafu(display(
        "the ODBC driver did not report the type name of result column {column} \
         (`SQL_DESC_TYPE_NAME`), which Spice reads to tell a PostgreSQL `timestamptz` from a \
         `timestamp` and a `double precision` from a `real`: {message}"
    ))]
    ColumnTypeName { column: u16, message: String },
}

/// A check of SQL text that a connection runs before it sends the text.
pub type SqlCheck = fn(&str) -> datafusion::common::Result<()>;

pub struct ODBCConnection<'a> {
    pub conn: Arc<Mutex<Connection<'a>>>,
    pub params: Arc<HashMap<String, SecretString>>,
    pub sql_check: Option<SqlCheck>,
    /// The server is `PostgreSQL` and the session runs in UTC
    /// ([`crate::postgres_session::prepare_connection`]), so a `timestamptz` column reads as
    /// its instant in UTC, and a `double precision` column as a `Float64` ([`ResultSchema`]).
    pub postgres_session_in_utc: bool,
}

impl ODBCConnection<'_> {
    fn check_sql(&self, sql: &str) -> std::result::Result<(), DataFusionError> {
        self.sql_check.map_or(Ok(()), |check| check(sql))
    }

    /// The columns of `table_reference` Spice reads as another type than earlier builds did
    /// ([`ResultSchema::retyped_columns`]), from the result set `get_schema` reads.
    pub(crate) async fn retyped_columns(
        &self,
        table_reference: &TableReference,
    ) -> Result<Vec<arrow_tools::type_mapping::RetypedColumn>, dbconnection::Error> {
        if !self.postgres_session_in_utc {
            return Ok(Vec::new());
        }
        let sql = format!(
            "SELECT * FROM {} LIMIT 1",
            table_reference.to_quoted_string()
        );
        self.check_sql(&sql)
            .map_err(|e| dbconnection::Error::UnableToGetSchema {
                source: Box::new(e),
            })?;
        let cxn = self.conn.lock().await;
        let mut prepared = cxn
            .prepare(&sql)
            .boxed()
            .map_err(|e| dbconnection::Error::UnableToGetSchema { source: e })?;
        let schema = ResultSchema::read(&mut prepared, self.postgres_session_in_utc)
            .map_err(|e| dbconnection::Error::UnableToGetSchema { source: e })?;
        Ok(schema.retyped_columns())
    }
}

impl<'a> DbConnection<Connection<'a>, ODBCParameter> for ODBCConnection<'a>
where
    'a: 'static,
{
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn as_any_mut(&mut self) -> &mut dyn Any {
        self
    }

    fn as_async(&self) -> Option<&dyn AsyncDbConnection<Connection<'a>, ODBCParameter>> {
        Some(self)
    }
}

fn blocking_channel_send<T>(channel: &Sender<T>, item: T) -> Result<()> {
    match channel.blocking_send(item) {
        Ok(()) => Ok(()),
        Err(e) => Err(Error::ChannelError {
            message: format!("{e}"),
        }
        .into()),
    }
}

#[async_trait]
impl<'a> AsyncDbConnection<Connection<'a>, ODBCParameter> for ODBCConnection<'a>
where
    'a: 'static,
{
    fn new(_: Connection<'a>) -> Self {
        unimplemented!(
            "ODBCConnection::new() is not used; use the constructor with parameters instead"
        )
    }

    async fn tables(&self, _schema: &str) -> Result<Vec<String>, dbconnection::Error> {
        // ODBC catalog functions are driver-specific and require complex C API calls.
        // Each ODBC driver has different capabilities, so this method is not implemented.
        Err(dbconnection::Error::UnableToGetTables {
            source: "ODBC tables() requires driver-specific implementation".into(),
        })
    }

    async fn schemas(&self) -> Result<Vec<String>, dbconnection::Error> {
        // ODBC catalog functions are driver-specific and require complex C API calls.
        // Each ODBC driver has different capabilities, so this method is not implemented.
        Err(dbconnection::Error::UnableToGetSchemas {
            source: "ODBC schemas() requires driver-specific implementation".into(),
        })
    }

    async fn get_schema(
        &self,
        table_reference: &TableReference,
    ) -> Result<SchemaRef, dbconnection::Error> {
        let sql = format!(
            "SELECT * FROM {} LIMIT 1",
            table_reference.to_quoted_string()
        );
        self.check_sql(&sql)
            .map_err(|e| dbconnection::Error::UnableToGetSchema {
                source: Box::new(e),
            })?;
        let cxn = self.conn.lock().await;

        let mut prepared = cxn
            .prepare(&sql)
            .boxed()
            .map_err(|e| dbconnection::Error::UnableToGetSchema { source: e })?;

        let schema = ResultSchema::read(&mut prepared, self.postgres_session_in_utc)
            .map_err(|e| dbconnection::Error::UnableToGetSchema { source: e })?;

        Ok(schema.spice)
    }

    async fn query_arrow(
        &self,
        sql: &str,
        params: &[ODBCParameter],
        _projected_schema: Option<SchemaRef>,
    ) -> Result<SendableRecordBatchStream> {
        self.check_sql(sql)?;
        // prepare some tokio channels to communicate query results back from the thread
        let (batch_tx, mut batch_rx) = tokio::sync::mpsc::channel::<RecordBatch>(4);
        let (schema_tx, mut schema_rx) = tokio::sync::mpsc::channel::<SchemaRef>(1);

        // clone internals and parameters to let the thread own them
        let conn = Arc::clone(&self.conn); // clones the mutex not the connection, so we can .lock a connection inside the thread
        let sql = sql.to_string();

        // ODBCParameter is a dynamic trait object, so we can't use std::clone::Clone because it's not object safe
        // DynClone provides an object-safe clone trait, which we use to clone the boxed parameters
        let params = params.iter().map(dyn_clone::clone).collect::<Vec<_>>();
        let secrets = Arc::clone(&self.params);
        let postgres_session_in_utc = self.postgres_session_in_utc;

        let cancellation_token = tokio_util::sync::CancellationToken::new();
        let cloned_token = cancellation_token.clone();

        tokio::spawn(async move {
            let shutdown = async {
                shutdown_signal().await;
                cancellation_token.clone().cancel();
            };

            tokio::select! {
                () = cancellation_token.cancelled() => {},
                () = shutdown => {},
            }
        });

        let join_handle = tokio::task::spawn_blocking(move || {
            let handle = Handle::current();
            let cxn = handle.block_on(async { conn.lock().await });

            let mut prepared = cxn.prepare(&sql)?;
            let result_schema = ResultSchema::read(&mut prepared, postgres_session_in_utc)?;
            blocking_channel_send(&schema_tx, Arc::clone(&result_schema.spice))?;

            let mut statement = prepared.into_handle();

            bind_parameters(&mut statement, &params)?;

            // StatementImpl<'_>::execute is unsafe, CursorImpl<_>::new is unsafe
            let cursor = unsafe {
                match statement.execute() {
                    SqlResult::Success(()) | SqlResult::SuccessWithInfo(()) => {}
                    SqlResult::Error { function } => {
                        let detail = odbc_error_message(&statement, function);
                        return Err(Error::ODBCAPIErrorNoSource {
                            message: format!("SQLExecute failed: {detail}"),
                        }
                        .into());
                    }
                    SqlResult::NoData => {
                        return Err(Error::ODBCAPIErrorNoSource {
                            message: "Query returned NoData (no result set)".to_string(),
                        }
                        .into());
                    }
                    state @ (SqlResult::NeedData | SqlResult::StillExecuting) => {
                        return Err(Error::ODBCAPIErrorNoSource {
                            message: format!("Unexpected ODBC state after execute: {state:?}"),
                        }
                        .into());
                    }
                }

                // Verify the statement actually produced a result set before creating a cursor
                // Reading from an invalid cursor would segfault in the ODBC C driver.
                match statement.num_result_cols() {
                    SqlResult::Success(cols) | SqlResult::SuccessWithInfo(cols) => {
                        if cols == 0 {
                            return Err(Error::ODBCAPIErrorNoSource {
                                message:
                                    "Statement did not produce a result set (0 columns reported)"
                                        .to_string(),
                            }
                            .into());
                        }
                    }
                    SqlResult::Error { function } => {
                        let detail = odbc_error_message(&statement, function);
                        return Err(Error::ODBCAPIErrorNoSource {
                            message: format!("Failed to determine result column count: {detail}"),
                        }
                        .into());
                    }
                    state => {
                        return Err(Error::ODBCAPIErrorNoSource {
                            message: format!(
                                "Unexpected ODBC state checking result columns: {state:?}"
                            ),
                        }
                        .into());
                    }
                }

                Ok::<_, GenericError>(CursorImpl::new(statement.as_stmt_ref()))
            }?;

            let reader = build_odbc_reader(cursor, &result_schema.odbc, &secrets)?;
            for batch in reader {
                if cloned_token.is_cancelled() {
                    return Err(Error::ChannelError {
                        message: "process is terminated".to_string(),
                    }
                    .into());
                }
                let batch = batch.context(ODBCArrowReadSnafu)?;
                blocking_channel_send(&batch_tx, result_schema.to_spice(&batch)?)?;
            }
            if !cloned_token.is_cancelled() {
                cloned_token.cancel();
            }

            Ok::<_, GenericError>(())
        });

        // we need to wait for the schema first before we can build our RecordBatchStreamAdapter
        let Some(schema) = schema_rx.recv().await else {
            // if the channel drops, the task errored
            if !join_handle.is_finished() {
                unreachable!("Schema channel should not have dropped before the task finished");
            }

            let result = join_handle.await?;
            let Err(err) = result else {
                unreachable!("Task should have errored");
            };

            return Err(err);
        };

        let output_stream = stream! {
            while let Some(batch) = batch_rx.recv().await {
                yield Ok(batch);
            }

            match join_handle.await {
                Err(e) => {
                    yield Err(DataFusionError::Execution(format!(
                        "Failed to execute ODBC query: {e}"
                    )))
                }
                Ok(Err(e)) => {
                    yield Err(DataFusionError::Execution(format!(
                        "Failed to execute ODBC query: {e}"
                    )))
                }
                Ok(Ok(())) => {}
            }
        };

        Ok(Box::pin(RecordBatchStreamAdapter::new(
            schema,
            output_stream,
        )))
    }

    async fn execute(&self, query: &str, params: &[ODBCParameter]) -> Result<u64> {
        self.check_sql(query)?;
        let cxn = self.conn.lock().await;
        let prepared = cxn.prepare(query)?;
        let mut statement = prepared.into_handle();

        bind_parameters(&mut statement, params)?;

        let row_count = unsafe {
            if let SqlResult::Error { function } = statement.execute() {
                let detail = odbc_error_message(&statement, function);
                return Err(Error::ODBCAPIErrorNoSource {
                    message: format!("Failed to execute statement: {detail}"),
                }
                .into());
            }

            match statement.row_count() {
                SqlResult::Success(count) | SqlResult::SuccessWithInfo(count) => count,
                SqlResult::NoData => 0,
                SqlResult::Error { function } => {
                    let detail = odbc_error_message(&statement, function);
                    return Err(Error::ODBCAPIErrorNoSource {
                        message: format!("Failed to get row count: {detail}"),
                    }
                    .into());
                }
                SqlResult::NeedData | SqlResult::StillExecuting => {
                    return Err(Error::ODBCAPIErrorNoSource {
                        message: "Unexpected SQL state when getting row count".to_string(),
                    }
                    .into());
                }
            }
        };

        Ok(row_count.try_into().context(TryFromSnafu)?)
    }
}

fn build_odbc_reader<C: Cursor>(
    cursor: C,
    schema: &Arc<arrow_odbc::arrow::datatypes::Schema>,
    params: &HashMap<String, SecretString>,
) -> Result<OdbcReader<C>, Error> {
    let mut builder = OdbcReaderBuilder::new();
    builder.with_schema(Arc::clone(schema));
    builder.trim_fixed_sized_characters(true);

    let bind_as_usize = |k: &str, default: Option<usize>, f: &mut dyn FnMut(usize)| {
        params
            .get(k)
            .map(SecretBox::expose_secret)
            .map(String::from)
            .and_then(|s| s.parse::<usize>().ok())
            .or(default)
            .into_iter()
            .for_each(f);
    };

    bind_as_usize("max_binary_size", None, &mut |s| {
        builder.with_max_binary_size(s);
    });
    bind_as_usize("max_text_size", None, &mut |s| {
        builder.with_max_text_size(s);
    });
    bind_as_usize("max_bytes_per_batch", Some(512_000_000), &mut |s| {
        builder.with_max_bytes_per_batch(s);
    });

    // larger default max_num_rows_per_batch reduces IO overhead but increases memory usage
    // lower numbers reduce memory usage but increase IO overhead
    bind_as_usize("max_num_rows_per_batch", Some(4000), &mut |s| {
        builder.with_max_num_rows_per_batch(s);
    });

    builder.build(cursor).context(ArrowODBCSnafu)
}

/// The type name `PostgreSQL`'s ODBC driver reports for a `timestamp with time zone` result
/// column (`SQL_DESC_TYPE_NAME`). It reports the column's SQL type as `SQL_TYPE_TIMESTAMP`,
/// as for a `timestamp`, and reads its value as the time on the session's clock.
pub(crate) const POSTGRES_TIMESTAMPTZ_TYPE_NAME: &str = "timestamptz";

/// The type name `PostgreSQL`'s ODBC driver reports for a `double precision` result column.
/// It reports the column's SQL type as `SQL_FLOAT` with a precision of 17 decimal digits,
/// which arrow-odbc reads as a binary precision of at most 24 bits, so as a `Float32`.
pub(crate) const POSTGRES_DOUBLE_TYPE_NAME: &str = "float8";

/// The schema arrow-odbc reads a result set in, and the one Spice gives it.
///
/// arrow-odbc types every `SQL_TYPE_TIMESTAMP` column as a timestamp without a zone. On a
/// `PostgreSQL` session in UTC, the time a `timestamptz` reads as is its instant in UTC, so
/// Spice types such a column `Timestamp(unit, "UTC")`, as the `PostgreSQL` connector does, and
/// `DataFusion` evaluates `AT TIME ZONE`, `date_trunc` and comparisons on it as instants.
/// arrow-odbc types an `SQL_FLOAT` column of precision 24 or less `Float32`, taking the
/// precision as bits. `PostgreSQL`'s driver reports a `double precision` column that way, with
/// a precision of 17 decimal digits, and a `Float32` would drop the half of each value's digits
/// that `PostgreSQL` stores. So arrow-odbc reads such a column as a `Float64`, which the driver
/// fills with the whole double. A `real` keeps its `Float32`, and so does any column of
/// another driver.
///
/// arrow-odbc's schema and record batches are the workspace Arrow's, so every other column
/// passes through as it is.
pub(crate) struct ResultSchema {
    /// What arrow-odbc reads.
    pub(crate) odbc: SchemaRef,
    /// What Spice gives the table and the query.
    pub(crate) spice: SchemaRef,
    /// The columns that are `timestamptz` instants in UTC.
    in_utc: Vec<usize>,
    /// The `double precision` columns read as `Float64`.
    doubles: Vec<usize>,
}

impl ResultSchema {
    pub(crate) fn read(
        prepared: &mut impl odbc_api::ResultSetMetadata,
        postgres_session_in_utc: bool,
    ) -> Result<Self> {
        let inferred = arrow_schema_from(prepared, None, false)?;
        let mut in_utc = Vec::new();
        let mut doubles = Vec::new();
        if postgres_session_in_utc {
            for (index, field) in inferred.fields().iter().enumerate() {
                let (type_name, columns) = match field.data_type() {
                    DataType::Timestamp(_, None) => (POSTGRES_TIMESTAMPTZ_TYPE_NAME, &mut in_utc),
                    DataType::Float32 => (POSTGRES_DOUBLE_TYPE_NAME, &mut doubles),
                    _ => continue,
                };
                let column = u16::try_from(index + 1).context(TryFromSnafu)?;
                if column_type_name(prepared, column)? == type_name {
                    columns.push(index);
                }
            }
        }
        Ok(Self::new(
            Arc::new(read_as_doubles(inferred, &doubles)),
            in_utc,
            doubles,
        ))
    }

    fn new(odbc: SchemaRef, in_utc: Vec<usize>, doubles: Vec<usize>) -> Self {
        let spice = if in_utc.is_empty() {
            Arc::clone(&odbc)
        } else {
            let fields: Vec<Field> = odbc
                .fields()
                .iter()
                .enumerate()
                .map(|(index, field)| match field.data_type() {
                    DataType::Timestamp(unit, None) if in_utc.contains(&index) => field
                        .as_ref()
                        .clone()
                        .with_data_type(DataType::Timestamp(*unit, Some("UTC".into()))),
                    _ => field.as_ref().clone(),
                })
                .collect();
            Arc::new(Schema::new_with_metadata(fields, odbc.metadata().clone()))
        };
        Self {
            odbc,
            spice,
            in_utc,
            doubles,
        }
    }

    /// The columns Spice reads as another type than builds before [`RETYPED_AT`] did:
    /// each `timestamptz`, then read as a timestamp without a zone, and each `double
    /// precision`, then read as a `Float32`.
    pub(crate) fn retyped_columns(&self) -> Vec<arrow_tools::type_mapping::RetypedColumn> {
        let fields = self.odbc.fields();
        let in_utc = self.in_utc.iter().filter_map(|&index| {
            let field = fields.get(index)?;
            match field.data_type() {
                DataType::Timestamp(unit, None) => Some((
                    field,
                    "PostgreSQL timestamptz",
                    DataType::Timestamp(*unit, None),
                )),
                _ => None,
            }
        });
        let doubles = self.doubles.iter().filter_map(|&index| {
            fields
                .get(index)
                .map(|field| (field, "PostgreSQL double precision", DataType::Float32))
        });
        in_utc
            .chain(doubles)
            .map(|(field, source_type, previous)| {
                // The startup check that waits for the source keys off these types.
                debug_assert!(may_be_retyped(&previous));
                arrow_tools::type_mapping::RetypedColumn {
                    column: field.name().clone(),
                    source_type: source_type.to_string(),
                    previous,
                    revision: RETYPED_AT,
                }
            })
            .collect()
    }

    /// A batch arrow-odbc read, in Spice's schema. Giving the instants their zone shares the
    /// buffers.
    pub(crate) fn to_spice(&self, batch: &RecordBatch) -> Result<RecordBatch> {
        if self.in_utc.is_empty() {
            return Ok(batch.clone());
        }
        let mut columns = batch.columns().to_vec();
        for &index in &self.in_utc {
            let column = &columns[index];
            columns[index] = match column.data_type() {
                DataType::Timestamp(TimeUnit::Second, None) => Arc::new(
                    column
                        .as_primitive::<TimestampSecondType>()
                        .clone()
                        .with_timezone("UTC"),
                ) as ArrayRef,
                DataType::Timestamp(TimeUnit::Millisecond, None) => Arc::new(
                    column
                        .as_primitive::<TimestampMillisecondType>()
                        .clone()
                        .with_timezone("UTC"),
                ),
                DataType::Timestamp(TimeUnit::Microsecond, None) => Arc::new(
                    column
                        .as_primitive::<TimestampMicrosecondType>()
                        .clone()
                        .with_timezone("UTC"),
                ),
                DataType::Timestamp(TimeUnit::Nanosecond, None) => Arc::new(
                    column
                        .as_primitive::<TimestampNanosecondType>()
                        .clone()
                        .with_timezone("UTC"),
                ),
                other => {
                    return Err(Error::ODBCAPIErrorNoSource {
                        message: format!(
                            "ODBC read column {index} as {other}, not as the timestamp its schema \
                             names. Report a bug at https://github.com/spiceai/spiceai/issues"
                        ),
                    }
                    .into());
                }
            };
        }
        Ok(RecordBatch::try_new(Arc::clone(&self.spice), columns).context(ArrowSnafu)?)
    }
}

/// `schema` with the columns at `doubles` typed `Float64`. arrow-odbc binds a buffer of each
/// field's type, so the driver converts those columns' values to doubles.
fn read_as_doubles(schema: Schema, doubles: &[usize]) -> Schema {
    if doubles.is_empty() {
        return schema;
    }
    let fields: Vec<Field> = schema
        .fields()
        .iter()
        .enumerate()
        .map(|(index, field)| {
            let field = field.as_ref().clone();
            if doubles.contains(&index) {
                field.with_data_type(DataType::Float64)
            } else {
                field
            }
        })
        .collect();
    Schema::new_with_metadata(fields, schema.metadata().clone())
}

/// The name the driver gives the type of result column `column` (from 1), its
/// `SQL_DESC_TYPE_NAME`. odbc-api reads the column's SQL type, but not this name.
fn column_type_name(statement: &mut impl AsStatementRef, column: u16) -> Result<String, Error> {
    // A type name is short; one that does not fit is not one Spice looks for.
    let mut buffer = [0u8; 256];
    let mut length: i16 = 0;
    let statement = statement.as_stmt_ref();
    // SAFETY: the handle is a live statement with a result set, the driver writes at most
    // `buffer.len()` bytes into `buffer`, which outlives the call, and its length into `length`.
    let result = unsafe {
        odbc_api::sys::SQLColAttribute(
            statement.as_sys(),
            column,
            odbc_api::sys::Desc::TypeName,
            buffer.as_mut_ptr().cast(),
            i16::try_from(buffer.len()).unwrap_or(i16::MAX),
            &raw mut length,
            std::ptr::null_mut(),
        )
    };
    if !matches!(
        result,
        odbc_api::sys::SqlReturn::SUCCESS | odbc_api::sys::SqlReturn::SUCCESS_WITH_INFO
    ) {
        return Err(Error::ColumnTypeName {
            column,
            message: odbc_error_message(&statement, "SQLColAttribute"),
        });
    }
    let written = usize::try_from(length)
        .unwrap_or(0)
        .min(buffer.len().saturating_sub(1));
    Ok(String::from_utf8_lossy(&buffer[..written]).into_owned())
}

/// Extracts diagnostic error messages from an ODBC handle after a failed call.
///
/// Returns a formatted string containing all diagnostic records, or the function name
/// if no diagnostic records are available.
fn odbc_error_message(handle: &(impl Diagnostics + ?Sized), function: &str) -> String {
    let mut messages = Vec::new();
    let mut record = Record::with_capacity(512);
    let mut rec_number: i16 = 1;
    while record.fill_from(handle, rec_number) {
        messages.push(format!("{record}"));
        rec_number += 1;

        if rec_number > 10 {
            // A failed ODBC call typically produces 1–3 diagnostic records; cap at 10 to guard
            // against misbehaving drivers that could cause an infinite loop or an overflow.
            messages.push("...".to_string());
            break;
        }
    }
    if messages.is_empty() {
        function.to_string()
    } else {
        messages.join("; ")
    }
}

/// Binds parameter to an ODBC statement.
///
/// `StatementImpl<'_>::bind_input_parameter` is unsafe.
fn bind_parameters(statement: &mut StatementImpl, params: &[ODBCParameter]) -> Result<(), Error> {
    for (i, param) in params.iter().enumerate() {
        unsafe {
            let param_index = (i + 1).try_into().context(UnableToBindIntParameterSnafu)?;
            if let SqlResult::Error { function } =
                statement.bind_input_parameter(param_index, param.as_input_parameter())
            {
                let detail = odbc_error_message(statement, function);
                return Err(Error::ODBCAPIErrorNoSource {
                    message: format!("Failed to bind parameter {}: {detail}", i + 1),
                });
            }
        }
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use odbc_api::IntoParameter;
    use odbc_api::handles::OutputStringBuffer;

    use crate::odbcpool::ODBCPool;
    use std::str;

    use super::*;

    /// On a `PostgreSQL` session in UTC, a `timestamptz` column of every precision reads as
    /// the same instants typed in UTC, and every other column, a `timestamp` included, as
    /// arrow-odbc read it. `odbc-postgres.yaml` reads the type names from psqlODBC.
    #[test]
    fn a_timestamptz_column_reads_as_its_instants_in_utc() {
        use arrow::array::{
            Int32Array, TimestampMicrosecondArray, TimestampMillisecondArray,
            TimestampNanosecondArray, TimestampSecondArray,
        };

        let instants = [Some(-1), Some(0), None, Some(1_767_225_600)];
        let columns: Vec<ArrayRef> = vec![
            Arc::new(TimestampSecondArray::from(instants.to_vec())),
            Arc::new(TimestampMillisecondArray::from(instants.to_vec())),
            Arc::new(TimestampMicrosecondArray::from(instants.to_vec())),
            Arc::new(TimestampNanosecondArray::from(instants.to_vec())),
            Arc::new(TimestampMicrosecondArray::from(instants.to_vec())),
            Arc::new(Int32Array::from(vec![Some(1), Some(2), None, Some(4)])),
        ];
        let odbc = Arc::new(Schema::new(
            ["s", "ms", "us", "ns", "nts", "id"]
                .iter()
                .zip(&columns)
                .map(|(name, column)| Field::new(*name, column.data_type().clone(), true))
                .collect::<Vec<_>>(),
        ));
        let batch = RecordBatch::try_new(Arc::clone(&odbc), columns.clone()).expect("a batch");

        let schema = ResultSchema::new(Arc::clone(&odbc), vec![0, 1, 2, 3], vec![]);
        let read = schema
            .to_spice(&batch)
            .expect("the batch in Spice's schema");
        assert_eq!(read.schema(), schema.spice);
        let utc = |unit| DataType::Timestamp(unit, Some("UTC".into()));
        assert_eq!(
            read.schema()
                .fields()
                .iter()
                .map(|field| field.data_type().clone())
                .collect::<Vec<_>>(),
            [
                utc(TimeUnit::Second),
                utc(TimeUnit::Millisecond),
                utc(TimeUnit::Microsecond),
                utc(TimeUnit::Nanosecond),
                DataType::Timestamp(TimeUnit::Microsecond, None),
                DataType::Int32,
            ]
        );
        for (index, (read, odbc)) in read.columns().iter().zip(&columns).enumerate() {
            assert_eq!(
                read.to_data().buffers(),
                odbc.to_data().buffers(),
                "{index}"
            );
            assert_eq!(read.nulls(), odbc.nulls(), "{index}");
        }

        let unchanged = ResultSchema::new(Arc::clone(&odbc), vec![], vec![]);
        assert_eq!(unchanged.spice, odbc);
        assert_eq!(unchanged.to_spice(&batch).expect("the batch"), batch);
        assert_eq!(unchanged.retyped_columns(), []);
    }

    /// Each `timestamptz` column names the zoneless timestamp of its unit earlier builds
    /// read it as, and each `double precision` column the `Float32`, both at revision 1;
    /// no other column is named.
    #[test]
    fn the_columns_read_as_another_type_name_the_type_they_were_read_as() {
        use arrow_tools::type_mapping::RetypedColumn;
        let odbc = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, true),
            Field::new("at", DataType::Timestamp(TimeUnit::Microsecond, None), true),
            Field::new("v", DataType::Float64, true),
            Field::new("r", DataType::Float32, true),
            Field::new(
                "nts",
                DataType::Timestamp(TimeUnit::Microsecond, None),
                true,
            ),
            Field::new("ms", DataType::Timestamp(TimeUnit::Millisecond, None), true),
        ]));
        let schema = ResultSchema::new(odbc, vec![1, 5], vec![2]);
        let retyped = |column: &str, source_type: &str, previous| RetypedColumn {
            column: column.to_string(),
            source_type: source_type.to_string(),
            previous,
            revision: 1,
        };
        assert_eq!(
            schema.retyped_columns(),
            [
                retyped(
                    "at",
                    "PostgreSQL timestamptz",
                    DataType::Timestamp(TimeUnit::Microsecond, None)
                ),
                retyped(
                    "ms",
                    "PostgreSQL timestamptz",
                    DataType::Timestamp(TimeUnit::Millisecond, None)
                ),
                retyped("v", "PostgreSQL double precision", DataType::Float32),
            ]
        );
    }

    // This test crudely validates that parameters are being received by the ODBC driver.
    // Requires SQLite ODBC driver to be installed: `apt install libsqliteodbc` or equivalent.
    #[ignore = "Requires SQLite ODBC driver"]
    #[tokio::test]
    async fn test_bind_parameters() -> Result<()> {
        // It is possible to connect to the SQLite driver without an underlying file
        // We provide a dummy connection_string since ODBCPool::new requires it,
        // but we use driver_connect directly which ignores it
        let mut params = HashMap::new();
        params.insert(
            "connection_string".to_string(),
            secrecy::SecretString::from("Driver={SQLite}"),
        );
        let pool = ODBCPool::new(params).expect("Must create ODBC pool");
        let env = pool.odbc_environment();
        let driver_cxn = env
            .driver_connect(
                "Driver={SQLite}",
                &mut OutputStringBuffer::empty(),
                odbc_api::DriverCompleteOption::NoPrompt,
            )
            .expect("Must make driver connection");

        // Using a projection as our 'table', we can make a simple query to determine whether
        // or not our parameters are being correctly bound. This won't return any rows unless
        // we bind ("hopper", 100).
        let mut statement = driver_cxn
            .prepare("select * from (select 'hopper' as name, 100 as age) as cats where name = ? and age = ?")
            .expect("Must prepare")
            .into_handle();

        let params: Vec<Box<dyn ODBCSyncParameter>> = vec![
            Box::new("hopper".into_parameter()),
            Box::new((100_i32).into_parameter()),
        ];

        bind_parameters(&mut statement, params.as_slice()).expect("Must bind parameters");

        let mut cursor = unsafe {
            statement.execute().unwrap();
            CursorImpl::new(statement.as_stmt_ref())
        };

        let mut first = cursor
            .next_row()
            .expect("At least one row")
            .expect("That is present");

        let mut name_vec = vec![];
        let mut age_vec = vec![];

        first.get_text(1, &mut name_vec).expect("Must get name");
        first.get_text(2, &mut age_vec).expect("Must get age");

        assert_eq!(str::from_utf8(&name_vec).expect("valid utf-8"), "hopper");
        assert_eq!(str::from_utf8(&age_vec).expect("valid utf-8"), "100");

        Ok(())
    }
}
