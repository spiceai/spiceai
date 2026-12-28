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

use async_trait::async_trait;
use bigdecimal::BigDecimal;
use snafu::{ResultExt, Snafu};

use arrow::datatypes::{Field, Schema, SchemaRef};
use datafusion::{
    catalog::Session,
    common::TableReference,
    datasource::{TableProvider, TableType},
    error::DataFusionError,
    logical_expr::TableProviderFilterPushDown,
    physical_plan::ExecutionPlan,
    prelude::Expr,
};

use std::collections::BTreeSet;
use std::sync::Arc;

use crate::oracle::{
    connection::OracleConnectionPool, convert::map_oracle_type_to_arrow_type,
    execution_plan::OracleExecPlan, filter::classify_filter,
};
pub mod connection;
mod convert;
mod execution_plan;
mod filter;
pub mod provider;

// Re-export the native Oracle connector for use in dependent crates (e.g., integration tests)
pub use oracle::Connector as oracle_connector;

#[derive(Debug, Snafu)]
pub enum Error {
    #[snafu(display("Failed to establish connection: {source}"))]
    ConnectionError { source: oracle::Error },

    #[snafu(display("Failed to establish connection: {source}"))]
    ConnectionPoolError {
        source: Box<dyn std::error::Error + Send + Sync>,
    },

    #[snafu(display(
        "Failed to connect to the Oracle server within 30 seconds. Check that the server is running and that the connection parameters are correct. For details, visit: https://spiceai.org/docs/components/data-connectors/oracle. The last connection error in that time: {reason}"
    ))]
    ConnectionTimedOut { reason: String },

    #[snafu(display(
        "No connection to the Oracle server was available within 30 seconds. The server may have stopped answering, or running queries may hold all of the connections. For details, visit: https://spiceai.org/docs/components/data-connectors/oracle"
    ))]
    NoConnectionAvailable,

    #[snafu(display("Failed to initialize Oracle client: {source}"))]
    OracleInitError { source: oracle::Error },

    #[snafu(display("Error executing query: {source}"))]
    QueryError { source: oracle::Error },

    #[snafu(display("Failed to retrieve table schema: {source}"))]
    SchemaRetrieval { source: oracle::Error },

    #[snafu(display("Failed to retrieve schema: table '{table}' does not exist"))]
    SchemaRetrievalTableNotFound { table: String },

    #[snafu(display(
        "Failed to retrieve schema: Spice supports none of the column types of table '{table}' ({data_types}). For the supported types, visit: https://spiceai.org/docs/components/data-connectors/oracle#types"
    ))]
    NoSupportedColumns { table: String, data_types: String },

    #[snafu(display("Failed to retrieve schema for '{table}': catalogs are not supported"))]
    SchemaRetrievalCatalogsUnsupported { table: String },

    #[snafu(display("Unsupported data type for column '{column}': {data_type}"))]
    UnsupportedType { data_type: String, column: String },

    #[snafu(display("Failed to build record batch: {source}"))]
    FailedToBuildRecordBatch { source: arrow::error::ArrowError },

    #[snafu(display("No column found for index {index}"))]
    NoColumnForIndex { index: usize },

    #[snafu(display("Failed to downcast builder for column '{column}' of type '{native_type}'"))]
    FailedToDowncastBuilder { native_type: String, column: String },

    #[snafu(display(
        "Failed to retrieve value of type '{native_type}' for column '{column}': {source}"
    ))]
    FailedToRetrieveValue {
        source: Box<dyn std::error::Error + Send + Sync>,
        native_type: String,
        column: String,
    },

    #[snafu(display("Cannot represent BigDecimal as i128: {big_decimal}"))]
    FailedToConvertBigDecimalToI128 { big_decimal: BigDecimal },

    // NaiveDateTime
    #[snafu(display("Failed to convert chrono::NaiveDateTime {v} to nanos timestamp"))]
    FailedToConvertNaiveDateTimeToNanos { v: chrono::NaiveDateTime },

    #[snafu(display("Failed to parse decimal string as BigInterger {value}: {source}"))]
    FailedToParseBigDecimal {
        value: String,
        source: bigdecimal::ParseBigDecimalError,
    },

    #[snafu(display("Oracle blocking task failed to complete: {source}"))]
    TaskJoin { source: tokio::task::JoinError },
}

pub type Result<T, E = Error> = std::result::Result<T, E>;

#[derive(Debug)]
pub struct OracleTableProvider {
    conn: Arc<OracleConnectionPool>,
    schema: SchemaRef,
    table: TableReference,
}

impl OracleTableProvider {
    pub async fn new(conn: Arc<OracleConnectionPool>, table: &TableReference) -> Result<Self> {
        let schema = Self::get_schema(Arc::clone(&conn), table).await?;

        Ok(Self {
            conn,
            schema,
            table: table.clone(),
        })
    }

    pub async fn get_schema(
        conn: Arc<OracleConnectionPool>,
        table: &TableReference,
    ) -> Result<SchemaRef> {
        if table.catalog().is_some() {
            return Err(Error::SchemaRetrievalCatalogsUnsupported {
                table: table.to_string(),
            });
        }

        let table_name = table.table();

        let (columns_meta_query, params): (String, Vec<String>) = match table.schema() {
            Some(schema_name) => (
                "SELECT COLUMN_NAME, DATA_TYPE, DATA_PRECISION, DATA_SCALE \
                    FROM ALL_TAB_COLUMNS \
                    WHERE TABLE_NAME = :1 AND OWNER = :2 \
                    ORDER BY COLUMN_ID"
                    .to_string(),
                vec![table_name.to_string(), schema_name.to_string()],
            ),
            // In Oracle, the default schema is the user's schema that is used to connect when no specific schema is provided in a SQL statement.
            // We use SYS_CONTEXT to get the current schema name.
            None => (
                "SELECT COLUMN_NAME, DATA_TYPE, DATA_PRECISION, DATA_SCALE \
                    FROM ALL_TAB_COLUMNS \
                    WHERE TABLE_NAME = :1 AND OWNER = SYS_CONTEXT('USERENV', 'CURRENT_SCHEMA') \
                    ORDER BY COLUMN_ID"
                    .to_string(),
                vec![table_name.to_string()],
            ),
        };

        tracing::debug!("Executing schema query for dataset {table}: {columns_meta_query}");

        // `rust-oracle` is a synchronous OCI driver; the broker round-trip and
        // lazy row fetches block the calling thread. Run them on the blocking
        // pool (with an owned `'static` connection) so dataset registration
        // doesn't stall the async runtime thread.
        let pooled = conn.get_owned().await?;
        let table_display = table.to_string();

        let (fields, unsupported_types) = tokio::task::spawn_blocking(move || -> Result<_> {
            let params: Vec<&dyn oracle::sql_type::ToSql> = params
                .iter()
                .map(|s| s as &dyn oracle::sql_type::ToSql)
                .collect();

            let query_res = pooled
                .query(&columns_meta_query, &params)
                .context(QuerySnafu)?;

            let mut fields = Vec::new();
            let mut unsupported_types = BTreeSet::new();

            for row_result in query_res {
                let row = row_result.context(QuerySnafu)?;

                let column_name: String = row.get(0).context(SchemaRetrievalSnafu)?;
                let data_type: String = row.get(1).context(SchemaRetrievalSnafu)?;
                let numeric_precision: Option<u8> = row.get(2).context(SchemaRetrievalSnafu)?;
                let numeric_scale: Option<i8> = row.get(3).context(SchemaRetrievalSnafu)?;

                let Some(arrow_data_type) =
                    map_oracle_type_to_arrow_type(&data_type, numeric_precision, numeric_scale)
                else {
                    tracing::warn!(
                        "Column '{column_name}' of dataset {table_display} has unsupported data type '{data_type}' and will be ignored"
                    );
                    unsupported_types.insert(data_type);
                    continue;
                };

                fields.push(Field::new(column_name, arrow_data_type, true));
            }

            Ok((fields, unsupported_types))
        })
        .await
        .context(TaskJoinSnafu)??;

        if fields.is_empty() {
            return Err(no_columns(table, unsupported_types));
        }

        tracing::trace!("Retrieved dataset {table} schema: {fields:?}");

        Ok(Arc::new(Schema::new(fields)))
    }
}

/// A table without a usable column: one Oracle does not list, or one whose types are all
/// unsupported.
fn no_columns(table: &TableReference, unsupported_types: BTreeSet<String>) -> Error {
    if unsupported_types.is_empty() {
        return Error::SchemaRetrievalTableNotFound {
            table: table.to_string(),
        };
    }
    Error::NoSupportedColumns {
        table: table.to_string(),
        data_types: Vec::from_iter(unsupported_types).join(", "),
    }
}

#[async_trait]
impl TableProvider for OracleTableProvider {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> std::result::Result<Vec<TableProviderFilterPushDown>, DataFusionError> {
        Ok(filters
            .iter()
            .map(|filter| classify_filter(filter, &self.schema))
            .collect())
    }

    async fn scan(
        &self,
        _state: &dyn Session,
        projection: Option<&Vec<usize>>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> datafusion::error::Result<Arc<dyn ExecutionPlan>> {
        Ok(Arc::new(OracleExecPlan::new(
            projection,
            &self.schema,
            &self.table,
            Arc::clone(&self.conn),
            filters,
            limit,
        )?))
    }
}
