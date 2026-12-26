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

use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::{
    catalog::Session,
    common::TableReference,
    datasource::{TableProvider, TableType},
    error::DataFusionError,
    logical_expr::{BinaryExpr, Operator, TableProviderFilterPushDown},
    physical_plan::ExecutionPlan,
    prelude::Expr,
    sql::unparser::Unparser,
};

use std::sync::Arc;

use crate::oracle::{
    connection::OracleConnectionPool, convert::map_oracle_type_to_arrow_type,
    execution_plan::OracleExecPlan,
};
pub mod connection;
mod convert;
mod execution_plan;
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

    #[snafu(display("Failed to initialize Oracle client: {source}"))]
    OracleInitError { source: oracle::Error },

    #[snafu(display("Error executing query: {source}"))]
    QueryError { source: oracle::Error },

    #[snafu(display("Failed to retrieve table schema: {source}"))]
    SchemaRetrieval { source: oracle::Error },

    #[snafu(display("Failed to retrieve schema: table '{table}' does not exist"))]
    SchemaRetrievalTableNotFound { table: String },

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
                    WHERE TABLE_NAME = :1 AND OWNER = :2"
                    .to_string(),
                vec![table_name.to_string(), schema_name.to_string()],
            ),
            // In Oracle, the default schema is the user's schema that is used to connect when no specific schema is provided in a SQL statement.
            // We use SYS_CONTEXT to get the current schema name.
            None => (
                "SELECT COLUMN_NAME, DATA_TYPE, DATA_PRECISION, DATA_SCALE \
                    FROM ALL_TAB_COLUMNS \
                    WHERE TABLE_NAME = :1 AND OWNER = SYS_CONTEXT('USERENV', 'CURRENT_SCHEMA')"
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

        let fields = tokio::task::spawn_blocking(move || -> Result<Vec<Field>> {
            let params: Vec<&dyn oracle::sql_type::ToSql> = params
                .iter()
                .map(|s| s as &dyn oracle::sql_type::ToSql)
                .collect();

            let query_res = pooled
                .query(&columns_meta_query, &params)
                .context(QuerySnafu)?;

            let mut fields = Vec::new();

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
                    continue;
                };

                fields.push(Field::new(column_name, arrow_data_type, true));
            }

            Ok(fields)
        })
        .await
        .context(TaskJoinSnafu)??;

        if fields.is_empty() {
            return Err(Error::SchemaRetrievalTableNotFound {
                table: table.to_string(),
            });
        }

        tracing::trace!("Retrieved dataset {table} schema: {fields:?}");

        Ok(Arc::new(Schema::new(fields)))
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
            .map(|filter| classify_filter(filter))
            .collect())
    }

    async fn scan(
        &self,
        _state: &dyn Session,
        projection: Option<&[usize]>,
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

fn classify_filter(filter: &Expr) -> TableProviderFilterPushDown {
    let Expr::BinaryExpr(BinaryExpr { left, op, right }) = filter else {
        return TableProviderFilterPushDown::Unsupported;
    };
    let compares = matches!(
        op,
        Operator::Eq | Operator::Lt | Operator::LtEq | Operator::Gt | Operator::GtEq
    );
    // Oracle requires a specific format for datetime literals to correctly cast them to timestamps.
    // Currently, the expression unparser cannot handle timestamps, resulting in
    // an `ORA-01843: not a valid month` error.
    // https://github.com/spiceai/spiceai/issues/6325
    let has_datetime = is_datetime_related_expr(left) || is_datetime_related_expr(right);
    // `scan` writes the filter with this dialect.
    let has_sql = || {
        Unparser::new(&OracleExecPlan::dialect())
            .expr_to_sql(filter)
            .is_ok()
    };
    if compares && !has_datetime && has_sql() {
        TableProviderFilterPushDown::Exact
    } else {
        TableProviderFilterPushDown::Unsupported
    }
}

fn is_datetime_related_expr(expr: &Expr) -> bool {
    match expr {
        Expr::Cast(cast) => {
            matches!(
                cast.field.data_type(),
                DataType::Time32(_)
                    | DataType::Time64(_)
                    | DataType::Date32
                    | DataType::Date64
                    | DataType::Timestamp(_, _)
            )
        }
        Expr::Literal(literal, _) => {
            matches!(
                literal.data_type(),
                DataType::Time32(_)
                    | DataType::Time64(_)
                    | DataType::Date32
                    | DataType::Date64
                    | DataType::Timestamp(_, _)
            )
        }
        Expr::ScalarVariable(field, _) => {
            matches!(
                field.data_type(),
                DataType::Time32(_)
                    | DataType::Time64(_)
                    | DataType::Date32
                    | DataType::Date64
                    | DataType::Timestamp(_, _)
            )
        }
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Oracle has no `= ANY` over an array, so a filter with one inside is not promised.
    #[test]
    fn a_filter_without_oracle_sql_is_not_pushed() {
        use crate::sql_expr::test_plans;
        use datafusion::logical_expr::{lit, when};

        assert_eq!(
            classify_filter(&test_plans::plain()),
            TableProviderFilterPushDown::Exact
        );
        let nested = when(test_plans::eq_any(), lit(1_i64))
            .otherwise(lit(0_i64))
            .expect("case")
            .eq(lit(1_i64));
        assert_eq!(
            classify_filter(&nested),
            TableProviderFilterPushDown::Unsupported
        );
    }
}
