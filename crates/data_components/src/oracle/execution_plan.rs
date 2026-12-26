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

use std::{fmt, sync::Arc};

use arrow::{
    array::RecordBatch,
    datatypes::{DataType, Field, SchemaRef},
};
use datafusion::{
    common::TableReference,
    error::{DataFusionError, Result as DataFusionResult},
    execution::TaskContext,
    logical_expr::Expr,
    physical_expr::{EquivalenceProperties, LexOrdering, PhysicalSortExpr, expressions::Column},
    physical_plan::{
        DisplayAs, DisplayFormatType, ExecutionPlan, Partitioning, PlanProperties,
        SendableRecordBatchStream, SortOrderPushdownResult,
        execution_plan::{Boundedness, EmissionType},
        stream::RecordBatchReceiverStream,
    },
    sql::{
        sqlparser,
        unparser::{
            Unparser,
            dialect::{CustomDialect, CustomDialectBuilder},
        },
    },
};

pub type Result<T, E = super::Error> = std::result::Result<T, E>;

use oracle::Row;
use parking_lot::Mutex;
use snafu::ResultExt;
use tokio::sync::mpsc::Sender;

use crate::oracle::{
    QuerySnafu, TaskJoinSnafu, connection::OracleConnectionPool, convert::rows_to_arrow,
};

#[derive(Clone)]
pub struct OracleExecPlan {
    projected_schema: SchemaRef,
    table_reference: TableReference,
    pool: Arc<OracleConnectionPool>,
    filters: Vec<Expr>,
    limit: Option<usize>,
    sort_exprs: Vec<PhysicalSortExpr>,
    properties: Arc<PlanProperties>,
}

impl OracleExecPlan {
    pub fn new(
        projections: Option<&Vec<usize>>,
        schema: &SchemaRef,
        table_reference: &TableReference,
        pool: Arc<OracleConnectionPool>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> DataFusionResult<Self> {
        let projected_schema = project_schema_safe(schema, projections)?;

        Ok(Self {
            projected_schema: Arc::clone(&projected_schema),
            table_reference: table_reference.clone(),
            pool,
            filters: filters.to_vec(),
            limit,
            sort_exprs: Vec::new(),
            properties: Arc::new(PlanProperties::new(
                EquivalenceProperties::new(projected_schema),
                Partitioning::UnknownPartitioning(1),
                EmissionType::Incremental,
                Boundedness::Bounded,
            )),
        })
    }

    fn dialect() -> CustomDialect {
        CustomDialectBuilder::new()
            .with_identifier_quote_style('"')
            // Oracle's `FLOAT` is a `NUMBER`: it has no NaN or infinity, and a `BINARY_FLOAT`
            // that holds one fails the query (`ORA-03087`).
            .with_float64_ast_dtype(sqlparser::ast::DataType::Custom(
                sqlparser::ast::ObjectName::from(vec![sqlparser::ast::Ident::new("BINARY_DOUBLE")]),
                vec![],
            ))
            .build()
    }

    pub fn sql(&self) -> DataFusionResult<String> {
        let columns = self
            .projected_schema
            .fields()
            .iter()
            .map(|f| select_expression(f))
            .collect::<Vec<_>>()
            .join(", ");

        let dialect = OracleExecPlan::dialect();

        let where_expr = if self.filters.is_empty() {
            String::new()
        } else {
            let filter_expr = self
                .filters
                .iter()
                .map(|f| {
                    Unparser::new(&dialect)
                        .expr_to_sql(f)
                        .map(|e| format!("({e})"))
                })
                .collect::<DataFusionResult<Vec<String>>>()?
                .join(" AND ");
            format!("WHERE {filter_expr}")
        };

        let order_expr = if self.sort_exprs.is_empty() {
            String::new()
        } else {
            let sort_terms: DataFusionResult<Vec<String>> = self
                .sort_exprs
                .iter()
                .map(|sort| {
                    let col = sort.expr.downcast_ref::<Column>().ok_or_else(|| {
                        DataFusionError::Internal(
                            "Sort pushdown contains non-column expressions".to_string(),
                        )
                    })?;
                    let dir = if sort.options.descending {
                        "DESC"
                    } else {
                        "ASC"
                    };
                    let nulls = if sort.options.nulls_first {
                        "NULLS FIRST"
                    } else {
                        "NULLS LAST"
                    };
                    Ok(format!(
                        "{} {dir} {nulls}",
                        quote_oracle_identifier(col.name())
                    ))
                })
                .collect();
            format!("ORDER BY {}", sort_terms?.join(", "))
        };

        let limit_expr = if let Some(limit) = self.limit {
            format!("FETCH FIRST {limit} ROWS ONLY")
        } else {
            String::new()
        };

        let mut sql = format!(
            "SELECT {columns} FROM {table_reference}",
            table_reference = quote_table_reference(&self.table_reference)
        );
        if !where_expr.is_empty() {
            sql.push(' ');
            sql.push_str(&where_expr);
        }
        if !order_expr.is_empty() {
            sql.push(' ');
            sql.push_str(&order_expr);
        }
        if !limit_expr.is_empty() {
            sql.push(' ');
            sql.push_str(&limit_expr);
        }

        Ok(sql)
    }
}

impl std::fmt::Debug for OracleExecPlan {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        let sql = self.sql().unwrap_or_default();
        write!(f, "OracleExec sql={sql}")
    }
}

impl DisplayAs for OracleExecPlan {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter) -> std::fmt::Result {
        let sql = self.sql().unwrap_or_default();
        write!(f, "OracleExec sql={sql}")
    }
}

impl ExecutionPlan for OracleExecPlan {
    fn name(&self) -> &'static str {
        "OracleExec"
    }

    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.projected_schema)
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn apply_expressions(
        &self,
        f: &mut dyn FnMut(
            &Arc<dyn datafusion::physical_plan::PhysicalExpr>,
        ) -> datafusion::error::Result<
            datafusion::common::tree_node::TreeNodeRecursion,
        >,
    ) -> datafusion::error::Result<datafusion::common::tree_node::TreeNodeRecursion> {
        datafusion::physical_plan::apply_expression_roots(
            self.sort_exprs.iter().map(|sort_expr| &sort_expr.expr),
            f,
        )
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![]
    }

    fn with_new_children(
        self: Arc<Self>,
        _children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> DataFusionResult<Arc<dyn ExecutionPlan>> {
        Ok(self)
    }

    fn supports_limit_pushdown(&self) -> bool {
        true
    }

    fn fetch(&self) -> Option<usize> {
        self.limit
    }

    fn with_fetch(&self, limit: Option<usize>) -> Option<Arc<dyn ExecutionPlan>> {
        Some(Arc::new(OracleExecPlan {
            projected_schema: Arc::clone(&self.projected_schema),
            table_reference: self.table_reference.clone(),
            pool: Arc::clone(&self.pool),
            filters: self.filters.clone(),
            limit,
            sort_exprs: self.sort_exprs.clone(),
            properties: Arc::clone(&self.properties),
        }))
    }

    fn try_pushdown_sort(
        &self,
        order: &[PhysicalSortExpr],
    ) -> DataFusionResult<SortOrderPushdownResult<Arc<dyn ExecutionPlan>>> {
        for sort_expr in order {
            if sort_expr.expr.downcast_ref::<Column>().is_none() {
                return Ok(SortOrderPushdownResult::Unsupported);
            }
        }

        let sort_exprs = order.to_vec();
        let mut eq_properties = EquivalenceProperties::new(Arc::clone(&self.projected_schema));
        if let Some(ordering) = LexOrdering::new(sort_exprs.clone()) {
            eq_properties.add_orderings([ordering]);
        }

        let new_plan = OracleExecPlan {
            projected_schema: Arc::clone(&self.projected_schema),
            table_reference: self.table_reference.clone(),
            pool: Arc::clone(&self.pool),
            filters: self.filters.clone(),
            limit: self.limit,
            sort_exprs,
            properties: Arc::new(PlanProperties::new(
                eq_properties,
                Partitioning::UnknownPartitioning(1),
                EmissionType::Incremental,
                Boundedness::Bounded,
            )),
        };

        Ok(SortOrderPushdownResult::Exact {
            inner: Arc::new(new_plan),
        })
    }

    fn execute(
        &self,
        _partition: usize,
        _context: Arc<TaskContext>,
    ) -> DataFusionResult<SendableRecordBatchStream> {
        let sql = self.sql().map_err(to_execution_error)?;
        tracing::debug!("OracleExecPlan sql: {sql}");

        let schema = self.schema();

        Ok(query_arrow(Arc::clone(&self.pool), sql, schema))
    }
}

const BATCH_ROWS: usize = 4_000;

/// Runs `sql` and reads its rows on a blocking thread: the Oracle client waits for the server
/// synchronously, and would stop every other query on the runtime thread it ran on.
fn query_arrow(
    pool: Arc<OracleConnectionPool>,
    sql: String,
    schema: SchemaRef,
) -> SendableRecordBatchStream {
    let mut stream = RecordBatchReceiverStream::builder(Arc::clone(&schema), 2);
    let batches = stream.tx();
    stream.spawn(async move {
        let conn = pool.get_owned().await.map_err(to_datafusion_err)?;
        let in_oracle = Arc::new(Mutex::new(false));
        let _interrupt = InterruptOnDrop {
            conn: Arc::clone(&conn),
            in_oracle: Arc::clone(&in_oracle),
        };
        tokio::task::spawn_blocking(move || send_rows(&conn, &sql, &schema, &batches, &in_oracle))
            .await
            .context(TaskJoinSnafu)
            .map_err(to_datafusion_err)?
    });
    stream.build()
}

/// Stops the call Oracle is working on when the query is cancelled, so that its connection goes back
/// to the pool then and not when Oracle has finished.
struct InterruptOnDrop {
    conn: Arc<oracle::Connection>,
    in_oracle: Arc<Mutex<bool>>,
}

impl Drop for InterruptOnDrop {
    fn drop(&mut self) {
        // The reader clears the flag before it gives the connection back, and waits for this lock to
        // do so: an interrupt cannot reach the next query on the same connection.
        let in_oracle = self.in_oracle.lock();
        if *in_oracle && let Err(e) = self.conn.break_execution() {
            tracing::debug!("Failed to interrupt a cancelled Oracle query: {e}");
        }
    }
}

fn send_rows(
    conn: &oracle::Connection,
    sql: &str,
    schema: &SchemaRef,
    batches: &Sender<DataFusionResult<RecordBatch>>,
    in_oracle: &Mutex<bool>,
) -> DataFusionResult<()> {
    if batches.is_closed() {
        return Ok(());
    }
    *in_oracle.lock() = true;
    let result = send_batches(conn, sql, schema, batches, in_oracle);
    *in_oracle.lock() = false;
    result
}

fn send_batches(
    conn: &oracle::Connection,
    sql: &str,
    schema: &SchemaRef,
    batches: &Sender<DataFusionResult<RecordBatch>>,
    in_oracle: &Mutex<bool>,
) -> DataFusionResult<()> {
    let mut rows = conn
        .statement(sql)
        //TODO: make size configurable; https://github.com/spiceai/spiceai/issues/6447
        .fetch_array_size(100_000)
        .build()
        .context(QuerySnafu)
        .map_err(to_datafusion_err)?
        .into_result_set(&[])
        .context(QuerySnafu)
        .map_err(to_datafusion_err)?;

    loop {
        let chunk: Vec<Row> = rows
            .by_ref()
            .take(BATCH_ROWS)
            .collect::<Result<_, _>>()
            .map_err(to_execution_error)?;
        if chunk.is_empty() {
            return Ok(());
        }
        *in_oracle.lock() = false;
        let batch = rows_to_arrow(&chunk, schema).map_err(to_datafusion_err)?;
        if batches.blocking_send(Ok(batch)).is_err() {
            // The query was cancelled, or its limit was reached.
            return Ok(());
        }
        *in_oracle.lock() = true;
    }
}

/// The expression that reads a column.
///
/// Oracle converts a value with a time zone to UTC before it sends it. The client cannot always do
/// that: a value stored with a region name (`America/Chicago`) needs the client's own time zone
/// file, and the read fails with `ORA-01805` when that file's version differs from the server's.
fn select_expression(field: &Field) -> String {
    let column = quote_oracle_identifier(field.name());
    match field.data_type() {
        DataType::Timestamp(_, Some(_)) => format!("SYS_EXTRACT_UTC({column}) AS {column}"),
        _ => column,
    }
}

/// Quotes a name so that Oracle matches it exactly.
///
/// Every name is quoted, because Oracle folds an unquoted name to upper case: an unquoted `id`
/// reads the column `ID`, or fails with `ORA-00904` when there is none. `DataFusion`'s own
/// `quote_identifier` and `TableReference::to_quoted_string` leave lower-case names unquoted, which
/// suits only databases that fold to lower case. The names come from Oracle's dictionary views, or
/// matched them exactly when the schema was read, so they are already in the case Oracle stores.
fn quote_oracle_identifier(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

fn quote_table_reference(table: &TableReference) -> String {
    [table.catalog(), table.schema(), Some(table.table())]
        .into_iter()
        .flatten()
        .map(quote_oracle_identifier)
        .collect::<Vec<_>>()
        .join(".")
}

fn project_schema_safe(
    schema: &SchemaRef,
    projection: Option<&Vec<usize>>,
) -> DataFusionResult<SchemaRef> {
    let schema = match projection {
        Some(columns) => {
            if columns.is_empty() {
                Arc::clone(schema)
            } else {
                Arc::new(schema.project(columns)?)
            }
        }
        None => Arc::clone(schema),
    };
    Ok(schema)
}

pub fn to_execution_error(
    e: impl Into<Box<dyn std::error::Error + Send + Sync>>,
) -> DataFusionError {
    DataFusionError::Execution(format!("{}", e.into()))
}

fn to_datafusion_err(e: super::Error) -> datafusion::error::DataFusionError {
    datafusion::error::DataFusionError::External(Box::new(e))
}
