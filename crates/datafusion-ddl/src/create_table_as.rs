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

//! `CREATE TABLE ... AS <query>` for a catalog whose DDL a [`CatalogDdlHandler`] runs.

use std::fmt;
use std::sync::Arc;

use arrow::datatypes::Schema;
use datafusion::catalog::CatalogProviderList;
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::error::{DataFusionError, Result as DFResult};
use datafusion::execution::{SendableRecordBatchStream, SessionState, TaskContext};
use datafusion::logical_expr::dml::InsertOp;
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_expr::expressions::{Column, cast};
use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, ExecutionPlanProperties, PlanProperties, collect,
};
use futures::{StreamExt, TryStreamExt};

use crate::handler::{CatalogDdlHandler, CreateTableParams, DropTableParams};

/// Plans `CREATE TABLE ... AS <query>` with `handler`: create the table, then append
/// the rows of `query`, the physical plan of the query. If the append fails, the new
/// table is dropped. `IF NOT EXISTS` naming a table that exists writes no rows.
///
/// # Errors
///
/// Returns an error if `handler` cannot plan the create or the drop.
pub fn plan_create_table_as(
    handler: &dyn CatalogDdlHandler,
    mut params: CreateTableParams,
    query: Arc<dyn ExecutionPlan>,
    catalog_list: Arc<dyn CatalogProviderList>,
    session_state: &SessionState,
) -> DFResult<Arc<dyn ExecutionPlan>> {
    let exists = catalog_list
        .catalog(&params.catalog_name)
        .and_then(|catalog| catalog.schema(&params.schema_name))
        .is_some_and(|schema| schema.table_exist(&params.table_name));
    if params.if_not_exists && exists {
        return handler.create_table_exec(params, catalog_list, session_state);
    }
    // A table that appears after this check fails the create instead of receiving rows.
    params.if_not_exists = false;

    let table = TableName {
        catalog: params.catalog_name.clone(),
        schema: params.schema_name.clone(),
        table: params.table_name.clone(),
    };
    let drop = handler.drop_table_exec(
        DropTableParams {
            catalog_name: table.catalog.clone(),
            schema_name: table.schema.clone(),
            table_name: table.table.clone(),
            if_exists: true,
        },
        Arc::clone(&catalog_list),
    )?;
    let create = handler.create_table_exec(params, Arc::clone(&catalog_list), session_state)?;
    Ok(Arc::new(CreateTableAsExec {
        properties: Arc::clone(create.properties()),
        create,
        drop,
        query,
        table,
        catalog_list,
        session_state: session_state.clone(),
    }))
}

#[derive(Debug, Clone)]
struct TableName {
    catalog: String,
    schema: String,
    table: String,
}

impl fmt::Display for TableName {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}.{}.{}", self.catalog, self.schema, self.table)
    }
}

/// Runs `create`, then appends the rows of `query` (its only child) to the new table
/// through the table's `insert_into`, the way `INSERT INTO ... SELECT` does. Runs
/// `drop` if the append fails. Outputs what `create` outputs.
struct CreateTableAsExec {
    create: Arc<dyn ExecutionPlan>,
    drop: Arc<dyn ExecutionPlan>,
    query: Arc<dyn ExecutionPlan>,
    table: TableName,
    catalog_list: Arc<dyn CatalogProviderList>,
    session_state: SessionState,
    properties: Arc<PlanProperties>,
}

impl fmt::Debug for CreateTableAsExec {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CreateTableAsExec")
            .field("table", &self.table)
            .finish_non_exhaustive()
    }
}

impl DisplayAs for CreateTableAsExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        write!(
            f,
            "CreateTableAsExec: {}, create={}",
            self.table,
            self.create.name()
        )
    }
}

impl ExecutionPlan for CreateTableAsExec {
    fn name(&self) -> &'static str {
        "CreateTableAsExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> DFResult<TreeNodeRecursion>,
    ) -> DFResult<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.query]
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> DFResult<Arc<dyn ExecutionPlan>> {
        let [query]: [Arc<dyn ExecutionPlan>; 1] = children.try_into().map_err(|_| {
            DataFusionError::Internal("CreateTableAsExec requires exactly 1 child".to_string())
        })?;
        Ok(Arc::new(Self {
            create: Arc::clone(&self.create),
            drop: Arc::clone(&self.drop),
            query,
            table: self.table.clone(),
            catalog_list: Arc::clone(&self.catalog_list),
            session_state: self.session_state.clone(),
            properties: Arc::clone(&self.properties),
        }))
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> DFResult<SendableRecordBatchStream> {
        if partition != 0 {
            return Err(DataFusionError::Internal(format!(
                "CreateTableAsExec has one partition, got partition {partition}"
            )));
        }
        let create = Arc::clone(&self.create);
        let drop = Arc::clone(&self.drop);
        let query = Arc::clone(&self.query);
        let table = self.table.clone();
        let catalog_list = Arc::clone(&self.catalog_list);
        let session_state = self.session_state.clone();

        let stream = futures::stream::once(async move {
            let created = collect(create, Arc::clone(&context)).await?;
            if let Err(error) = append(query, &table, &catalog_list, &session_state, &context).await
            {
                return Err(match collect(drop, context).await {
                    Ok(_) => error,
                    Err(drop_error) => DataFusionError::Execution(format!(
                        "{error}. Dropping the new table '{table}' also failed: {drop_error}"
                    )),
                });
            }
            Ok(futures::stream::iter(created.into_iter().map(Ok)))
        })
        .try_flatten();

        Ok(Box::pin(RecordBatchStreamAdapter::new(
            self.schema(),
            stream.boxed(),
        )))
    }
}

/// Appends the rows of `query` to `table`.
async fn append(
    query: Arc<dyn ExecutionPlan>,
    table: &TableName,
    catalog_list: &Arc<dyn CatalogProviderList>,
    session_state: &SessionState,
    context: &Arc<TaskContext>,
) -> DFResult<()> {
    let provider = match catalog_list
        .catalog(&table.catalog)
        .and_then(|catalog| catalog.schema(&table.schema))
    {
        Some(schema) => schema.table(&table.table).await?,
        None => None,
    }
    .ok_or_else(|| {
        DataFusionError::Execution(format!(
            "Failed to write the rows of new table '{table}': the catalog does not list it"
        ))
    })?;

    let query = cast_to_schema(query, &provider.schema())?;
    // Table sinks read one input partition.
    let query: Arc<dyn ExecutionPlan> = if query.output_partitioning().partition_count() > 1 {
        Arc::new(CoalescePartitionsExec::new(query))
    } else {
        query
    };
    let insert = provider
        .insert_into(session_state, query, InsertOp::Append)
        .await?;
    collect(insert, Arc::clone(context)).await?;
    Ok(())
}

/// Casts each column of `input` to the type of the table column at its position, as
/// `INSERT` does: a catalog can store a column as another type than the query's.
fn cast_to_schema(
    input: Arc<dyn ExecutionPlan>,
    table_schema: &Schema,
) -> DFResult<Arc<dyn ExecutionPlan>> {
    let input_schema = input.schema();
    if input_schema.fields().len() != table_schema.fields().len() {
        return Err(DataFusionError::Execution(format!(
            "Failed to write the rows of the new table: the query has {} columns, the table has {}",
            input_schema.fields().len(),
            table_schema.fields().len()
        )));
    }
    if input_schema
        .fields()
        .iter()
        .zip(table_schema.fields())
        .all(|(input_field, table_field)| input_field.data_type() == table_field.data_type())
    {
        return Ok(input);
    }
    let exprs = input_schema
        .fields()
        .iter()
        .zip(table_schema.fields())
        .enumerate()
        .map(|(index, (input_field, table_field))| {
            let column: Arc<dyn PhysicalExpr> = Arc::new(Column::new(input_field.name(), index));
            Ok((
                cast(column, &input_schema, table_field.data_type().clone())?,
                table_field.name().clone(),
            ))
        })
        .collect::<DFResult<Vec<_>>>()?;
    Ok(Arc::new(ProjectionExec::try_new(exprs, input)?))
}
