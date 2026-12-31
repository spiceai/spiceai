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

use std::sync::Arc;

use arrow::datatypes::{Schema, SchemaRef};
use datafusion::catalog::{Session, TableProvider};
use datafusion::error::{DataFusionError, Result};
use datafusion::logical_expr::{Expr, TableProviderFilterPushDown};
use datafusion::physical_plan::ExecutionPlan;

use super::schema_cast::SchemaCastScanExec;
use super::wrap_with_filter;

/// Scans `source` in place of an accelerated table, whose planner has chosen the filters and limit
/// for the accelerator and not for the source.
///
/// The source gets the filters it accepts. The ones it does not apply exactly are applied to its
/// rows here, and the limit after them. Columns are matched by name: `refresh_sql` can select a
/// subset of the source's columns, in another order.
///
/// `table_schema` is the accelerated table's, whose types the filters are written for, and
/// `output_schema` its projection that the caller reads.
///
/// # Errors
///
/// Returns an error if the source lacks a column the scan needs, or cannot be scanned.
pub async fn scan_source(
    source: &dyn TableProvider,
    state: &dyn Session,
    filters: &[Expr],
    limit: Option<usize>,
    table_schema: &Schema,
    output_schema: SchemaRef,
) -> Result<Arc<dyn ExecutionPlan>> {
    let mut pushed = Vec::with_capacity(filters.len());
    let mut residual = Vec::new();
    for (filter, support) in filters.iter().zip(filter_support(source, filters)?) {
        if support != TableProviderFilterPushDown::Unsupported {
            pushed.push(filter.clone());
        }
        if support != TableProviderFilterPushDown::Exact {
            residual.push(filter.clone());
        }
    }

    let mut fields = output_schema.fields().to_vec();
    for column in residual.iter().flat_map(Expr::column_refs) {
        if !fields.iter().any(|field| *field.name() == column.name) {
            let index = table_schema.index_of(&column.name)?;
            fields.push(Arc::clone(&table_schema.fields()[index]));
        }
    }
    let source_schema = source.schema();
    let projection = fields
        .iter()
        .map(|field| {
            source_schema.index_of(field.name()).map_err(|_| {
                DataFusionError::Plan(format!("The source has no column '{}'", field.name()))
            })
        })
        .collect::<Result<Vec<_>>>()?;
    let read_schema = Arc::new(Schema::new_with_metadata(
        fields,
        output_schema.metadata().clone(),
    ));

    let limit_in_source = limit.filter(|_| residual.is_empty());
    let plan = source
        .scan(state, Some(&projection), &pushed, limit_in_source)
        .await?;
    let plan = wrap_with_filter(cast_to(plan, read_schema), state, &residual)?;
    Ok(cast_to(plan, output_schema))
}

fn cast_to(plan: Arc<dyn ExecutionPlan>, schema: SchemaRef) -> Arc<dyn ExecutionPlan> {
    if plan.schema().fields() == schema.fields() {
        plan
    } else {
        Arc::new(SchemaCastScanExec::new(plan, schema))
    }
}

/// What `source` answers for each of `filters`, in their order.
pub(super) fn filter_support(
    source: &dyn TableProvider,
    filters: &[Expr],
) -> Result<Vec<TableProviderFilterPushDown>> {
    let support = source.supports_filters_pushdown(&filters.iter().collect::<Vec<_>>())?;
    if support.len() != filters.len() {
        return Err(DataFusionError::Internal(format!(
            "The source answered pushdown support for {} of {} fallback filters",
            support.len(),
            filters.len()
        )));
    }
    Ok(support)
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{Int64Array, RecordBatch, StringArray};
    use arrow::datatypes::{DataType, Field};
    use arrow::util::pretty::pretty_format_batches;
    use async_trait::async_trait;
    use datafusion::catalog::MemTable;
    use datafusion::common::ScalarValue;
    use datafusion::datasource::TableType;
    use datafusion::prelude::{SessionContext, col, lit};
    use parking_lot::Mutex;

    type Handed = (Vec<String>, Option<usize>);

    /// Answers `support` for every filter and records what a scan is handed.
    #[derive(Debug)]
    struct Source {
        rows: MemTable,
        support: TableProviderFilterPushDown,
        handed: Mutex<Vec<Handed>>,
    }

    #[async_trait]
    impl TableProvider for Source {
        fn schema(&self) -> SchemaRef {
            self.rows.schema()
        }

        fn table_type(&self) -> TableType {
            TableType::Base
        }

        fn supports_filters_pushdown(
            &self,
            filters: &[&Expr],
        ) -> Result<Vec<TableProviderFilterPushDown>> {
            Ok(vec![self.support.clone(); filters.len()])
        }

        async fn scan(
            &self,
            state: &dyn Session,
            projection: Option<&[usize]>,
            filters: &[Expr],
            limit: Option<usize>,
        ) -> Result<Arc<dyn ExecutionPlan>> {
            self.handed
                .lock()
                .push((filters.iter().map(ToString::to_string).collect(), limit));
            self.rows.scan(state, projection, &[], limit).await
        }
    }

    fn source(support: TableProviderFilterPushDown) -> Source {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("city", DataType::Utf8, true),
            Field::new("status", DataType::Utf8, true),
        ]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from(vec![1, 2, 3])),
                Arc::new(StringArray::from(vec!["Oslo", "Rome", "Lima"])),
                Arc::new(StringArray::from(vec![Some("closed"), None, Some("open")])),
            ],
        )
        .expect("batch builds");
        Source {
            rows: MemTable::try_new(schema, vec![vec![batch]]).expect("table builds"),
            support,
            handed: Mutex::new(Vec::new()),
        }
    }

    async fn rows(source: &Source, filters: &[Expr], limit: Option<usize>) -> String {
        let ctx = SessionContext::new();
        // The accelerator holds text as another type than the source.
        let table = Schema::new(vec![
            Field::new("status", DataType::Utf8View, true),
            Field::new("id", DataType::Int64, false),
        ]);
        let output = Arc::new(table.project(&[1]).expect("id is there"));
        let plan = scan_source(source, &ctx.state(), filters, limit, &table, output)
            .await
            .expect("scan plans");
        let batches = datafusion::physical_plan::collect(plan, ctx.task_ctx())
            .await
            .expect("scan runs");
        pretty_format_batches(&batches)
            .expect("rows format")
            .to_string()
    }

    fn text(value: &str) -> Expr {
        lit(ScalarValue::Utf8View(Some(value.to_string())))
    }

    const OPEN: &str = "+----+\n| id |\n+----+\n| 3  |\n+----+";

    #[tokio::test]
    async fn a_refused_filter_is_applied_here_and_before_the_limit() {
        let source = source(TableProviderFilterPushDown::Unsupported);
        assert_eq!(
            rows(&source, &[col("status").eq(text("open"))], Some(1)).await,
            OPEN
        );
        assert_eq!(*source.handed.lock(), [(vec![], None)]);
    }

    #[tokio::test]
    async fn an_inexact_filter_is_handed_over_and_applied_again() {
        let source = source(TableProviderFilterPushDown::Inexact);
        let filter = col("status").eq(text("open"));
        assert_eq!(
            rows(&source, std::slice::from_ref(&filter), Some(1)).await,
            OPEN
        );
        assert_eq!(*source.handed.lock(), [(vec![filter.to_string()], None)]);
    }

    #[tokio::test]
    async fn an_exact_filter_and_the_limit_are_left_to_the_source() {
        let source = source(TableProviderFilterPushDown::Exact);
        let filter = col("status").eq(text("open"));
        rows(&source, std::slice::from_ref(&filter), Some(1)).await;
        assert_eq!(*source.handed.lock(), [(vec![filter.to_string()], Some(1))]);
    }

    #[tokio::test]
    async fn a_column_the_source_lacks_is_an_error() {
        let source = source(TableProviderFilterPushDown::Exact);
        let table = Arc::new(Schema::new(vec![Field::new("town", DataType::Utf8, true)]));
        let state = SessionContext::new().state();
        let error = scan_source(&source, &state, &[], None, &table, Arc::clone(&table))
            .await
            .expect_err("town is not in the source");
        assert!(error.to_string().contains("no column 'town'"), "{error}");
        assert!(source.handed.lock().is_empty());
    }
}
