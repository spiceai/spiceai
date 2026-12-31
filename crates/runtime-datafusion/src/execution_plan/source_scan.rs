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
/// # Errors
///
/// Returns an error if the source lacks a column of `output_schema`, or cannot be scanned.
pub async fn scan_source(
    source: &dyn TableProvider,
    state: &dyn Session,
    filters: &[Expr],
    limit: Option<usize>,
    output_schema: SchemaRef,
) -> Result<Arc<dyn ExecutionPlan>> {
    let source_schema = source.schema();
    for field in output_schema.fields() {
        source_schema.index_of(field.name())?;
    }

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

    let projection = source_projection(&source_schema, &output_schema, &residual);
    let limit_in_source = limit.filter(|_| residual.is_empty());
    let plan = source
        .scan(state, Some(&projection), &pushed, limit_in_source)
        .await?;
    let plan = wrap_with_filter(plan, state, &residual)?;
    if plan.schema().fields() == output_schema.fields() {
        return Ok(plan);
    }
    Ok(Arc::new(SchemaCastScanExec::new(plan, output_schema)))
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

/// The source columns a scan reads, as indices into `source_schema`.
///
/// A projection handed to the accelerated table indexes the accelerated
/// schema. When `refresh_sql` selects a subset of the source's columns
/// (`SELECT id, status` over `(id, city, status)`), index 1 names `status` in
/// the accelerated schema but `city` in the source's, so reusing the indices
/// reads the wrong source column. Each column is resolved by name instead:
/// every column of `output_schema` (the accelerated scan's projected output)
/// and every column a residual filter references, in that order, each once. A
/// name the source lacks is left out.
pub(super) fn source_projection(
    source_schema: &Schema,
    output_schema: &Schema,
    filters: &[Expr],
) -> Vec<usize> {
    let output_columns = output_schema
        .fields()
        .iter()
        .map(|field| field.name().as_str());
    let filter_columns = filters
        .iter()
        .flat_map(Expr::column_refs)
        .map(|column| column.name.as_str());
    let mut projection = Vec::new();
    for name in output_columns.chain(filter_columns) {
        if let Ok(index) = source_schema.index_of(name)
            && !projection.contains(&index)
        {
            projection.push(index);
        }
    }
    projection
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{Int64Array, RecordBatch, StringArray};
    use arrow::datatypes::{DataType, Field};
    use arrow::util::pretty::pretty_format_batches;
    use async_trait::async_trait;
    use datafusion::catalog::MemTable;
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
        let output = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        let plan = scan_source(source, &ctx.state(), filters, limit, output)
            .await
            .expect("scan plans");
        let batches = datafusion::physical_plan::collect(plan, ctx.task_ctx())
            .await
            .expect("scan runs");
        pretty_format_batches(&batches)
            .expect("rows format")
            .to_string()
    }

    const OPEN: &str = "+----+\n| id |\n+----+\n| 3  |\n+----+";

    #[tokio::test]
    async fn a_refused_filter_is_applied_here_and_before_the_limit() {
        let source = source(TableProviderFilterPushDown::Unsupported);
        assert_eq!(
            rows(&source, &[col("status").eq(lit("open"))], Some(1)).await,
            OPEN
        );
        assert_eq!(*source.handed.lock(), [(vec![], None)]);
    }

    #[tokio::test]
    async fn an_inexact_filter_is_handed_over_and_applied_again() {
        let source = source(TableProviderFilterPushDown::Inexact);
        let filter = col("status").eq(lit("open"));
        assert_eq!(
            rows(&source, std::slice::from_ref(&filter), Some(1)).await,
            OPEN
        );
        assert_eq!(*source.handed.lock(), [(vec![filter.to_string()], None)]);
    }

    #[tokio::test]
    async fn an_exact_filter_and_the_limit_are_left_to_the_source() {
        let source = source(TableProviderFilterPushDown::Exact);
        let filter = col("status").eq(lit("open"));
        rows(&source, std::slice::from_ref(&filter), Some(1)).await;
        assert_eq!(*source.handed.lock(), [(vec![filter.to_string()], Some(1))]);
    }

    #[tokio::test]
    async fn a_column_the_source_lacks_is_an_error() {
        let source = source(TableProviderFilterPushDown::Exact);
        let output = Arc::new(Schema::new(vec![Field::new("town", DataType::Utf8, true)]));
        let error = scan_source(&source, &SessionContext::new().state(), &[], None, output)
            .await
            .expect_err("town is not in the source");
        assert!(error.to_string().contains("town"), "{error}");
        assert!(source.handed.lock().is_empty());
    }
}
