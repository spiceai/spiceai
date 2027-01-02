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
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::error::{DataFusionError, Result};
use datafusion::logical_expr::{Expr, TableProviderFilterPushDown};
use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion::physical_plan::limit::GlobalLimitExec;
use datafusion::physical_plan::{ExecutionPlan, ExecutionPlanProperties};

use super::schema_cast::SchemaCastScanExec;
use super::wrap_with_filter;

/// Scans `source` in place of an accelerated table, whose planner has chosen the filters and limit
/// for the accelerator and not for the source.
///
/// The source gets the filters it accepts, except those on a column whose values the accelerated
/// table holds as another type: text compares differently from the interval it was made from. The
/// filters the source does not apply exactly are applied to its rows here, and the limit after them.
/// Columns are matched by name: `refresh_sql` can select a subset of the source's columns, in
/// another order.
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
    let source_schema = source.schema();
    let for_source: Vec<Option<Expr>> = filters
        .iter()
        .map(|filter| filter_for_source(filter, &source_schema, table_schema))
        .collect::<Result<_>>()?;
    let sendable: Vec<Expr> = for_source.iter().flatten().cloned().collect();
    let mut support = filter_support(source, &sendable)?.into_iter();
    let mut pushed = Vec::with_capacity(filters.len());
    // Applied to the source's rows before and after the cast to the table's types.
    let mut before_cast = Vec::new();
    let mut after_cast = Vec::new();
    for (filter, sent) in filters.iter().zip(for_source) {
        let Some(sent) = sent else {
            after_cast.push(filter.clone());
            continue;
        };
        let support = support
            .next()
            .unwrap_or(TableProviderFilterPushDown::Unsupported);
        if support != TableProviderFilterPushDown::Exact {
            before_cast.push(sent.clone());
        }
        if support != TableProviderFilterPushDown::Unsupported {
            pushed.push(sent);
        }
    }

    let mut fields = output_schema.fields().to_vec();
    for column in before_cast
        .iter()
        .chain(&after_cast)
        .flat_map(Expr::column_refs)
    {
        if !fields.iter().any(|field| *field.name() == column.name) {
            let index = table_schema.index_of(&column.name)?;
            fields.push(Arc::clone(&table_schema.fields()[index]));
        }
    }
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

    let limit_in_source = limit.filter(|_| before_cast.is_empty() && after_cast.is_empty());
    let plan = source
        .scan(state, Some(&projection), &pushed, limit_in_source)
        .await?;
    let plan = cast_to(plan, Arc::new(source_schema.project(&projection)?));
    let plan = wrap_with_filter(plan, state, &before_cast)?;
    let plan = wrap_with_filter(cast_to(plan, read_schema), state, &after_cast)?;
    let plan = cast_to(plan, output_schema);
    if limit_in_source == limit {
        return Ok(plan);
    }
    let plan = if plan.output_partitioning().partition_count() > 1 {
        Arc::new(CoalescePartitionsExec::new(plan)) as Arc<dyn ExecutionPlan>
    } else {
        plan
    };
    Ok(Arc::new(GlobalLimitExec::new(plan, 0, limit)))
}

/// `filter`, written for the table's types, as the source can compare it: `None` when a column has
/// another type in the source. Text types hold the same values, but a source can refuse to compare
/// `Utf8` with a `Utf8View` literal, and some choose what to read by such a filter, so the literals
/// get the source's text type.
fn filter_for_source(filter: &Expr, source: &Schema, table: &Schema) -> Result<Option<Expr>> {
    let mut text = None;
    let mut differs = false;
    for column in filter.column_refs() {
        let (Ok(source), Ok(table)) = (
            source.field_with_name(&column.name),
            table.field_with_name(&column.name),
        ) else {
            return Ok(None);
        };
        let (source, table) = (source.data_type(), table.data_type());
        if source != table && !(source.is_string() && table.is_string()) {
            return Ok(None);
        }
        differs |= source != table;
        if source.is_string() && text.replace(source).is_some_and(|other| other != source) {
            return Ok(None);
        }
    }
    let (true, Some(text)) = (differs, text) else {
        return Ok((!differs).then(|| filter.clone()));
    };
    // The type of their result does not follow the literals.
    if filter.exists(|expr| {
        Ok(matches!(
            expr,
            Expr::Cast(_) | Expr::TryCast(_) | Expr::ScalarFunction(_)
        ))
    })? {
        return Ok(None);
    }
    filter
        .clone()
        .transform(|expr| match expr {
            Expr::Literal(value, metadata) if value.data_type().is_string() => Ok(
                Transformed::yes(Expr::Literal(value.cast_to(text)?, metadata)),
            ),
            expr => Ok(Transformed::no(expr)),
        })
        .map(|rewritten| Some(rewritten.data))
}

fn cast_to(plan: Arc<dyn ExecutionPlan>, schema: SchemaRef) -> Arc<dyn ExecutionPlan> {
    if plan.schema().fields() == schema.fields() {
        plan
    } else {
        Arc::new(SchemaCastScanExec::new(plan, schema).recast_columns_stay_above())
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
    use arrow::array::{AsArray, Int64Array, RecordBatch, StringArray};
    use arrow::datatypes::{DataType, Field, Int64Type};
    use async_trait::async_trait;
    use datafusion::catalog::MemTable;
    use datafusion::common::ScalarValue;
    use datafusion::datasource::TableType;
    use datafusion::prelude::{SessionContext, cast, col, lit};
    use parking_lot::Mutex;

    type Handed = (Vec<String>, Option<usize>);

    /// Answers `support` for every filter and records what a scan is handed.
    #[derive(Debug)]
    struct RecordingSource {
        rows: MemTable,
        support: TableProviderFilterPushDown,
        handed: Mutex<Vec<Handed>>,
    }

    #[async_trait]
    impl TableProvider for RecordingSource {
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

    fn source(support: TableProviderFilterPushDown) -> RecordingSource {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("city", DataType::Utf8, true),
            Field::new("status", DataType::Utf8, true),
            Field::new("size", DataType::Int64, false),
        ]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from(vec![1, 2, 3, 4])),
                Arc::new(StringArray::from(vec!["Oslo", "Rome", "Lima", "Bern"])),
                Arc::new(StringArray::from(vec![
                    Some("closed"),
                    Some("open"),
                    None,
                    Some("open"),
                ])),
                Arc::new(Int64Array::from(vec![10, 9, 90, 11])),
            ],
        )
        .expect("batch builds");
        RecordingSource {
            rows: MemTable::try_new(
                schema,
                vec![vec![batch.slice(0, 2)], vec![batch.slice(2, 2)]],
            )
            .expect("table builds"),
            support,
            handed: Mutex::new(Vec::new()),
        }
    }

    async fn ids(source: &RecordingSource, filters: &[Expr], limit: Option<usize>) -> Vec<i64> {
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
        let mut ids: Vec<i64> = batches
            .iter()
            .flat_map(|batch| {
                batch
                    .column(0)
                    .as_primitive::<Int64Type>()
                    .values()
                    .to_vec()
            })
            .collect();
        ids.sort_unstable();
        ids
    }

    fn even() -> Expr {
        col("id").in_list(vec![lit(2_i64), lit(4_i64)], false)
    }

    fn open() -> Expr {
        col("status").eq(lit(ScalarValue::Utf8View(Some("open".to_string()))))
    }

    /// Rows 2 and 4 match, in two partitions, and the first row of each does not.
    #[tokio::test]
    async fn a_filter_the_source_does_not_settle_is_applied_here_and_then_the_limit() {
        for (support, filter, handed) in [
            (TableProviderFilterPushDown::Unsupported, even(), vec![]),
            (
                TableProviderFilterPushDown::Inexact,
                even(),
                vec![even().to_string()],
            ),
            // The source holds `status` as `Utf8`, and the filter compares `Utf8View`.
            (
                TableProviderFilterPushDown::Inexact,
                open(),
                vec![col("status").eq(lit("open")).to_string()],
            ),
            (
                TableProviderFilterPushDown::Exact,
                cast(col("status"), DataType::Utf8View)
                    .eq(lit(ScalarValue::Utf8View(Some("open".to_string())))),
                vec![],
            ),
        ] {
            let source = source(support);
            let filters = [filter];
            assert_eq!(ids(&source, &filters, None).await, [2, 4]);
            assert_eq!(ids(&source, &filters, Some(2)).await, [2, 4]);
            let one = ids(&source, &filters, Some(1)).await;
            assert!(one == [2] || one == [4], "{one:?}");
            assert_eq!(ids(&source, &filters, Some(0)).await, [0_i64; 0]);
            assert_eq!(*source.handed.lock(), vec![(handed, None); 4]);
        }
    }

    /// The source ignores the filter it says it applies, so its rows show that nothing filters
    /// them again.
    #[tokio::test]
    async fn an_exact_filter_and_the_limit_are_left_to_the_source() {
        let source = source(TableProviderFilterPushDown::Exact);
        assert_eq!(ids(&source, &[even()], Some(9)).await, [1, 2, 3, 4]);
        assert_eq!(*source.handed.lock(), [(vec![even().to_string()], Some(9))]);
    }

    /// As text, "10" sorts before "9".
    #[tokio::test]
    async fn a_filter_on_a_retyped_column_is_applied_to_the_values_of_the_table() {
        let source = source(TableProviderFilterPushDown::Exact);
        let ctx = SessionContext::new();
        let table = Schema::new(vec![Field::new("size", DataType::Utf8, false)]);
        let filter = col("size").lt(lit("9"));
        let plan = scan_source(
            &source,
            &ctx.state(),
            &[filter],
            None,
            &table,
            Arc::new(table.clone()),
        )
        .await
        .expect("scan plans");
        let batches = datafusion::physical_plan::collect(plan, ctx.task_ctx())
            .await
            .expect("scan runs");
        let mut sizes: Vec<&str> = batches
            .iter()
            .flat_map(|batch| batch.column(0).as_string::<i32>().iter().flatten())
            .collect();
        sizes.sort_unstable();
        assert_eq!(sizes, ["10", "11"]);
        assert_eq!(*source.handed.lock(), [(vec![], None)]);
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
