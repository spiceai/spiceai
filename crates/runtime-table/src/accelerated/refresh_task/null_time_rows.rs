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

//! The rows of an append refresh whose `time_column` is NULL.
//!
//! No comparison with the high-water mark selects such a row, so an append asks its
//! source for them besides the rows after the mark. A table without a key drops the ones
//! it stores already in the exact-row dedupe. A table with a key loads one only when its
//! key is not stored: a NULL time is older than any time.

use super::{AppendMark, RefreshTask, StreamingDataUpdate, accelerator_df};
use crate::accelerated::refresh::Refresh;
use crate::federated::FederatedTable;
use crate::filter_converter::TimestampFilterConvert;
use arrow::array::{Array, BooleanArray, RecordBatch};
use arrow::compute::{filter_record_batch, not};
use async_stream::try_stream;
use datafusion::common::{Constraint, JoinType, TableReference};
use datafusion::datasource::TableProvider;
use datafusion::error::DataFusionError;
use datafusion::execution::SendableRecordBatchStream;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::prelude::{DataFrame, Expr, ident};
use datafusion_expr::TableProviderFilterPushDown;
use datafusion_expr::utils::split_conjunction;
use futures::StreamExt;
use std::sync::Arc;
use tokio::runtime::Handle;
use util::expr::simplify_expr;

/// How many bytes of rows with a NULL time are held before their keys are looked up in
/// the acceleration. One lookup reads the key columns of every stored row.
const MAX_HELD_BYTES: usize = 128 * 1024 * 1024;

impl RefreshTask {
    /// The filter an append reads its source with: the rows after `mark`, and those with
    /// a NULL time where the acceleration can hold one.
    ///
    /// A source that can bound its read by the mark but not by the widened filter keeps
    /// the plain one: it would otherwise read everything on each refresh.
    pub(super) fn append_filter(
        &self,
        refresh: &Refresh,
        converter: &TimestampFilterConvert,
        mark: AppendMark,
        source: &Arc<dyn TableProvider>,
    ) -> Expr {
        let after_mark = converter.convert_high_water_mark(mark.time, mark.partition);
        if !self.appends_null_times(refresh) {
            return after_mark;
        }
        let or_null_time =
            converter.convert_high_water_mark_or_null_time(mark.time, mark.partition);
        if pushed_down_alike(source, &after_mark, &or_null_time) {
            or_null_time
        } else {
            tracing::debug!(
                "The append refresh of {} {} does not read rows without a time: its source cannot select them together with the rows after a time",
                self.component_type(),
                self.dataset_name,
            );
            after_mark
        }
    }

    /// Whether an append loads rows with a NULL time, as the first load does: not when an
    /// explicit `refresh_data_window` leaves them out, and not into a time column that
    /// takes no NULL, itself or as part of the primary key.
    fn appends_null_times(&self, refresh: &Refresh) -> bool {
        let Some(time_column) = refresh.time_column.as_deref() else {
            return false;
        };
        let schema = self.accelerator.schema();
        let Ok(index) = schema.index_of(time_column) else {
            return false;
        };
        (refresh.period.is_none() || refresh.period_keeps_null_time)
            && schema.field(index).is_nullable()
            && !self.accelerator.constraints().is_some_and(|constraints| {
                constraints.iter().any(|constraint| {
                    matches!(constraint, Constraint::PrimaryKey(key) if key.contains(&index))
                })
            })
    }

    /// Drops the rows of `update` that have a NULL time and a key the acceleration already
    /// stores.
    pub(super) fn drop_null_time_rows_with_stored_key(
        &self,
        refresh: &Refresh,
        mut update: StreamingDataUpdate,
    ) -> StreamingDataUpdate {
        let schema = self.accelerator.schema();
        let keys: Vec<Vec<String>> = self
            .accelerator
            .constraints()
            .into_iter()
            .flat_map(|constraints| constraints.iter())
            .map(|constraint| {
                let (Constraint::PrimaryKey(columns) | Constraint::Unique(columns)) = constraint;
                columns
                    .iter()
                    .map(|&column| schema.field(column).name().clone())
                    .collect()
            })
            .collect();
        let Some(time_column) = refresh.time_column.clone().filter(|_| !keys.is_empty()) else {
            return update;
        };
        let stored = StoredKeys {
            keys,
            dataset_name: self.dataset_name.clone(),
            accelerator: Arc::clone(&self.accelerator),
            federated: Arc::clone(&self.federated),
            disable_federation: self.disable_federation,
            io_runtime: self.io_runtime.clone(),
        };
        update.data =
            stored.drop_null_time_rows(update.data, time_column, !self.keeps_newest(refresh));
        update
    }
}

/// Whether `source` runs as many parts of `or_null_time` itself as it does of
/// `after_mark`. A filter the source's schema cannot resolve is one on a column that
/// `refresh_sql` computes, which no source runs either way.
fn pushed_down_alike(
    source: &Arc<dyn TableProvider>,
    after_mark: &Expr,
    or_null_time: &Expr,
) -> bool {
    let schema = source.schema();
    let pushed_down = |filter: &Expr| {
        let filter = simplify_expr(filter.clone(), &schema).ok()?;
        let support = source
            .supports_filters_pushdown(&split_conjunction(&filter))
            .ok()?;
        Some(
            support
                .iter()
                .filter(|support| **support != TableProviderFilterPushDown::Unsupported)
                .count(),
        )
    };
    match (pushed_down(after_mark), pushed_down(or_null_time)) {
        (Some(after_mark), Some(or_null_time)) => or_null_time >= after_mark,
        _ => true,
    }
}

/// The keys an acceleration stores, read only once a row with a NULL time arrives.
struct StoredKeys {
    /// The columns of each key of the acceleration.
    keys: Vec<Vec<String>>,
    dataset_name: TableReference,
    accelerator: Arc<dyn TableProvider>,
    federated: Arc<FederatedTable>,
    disable_federation: bool,
    io_runtime: Handle,
}

impl StoredKeys {
    /// `data` without the rows that have a NULL time and a stored key, those rows after
    /// the ones that arrived with a time.
    ///
    /// `last_row_wins` says that the write keeps the last row of a key rather than its
    /// newest: the keys of the rows that already passed then count as stored too.
    fn drop_null_time_rows(
        self,
        mut data: SendableRecordBatchStream,
        time_column: String,
        last_row_wins: bool,
    ) -> SendableRecordBatchStream {
        let schema = data.schema();
        let stream = try_stream! {
            let mut held = Vec::new();
            let mut held_bytes = 0;
            let mut passed = Vec::new();
            while let Some(batch) = data.next().await {
                let batch = batch?;
                let nulls = batch
                    .column_by_name(&time_column)
                    .and_then(|times| times.logical_nulls())
                    .filter(|nulls| nulls.null_count() > 0);
                let with_time = match nulls {
                    None => batch,
                    Some(nulls) => {
                        let has_time = BooleanArray::new(nulls.into_inner(), None);
                        let null_times = filter_record_batch(&batch, &not(&has_time)?)?;
                        held_bytes += null_times.get_array_memory_size();
                        held.push(null_times);
                        filter_record_batch(&batch, &has_time)?
                    }
                };
                if last_row_wins {
                    passed.push(self.key_columns(&with_time)?);
                }
                yield with_time;
                if held_bytes >= MAX_HELD_BYTES {
                    held_bytes = 0;
                    let mut new = self.not_stored(std::mem::take(&mut held), &passed).await?;
                    while let Some(batch) = new.next().await {
                        yield batch?;
                    }
                }
            }
            if !held.is_empty() {
                let mut new = self.not_stored(held, &passed).await?;
                while let Some(batch) = new.next().await {
                    yield batch?;
                }
            }
        };
        Box::pin(RecordBatchStreamAdapter::new(schema, stream))
    }

    /// The columns of `batch` that are part of a key.
    fn key_columns(&self, batch: &RecordBatch) -> Result<RecordBatch, DataFusionError> {
        let schema = batch.schema();
        let mut indices = self
            .keys
            .iter()
            .flatten()
            .map(|column| schema.index_of(column))
            .collect::<Result<Vec<_>, _>>()?;
        indices.sort_unstable();
        indices.dedup();
        Ok(batch.project(&indices)?)
    }

    /// The rows of `rows` whose key is neither stored nor in `passed`.
    async fn not_stored(
        &self,
        rows: Vec<RecordBatch>,
        passed: &[RecordBatch],
    ) -> Result<SendableRecordBatchStream, DataFusionError> {
        let ctx = RefreshTask::create_refresh_df_context(
            self.federated.table_provider().await,
            &self.dataset_name,
            &self.accelerator,
            self.disable_federation,
            self.io_runtime.clone(),
        )
        .await;
        let mut new = ctx.read_batches(rows)?;
        for key in &self.keys {
            new = without_keys_of(new, accelerator_df(&self.accelerator, &ctx)?, key)?;
            if !passed.is_empty() {
                new = without_keys_of(new, ctx.read_batches(passed.to_vec())?, key)?;
            }
        }
        new.execute_stream().await
    }
}

/// The rows of `rows` whose `key` is not in `other`.
fn without_keys_of(
    rows: DataFrame,
    other: DataFrame,
    key: &[String],
) -> Result<DataFrame, DataFusionError> {
    let other_name = |column: &str| format!("other_{column}");
    let other = other.select(
        key.iter()
            .map(|column| ident(column).alias(other_name(column)))
            .collect::<Vec<_>>(),
    )?;
    rows.join_on(
        other,
        JoinType::LeftAnti,
        key.iter()
            .map(|column| ident(column).eq(ident(other_name(column)))),
    )
}

#[cfg(test)]
mod tests {
    use super::super::RefreshTaskBuilder;
    use super::*;
    use arrow::array::{AsArray, Int32Array, TimestampNanosecondArray};
    use arrow::datatypes::{
        DataType, Field, Int32Type, Schema, SchemaRef, TimeUnit, TimestampNanosecondType,
    };
    use data_components::arrow::write::MemTable;
    use datafusion::catalog::Session;
    use datafusion::common::Constraints;
    use datafusion::logical_expr::TableType;
    use datafusion::physical_plan::ExecutionPlan;
    use futures::TryStreamExt;
    use runtime_component::dataset::acceleration::RefreshMode;
    use std::time::Duration;

    /// `(id, ts, val)`.
    type Row = (i32, Option<i64>, i32);

    fn schema(nullable_time: bool) -> SchemaRef {
        Arc::new(Schema::new(vec![
            Field::new("Id", DataType::Int32, false),
            Field::new(
                "Ts",
                DataType::Timestamp(TimeUnit::Nanosecond, None),
                nullable_time,
            ),
            Field::new("val", DataType::Int32, false),
        ]))
    }

    fn batch(schema: &SchemaRef, rows: &[Row]) -> RecordBatch {
        RecordBatch::try_new(
            Arc::clone(schema),
            vec![
                Arc::new(rows.iter().map(|(id, _, _)| *id).collect::<Int32Array>()),
                Arc::new(
                    rows.iter()
                        .map(|(_, ts, _)| *ts)
                        .collect::<TimestampNanosecondArray>(),
                ),
                Arc::new(rows.iter().map(|(_, _, val)| *val).collect::<Int32Array>()),
            ],
        )
        .expect("the rows make a batch")
    }

    async fn table(schema: &SchemaRef, rows: &[Row], key: &[usize]) -> Arc<dyn TableProvider> {
        let table = MemTable::try_new(Arc::clone(schema), vec![vec![batch(schema, rows)]])
            .expect("the rows make a table");
        if key.is_empty() {
            return Arc::new(table);
        }
        Arc::new(
            table
                .try_with_constraints(Constraints::new_unverified(vec![Constraint::PrimaryKey(
                    key.to_vec(),
                )]))
                .await
                .expect("the stored rows have distinct keys"),
        )
    }

    fn append() -> Refresh {
        Refresh::new(RefreshMode::Append).time_column("Ts".to_string())
    }

    /// The rows an append refresh writes, in the order it writes them.
    async fn appended(
        source: Arc<dyn TableProvider>,
        accelerator: Arc<dyn TableProvider>,
        refresh: &Refresh,
    ) -> Vec<Row> {
        let task = RefreshTaskBuilder::new(
            runtime_status::RuntimeStatus::new(),
            TableReference::bare("null_times"),
            Arc::new(FederatedTable::new_unchecked(source)),
            None,
            accelerator,
            Handle::current(),
            Arc::new(runtime_acceleration::write_lock::AcceleratorWriteLock::new()),
        )
        .build();
        let Ok(update) = task.time_filtered_append(refresh, None).await else {
            panic!("the append reads its source");
        };
        let batches: Vec<RecordBatch> = update
            .data
            .try_collect()
            .await
            .expect("the append reads its rows");
        batches
            .iter()
            .flat_map(|batch| {
                let ids = batch.column(0).as_primitive::<Int32Type>();
                let times = batch.column(1).as_primitive::<TimestampNanosecondType>();
                let vals = batch.column(2).as_primitive::<Int32Type>();
                ids.values()
                    .iter()
                    .zip(times)
                    .zip(vals.values())
                    .map(|((id, ts), val)| (*id, ts, *val))
                    .collect::<Vec<_>>()
            })
            .collect()
    }

    /// Without a key a row with a NULL time loads unless an equal one is stored, each
    /// stored copy standing for one copy at the source.
    #[tokio::test]
    async fn a_late_null_time_row_loads_once() {
        let schema = schema(true);
        let stored = [(1, Some(100), 0), (2, None, 0)];
        let source = [
            (1, Some(100), 0),
            (2, None, 0),
            (2, None, 0),
            (3, None, 0),
            (4, Some(200), 0),
        ];
        let mut rows = appended(
            table(&schema, &source, &[]).await,
            table(&schema, &stored, &[]).await,
            &append(),
        )
        .await;
        rows.sort_unstable();
        assert_eq!(rows, [(2, None, 0), (3, None, 0), (4, Some(200), 0)]);
    }

    /// With a key a row with a NULL time loads only when its key is neither stored, by
    /// whatever version, nor among the rows with a time the same refresh loads.
    #[tokio::test]
    async fn a_late_null_time_row_never_replaces_a_stored_key() {
        let schema = schema(true);
        let stored = [(1, Some(50), 0), (2, None, 0), (3, Some(100), 0)];
        let source = [
            (1, None, 9),
            (2, None, 9),
            (4, None, 1),
            (5, None, 9),
            (5, Some(200), 1),
        ];
        let rows = appended(
            table(&schema, &source, &[]).await,
            table(&schema, &stored, &[0]).await,
            &append(),
        )
        .await;
        assert_eq!(rows, [(5, Some(200), 1), (4, None, 1)]);
    }

    /// Rows with a NULL time stay out where the first load leaves them out, and where the
    /// time column takes no NULL.
    #[tokio::test]
    async fn null_time_rows_stay_out_where_the_acceleration_cannot_hold_them() {
        let nullable = schema(true);
        let source = [(2, None, 0), (3, Some(200), 0)];
        let stored = [(1, Some(100), 0)];
        let window = append().period(Duration::from_secs(1));
        for (case, accelerated, key, refresh, loads) in [
            ("no window", schema(true), vec![], append(), true),
            ("data window", schema(true), vec![], window.clone(), false),
            (
                "retention window",
                schema(true),
                vec![],
                window.period_keeps_null_time(true),
                true,
            ),
            ("NOT NULL time", schema(false), vec![], append(), false),
            ("time in the key", schema(true), vec![0, 1], append(), false),
        ] {
            let rows = appended(
                table(&nullable, &source, &[]).await,
                table(&accelerated, &stored, &key).await,
                &refresh,
            )
            .await;
            assert_eq!(rows.contains(&(2, None, 0)), loads, "{case}: {rows:?}");
            assert!(rows.contains(&(3, Some(200), 0)), "{case}: {rows:?}");
        }
    }

    /// A source that runs a comparison of its time column with a literal, and nothing else.
    #[derive(Debug)]
    struct ComparesOnly(Arc<dyn TableProvider>);

    #[async_trait::async_trait]
    impl TableProvider for ComparesOnly {
        fn schema(&self) -> SchemaRef {
            self.0.schema()
        }

        fn table_type(&self) -> TableType {
            self.0.table_type()
        }

        fn supports_filters_pushdown(
            &self,
            filters: &[&Expr],
        ) -> Result<Vec<TableProviderFilterPushDown>, DataFusionError> {
            Ok(filters
                .iter()
                .map(|filter| match filter {
                    Expr::BinaryExpr(comparison) if matches!(*comparison.left, Expr::Column(_)) => {
                        TableProviderFilterPushDown::Inexact
                    }
                    _ => TableProviderFilterPushDown::Unsupported,
                })
                .collect())
        }

        async fn scan(
            &self,
            state: &dyn Session,
            projection: Option<&Vec<usize>>,
            filters: &[Expr],
            limit: Option<usize>,
        ) -> Result<Arc<dyn ExecutionPlan>, DataFusionError> {
            assert!(
                !filters.is_empty(),
                "the source is read without its time bound"
            );
            self.0.scan(state, projection, &[], limit).await
        }
    }

    /// A source that would lose its time bound to the widened filter keeps it.
    #[tokio::test]
    async fn a_source_that_only_compares_keeps_its_time_bound() {
        let schema = schema(true);
        let source = table(&schema, &[(2, None, 0), (3, Some(200), 0)], &[]).await;
        let rows = appended(
            Arc::new(ComparesOnly(source)),
            table(&schema, &[(1, Some(100), 0)], &[]).await,
            &append(),
        )
        .await;
        assert_eq!(rows, [(3, Some(200), 0)]);
    }
}
