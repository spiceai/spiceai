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
//! key is not stored: a NULL time is older than any time. The source returns them on every
//! refresh, so the ones `retention_sql` deletes are left out, or they would show again
//! after each refresh until the next retention pass.

use super::{AppendMark, RefreshTask, StreamingDataUpdate, accelerator_df};
use crate::accelerated::refresh::Refresh;
use crate::federated::FederatedTable;
use crate::filter_converter::TimestampFilterConvert;
use arrow::array::{Array, BooleanArray, RecordBatch};
use arrow::compute::{filter_record_batch, not};
use arrow::datatypes::SchemaRef;
use async_stream::try_stream;
use datafusion::common::cast::as_boolean_array;
use datafusion::common::{DFSchema, JoinType, TableReference};
use datafusion::datasource::TableProvider;
use datafusion::error::DataFusionError;
use datafusion::execution::SendableRecordBatchStream;
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::prelude::{Expr, SessionContext, ident};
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
    /// explicit `refresh_data_window` leaves them out, not into a time column that takes no
    /// NULL, and not into a table that keeps the last arrival of a key, where such a row
    /// would replace a newer one.
    fn appends_null_times(&self, refresh: &Refresh) -> bool {
        let Some(time_column) = refresh.time_column.as_deref() else {
            return false;
        };
        let schema = self.accelerator.schema();
        let Ok(index) = schema.index_of(time_column) else {
            return false;
        };
        let has_key = self
            .accelerator
            .constraints()
            .is_some_and(|constraints| constraints.iter().next().is_some());
        (refresh.period.is_none() || refresh.period_keeps_null_time)
            && schema.field(index).is_nullable()
            && (!has_key || self.keeps_newest(refresh))
    }

    /// `update` without the rows with a NULL time that `retention_sql` deletes or whose
    /// key the acceleration already stores.
    pub(super) fn drop_known_null_time_rows(
        &self,
        refresh: &Refresh,
        mut update: StreamingDataUpdate,
    ) -> StreamingDataUpdate {
        let Some(time_column) = refresh
            .time_column
            .clone()
            .filter(|_| self.appends_null_times(refresh))
        else {
            return update;
        };
        let expired = refresh
            .retention_delete_expr
            .as_ref()
            .and_then(|delete| self.compile_retention(delete, &update.data.schema()));
        let stored = self.version_ordering(refresh).map(|(key, _)| StoredKeys {
            key,
            dataset_name: self.dataset_name.clone(),
            accelerator: Arc::clone(&self.accelerator),
            federated: Arc::clone(&self.federated),
            disable_federation: self.disable_federation,
            io_runtime: self.io_runtime.clone(),
        });
        if expired.is_some() || stored.is_some() {
            update.data = NullTimeRows {
                time_column,
                expired,
                stored,
            }
            .drop_known(update.data);
        }
        update
    }

    fn compile_retention(
        &self,
        delete: &Expr,
        schema: &SchemaRef,
    ) -> Option<Arc<dyn PhysicalExpr>> {
        DFSchema::try_from(Arc::clone(schema))
            .and_then(|schema| {
                SessionContext::new()
                    .state()
                    .create_physical_expr(delete.clone(), &schema)
            })
            .inspect_err(|e| {
                tracing::debug!(
                    "The append refresh of {} {} does not apply retention_sql to rows without a time: {e}",
                    self.component_type(),
                    self.dataset_name,
                );
            })
            .ok()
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

/// What an append leaves out of the rows with a NULL time its source returns.
struct NullTimeRows {
    time_column: String,
    /// The condition of `retention_sql`.
    expired: Option<Arc<dyn PhysicalExpr>>,
    /// The keys of a table that has one.
    stored: Option<StoredKeys>,
}

impl NullTimeRows {
    /// `data` without the rows to leave out. A table with a key gets the rows with a NULL
    /// time after the ones that arrived with a time.
    fn drop_known(self, mut data: SendableRecordBatchStream) -> SendableRecordBatchStream {
        let schema = data.schema();
        let stream = try_stream! {
            let mut held = Vec::new();
            let mut held_bytes = 0;
            while let Some(batch) = data.next().await {
                let (with_time, null_times) = self.split(batch?)?;
                yield with_time;
                let Some(null_times) = null_times else {
                    continue;
                };
                let null_times = self.not_expired(null_times)?;
                let Some(stored) = &self.stored else {
                    yield null_times;
                    continue;
                };
                held_bytes += null_times.get_array_memory_size();
                held.push(null_times);
                if held_bytes >= MAX_HELD_BYTES {
                    held_bytes = 0;
                    let mut new = stored.not_stored(std::mem::take(&mut held)).await?;
                    while let Some(batch) = new.next().await {
                        yield batch?;
                    }
                }
            }
            if let Some(stored) = self.stored.as_ref().filter(|_| !held.is_empty()) {
                let mut new = stored.not_stored(held).await?;
                while let Some(batch) = new.next().await {
                    yield batch?;
                }
            }
        };
        Box::pin(RecordBatchStreamAdapter::new(schema, stream))
    }

    /// The rows of `batch` with a time, and those without one if there are any.
    fn split(
        &self,
        batch: RecordBatch,
    ) -> Result<(RecordBatch, Option<RecordBatch>), DataFusionError> {
        let Some(nulls) = batch
            .column_by_name(&self.time_column)
            .and_then(|times| times.logical_nulls())
            .filter(|nulls| nulls.null_count() > 0)
        else {
            return Ok((batch, None));
        };
        let has_time = BooleanArray::new(nulls.into_inner(), None);
        Ok((
            filter_record_batch(&batch, &has_time)?,
            Some(filter_record_batch(&batch, &not(&has_time)?)?),
        ))
    }

    /// The rows of `rows` that `retention_sql` keeps: all of them when it cannot be
    /// evaluated, as a retention pass that fails deletes nothing.
    fn not_expired(&self, rows: RecordBatch) -> Result<RecordBatch, DataFusionError> {
        let Some(expired) = &self.expired else {
            return Ok(rows);
        };
        let Ok(expired) = expired
            .evaluate(&rows)
            .and_then(|expired| expired.into_array(rows.num_rows()))
        else {
            return Ok(rows);
        };
        let keep: BooleanArray = as_boolean_array(&expired)?
            .iter()
            .map(|expired| Some(expired != Some(true)))
            .collect();
        Ok(filter_record_batch(&rows, &keep)?)
    }
}

/// The keys an acceleration stores, read only once a row with a NULL time arrives.
struct StoredKeys {
    /// The columns of the primary key.
    key: Vec<String>,
    dataset_name: TableReference,
    accelerator: Arc<dyn TableProvider>,
    federated: Arc<FederatedTable>,
    disable_federation: bool,
    io_runtime: Handle,
}

impl StoredKeys {
    /// The rows of `rows` whose key is not stored.
    async fn not_stored(
        &self,
        rows: Vec<RecordBatch>,
    ) -> Result<SendableRecordBatchStream, DataFusionError> {
        let ctx = RefreshTask::create_refresh_df_context(
            self.federated.table_provider().await,
            &self.dataset_name,
            &self.accelerator,
            self.disable_federation,
            self.io_runtime.clone(),
        )
        .await;
        let stored_name = |column: &str| format!("stored_{column}");
        let stored = accelerator_df(&self.accelerator, &ctx)?.select(
            self.key
                .iter()
                .map(|column| ident(column).alias(stored_name(column)))
                .collect::<Vec<_>>(),
        )?;
        ctx.read_batches(rows)?
            .join_on(
                stored,
                JoinType::LeftAnti,
                self.key
                    .iter()
                    .map(|column| ident(column).eq(ident(stored_name(column)))),
            )?
            .execute_stream()
            .await
    }
}

#[cfg(test)]
mod tests {
    use super::super::RefreshTaskBuilder;
    use super::*;
    use crate::accelerated::refresh::VersionsByTime;
    use arrow::array::{AsArray, Int32Array, TimestampNanosecondArray};
    use arrow::datatypes::{DataType, Field, Int32Type, Schema, TimeUnit, TimestampNanosecondType};
    use data_components::arrow::write::MemTable;
    use datafusion::catalog::Session;
    use datafusion::common::{Constraint, Constraints};
    use datafusion::logical_expr::TableType;
    use datafusion::physical_plan::ExecutionPlan;
    use datafusion::prelude::lit;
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

    /// The batches an append refresh writes.
    async fn appended_batches(
        source: Arc<dyn TableProvider>,
        accelerator: Arc<dyn TableProvider>,
        refresh: &Refresh,
    ) -> Vec<RecordBatch> {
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
        update
            .data
            .try_collect()
            .await
            .expect("the append reads its rows")
    }

    /// The rows an append refresh writes, in the order it writes them.
    async fn appended(
        source: Arc<dyn TableProvider>,
        accelerator: Arc<dyn TableProvider>,
        refresh: &Refresh,
    ) -> Vec<Row> {
        appended_batches(source, accelerator, refresh)
            .await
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

    /// With a key a row with a NULL time loads only when its key is not stored, by
    /// whatever version, and never in place of a row with a time from the same refresh.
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
            &append().versions_by_time(Some(VersionsByTime::default())),
        )
        .await;
        assert_eq!(rows, [(5, Some(200), 1), (4, None, 1)]);
    }

    /// A refresh that finds nothing new writes nothing, not even a batch without rows: a
    /// data file would hold it.
    #[tokio::test]
    async fn stored_null_time_rows_leave_nothing_to_write() {
        let schema = schema(true);
        let rows = [(1, Some(100), 0), (2, None, 0), (3, None, 0)];
        let refresh = append().versions_by_time(Some(VersionsByTime::default()));
        for key in [vec![], vec![0]] {
            let batches = appended_batches(
                table(&schema, &rows, &[]).await,
                table(&schema, &rows, &key).await,
                &refresh,
            )
            .await;
            assert!(batches.is_empty(), "key {key:?}: {batches:?}");
        }
    }

    /// A row with a NULL time that `retention_sql` deletes stays out. One with a time loads,
    /// and the retention pass deletes it.
    #[tokio::test]
    async fn a_null_time_row_that_retention_deletes_stays_out() {
        let schema = schema(true);
        let source = [(2, None, 9), (3, None, 0), (4, Some(200), 9)];
        let refresh = append()
            .versions_by_time(Some(VersionsByTime::default()))
            .retention_delete_expr(Some(ident("val").eq(lit(9))));
        for key in [vec![], vec![0]] {
            let mut rows = appended(
                table(&schema, &source, &[]).await,
                table(&schema, &[(1, Some(100), 0)], &key).await,
                &refresh,
            )
            .await;
            rows.sort_unstable();
            assert_eq!(rows, [(3, None, 0), (4, Some(200), 9)], "key {key:?}");
        }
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
            (
                "last arrival of a key",
                schema(true),
                vec![0],
                append(),
                false,
            ),
            (
                "time in the key",
                schema(true),
                vec![0, 1],
                append().versions_by_time(Some(VersionsByTime::default())),
                false,
            ),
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
