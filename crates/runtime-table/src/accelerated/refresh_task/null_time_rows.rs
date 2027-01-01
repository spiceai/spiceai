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
//!
//! Where reading them again would cost or break more than that, an append reads only the
//! rows after the mark and says so once (see [`RefreshTask::cannot_append_null_times`]).

use super::{
    AppendMark, RefreshTask, StoredRowsFrom, StreamingDataUpdate, accelerator_df, computed_columns,
};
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
use runtime_table_partition::provider::PartitionTableProvider;
use spice_table::LayerWalk;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use tokio::runtime::Handle;
use util::expr::{coerce_and_simplify_exprs, simplify_expr};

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
        let text_bound = self.source_text_bound(converter, mark.time);
        let after_mark = text_bound.iter().cloned().fold(
            converter.convert_high_water_mark(mark.time, mark.partition),
            Expr::and,
        );
        if !self.appends_null_times(refresh) || refresh_sql_excludes_null_times(refresh) {
            return after_mark;
        }
        let or_null_time = text_bound
            .map(|bound| converter.or_null_time(bound))
            .into_iter()
            .fold(
                converter.convert_high_water_mark_or_null_time(mark.time, mark.partition),
                Expr::and,
            );
        let Some(reason) = self.cannot_append_null_times(source, &after_mark, &or_null_time) else {
            return or_null_time;
        };
        if !self.null_times_reported.swap(true, Ordering::Relaxed) {
            tracing::warn!(
                "Dataset '{}' does not load a row that arrives after the first load without a value in its time_column: {reason}. Run a full refresh to load such rows.",
                self.dataset_name,
            );
        }
        after_mark
    }

    /// Why this dataset's appends read no rows with a NULL time, if they cannot.
    fn cannot_append_null_times(
        &self,
        source: &Arc<dyn TableProvider>,
        after_mark: &Expr,
        or_null_time: &Expr,
    ) -> Option<&'static str> {
        // Such a key is unique within a partition only, and `StoredKeys` compares the key
        // alone.
        let keyed_by_partition = spice_table::find_concrete::<PartitionTableProvider>(
            self.accelerator.as_ref(),
            LayerWalk::Write,
        )
        .is_some_and(|table| !table.creator().primary_key().is_empty());
        // The scan computes embeddings and writes the indexes before any row can be left
        // out, so each refresh would repeat both for every row it reads again. Only a
        // search index without a derived column is written later, once the newest version
        // of a key is selected; a failed write of it is repaired from the stored rows read
        // again, which are left out here.
        let computes = !computed_columns(&source.schema()).is_empty()
            || spice_table::nodes(source.as_ref(), LayerWalk::Index)
                .any(|node| !node.indexes().is_empty());
        if keyed_by_partition {
            Some("the acceleration has both a primary_key and partition_by")
        } else if computes {
            Some("the dataset has embeddings or a search index")
        } else if pushed_down_alike(source, after_mark, or_null_time) {
            None
        } else {
            Some("the source cannot select them together with the rows after a time")
        }
    }

    /// Whether an append loads rows with a NULL time, as the first load does: not when an
    /// explicit `refresh_data_window` leaves them out, not into a time column that takes no
    /// NULL, not into a table that keeps the last arrival of a key, where such a row would
    /// replace a newer one, and not for a one-off `refresh_sql`, whose columns may differ:
    /// the next refresh would take the row it wrote for the source's.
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
        refresh.override_sql_raw.is_none()
            && (refresh.period.is_none() || refresh.period_keeps_null_time)
            && schema.field(index).is_nullable()
            && (!has_key || self.keeps_newest(refresh))
    }

    /// `update` without the rows with a NULL time that `retention_sql` deletes or whose
    /// key the acceleration already stores. Only a read after a mark returns such rows
    /// again.
    pub(super) fn drop_known_null_time_rows(
        &self,
        refresh: &Refresh,
        stored_from: StoredRowsFrom,
        mut update: StreamingDataUpdate,
    ) -> StreamingDataUpdate {
        let after_mark = matches!(stored_from, StoredRowsFrom::AfterMark(_));
        let Some(time_column) = refresh
            .time_column
            .clone()
            .filter(|_| after_mark && self.appends_null_times(refresh))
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
        // `now()` has a value only once it is simplified.
        coerce_and_simplify_exprs([delete.clone()], schema)
            .and_then(|mut delete| {
                SessionContext::new().state().create_physical_expr(
                    delete.remove(0),
                    &DFSchema::try_from(Arc::clone(schema))?,
                )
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

/// Whether `refresh_sql` leaves out every row with a NULL time. The source then has none
/// to send, and asking for them could cost it the use of an index on the time.
fn refresh_sql_excludes_null_times(refresh: &Refresh) -> bool {
    match (&refresh.sql, &refresh.time_column) {
        (Some(sql), Some(time_column)) => sql.excludes_null(time_column),
        _ => false,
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
            .and_then(Array::logical_nulls)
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
            .and_then(|expired| as_boolean_array(&expired).cloned())
        else {
            return Ok(rows);
        };
        let keep: BooleanArray = expired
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
        let stored_name = |column: &str| format!("__spice_stored_key_{column}");
        let stored = accelerator_df(&self.accelerator, &ctx)?.select(
            self.key
                .iter()
                .map(|column| ident(column).alias(stored_name(column))),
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
    use arrow::array::{AsArray, Int32Array, StringArray, TimestampNanosecondArray};
    use arrow::datatypes::{DataType, Field, Int32Type, Schema, TimeUnit, TimestampNanosecondType};
    use data_components::arrow::write::MemTable;
    use datafusion::catalog::Session;
    use datafusion::common::{Constraint, Constraints, ScalarValue};
    use datafusion::logical_expr::TableType;
    use datafusion::physical_plan::ExecutionPlan;
    use datafusion::prelude::{lit, now};
    use futures::TryStreamExt;
    use runtime_component::dataset::TimeFormat;
    use runtime_component::dataset::acceleration::RefreshMode;
    use runtime_datafusion::refresh_sql::parse_refresh_sql;
    use runtime_datafusion::session_config::get_df_default_config;
    use runtime_table_partition::creator::{Error as PartitionCreatorError, PartitionCreator};
    use runtime_table_partition::{Partition, expression::PartitionedBy};
    use spice_table::{Index, IndexLayer, SpiceTable};
    use std::time::Duration;
    use util::timestamp_filter::PartitionMark;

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

    fn task(source: Arc<dyn TableProvider>, accelerator: Arc<dyn TableProvider>) -> RefreshTask {
        RefreshTaskBuilder::new(
            runtime_status::RuntimeStatus::new(),
            TableReference::bare("null_times"),
            Arc::new(FederatedTable::new_unchecked(source)),
            None,
            accelerator,
            Handle::current(),
            Arc::new(runtime_acceleration::write_lock::AcceleratorWriteLock::new()),
        )
        .build()
    }

    /// The rows an append refresh writes, in the order it writes them.
    async fn appended(
        source: Arc<dyn TableProvider>,
        accelerator: Arc<dyn TableProvider>,
        refresh: &Refresh,
    ) -> Vec<Row> {
        let Ok(update) = task(source, accelerator)
            .time_filtered_append(refresh, None)
            .await
        else {
            panic!("the append reads its source");
        };
        let batches: Vec<_> = update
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

    /// An append on ISO 8601 text bounds its read by the text as well, and a NULL passes
    /// that bound too.
    #[tokio::test]
    async fn a_late_null_time_row_of_a_text_column_loads() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("Id", DataType::Int32, false),
            Field::new("Ts", DataType::Utf8, true),
        ]));
        let table = |rows: &[(i32, Option<&str>)]| {
            let ids = rows.iter().map(|(id, _)| *id).collect::<Int32Array>();
            let times = rows.iter().map(|(_, ts)| *ts).collect::<StringArray>();
            let batch =
                RecordBatch::try_new(Arc::clone(&schema), vec![Arc::new(ids), Arc::new(times)])
                    .expect("the rows make a batch");
            let table = MemTable::try_new(Arc::clone(&schema), vec![vec![batch]])
                .expect("the rows make a table");
            Arc::new(table) as Arc<dyn TableProvider>
        };
        let stored = (1, Some("2031-05-01T10:00:00Z"));
        let source = table(&[stored, (2, None), (3, Some("2031-05-01T11:00:00Z"))]);
        let refresh = append().time_format(TimeFormat::ISO8601);
        let Ok(update) = task(source, table(&[stored]))
            .time_filtered_append(&refresh, None)
            .await
        else {
            panic!("the append reads its source");
        };
        let batches: Vec<_> = update
            .data
            .try_collect()
            .await
            .expect("the append reads its rows");
        let mut ids: Vec<i32> = batches
            .iter()
            .flat_map(|batch| {
                batch
                    .column(0)
                    .as_primitive::<Int32Type>()
                    .values()
                    .to_vec()
            })
            .collect();
        ids.sort_unstable();
        assert_eq!(ids, [2, 3]);
    }

    /// With a key a row with a NULL time loads only when its key is not stored, by
    /// whatever version, and never in place of a row with a time from the same refresh.
    #[tokio::test]
    async fn a_late_null_time_row_never_replaces_a_stored_key() {
        let schema = schema(true);
        let stored = [(1, Some(50), 0), (2, None, 0), (3, Some(100), 0)];
        // The filter of the read joins small batches: a full one keeps the two versions
        // of key 5 apart.
        let mut full = vec![(5, None, 9), (2, None, 9), (4, None, 1)];
        full.resize(get_df_default_config().batch_size(), (1, None, 9));
        let source = [&full[..], &[(5, Some(200), 1)]].map(|rows| batch(&schema, rows));
        let source = MemTable::try_new(Arc::clone(&schema), vec![source.to_vec()])
            .expect("the rows make a table");
        let rows = appended(
            Arc::new(source),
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
            let accelerator = table(&schema, &rows, &key).await;
            let task = task(table(&schema, &rows, &[]).await, Arc::clone(&accelerator));
            let Ok(update) = task.time_filtered_append(&refresh, None).await else {
                panic!("the append reads its source");
            };
            task.write_streaming_data_update(None, update, None)
                .await
                .expect("the append is written");
            let ctx = SessionContext::new();
            let plan = accelerator
                .scan(&ctx.state(), None, &[], None)
                .await
                .expect("the acceleration scans");
            let batches = datafusion::physical_plan::collect(plan, ctx.task_ctx())
                .await
                .expect("the acceleration reads");
            let sizes: Vec<_> = batches.iter().map(RecordBatch::num_rows).collect();
            assert_eq!(sizes, [3], "key {key:?}");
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
            .retention_delete_expr(Some(
                ident("val")
                    .eq(lit(9))
                    .and(now().gt(lit(ScalarValue::TimestampNanosecond(Some(0), None)))),
            ));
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

    /// A retention pass whose condition is not boolean fails and deletes nothing, so the refresh
    /// keeps the rows with a NULL time, too.
    #[tokio::test]
    async fn a_retention_condition_that_is_not_boolean_keeps_null_time_rows() {
        let schema = schema(true);
        for condition in [lit(ScalarValue::Null), ident("val")] {
            let refresh = append().retention_delete_expr(Some(condition.clone()));
            let mut rows = appended(
                table(&schema, &[(2, None, 9), (3, Some(200), 0)], &[]).await,
                table(&schema, &[(1, Some(100), 0)], &[]).await,
                &refresh,
            )
            .await;
            rows.sort_unstable();
            assert_eq!(rows, [(2, None, 9), (3, Some(200), 0)], "WHERE {condition}");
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
        let mut one_off = append();
        one_off.override_sql_raw = Some("SELECT * FROM null_times".to_string());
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
            ("one-off SQL", schema(true), vec![], one_off, false),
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

    #[derive(Debug)]
    struct AnIndex;

    #[async_trait::async_trait]
    impl Index for AnIndex {
        fn name(&self) -> &'static str {
            "an_index"
        }

        fn required_columns(&self) -> Vec<String> {
            vec!["Id".to_string()]
        }

        fn as_any(&self) -> &dyn std::any::Any {
            self
        }
    }

    /// Makes the partitions of a table with a primary key; one of them is stored.
    #[derive(Debug)]
    struct KeyedPartitions {
        key: Vec<String>,
        stored: Arc<dyn TableProvider>,
    }

    #[async_trait::async_trait]
    impl PartitionCreator for KeyedPartitions {
        fn dataset_name(&self) -> &'static str {
            "null_times"
        }

        fn primary_key(&self) -> &[String] {
            &self.key
        }

        async fn create_partition(
            &self,
            partition_values: Vec<ScalarValue>,
        ) -> Result<Partition, PartitionCreatorError> {
            Ok(Partition {
                partition_values,
                table_provider: Arc::clone(&self.stored),
            })
        }

        async fn infer_existing_partitions(&self) -> Result<Vec<Partition>, PartitionCreatorError> {
            Ok(vec![
                self.create_partition(vec![ScalarValue::Int32(Some(0))])
                    .await?,
            ])
        }

        fn supports_filters_pushdown(
            &self,
            filters: &[&Expr],
        ) -> Result<Vec<TableProviderFilterPushDown>, DataFusionError> {
            Ok(vec![TableProviderFilterPushDown::Inexact; filters.len()])
        }
    }

    async fn partitioned(schema: &SchemaRef, rows: &[Row], key: &[&str]) -> Arc<dyn TableProvider> {
        let creator = KeyedPartitions {
            key: key.iter().map(ToString::to_string).collect(),
            stored: table(schema, rows, &[]).await,
        };
        let by = vec![PartitionedBy {
            name: "val".to_string(),
            expression: ident("val"),
        }];
        Arc::new(
            PartitionTableProvider::new(Arc::new(creator), by, Arc::clone(schema))
                .await
                .expect("the partitions make a table"),
        )
    }

    /// A late row with a NULL time arrives unless a condition on the time column itself
    /// leaves it out. Only then is the source not asked for such rows.
    #[tokio::test]
    async fn an_append_asks_for_null_times_unless_refresh_sql_excludes_them() {
        let schema = schema(true);
        let since = "TIMESTAMP '1970-01-01'";
        for (condition, arrives) in [
            (r#""Ts" IS NOT NULL"#.to_string(), false),
            (format!(r#""Ts" >= {since}"#), false),
            (format!(r#"{since} < "Ts""#), false),
            (format!(r#""Ts" BETWEEN {since} AND now()"#), false),
            (r#""Ts" IN (to_timestamp_nanos(200))"#.to_string(), false),
            (format!(r#"null_times."Ts" >= {since}"#), false),
            (
                format!(r#"val = 0 AND (val < 5 AND "Ts" >= {since})"#),
                false,
            ),
            ("val = 0".to_string(), true),
            (format!(r#""Ts" IS NULL OR "Ts" >= {since}"#), true),
            (format!(r#"("Ts" >= {since} OR val = 0)"#), true),
            (format!(r#"COALESCE("Ts", now()) >= {since}"#), true),
            (r#"NOT ("Ts" IS NOT NULL AND val = 5)"#.to_string(), true),
            (
                r#""Ts" IS DISTINCT FROM to_timestamp_nanos(5)"#.to_string(),
                true,
            ),
            (
                format!(r#"CASE WHEN "Ts" IS NULL THEN true ELSE "Ts" >= {since} END"#),
                true,
            ),
        ] {
            let sql = format!("SELECT * FROM null_times WHERE {condition}");
            let name = TableReference::bare("null_times");
            let mut refresh = append();
            let parsed = parse_refresh_sql(name, &sql, Arc::clone(&schema));
            refresh.sql = Some(parsed.expect("the refresh_sql is valid").0);
            let source = [(1, Some(100), 0), (2, None, 0), (3, Some(200), 0)];
            let source = table(&schema, &source, &[]).await;
            let stored = table(&schema, &[(1, Some(100), 0)], &[]).await;

            let task = task(Arc::clone(&source), Arc::clone(&stored));
            let converter = task.get_filter_converter(&refresh).expect("a time column");
            let mark = AppendMark {
                time: 100,
                partition: PartitionMark::Unbounded,
            };
            let filter = task.append_filter(&refresh, &converter, mark, &source);
            let asks = filter.to_string().contains("IS NULL");
            assert_eq!(asks, arrives, "{condition}: {filter}");

            let rows = appended(source, stored, &refresh).await;
            assert_eq!(
                rows.contains(&(2, None, 0)),
                arrives,
                "{condition}: {rows:?}"
            );
            assert!(rows.contains(&(3, Some(200), 0)), "{condition}: {rows:?}");
        }
    }

    /// An append asks for no rows with a NULL time where its scan computes a column or
    /// writes an index for every row it reads, nor for a partitioned table whose key is
    /// unique within a partition only.
    #[tokio::test]
    async fn null_time_rows_stay_out_where_reading_them_again_does_harm() {
        let plain = schema(true);
        let mut embedded = plain.as_ref().clone();
        arrow_tools::schema::set_computed_columns_meta_for_base_column(
            &mut embedded,
            "Id",
            &["val".to_string()],
        );
        let rows = [(2, None, 0), (3, Some(200), 0)];
        let stored = [(1, Some(100), 0)];
        let source = table(&plain, &rows, &[]).await;
        let indexed: Arc<dyn TableProvider> = SpiceTable::over(
            Arc::new(IndexLayer::with_indexes(vec![Arc::new(AnIndex)])),
            Arc::clone(&source),
        );
        for (case, source, accelerator, loads) in [
            (
                "partitions without a key",
                Arc::clone(&source),
                partitioned(&plain, &stored, &[]).await,
                true,
            ),
            (
                "partitions with a key",
                source,
                partitioned(&plain, &stored, &["Id"]).await,
                false,
            ),
            ("index", indexed, table(&plain, &stored, &[]).await, false),
            (
                "embeddings",
                table(&Arc::new(embedded), &rows, &[]).await,
                table(&plain, &stored, &[]).await,
                false,
            ),
        ] {
            let rows = appended(
                source,
                accelerator,
                &append().versions_by_time(Some(VersionsByTime::default())),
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
            projection: Option<&[usize]>,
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
