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

//! Shared `UpdateExec` execution plan for implementing UPDATE-as-delete+insert.
//!
//! Providers that implement `TableProvider::update` can return this plan from their
//! `update()` method. The plan materializes the updated rows from a source plan,
//! deletes the matching rows, then inserts the updated rows back.

use std::sync::Arc;

use arrow::array::{ArrayRef, RecordBatch, UInt64Array};
use arrow::datatypes::SchemaRef;
use datafusion::execution::SessionState;
use datafusion::execution::memory_pool::{
    MemoryConsumer, MemoryLimit, MemoryPool, MemoryReservation,
};
use datafusion::physical_plan::execute_stream;
use datafusion::{
    datasource::TableProvider,
    error::DataFusionError,
    execution::{SendableRecordBatchStream, TaskContext},
    logical_expr::{Expr, dml::InsertOp},
    physical_expr::EquivalenceProperties,
    physical_plan::{
        DisplayAs, DisplayFormatType, ExecutionPlan, Partitioning, PlanProperties,
        execution_plan::{Boundedness, EmissionType},
        stream::RecordBatchStreamAdapter,
    },
};
use datafusion_datasource::memory::MemorySourceConfig;

/// Checks the rows an UPDATE will write before it deletes anything; an error fails
/// the UPDATE with nothing changed.
#[async_trait::async_trait]
pub trait UpdateValidator: Send + Sync + std::fmt::Debug {
    /// Check `rows`, the updated rows in the target table's schema.
    async fn validate(
        &self,
        rows: &[RecordBatch],
        context: Arc<TaskContext>,
    ) -> Result<(), DataFusionError>;
}

/// Plans that can check updated rows before any table is written.
///
/// A sink that updates several tables in one statement ([`prepare_update_plan`])
/// runs this on every plan before executing any, so a collision one table
/// refuses changes no table.
#[async_trait::async_trait]
pub trait PreparableUpdate: Send + Sync {
    /// Materialize the updated rows and check them, without changing the table.
    ///
    /// # Errors
    ///
    /// Returns the error reading the rows, or the validator's.
    async fn prepare(&self, context: Arc<TaskContext>) -> Result<(), DataFusionError>;
}

/// Check `plan`'s updated rows when it implements [`PreparableUpdate`].
///
/// Known concrete types: [`UpdateExec`] and [`PreparableUpdateExec`]. Engine
/// UPDATE plans that are not [`UpdateExec`] wrap themselves in
/// [`PreparableUpdateExec`] so a multi-table sink can find them without
/// depending on the engine crate.
///
/// # Errors
///
/// Returns the error reading the rows, or the validator's.
pub async fn prepare_update_plan(
    plan: &dyn ExecutionPlan,
    context: Arc<TaskContext>,
) -> Result<(), DataFusionError> {
    if let Some(update) = plan.downcast_ref::<UpdateExec>() {
        return update.prepare(context).await;
    }
    if let Some(update) = plan.downcast_ref::<PreparableUpdateExec>() {
        return update.prepare(context).await;
    }
    Ok(())
}

/// Wraps an engine-specific UPDATE plan so [`prepare_update_plan`] can find it.
pub struct PreparableUpdateExec {
    inner: Arc<dyn ExecutionPlan>,
    prepare: Arc<dyn PreparableUpdate>,
}

impl PreparableUpdateExec {
    /// Wrap `plan` so a multi-table sink can [`PreparableUpdate::prepare`] it
    /// before writing any table.
    #[must_use]
    pub fn wrap<T>(plan: Arc<T>) -> Self
    where
        T: ExecutionPlan + PreparableUpdate + 'static,
    {
        Self {
            inner: Arc::clone(&plan) as Arc<dyn ExecutionPlan>,
            prepare: plan,
        }
    }

    /// Materialize and check the inner plan's updated rows.
    ///
    /// # Errors
    ///
    /// Returns the error reading the rows, or the validator's.
    pub async fn prepare(&self, context: Arc<TaskContext>) -> Result<(), DataFusionError> {
        self.prepare.prepare(context).await
    }
}

impl std::fmt::Debug for PreparableUpdateExec {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PreparableUpdateExec")
            .field("inner", &self.inner.name())
            .finish_non_exhaustive()
    }
}

impl DisplayAs for PreparableUpdateExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "PreparableUpdateExec({})", self.inner.name())
    }
}

impl ExecutionPlan for PreparableUpdateExec {
    fn name(&self) -> &str {
        self.inner.name()
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        self.inner.properties()
    }

    fn apply_expressions(
        &self,
        f: &mut dyn FnMut(
            &Arc<dyn datafusion::physical_plan::PhysicalExpr>,
        ) -> datafusion::error::Result<
            datafusion::common::tree_node::TreeNodeRecursion,
        >,
    ) -> datafusion::error::Result<datafusion::common::tree_node::TreeNodeRecursion> {
        self.inner.apply_expressions(f)
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![]
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>, DataFusionError> {
        if children.is_empty() {
            return Ok(self);
        }
        Err(DataFusionError::Internal(
            "PreparableUpdateExec does not take plan children".to_string(),
        ))
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream, DataFusionError> {
        self.inner.execute(partition, context)
    }
}

/// The rows an `UPDATE` rewrites, held in memory until the statement writes them.
///
/// Each batch is charged to the query memory pool before it is kept, and the
/// charge lives as long as this value (or the reservation
/// [`Self::into_parts`] hands back). The scan that produced a batch frees its own
/// charge for it once the batch is handed on, so without this charge the rows
/// would stay resident while `runtime.query.memory_limit` no longer counted
/// them.
#[derive(Debug)]
pub struct UpdatedRows {
    batches: Vec<RecordBatch>,
    reservation: MemoryReservation,
}

impl UpdatedRows {
    /// The rows, in the target table's schema.
    #[must_use]
    pub fn batches(&self) -> &[RecordBatch] {
        &self.batches
    }

    /// How many rows the statement rewrites.
    #[must_use]
    pub fn num_rows(&self) -> u64 {
        self.batches.iter().map(|b| b.num_rows() as u64).sum()
    }

    /// The rows and the charge that covers them. Keep the reservation for as long
    /// as the rows are held, unless releasing it earlier is what keeps a later
    /// leg of the write from being refused after an earlier one committed.
    #[must_use]
    pub fn into_parts(self) -> (Vec<RecordBatch>, MemoryReservation) {
        (self.batches, self.reservation)
    }
}

/// Drain `stream`, the updated rows of `dataset`, into memory in `target_schema`,
/// charging each batch to the query memory pool before keeping it.
///
/// # Errors
///
/// Returns the stream's error, the cast's, or `ResourcesExhausted` once the rows
/// no longer fit the pool.
pub async fn collect_updated_rows(
    mut stream: SendableRecordBatchStream,
    target_schema: &SchemaRef,
    dataset: Option<&str>,
    context: &TaskContext,
) -> Result<UpdatedRows, DataFusionError> {
    use futures::TryStreamExt;

    let pool = context.memory_pool();
    let consumer = match dataset {
        Some(name) => format!("UpdatedRows:{name}"),
        None => "UpdatedRows".to_string(),
    };
    let reservation = MemoryConsumer::new(consumer).register(pool);
    let mut batches = Vec::new();
    while let Some(batch) = stream.try_next().await? {
        // Normalize to the target table schema (including nullability) before
        // anything is written.
        let batch = arrow_tools::record_batch::try_cast_to(batch, Arc::clone(target_schema))
            .map_err(DataFusionError::from)?;
        let size = batch.get_array_memory_size();
        if reservation.try_grow(size).is_err() {
            return Err(update_memory_refusal(
                dataset,
                reservation.size().saturating_add(size),
                pool,
                reservation.size(),
            ));
        }
        batches.push(batch);
    }
    Ok(UpdatedRows {
        batches,
        reservation,
    })
}

/// The `ResourcesExhausted` error for an `UPDATE` of `dataset` whose rewritten
/// rows (or what it keeps to check them) need `needed` bytes that `pool` refused,
/// while the statement itself held `held` of them.
#[must_use]
pub fn update_memory_refusal(
    dataset: Option<&str>,
    needed: usize,
    pool: &Arc<dyn MemoryPool>,
    held: usize,
) -> DataFusionError {
    let others = pool.reserved().saturating_sub(held);
    let limit = match pool.memory_limit() {
        MemoryLimit::Finite(limit) => Some(limit),
        MemoryLimit::Infinite | MemoryLimit::Unknown => None,
    };
    DataFusionError::ResourcesExhausted(update_memory_refusal_message(
        dataset, needed, others, limit,
    ))
}

/// The text of [`update_memory_refusal`]: `others` is what the rest of the
/// runtime holds in the pool, and `limit` the pool's size when it has one.
fn update_memory_refusal_message(
    dataset: Option<&str>,
    needed: usize,
    others: usize,
    limit: Option<usize>,
) -> String {
    let needed_h = util::human_readable_bytes(needed);
    let others_h = util::human_readable_bytes(others);
    let detail = match limit {
        Some(limit) if needed > limit => {
            let limit_h = util::human_readable_bytes(limit);
            format!(
                "The rows it rewrites need at least {needed_h}, more than the entire {limit_h} query memory pool, so they were not written. \
                 Update fewer rows per statement by narrowing the WHERE clause, or raise runtime.query.memory_limit above {needed_h}."
            )
        }
        Some(limit) => {
            let limit_h = util::human_readable_bytes(limit);
            let available_h = util::human_readable_bytes(limit.saturating_sub(others));
            format!(
                "The rows it rewrites need at least {needed_h}, which does not fit the {limit_h} query memory pool alongside the {others_h} other queries are holding right now ({available_h} free), so they were not written. \
                 Retry when the runtime is less busy, update fewer rows per statement by narrowing the WHERE clause, or raise runtime.query.memory_limit."
            )
        }
        None => format!(
            "The rows it rewrites need at least {needed_h}, and the query memory pool refused them with {others_h} held by other queries running now, so they were not written. \
             Retry when the runtime is less busy, update fewer rows per statement by narrowing the WHERE clause, or raise runtime.query.memory_limit."
        ),
    };
    let target = match dataset {
        Some(name) => format!("dataset '{name}'"),
        None => "a dataset".to_string(),
    };
    format!(
        "Failed to update {target}: Out of query memory. {detail} For details, visit: https://spiceai.org/docs/reference/memory"
    )
}

/// An execution plan that implements UPDATE as delete + insert.
///
/// 1. Materializes the updated rows from the source plan.
/// 2. Normalizes output to match the target table schema.
/// 3. Checks them with the table's [`UpdateValidator`], if it has one.
/// 4. Deletes matching rows via `TableProvider::delete_from`.
/// 5. Inserts updated rows via `TableProvider::insert_into`.
/// 6. Returns a single-row batch with the count of affected rows.
///
/// Steps 1-3 are [`UpdateExec::prepare`], which a caller writing several tables in
/// one statement runs for every table before executing any.
pub struct UpdateExec {
    source_plan: Arc<dyn ExecutionPlan>,
    table_provider: Arc<dyn TableProvider>,
    session_state: SessionState,
    filters: Vec<Expr>,
    validator: Option<Arc<dyn UpdateValidator>>,
    /// The rows [`UpdateExec::prepare`] materialized and checked, written by the
    /// next execution, so it writes exactly the rows that were checked.
    prepared: Arc<tokio::sync::Mutex<Option<UpdatedRows>>>,
    properties: Arc<PlanProperties>,
}

impl UpdateExec {
    pub fn new(
        source_plan: Arc<dyn ExecutionPlan>,
        table_provider: Arc<dyn TableProvider>,
        session_state: SessionState,
        filters: Vec<Expr>,
    ) -> Self {
        let schema = Arc::new(arrow::datatypes::Schema::new(vec![
            arrow::datatypes::Field::new("count", arrow::datatypes::DataType::UInt64, false),
        ]));
        let properties = Arc::new(PlanProperties::new(
            EquivalenceProperties::new(Arc::clone(&schema)),
            Partitioning::UnknownPartitioning(1),
            EmissionType::Incremental,
            Boundedness::Bounded,
        ));
        Self {
            source_plan,
            table_provider,
            session_state,
            filters,
            validator: None,
            prepared: Arc::new(tokio::sync::Mutex::new(None)),
            properties,
        }
    }

    /// Check the updated rows with `validator` before deleting anything.
    #[must_use]
    pub fn with_validator(mut self, validator: Arc<dyn UpdateValidator>) -> Self {
        self.validator = Some(validator);
        self
    }

    /// Materialize the updated rows and check them, without changing the table. The
    /// next execution writes these rows.
    ///
    /// # Errors
    ///
    /// Returns the error reading the rows, or the validator's.
    pub async fn prepare(&self, context: Arc<TaskContext>) -> Result<(), DataFusionError> {
        let rows = materialize(
            &self.source_plan,
            &self.table_provider,
            self.validator.as_deref(),
            context,
        )
        .await?;
        *self.prepared.lock().await = Some(rows);
        Ok(())
    }
}

#[async_trait::async_trait]
impl PreparableUpdate for UpdateExec {
    async fn prepare(&self, context: Arc<TaskContext>) -> Result<(), DataFusionError> {
        UpdateExec::prepare(self, context).await
    }
}

/// The updated rows `source_plan` produces, in the schema of `table_provider`, once
/// `validator` accepts them.
async fn materialize(
    source_plan: &Arc<dyn ExecutionPlan>,
    table_provider: &Arc<dyn TableProvider>,
    validator: Option<&dyn UpdateValidator>,
    context: Arc<TaskContext>,
) -> Result<UpdatedRows, DataFusionError> {
    let source_stream = execute_stream(Arc::clone(source_plan), Arc::clone(&context))?;
    let rows =
        collect_updated_rows(source_stream, &table_provider.schema(), None, &context).await?;
    if let Some(validator) = validator {
        validator.validate(rows.batches(), context).await?;
    }
    Ok(rows)
}

impl std::fmt::Debug for UpdateExec {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("UpdateExec").finish_non_exhaustive()
    }
}

impl DisplayAs for UpdateExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "UpdateExec")
    }
}

impl ExecutionPlan for UpdateExec {
    fn name(&self) -> &'static str {
        "UpdateExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(
            &Arc<dyn datafusion::physical_plan::PhysicalExpr>,
        ) -> datafusion::error::Result<
            datafusion::common::tree_node::TreeNodeRecursion,
        >,
    ) -> datafusion::error::Result<datafusion::common::tree_node::TreeNodeRecursion> {
        Ok(datafusion::common::tree_node::TreeNodeRecursion::Continue)
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.source_plan]
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>, DataFusionError> {
        if children.len() != 1 {
            return Err(DataFusionError::Internal(format!(
                "UpdateExec requires exactly one child, got {}",
                children.len()
            )));
        }

        let mut exec = Self::new(
            Arc::clone(&children[0]),
            Arc::clone(&self.table_provider),
            self.session_state.clone(),
            self.filters.clone(),
        );
        exec.validator.clone_from(&self.validator);
        Ok(Arc::new(exec))
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream, DataFusionError> {
        if partition != 0 {
            return Err(DataFusionError::Execution(format!(
                "UpdateExec only supports partition 0, got {partition}"
            )));
        }

        let source_plan = Arc::clone(&self.source_plan);
        let table_provider = Arc::clone(&self.table_provider);
        let session_state = self.session_state.clone();
        let filters = self.filters.clone();
        let validator = self.validator.clone();
        let prepared = Arc::clone(&self.prepared);

        let schema = Arc::new(arrow::datatypes::Schema::new(vec![
            arrow::datatypes::Field::new("count", arrow::datatypes::DataType::UInt64, false),
        ]));

        let stream = futures::stream::once(async move {
            use futures::TryStreamExt;

            let prepared = prepared.lock().await.take();
            let updated_rows = match prepared {
                Some(rows) => rows,
                None => {
                    materialize(
                        &source_plan,
                        &table_provider,
                        validator.as_deref(),
                        Arc::clone(&context),
                    )
                    .await?
                }
            };
            // The rows stay charged to the query memory pool until the delete
            // leg has committed.
            let (normalized_batches, reservation) = updated_rows.into_parts();
            let target_schema = table_provider.schema();

            let delete_plan = table_provider.delete_from(&session_state, filters).await?;
            let delete_stream = execute_stream(delete_plan, Arc::clone(&context))?;
            let delete_batches: Vec<RecordBatch> = delete_stream.try_collect().await?;
            // A refused insert would now leave the matched rows deleted without
            // their replacements, so the charge must not crowd out one the
            // insert leg makes for itself.
            drop(reservation);

            let deleted_count = delete_batches
                .iter()
                .flat_map(RecordBatch::columns)
                .find_map(|arr| {
                    arr.as_any()
                        .downcast_ref::<UInt64Array>()
                        .and_then(|counts| counts.values().first().copied())
                })
                .unwrap_or(0);

            if !normalized_batches.is_empty() {
                let input_exec = MemorySourceConfig::try_new_exec(
                    &[normalized_batches],
                    Arc::clone(&target_schema),
                    None,
                )?;
                let insert_plan = table_provider
                    .insert_into(&session_state, input_exec, InsertOp::Append)
                    .await?;
                let insert_stream = execute_stream(insert_plan, Arc::clone(&context))?;
                let _insert_batches: Vec<RecordBatch> = insert_stream.try_collect().await?;
            }

            let result = RecordBatch::try_from_iter_with_nullable(vec![(
                "count",
                Arc::new(UInt64Array::from(vec![deleted_count])) as ArrayRef,
                false,
            )])
            .map_err(|e| DataFusionError::ArrowError(Box::new(e), None))?;

            Ok(result)
        });

        Ok(Box::pin(RecordBatchStreamAdapter::new(schema, stream)))
    }
}

/// The key `primary_key` names, as a message quotes it.
fn quoted_key(primary_key: &[String]) -> String {
    match primary_key {
        [column] => format!("'{column}'"),
        columns => format!("'({})'", columns.join(", ")),
    }
}

fn row_count(count: u64) -> String {
    if count == 1 {
        "1 row".to_string()
    } else {
        format!("{count} rows")
    }
}

/// The error for an `UPDATE` of `dataset`, keyed on `primary_key`, that would
/// give `stored` rows the key of a row it does not update, and `among` rows the
/// key of another updated row. Shared by every table that checks new keys, so a
/// partitioned table refuses with the same words as an unpartitioned one.
#[must_use]
pub fn key_collision_message(
    dataset: &str,
    primary_key: &[String],
    stored: u64,
    among: u64,
) -> String {
    let key = quoted_key(primary_key);
    if stored > 0 {
        let verb = if stored == 1 { "matches" } else { "match" };
        format!(
            "Failed to update dataset '{dataset}': the new {key} of {} {verb} a key already stored, so nothing was changed.",
            row_count(stored)
        )
    } else {
        format!(
            "Failed to update dataset '{dataset}': {} would get the same new {key}, so nothing was changed.",
            row_count(among)
        )
    }
}

/// The error for an `UPDATE` of `dataset` that would give `null` rows a NULL key.
#[must_use]
pub fn null_key_message(dataset: &str, primary_key: &[String], null: u64) -> String {
    let verb = if null == 1 { "is" } else { "are" };
    format!(
        "Failed to update dataset '{dataset}': the new {} of {} {verb} NULL, and a primary key cannot be NULL, so nothing was changed.",
        quoted_key(primary_key),
        row_count(null)
    )
}
#[cfg(test)]
mod tests {
    use super::{key_collision_message, null_key_message, update_memory_refusal_message};

    #[test]
    fn the_message_names_the_dataset_the_key_and_the_rows() {
        let id = ["id".to_string()];
        assert_eq!(
            key_collision_message("events", &id, 1, 0),
            "Failed to update dataset 'events': the new 'id' of 1 row matches a key already stored, so nothing was changed."
        );
        assert_eq!(
            key_collision_message("events", &id, 3, 2),
            "Failed to update dataset 'events': the new 'id' of 3 rows match a key already stored, so nothing was changed."
        );
        assert_eq!(
            key_collision_message("events", &["region".to_string(), "id".to_string()], 0, 2),
            "Failed to update dataset 'events': 2 rows would get the same new '(region, id)', so nothing was changed."
        );
        assert_eq!(
            null_key_message("events", &id, 1),
            "Failed to update dataset 'events': the new 'id' of 1 row is NULL, and a primary key cannot be NULL, so nothing was changed."
        );
    }

    #[test]
    fn the_memory_refusal_names_the_dataset_the_sizes_and_the_fix() {
        assert_eq!(
            update_memory_refusal_message(Some("big"), 96 << 20, 0, Some(64 << 20)),
            "Failed to update dataset 'big': Out of query memory. The rows it rewrites need at least 96.00 MiB, more than the entire 64.00 MiB query memory pool, so they were not written. \
             Update fewer rows per statement by narrowing the WHERE clause, or raise runtime.query.memory_limit above 96.00 MiB. For details, visit: https://spiceai.org/docs/reference/memory"
        );
        assert_eq!(
            update_memory_refusal_message(Some("big"), 40 << 20, 48 << 20, Some(64 << 20)),
            "Failed to update dataset 'big': Out of query memory. The rows it rewrites need at least 40.00 MiB, which does not fit the 64.00 MiB query memory pool alongside the 48.00 MiB other queries are holding right now (16.00 MiB free), so they were not written. \
             Retry when the runtime is less busy, update fewer rows per statement by narrowing the WHERE clause, or raise runtime.query.memory_limit. For details, visit: https://spiceai.org/docs/reference/memory"
        );
        assert_eq!(
            update_memory_refusal_message(None, 2 << 20, 1 << 20, None),
            "Failed to update a dataset: Out of query memory. The rows it rewrites need at least 2.00 MiB, and the query memory pool refused them with 1.00 MiB held by other queries running now, so they were not written. \
             Retry when the runtime is less busy, update fewer rows per statement by narrowing the WHERE clause, or raise runtime.query.memory_limit. For details, visit: https://spiceai.org/docs/reference/memory"
        );
    }
}
