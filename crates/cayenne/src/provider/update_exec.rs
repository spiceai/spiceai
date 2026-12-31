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

//! Autocommit `UPDATE` that rematerializes inside `write_lock`.
//!
//! Shared [`data_components::update::UpdateExec`] freezes the source scan at
//! `TableProvider::update` and only takes `write_lock` for the later delete and
//! insert. Two plans built against the same version then execute as: the first
//! writes a new version; the second materializes zero rows (live tombstones hide
//! the captured version, the replacement is not in the frozen listing),
//! tombstones the live key, and inserts nothing.
//!
//! This plan keeps the logical read, rebuilds the physical scan after it holds
//! `write_lock`, and runs delete + insert before releasing it — the #13828
//! pattern applied to `UPDATE`.
//!
//! A partitioned sink calls [`PreparableUpdate::prepare`] on every partition
//! before executing any, so a primary-key collision in a later partition
//! refuses the statement with nothing written. `prepare` only validates.
//! `execute` always rematerializes under `write_lock` — writing prepare-time
//! rows would replay a stale capture (two same-key `value = value + 1` plans
//! that both prepared against V1 would both write V2). Snapshot id is not a
//! freshness signal here: an inline write does not rotate it.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, LazyLock};
use std::time::Duration;

use arrow::array::{ArrayRef, RecordBatch, UInt64Array};
use arrow::datatypes::{DataType, Field, Schema};
use async_trait::async_trait;
use data_components::update::{PreparableUpdate, UpdateValidator};
use datafusion::execution::SessionState;
use datafusion::physical_plan::execute_stream;
use datafusion_catalog::TableProvider;
use datafusion_common::DataFusionError;
use datafusion_datasource::memory::MemorySourceConfig;
use datafusion_execution::{SendableRecordBatchStream, TaskContext};
use datafusion_expr::dml::InsertOp;
use datafusion_expr::{Expr, LogicalPlan};
use datafusion_physical_expr::EquivalenceProperties;
use datafusion_physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion_physical_plan::stream::RecordBatchStreamAdapter;
use datafusion_physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, Partitioning, PlanProperties,
    execution_plan::{Boundedness, EmissionType},
};
use futures::TryStreamExt;

use super::table::CayenneTableProvider;
use super::write_lock_held;

/// Autocommit `UPDATE` for a Cayenne table. See the module docs.
pub(crate) struct CayenneUpdateExec {
    logical_plan: LogicalPlan,
    table: CayenneTableProvider,
    session_state: SessionState,
    filters: Vec<Expr>,
    validator: Option<Arc<dyn UpdateValidator>>,
    /// The table upserts on its primary key and the statement assigns no key
    /// or partition column: the insert leg alone supersedes every matched row
    /// in one commit, so the separate delete leg is skipped.
    upsert_only: bool,
    properties: Arc<PlanProperties>,
}

impl CayenneUpdateExec {
    pub(crate) fn new(
        logical_plan: LogicalPlan,
        table: CayenneTableProvider,
        session_state: SessionState,
        filters: Vec<Expr>,
        validator: Option<Arc<dyn UpdateValidator>>,
        upsert_only: bool,
    ) -> Self {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "count",
            DataType::UInt64,
            false,
        )]));
        let properties = Arc::new(PlanProperties::new(
            EquivalenceProperties::new(schema),
            Partitioning::UnknownPartitioning(1),
            EmissionType::Incremental,
            Boundedness::Bounded,
        ));
        Self {
            logical_plan,
            table,
            session_state,
            filters,
            validator,
            upsert_only,
            properties,
        }
    }
}

#[async_trait]
impl PreparableUpdate for CayenneUpdateExec {
    async fn prepare(&self, context: Arc<TaskContext>) -> Result<(), DataFusionError> {
        // Validate only. The next execution rematerializes under `write_lock`
        // so a partitioned prepare-then-apply does not write a stale capture.
        let rows = materialize_from_logical(
            &self.logical_plan,
            &self.session_state,
            &self.table,
            self.validator.as_deref(),
            context,
        )
        .await?;
        // A row whose partition key cannot be computed refuses the statement
        // here, before any table it updates is written.
        self.table
            .check_partition_key_computes(&rows)
            .await
            .map_err(DataFusionError::from)?;
        Ok(())
    }
}

impl std::fmt::Debug for CayenneUpdateExec {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CayenneUpdateExec").finish_non_exhaustive()
    }
}

impl DisplayAs for CayenneUpdateExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "CayenneUpdateExec")
    }
}

impl ExecutionPlan for CayenneUpdateExec {
    fn name(&self) -> &'static str {
        "CayenneUpdateExec"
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
            "CayenneUpdateExec does not take plan children; it rebuilds its scan at execution"
                .to_string(),
        ))
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream, DataFusionError> {
        if partition != 0 {
            return Err(DataFusionError::Execution(format!(
                "CayenneUpdateExec only supports partition 0, got {partition}"
            )));
        }

        let logical_plan = self.logical_plan.clone();
        let table = self.table.clone_for_write();
        let session_state = self.session_state.clone();
        let filters = self.filters.clone();
        let validator = self.validator.clone();
        let upsert_only = self.upsert_only;
        let schema = Arc::new(Schema::new(vec![Field::new(
            "count",
            DataType::UInt64,
            false,
        )]));

        let update = async move {
            let held = table.held_rows();
            let _update = if let Some(held) = held {
                Some(held.rows().update_guard().await)
            } else {
                None
            };
            let deadline = tokio::time::Instant::now() + super::table::HELD_ROWS_COMMIT_WAIT;
            let timeout_error = || {
                DataFusionError::Execution(format!(
                    "Failed to update dataset '{}' (cayenne): earlier OpenTelemetry exports did not finish and commit within {} seconds, so no row was updated. Retry the statement; if it fails again, inspect the dataset's commit errors in the log",
                    table.table_name(),
                    super::table::HELD_ROWS_COMMIT_WAIT.as_secs()
                ))
            };
            // A WAL append takes one permit through its acknowledgement. All
            // permits stop new acknowledgements while the rows already held
            // finish committing, so the source scan and delete share a
            // committed starting point under the table's write lock.
            let _acknowledgements = if let Some(held) = held {
                let permits = held.rows().acknowledgement_permits();
                Some(
                    tokio::time::timeout_at(deadline, permits.acquire_many_owned(u32::MAX))
                        .await
                        .map_err(|_| timeout_error())?
                        .map_err(|error| {
                            DataFusionError::Execution(format!(
                                "Failed to update dataset '{}' (cayenne): its acknowledgement gate closed: {error}",
                                table.table_name()
                            ))
                        })?,
                )
            } else {
                None
            };
            hold_update_for_test("after_gate").await;
            table
                .commit_held_rows_first_before(deadline, timeout_error())
                .await?;
            // Wait for earlier unpublished appends before the update takes its
            // write lock. The atomic update must not absorb an inline append
            // whose own acknowledgement is still waiting for a catalog commit.
            let write_guard = Arc::new(
                if table.key_tombstones_wait_for_staged_appends() || table.held_rows().is_some() {
                    table
                        .lock_write_after_staged_appends("the delete or update")
                        .await
                        .map_err(DataFusionError::from)?
                } else {
                    table.write_lock_arc().lock_owned().await
                },
            );
            table
                .ensure_publication_outcome_known()
                .map_err(DataFusionError::from)?;
            // Its delete and insert halves are one write: the insert half is
            // part of it, so a take-over waits for both (`super::hand_over`).
            let permit = table.admit_write().map_err(DataFusionError::from)?;
            permit
                .within(async {
                    #[cfg(test)]
                    table.run_test_admitted_write_hook().await;
                    write_lock_held::scope(
                        write_guard,
                        apply_update(
                            logical_plan,
                            table.clone_for_write(),
                            session_state,
                            filters,
                            validator,
                            upsert_only,
                            context,
                        ),
                    )
                    .await
                })
                .await
        };
        let stream = futures::stream::once(async move {
            // A deferred scope's owner commits and publishes its writes. Keep
            // the UPDATE inside that scope if its caller goes away.
            if crate::catalog::commits_deferred() {
                update.await
            } else {
                super::finish_when_dropped::run(update).await
            }
        });

        Ok(Box::pin(RecordBatchStreamAdapter::new(schema, stream)))
    }
}

async fn apply_update(
    logical_plan: LogicalPlan,
    table: CayenneTableProvider,
    session_state: SessionState,
    filters: Vec<Expr>,
    validator: Option<Arc<dyn UpdateValidator>>,
    upsert_only: bool,
    context: Arc<TaskContext>,
) -> Result<RecordBatch, DataFusionError> {
    // Always rematerialize under the already-held `write_lock`. Prepare-time
    // rows are a stale capture: an inline write does not rotate `snapshot_id`,
    // so a "rematerialize if the snapshot changed" check would miss it.
    let rows = materialize_from_logical(
        &logical_plan,
        &session_state,
        &table,
        validator.as_deref(),
        Arc::clone(&context),
    )
    .await?;
    // The affected-row count is the rows the predicate matched — the rows this
    // statement rewrites. The delete leg's count is not that number: it counts
    // what the deletion sink newly tombstoned, which misses a key an earlier
    // UPDATE already re-inserted.
    let matched: u64 = rows.iter().map(|b| b.num_rows() as u64).sum();
    // A replacement row whose partition key cannot be computed is refused
    // before the rows it replaces are deleted: the insert leg would refuse it
    // only after the delete leg had committed, and the statement would have
    // removed rows without storing their replacements.
    table
        .check_partition_key_computes(&rows)
        .await
        .map_err(DataFusionError::from)?;
    let provider: Arc<dyn TableProvider> = Arc::new(table.clone_for_write());
    let target_schema = provider.schema();

    // The acknowledged ingest log may be reclaimed after its rows commit. A
    // keyless UPDATE must therefore commit both halves in one record: a crash
    // after a separately committed delete could permanently erase those rows.
    // An upsert-only UPDATE already replaces each key in one insert commit.
    let atomic_update = table.held_rows().is_some() && !upsert_only;
    if atomic_update {
        // The in-memory CDC tier cannot be rolled back by a catalog record.
        // Make its earlier rows durable before entering the atomic scope.
        table.checkpoint_mem_tier_for_delete().await?;
    }
    let write = async {
        if !upsert_only {
            let delete_plan = provider.delete_from(&session_state, filters).await?;
            let delete_stream = execute_stream(delete_plan, Arc::clone(&context))?;
            let _delete_batches: Vec<RecordBatch> = delete_stream.try_collect().await?;
            hold_update_for_test("after_delete").await;
        }

        if !rows.is_empty() {
            let input_exec =
                MemorySourceConfig::try_new_exec(&[rows], Arc::clone(&target_schema), None)?;
            if atomic_update {
                // The CDC writer carries the task-local same-record scope into
                // staged appends; the generic insert sink can spawn its publish
                // outside that scope and commit the insert independently.
                let input_stream = execute_stream(input_exec, Arc::clone(&context))?;
                table
                    .write_cdc_append_stream(input_stream, &context)
                    .await
                    .map_err(DataFusionError::from)?
                    .finish()
                    .await
                    .map_err(DataFusionError::from)?;
            } else {
                let insert_plan = provider
                    .insert_into(&session_state, input_exec, InsertOp::Append)
                    .await?;
                let insert_stream = execute_stream(insert_plan, Arc::clone(&context))?;
                let _insert_batches: Vec<RecordBatch> = insert_stream.try_collect().await?;
            }
        }
        Ok::<(), DataFusionError>(())
    };
    if atomic_update {
        if crate::catalog::exclusive_write_scope().is_some() {
            write.await?;
        } else if crate::catalog::commits_deferred() {
            return Err(DataFusionError::Execution(format!(
                "Failed to update dataset '{}' (cayenne): its acknowledged rows require one atomic commit, but the caller owns a deferred commit without an atomic publication scope",
                table.table_name()
            )));
        } else {
            let (result, after_commit) =
                crate::catalog::with_exclusive_same_record_commits(write).await;
            if let Err(error) = result {
                after_commit
                    .discard_pending_for(table.catalog().as_ref(), table.table_id())
                    .await
                    .map_err(|discard| {
                        DataFusionError::Execution(format!(
                            "Failed to update dataset '{}' (cayenne): the replacement failed ({error}), and its buffered delete could not be discarded: {discard}",
                            table.table_name()
                        ))
                    })?;
                return Err(error);
            }
            if let Err(error) = after_commit
                .commit_pending_for(table.catalog().as_ref(), table.table_id())
                .await
            {
                after_commit
                    .discard_pending_for(table.catalog().as_ref(), table.table_id())
                    .await
                    .map_err(|discard| {
                        DataFusionError::Execution(format!(
                            "Failed to update dataset '{}' (cayenne): its atomic commit failed ({error}), and its buffered changes could not be discarded: {discard}",
                            table.table_name()
                        ))
                    })?;
                return Err(DataFusionError::External(Box::new(error)));
            }
            after_commit.run().await;
        }
    } else {
        write.await?;
    }

    RecordBatch::try_from_iter_with_nullable(vec![(
        "count",
        Arc::new(UInt64Array::from(vec![matched])) as ArrayRef,
        false,
    )])
    .map_err(|e| DataFusionError::ArrowError(Box::new(e), None))
}

/// The bounded pause used by end-to-end UPDATE recovery scenarios. Read once so
/// changing the process environment cannot alter a running table's behavior.
static TEST_UPDATE_PAUSE: LazyLock<Option<(String, Duration)>> = LazyLock::new(|| {
    if std::env::var("SPICE_TEST_CAYENNE_UPDATE_HOOK").as_deref() != Ok("enabled") {
        return None;
    }
    let value = std::env::var("SPICE_TEST_CAYENNE_UPDATE_PAUSE").ok()?;
    let (point, millis) = value.split_once(':')?;
    if !matches!(point, "after_gate" | "after_delete") {
        return None;
    }
    let millis = millis.parse::<u64>().ok()?;
    if millis > 30_000 {
        return None;
    }
    Some((point.to_string(), Duration::from_millis(millis)))
});
static TEST_UPDATE_PAUSED: AtomicBool = AtomicBool::new(false);

/// Pause one `UPDATE` phase when an engine scenario requests it.
async fn hold_update_for_test(point: &str) {
    let Some((at, duration)) = TEST_UPDATE_PAUSE.as_ref() else {
        return;
    };
    if at != point {
        return;
    }
    if TEST_UPDATE_PAUSED.swap(true, Ordering::AcqRel) {
        return;
    }
    tracing::warn!(
        "Holding UPDATE at {point} for {}ms for a test (SPICE_TEST_CAYENNE_UPDATE_PAUSE)",
        duration.as_millis()
    );
    tokio::time::sleep(*duration).await;
}

async fn materialize_from_logical(
    logical_plan: &LogicalPlan,
    session_state: &SessionState,
    table: &CayenneTableProvider,
    validator: Option<&dyn UpdateValidator>,
    context: Arc<TaskContext>,
) -> Result<Vec<RecordBatch>, DataFusionError> {
    let source_plan = session_state.create_physical_plan(logical_plan).await?;
    let source_plan: Arc<dyn ExecutionPlan> = if source_plan
        .properties()
        .output_partitioning()
        .partition_count()
        > 1
    {
        Arc::new(CoalescePartitionsExec::new(source_plan))
    } else {
        source_plan
    };
    let provider: Arc<dyn TableProvider> = Arc::new(table.clone_for_write());
    materialize(&source_plan, &provider, validator, context).await
}

async fn materialize(
    source_plan: &Arc<dyn ExecutionPlan>,
    table_provider: &Arc<dyn TableProvider>,
    validator: Option<&dyn UpdateValidator>,
    context: Arc<TaskContext>,
) -> Result<Vec<RecordBatch>, DataFusionError> {
    let source_stream = execute_stream(Arc::clone(source_plan), Arc::clone(&context))?;
    let updated_batches: Vec<RecordBatch> = source_stream.try_collect().await?;
    let target_schema = table_provider.schema();
    let rows = updated_batches
        .into_iter()
        .map(|batch| arrow_tools::record_batch::try_cast_to(batch, Arc::clone(&target_schema)))
        .collect::<Result<Vec<_>, _>>()
        .map_err(DataFusionError::from)?;
    if let Some(validator) = validator {
        validator.validate(&rows, context).await?;
    }
    Ok(rows)
}
