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
use data_components::update::{
    PreparableUpdate, UpdateValidator, UpdatedRows, collect_updated_rows,
};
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
            .check_partition_key_computes(rows.batches())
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
        let held_change_location = table.data_in_object_native_location() && !upsert_only;
        let catalog = Arc::clone(table.catalog());
        let table_id = table.table_id().to_owned();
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
            // A key tombstone follows staged appends. Otherwise wait for
            // unpublished inline writes before reading rows to replace, so a
            // catalog entry cannot be deleted before its rows are visible.
            let write_guard = Arc::new(
                if table.key_tombstones_wait_for_staged_appends() {
                    table
                        .lock_write_after_staged_appends("the delete or update")
                        .await
                } else {
                    table.lock_write_after_inline_writes().await
                }
                .map_err(DataFusionError::from)?,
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
            // A deferred scope's owner commits its writes. Only a catalog
            // that can hold both legs in one change permits cancellation
            // before handover; a data path alone does not establish that.
            // Once handed over, the committed publish runs in its own task.
            if crate::catalog::commits_deferred()
                || (held_change_location
                    && catalog.table_change_revision(&table_id).await.is_some())
            {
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
    if table.held_rows().is_some() && !upsert_only && crate::catalog::commits_deferred() {
        return Err(DataFusionError::Execution(format!(
            "Failed to update dataset '{}' (cayenne): its acknowledged rows require one atomic commit, but the caller owns a deferred commit without an atomic publication scope",
            table.table_name()
        )));
    }
    // On an upsert-on-key table the insert leg alone supersedes each matched
    // row in one change. Otherwise the statement is a delete leg and an insert
    // leg, which must commit as one change and become visible together. A
    // catalog that commits every change as it is made (`None`) holds nothing
    // back, so there the legs commit one after the other.
    if !upsert_only {
        // Every attempt rematerializes from the table's state when it starts.
        // A refused attempt committed nothing, so running the statement again
        // applies it once.
        for attempt in 1..=HELD_UPDATE_ATTEMPTS {
            match apply_held_update(
                &logical_plan,
                &table,
                &session_state,
                filters.clone(),
                validator.as_deref(),
                Arc::clone(&context),
            )
            .await?
            {
                HeldAttempt::Committed(matched) => return affected_rows(matched),
                HeldAttempt::NotHeld => {
                    if table.held_rows().is_some() {
                        return Err(DataFusionError::Execution(format!(
                            "Failed to update dataset '{}' (cayenne): its acknowledged rows require one atomic commit, but the catalog cannot hold the replacement with the delete",
                            table.table_name()
                        )));
                    }
                    break;
                }
                HeldAttempt::Refused => {
                    // An attempt that kept an in-memory hold leaves the
                    // table's view unknown until it reloads: the statement
                    // stops there.
                    if attempt == HELD_UPDATE_ATTEMPTS
                        || table.ensure_publication_outcome_known().is_err()
                    {
                        return Err(DataFusionError::from(super::Error::WriteConflict {
                            table: table.table_name().to_string(),
                        }));
                    }
                }
            }
        }
    }
    let matched = apply_legs(
        &logical_plan,
        &table,
        &session_state,
        filters,
        validator.as_deref(),
        upsert_only,
        context,
    )
    .await?;
    affected_rows(matched)
}

/// What one attempt of a held UPDATE did.
enum HeldAttempt {
    /// The table's catalog commits every change as it is made, so nothing ran.
    NotHeld,
    /// Something else changed the table while the legs ran; nothing committed.
    Refused,
    /// The change committed and its rows are visible; the rows matched.
    Committed(u64),
}

/// How many times a held UPDATE runs before it reports a write conflict:
/// maintenance that does not wait for the write lock (a compaction of a
/// key-delete table, a change stream's in-memory checkpoint) can commit while
/// an attempt runs.
const HELD_UPDATE_ATTEMPTS: usize = 3;

/// Run the UPDATE's legs as one held change and commit it.
async fn apply_held_update(
    logical_plan: &LogicalPlan,
    table: &CayenneTableProvider,
    session_state: &SessionState,
    filters: Vec<Expr>,
    validator: Option<&dyn UpdateValidator>,
    context: Arc<TaskContext>,
) -> Result<HeldAttempt, DataFusionError> {
    // Outside the object-native location the insert leg renames its files into
    // the snapshot's directory, where a listing finds them before the held
    // change commits, so there the legs commit one after the other.
    if !table.data_in_object_native_location() {
        return Ok(HeldAttempt::NotHeld);
    }
    let catalog = Arc::clone(table.catalog());
    // Rows a change stream holds in memory are made durable in a record of
    // their own first, which a checkpoint inside the held change cannot do.
    // Change-stream writes take the write lock this UPDATE holds, so no rows
    // arrive in memory between this checkpoint and the commit.
    if table.mem_tier_holds_rows() {
        table.checkpoint_mem_tier_for_delete().await?;
    }
    let Some(base) = catalog.table_change_revision(table.table_id()).await else {
        return Ok(HeldAttempt::NotHeld);
    };

    // This statement's turn to publish, taken before its legs take theirs:
    // every earlier write publishes first, and the legs publish once it ends.
    let turn = table.take_publish_turn();
    // Every change the legs make is held back from the dataset's log and
    // handed over below as one change, so no flush of another write can
    // commit one leg without the other, and an UPDATE that fails or is
    // dropped before then leaves nothing in the log. The legs leave what
    // makes their rows visible for after that commit.
    // This statement takes the scan fences before it hands the change over and
    // runs the legs' publishes under them, so the delete leg may take a file
    // it empties out of the snapshot in the held record rather than write a
    // deletion vector that hides every row of it.
    let (matched, after_commit, held) = crate::catalog::with_one_change_commits(async {
        if let Some(held) = crate::catalog::held_changes() {
            held.publish_under_owner_fences();
        }
        apply_legs(
            logical_plan,
            table,
            session_state,
            filters,
            validator,
            false,
            context,
        )
        .await
    })
    .await;
    let matched = matched?;
    #[cfg(test)]
    run_test_before_held_commit(table).await;
    turn.wait().await;
    // A scan waits from here until the change has committed and both legs are
    // visible, so it sees the table before the UPDATE or after it.
    // `after_commit` is bound after `fences` in this pattern, so it drops
    // first: if this statement ends before its publishes run (an error, or a
    // cancel), the steps it never ran are abandoned, and a change that reached
    // the log marks the table's outcome unknown, before the fences let a scan
    // list the snapshot.
    let (fences, after_commit) = (table.lock_delete_publish().await, after_commit);
    #[cfg(test)]
    attach_test_fence_release(table, &fences);
    // The publisher outlives a cancelled caller. Admit it while this UPDATE is
    // still admitted, before the held change can commit, so a replacement
    // provider waits for publication even if the caller disconnects.
    let publisher_permit = table.admit_write().map_err(DataFusionError::from)?;
    let committed = after_commit
        .commit_held(catalog.as_ref(), table.table_id(), base, &held)
        .await
        .map_err(|source| DataFusionError::External(Box::new(source)))?;
    if !committed {
        // Something else changed the table while the legs ran (maintenance
        // that does not wait for the write lock). The held change was built
        // on the state before it, so it is dropped, unapplied, before the
        // statement's turn ends. It never reached the log, so dropping
        // `after_commit` marks no unknown outcome, and the fences may go first.
        drop(fences);
        drop(held);
        drop(after_commit);
        drop(turn);
        return Ok(HeldAttempt::Refused);
    }
    drop(turn);
    // The change has committed, so its publishes run to the end in their own
    // task even if this UPDATE is cancelled: dropped, they would leave the
    // committed rows hidden from readers.
    let publish = CommittedPublish {
        table: table.clone_for_write(),
        fences,
        permit: publisher_permit,
        done: false,
    };
    let publishing = tokio::spawn(async move {
        let mut publish = publish;
        publish
            .permit
            .within(async {
                hold_update_for_test("after_commit").await;
                #[cfg(test)]
                run_test_after_held_commit(&publish.table).await;
                publish
                    .table
                    .run_under_publish_fences(&publish.fences, after_commit.run())
                    .await;
                #[cfg(test)]
                if PANIC_AFTER_HELD_PUBLISH
                    .lock()
                    .remove(publish.table.table_name())
                {
                    panic!("a panic a test injected after a held UPDATE published");
                }
            })
            .await;
        publish.done = true;
    });
    #[cfg(test)]
    if ABORT_HELD_PUBLISH_UNRUN.lock().remove(table.table_name()) {
        publishing.abort();
    }
    if let Err(source) = publishing.await {
        return Err(super::Error::UpdateCommittedUnpublished {
            table: table.table_name().to_string(),
            source,
        }
        .into());
    }
    // The replacements went in without a key lookup, and the cached keys were
    // cleared. Rebuilt now, under this UPDATE's write lock, as an insert leg's
    // key lookup rebuilds them, a transaction that began before this UPDATE
    // keeps its per-key conflict check. Left cleared on a failure, every such
    // transaction conflicts instead.
    if let Err(error) = table.warm_pk_index_under_write_lock().await {
        tracing::debug!(
            table = table.table_name(),
            %error,
            "Rebuilding the cached keys after a held UPDATE failed"
        );
    }
    Ok(HeldAttempt::Committed(matched))
}

/// A held UPDATE's committed change still to publish, with the scan fences
/// its publishes run under. Dropped before they finish (a panic, or its task
/// dropped unrun at shutdown), it marks the table's outcome unknown before
/// the fences, which drop after it, let a scan list the snapshot.
struct CommittedPublish {
    table: CayenneTableProvider,
    fences: super::table::DeletePublishFences,
    permit: super::hand_over::WritePermit,
    done: bool,
}

impl Drop for CommittedPublish {
    fn drop(&mut self) {
        if !self.done {
            self.table.mark_publication_outcome_unknown();
        }
    }
}

/// The UPDATE's result: the number of rows its predicate matched.
fn affected_rows(matched: u64) -> Result<RecordBatch, DataFusionError> {
    RecordBatch::try_from_iter_with_nullable(vec![(
        "count",
        Arc::new(UInt64Array::from(vec![matched])) as ArrayRef,
        false,
    )])
    .map_err(|e| DataFusionError::ArrowError(Box::new(e), None))
}

/// Run the UPDATE's delete leg (unless `upsert_only`) and its insert leg, and
/// return the number of rows the predicate matched.
async fn apply_legs(
    logical_plan: &LogicalPlan,
    table: &CayenneTableProvider,
    session_state: &SessionState,
    filters: Vec<Expr>,
    validator: Option<&dyn UpdateValidator>,
    upsert_only: bool,
    context: Arc<TaskContext>,
) -> Result<u64, DataFusionError> {
    // Always rematerialize under the already-held `write_lock`. Prepare-time
    // rows are a stale capture: an inline write does not rotate `snapshot_id`,
    // so a "rematerialize if the snapshot changed" check would miss it.
    let rows = materialize_from_logical(
        logical_plan,
        session_state,
        table,
        validator,
        Arc::clone(&context),
    )
    .await?;
    // The affected-row count is the rows the predicate matched — the rows this
    // statement rewrites. The delete leg's count is not that number: it counts
    // what the deletion sink newly tombstoned, which misses a key an earlier
    // UPDATE already re-inserted.
    let matched = rows.num_rows();
    // A replacement row whose partition key cannot be computed is refused
    // before the rows it replaces are deleted.
    table
        .check_partition_key_computes(rows.batches())
        .await
        .map_err(DataFusionError::from)?;
    // The rows stay charged to the query memory pool until they are written
    // (see the delete leg for the one exception).
    let (rows, reservation) = rows.into_parts();
    let provider: Arc<dyn TableProvider> = Arc::new(table.clone_for_write());
    let target_schema = provider.schema();

    if !upsert_only {
        let delete_plan = provider.delete_from(session_state, filters).await?;
        let delete_stream = execute_stream(delete_plan, Arc::clone(&context))?;
        let _delete_batches: Vec<RecordBatch> = delete_stream.try_collect().await?;
        // The delete leg has committed, so a refused insert would leave the
        // matched rows deleted without their replacements. Release the charge
        // rather than let it crowd out a charge the insert leg makes for itself.
        reservation.free();
        hold_update_for_test("after_delete").await;
    }

    if !rows.is_empty() {
        // Inside the one change, the replacements are appended without a key
        // lookup, which would still find the rows the delete leg removes.
        let held = !upsert_only && crate::catalog::held_changes().is_some();
        let replacement_writer = held;
        #[cfg(test)]
        let (replacement_writer, rows) = test_replacement_fault(table, replacement_writer, rows);
        let insert_provider: Arc<dyn TableProvider> = if replacement_writer {
            Arc::new(table.for_update_replacements())
        } else {
            Arc::clone(&provider)
        };
        let input_exec =
            MemorySourceConfig::try_new_exec(&[rows], Arc::clone(&target_schema), None)?;
        let insert_plan = insert_provider
            .insert_into(session_state, input_exec, InsertOp::Append)
            .await?;
        let insert_stream = execute_stream(insert_plan, context)?;
        let insert_batches: Vec<RecordBatch> = insert_stream.try_collect().await?;
        if held {
            // Every matched row is written back: a replacement dropped on the
            // way (as a duplicate of the row it replaces) would lose the row.
            // Checked only inside the one change, where failing drops the
            // change and nothing commits; elsewhere the insert has committed
            // by now, and an error would invite a retry that applies the
            // UPDATE twice.
            let written = written_rows(table.table_name(), &insert_batches)?;
            if written != matched {
                return Err(DataFusionError::Execution(format!(
                    "Failed to update dataset '{}': the UPDATE matched {matched} rows but wrote {written} of them back. Report this at https://github.com/spiceai/spiceai/issues",
                    table.table_name()
                )));
            }
            // The cached keys were not told of the replacements; the next
            // write rebuilds them from the table.
            table.clear_cached_pk_keyset();
        }
    }
    drop(reservation);
    Ok(matched)
}

/// Tables whose next held UPDATE's publishing task panics once its publishes
/// have run.
#[cfg(test)]
pub(crate) static PANIC_AFTER_HELD_PUBLISH: std::sync::LazyLock<
    parking_lot::Mutex<std::collections::HashSet<String>>,
> = std::sync::LazyLock::new(Default::default);

/// Tables whose next held UPDATE's publishing task is aborted as soon as it
/// is spawned: on a current-thread runtime, before it first runs.
#[cfg(test)]
pub(crate) static ABORT_HELD_PUBLISH_UNRUN: std::sync::LazyLock<
    parking_lot::Mutex<std::collections::HashSet<String>>,
> = std::sync::LazyLock::new(Default::default);

/// A fault a test injects into an UPDATE's replacement rows, by table name.
#[cfg(test)]
#[derive(Clone, Copy, Debug)]
pub(crate) enum ReplacementFault {
    /// Write them through the table's own writer, whose key check drops a
    /// replacement whose key the table still holds.
    OwnWriter,
    /// Leave the last replacement row out.
    DropLast,
}

/// Work a test runs in an attempt of a held UPDATE of the named table after
/// its legs ran and before it commits, one item per attempt, oldest first.
#[cfg(test)]
pub(crate) static BEFORE_HELD_COMMIT: std::sync::LazyLock<
    parking_lot::Mutex<
        std::collections::HashMap<String, Vec<futures::future::BoxFuture<'static, ()>>>,
    >,
> = std::sync::LazyLock::new(Default::default);

#[cfg(test)]
async fn run_test_before_held_commit(table: &CayenneTableProvider) {
    let work = {
        let mut pending = BEFORE_HELD_COMMIT.lock();
        pending
            .get_mut(table.table_name())
            .filter(|work| !work.is_empty())
            .map(|work| work.remove(0))
    };
    if let Some(work) = work {
        work.await;
    }
}

/// Work a test runs after the held change commits and before its publisher
/// applies either leg to the live table.
#[cfg(test)]
pub(crate) static AFTER_HELD_COMMIT: std::sync::LazyLock<
    parking_lot::Mutex<std::collections::HashMap<String, futures::future::BoxFuture<'static, ()>>>,
> = std::sync::LazyLock::new(Default::default);

#[cfg(test)]
async fn run_test_after_held_commit(table: &CayenneTableProvider) {
    let work = AFTER_HELD_COMMIT.lock().remove(table.table_name());
    if let Some(work) = work {
        work.await;
    }
}

/// Work a test runs right after a held UPDATE of the named table releases
/// its scan fences, for the next attempt that takes them.
#[cfg(test)]
pub(crate) static ON_HELD_FENCES_RELEASE: std::sync::LazyLock<
    parking_lot::Mutex<std::collections::HashMap<String, FenceReleaseWork>>,
> = std::sync::LazyLock::new(Default::default);

#[cfg(test)]
pub(crate) type FenceReleaseWork = Box<dyn FnOnce() + Send>;

#[cfg(test)]
fn attach_test_fence_release(
    table: &CayenneTableProvider,
    fences: &super::table::DeletePublishFences,
) {
    if let Some(work) = ON_HELD_FENCES_RELEASE.lock().remove(table.table_name()) {
        fences.on_release(work);
    }
}

#[cfg(test)]
pub(crate) static REPLACEMENT_FAULTS: std::sync::LazyLock<
    parking_lot::Mutex<std::collections::HashMap<String, ReplacementFault>>,
> = std::sync::LazyLock::new(Default::default);

#[cfg(test)]
fn test_replacement_fault(
    table: &CayenneTableProvider,
    replacement_writer: bool,
    mut rows: Vec<RecordBatch>,
) -> (bool, Vec<RecordBatch>) {
    match REPLACEMENT_FAULTS.lock().get(table.table_name()) {
        Some(ReplacementFault::OwnWriter) => (false, rows),
        Some(ReplacementFault::DropLast) => {
            if let Some(last) = rows.pop()
                && last.num_rows() > 1
            {
                rows.push(last.slice(0, last.num_rows() - 1));
            }
            (replacement_writer, rows)
        }
        None => (replacement_writer, rows),
    }
}

/// The rows an insert reports it wrote: one `UInt64` count column, which every
/// insert sink returns. Any other shape is an error, never read as 0 rows.
fn written_rows(table_name: &str, batches: &[RecordBatch]) -> Result<u64, DataFusionError> {
    let mut written: u64 = 0;
    for batch in batches {
        let counts = (batch.num_columns() == 1)
            .then(|| batch.column(0).as_any().downcast_ref::<UInt64Array>())
            .flatten()
            .filter(|counts| arrow::array::Array::null_count(*counts) == 0);
        let Some(counts) = counts else {
            tracing::debug!(
                "The insert of an UPDATE of dataset '{table_name}' reported its row count in columns {:?}",
                batch.schema().fields()
            );
            return Err(DataFusionError::Execution(unreported_rows_message(
                table_name,
            )));
        };
        written = counts
            .values()
            .iter()
            .fold(written, |sum, count| sum.saturating_add(*count));
    }
    Ok(written)
}

/// The first volatile function `filters` call, by name: one whose value
/// changes on each call, such as `random()`. Subqueries in `filters` are
/// searched too.
pub(crate) fn first_volatile_function(filters: &[Expr]) -> Option<String> {
    filters.iter().find_map(first_volatile_in_expr)
}

fn first_volatile_in_expr(expr: &Expr) -> Option<String> {
    use datafusion_common::tree_node::{TreeNode, TreeNodeRecursion};
    use datafusion_expr::expr::{Exists, InSubquery, SetComparison};
    let mut found = None;
    // The closure never fails.
    let _ = expr.apply(|expr| {
        found = if expr.is_volatile_node() {
            Some(volatile_function_name(expr))
        } else if let Expr::Exists(Exists { subquery, .. })
        | Expr::InSubquery(InSubquery { subquery, .. })
        | Expr::SetComparison(SetComparison { subquery, .. })
        | Expr::ScalarSubquery(subquery) = expr
        {
            first_volatile_in_plan(&subquery.subquery)
        } else {
            None
        };
        Ok(if found.is_some() {
            TreeNodeRecursion::Stop
        } else {
            TreeNodeRecursion::Continue
        })
    });
    found
}

fn first_volatile_in_plan(plan: &LogicalPlan) -> Option<String> {
    use datafusion_common::tree_node::{TreeNode, TreeNodeRecursion};
    let mut found = None;
    // The closures never fail.
    let _ = plan.apply(|node| {
        let _ = node.apply_expressions(|expr| {
            found = first_volatile_in_expr(expr);
            Ok(if found.is_some() {
                TreeNodeRecursion::Stop
            } else {
                TreeNodeRecursion::Continue
            })
        });
        Ok(if found.is_some() {
            TreeNodeRecursion::Stop
        } else {
            TreeNodeRecursion::Continue
        })
    });
    found
}

/// The name of the function `expr`, a volatile node, calls.
fn volatile_function_name(expr: &Expr) -> String {
    match expr {
        Expr::ScalarFunction(function) => function.func.name().to_string(),
        Expr::AggregateFunction(function) => function.func.name().to_string(),
        Expr::WindowFunction(function) => function.fun.name().to_string(),
        Expr::HigherOrderFunction(function) => function.name().to_string(),
        other => other.schema_name().to_string(),
    }
}

/// What an UPDATE whose WHERE clause calls `function`, a volatile function,
/// is refused with.
pub(crate) fn volatile_where_message(table_name: &str, function: &str) -> String {
    format!(
        "Failed to update dataset '{table_name}': its WHERE clause calls {function}(), which returns a different value on each call, so the rows to update can't be chosen once. Nothing was changed. Use a condition that doesn't call a volatile function."
    )
}

fn unreported_rows_message(table_name: &str) -> String {
    format!(
        "Failed to update dataset '{table_name}': the write did not report how many rows it wrote. Report this at https://github.com/spiceai/spiceai/issues"
    )
}

/// The bounded pause used by end-to-end UPDATE recovery scenarios. Read once so
/// changing the process environment cannot alter a running table's behavior.
static TEST_UPDATE_PAUSE: LazyLock<Option<(String, Duration)>> = LazyLock::new(|| {
    if std::env::var("SPICE_TEST_CAYENNE_UPDATE_HOOK").as_deref() != Ok("enabled") {
        return None;
    }
    let value = std::env::var("SPICE_TEST_CAYENNE_UPDATE_PAUSE").ok()?;
    let (point, millis) = value.split_once(':')?;
    if !matches!(
        point,
        "after_gate"
            | "before_delete_commit"
            | "after_delete"
            | "before_inline_commit"
            | "after_commit"
    ) {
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
pub(crate) async fn hold_update_for_test(point: &str) {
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
) -> Result<UpdatedRows, DataFusionError> {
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
    // Every row the statement rewrites is held until the write, so each batch
    // is charged to the query memory pool before it is kept: the scan frees its
    // own charge for a batch once it hands it on.
    let source_stream = execute_stream(source_plan, Arc::clone(&context))?;
    let rows = collect_updated_rows(
        source_stream,
        &provider.schema(),
        Some(table.dataset_name()),
        &context,
    )
    .await?;
    if let Some(validator) = validator {
        validator.validate(rows.batches(), context).await?;
    }
    Ok(rows)
}

#[cfg(test)]
mod written_rows_tests {
    use super::*;

    fn batch(column: ArrayRef) -> RecordBatch {
        RecordBatch::try_from_iter([("count", column)]).expect("a count batch")
    }

    const UNREPORTED: &str = "Failed to update dataset 't': the write did not report how many rows it wrote. Report this at https://github.com/spiceai/spiceai/issues";

    #[test]
    fn a_volatile_where_clause_is_named_by_its_first_volatile_function() {
        use datafusion_expr::{col, lit};
        let random = || datafusion::functions::math::expr_fn::random();
        let filters = vec![
            col("id").gt(lit(5_i64)),
            col("v").lt(lit(3_i64)).and(random().lt(lit(0.5))),
        ];
        assert_eq!(first_volatile_function(&filters).as_deref(), Some("random"));
        // `now()` is the same value throughout a statement.
        let stable = vec![col("ts").lt(datafusion::functions::datetime::expr_fn::now())];
        assert_eq!(first_volatile_function(&stable), None);
        assert_eq!(first_volatile_function(&[]), None);
        assert_eq!(
            volatile_where_message("t", "random"),
            "Failed to update dataset 't': its WHERE clause calls random(), which returns a different value on each call, so the rows to update can't be chosen once. Nothing was changed. Use a condition that doesn't call a volatile function."
        );
    }

    #[test]
    fn a_volatile_function_in_a_subquery_or_a_higher_order_call_is_named() {
        use datafusion_expr::{LogicalPlanBuilder, Subquery, col, lit};
        let random = datafusion::functions::math::expr_fn::random();
        let plan = LogicalPlanBuilder::empty(true)
            .project(vec![random.alias("r")])
            .expect("project random()")
            .build()
            .expect("build the subquery");
        let subquery = Subquery {
            subquery: Arc::new(plan),
            outer_ref_columns: vec![],
            spans: datafusion_common::Spans::default(),
        };
        for filter in [
            col("id").lt(Expr::ScalarSubquery(subquery.clone())),
            datafusion_expr::in_subquery(col("id"), Arc::clone(&subquery.subquery)),
            datafusion_expr::not_in_subquery(col("id"), Arc::clone(&subquery.subquery)),
            datafusion_expr::exists(Arc::clone(&subquery.subquery)),
        ] {
            assert_eq!(
                first_volatile_function(std::slice::from_ref(&filter)).as_deref(),
                Some("random"),
                "{filter}"
            );
        }

        let pick = |volatility| {
            Expr::HigherOrderFunction(datafusion_expr::expr::HigherOrderFunction::new(
                Arc::new(datafusion_expr::HigherOrderUDF::new_from_impl(Pick {
                    signature: datafusion_expr::HigherOrderSignature::any(1, volatility),
                })),
                vec![col("id")],
            ))
        };
        assert_eq!(
            first_volatile_function(&[pick(datafusion_expr::Volatility::Volatile).eq(lit(true))])
                .as_deref(),
            Some("pick")
        );
        assert_eq!(
            first_volatile_function(&[pick(datafusion_expr::Volatility::Immutable).eq(lit(true))]),
            None
        );
    }

    /// A higher-order function of the given volatility; only its name and
    /// signature are read.
    #[derive(Debug, PartialEq, Eq, Hash)]
    struct Pick {
        signature: datafusion_expr::HigherOrderSignature,
    }

    impl datafusion_expr::HigherOrderUDFImpl for Pick {
        fn name(&self) -> &'static str {
            "pick"
        }

        fn signature(&self) -> &datafusion_expr::HigherOrderSignature {
            &self.signature
        }

        fn lambda_parameters(
            &self,
            _step: usize,
            _fields: &[datafusion_expr::ValueOrLambda<
                arrow::datatypes::FieldRef,
                Option<arrow::datatypes::FieldRef>,
            >],
        ) -> datafusion_common::Result<datafusion_expr::LambdaParametersProgress> {
            datafusion_common::not_impl_err!("pick is never planned")
        }

        fn return_field_from_args(
            &self,
            _args: datafusion_expr::HigherOrderReturnFieldArgs,
        ) -> datafusion_common::Result<arrow::datatypes::FieldRef> {
            datafusion_common::not_impl_err!("pick is never planned")
        }

        fn invoke_with_args(
            &self,
            _args: datafusion_expr::HigherOrderFunctionArgs,
        ) -> datafusion_common::Result<datafusion_expr::ColumnarValue> {
            datafusion_common::not_impl_err!("pick is never evaluated")
        }
    }

    #[test]
    fn counts_sum_across_batches() {
        let batches = [
            batch(Arc::new(UInt64Array::from(vec![3_u64, 4]))),
            batch(Arc::new(UInt64Array::from(vec![5_u64]))),
        ];
        assert_eq!(written_rows("t", &batches).expect("a UInt64 count"), 12);
        assert_eq!(written_rows("t", &[]).expect("no batches"), 0);
    }

    #[test]
    fn a_count_of_another_shape_is_an_error_not_zero() {
        let shapes = [
            (
                "an Int64 count",
                batch(Arc::new(arrow::array::Int64Array::from(vec![10_i64]))),
            ),
            (
                "a null count",
                batch(Arc::new(UInt64Array::from(vec![Some(10_u64), None]))),
            ),
            (
                "two columns",
                RecordBatch::try_from_iter([
                    (
                        "count",
                        Arc::new(UInt64Array::from(vec![10_u64])) as ArrayRef,
                    ),
                    (
                        "other",
                        Arc::new(UInt64Array::from(vec![1_u64])) as ArrayRef,
                    ),
                ])
                .expect("a two-column batch"),
            ),
        ];
        for (shape, batch) in shapes {
            let error = written_rows("t", &[batch]).expect_err(shape);
            assert_eq!(
                error.strip_backtrace(),
                format!("Execution error: {UNREPORTED}"),
                "{shape}"
            );
        }
    }
}
