/*
Copyright 2026 The Spice.ai OSS Authors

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

//! Synchronizes attached external/derived [`spice_table::Index`]es (such as
//! Tantivy [`FullTextDatabaseIndex`]) after direct SQL DML (`INSERT`, `UPDATE`,
//! `DELETE`, `TRUNCATE`) commits to an accelerated table.
//!
//! [`DirectWriteIndexSyncExec`] owns the exclusive accelerator write lock
//! across pre-write key resolution, the authoritative base-table write, and
//! post-write index synchronization inside one cancellation-safe spawned task.
//! Result batches are buffered and yielded only after index synchronization
//! succeeds; if the caller drops the stream mid-flight, the spawned task keeps
//! holding the write lock until both base write and index cleanup/commit finish
//! so no competing write or refresh can overlap.

use std::collections::HashSet;
use std::fmt;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};

use arrow::array::RecordBatch;
use arrow::compute::concat_batches;
use arrow_schema::SchemaRef;
use data_accelerator_api::pk_write_guard::rewrite_internal_data_table_error;
use datafusion::catalog::{Session, TableProvider};
use datafusion::common::tree_node::TreeNode;
use datafusion::common::{Constraint, Result as DataFusionResult, TableReference};
use datafusion::error::DataFusionError;
use datafusion::execution::{SessionState, TaskContext};
use datafusion::logical_expr::{Volatility, dml::InsertOp};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, Distribution, ExecutionPlan, Partitioning, PlanProperties,
    SendableRecordBatchStream, execute_stream,
};
use datafusion::prelude::{Expr, SessionContext};
use futures::{StreamExt, TryStreamExt};
use parking_lot::Mutex;
use runtime_acceleration::write_lock::AcceleratorWriteLock;
use runtime_datafusion::extension::request_context::resolve_request_context;
use spice_table::{Index, WriteWindow, build_key_match_predicate, resolve_keys_matching_predicate};
use util::session_state::{SupersededReason, SupersededRows};

use crate::accelerated::sink::{finalize_indexes, prepare_indexes, rollback_indexes};

const DIRECT_WRITE_SINK_NAME: &str = "DirectWriteIndexSync";

/// Upper bound on Arrow array bytes retained in memory while streaming an `INSERT`.
/// If a single statement exceeds this budget, retained batches are immediately
/// dropped and post-write synchronization falls back to a streaming replay from
/// the accelerator.
const MAX_CAPTURED_INSERT_BYTES: usize = 32 * 1024 * 1024;

struct CapturedInsertState {
    batches: Vec<RecordBatch>,
    bytes: usize,
    overflowed: bool,
}

/// Bounded buffer of projected `INSERT` input batches captured during execution.
pub(crate) struct CapturedInsertBatches {
    max_bytes: usize,
    state: Mutex<CapturedInsertState>,
}

impl CapturedInsertBatches {
    pub(crate) fn new() -> Self {
        Self::with_max_bytes(MAX_CAPTURED_INSERT_BYTES)
    }

    fn with_max_bytes(max_bytes: usize) -> Self {
        Self {
            max_bytes,
            state: Mutex::new(CapturedInsertState {
                batches: Vec::new(),
                bytes: 0,
                overflowed: false,
            }),
        }
    }

    fn push(&self, batch: RecordBatch) {
        if batch.num_rows() == 0 {
            return;
        }
        let mut state = self.state.lock();
        if state.overflowed {
            return;
        }
        let batch_bytes = batch.get_array_memory_size();
        if state.bytes.saturating_add(batch_bytes) > self.max_bytes {
            state.batches.clear();
            state.batches.shrink_to_fit();
            state.bytes = 0;
            state.overflowed = true;
            return;
        }
        state.bytes += batch_bytes;
        state.batches.push(batch);
    }

    fn take(&self) -> (Vec<RecordBatch>, bool) {
        let mut state = self.state.lock();
        let batches = std::mem::take(&mut state.batches);
        let overflowed = state.overflowed;
        state.bytes = 0;
        state.overflowed = false;
        (batches, overflowed)
    }

    fn clear(&self) {
        let mut state = self.state.lock();
        state.batches.clear();
        state.batches.shrink_to_fit();
        state.bytes = 0;
        state.overflowed = false;
    }
}

/// Captures a lightweight, memory-bounded projection of batches flowing into an `INSERT`
/// plan so [`DirectWriteIndexSyncExec`] can update attached indexes once the write
/// commits.
pub(crate) struct CaptureInputBatchesExec {
    input: Arc<dyn ExecutionPlan>,
    captured: Arc<CapturedInsertBatches>,
    projected_indices: Option<Vec<usize>>,
    plan_properties: Arc<PlanProperties>,
}

impl CaptureInputBatchesExec {
    pub(crate) fn new(
        input: Arc<dyn ExecutionPlan>,
        captured: Arc<CapturedInsertBatches>,
        indexes: &[Arc<dyn Index + Send + Sync>],
    ) -> Self {
        let schema = input.schema();
        let mut required: Vec<String> = Vec::new();
        let mut seen = HashSet::new();
        for index in indexes {
            for col in index.required_columns() {
                if seen.insert(col.clone()) {
                    required.push(col);
                }
            }
        }

        let projected_indices = if required.is_empty() {
            None
        } else {
            required
                .iter()
                .map(|name| schema.index_of(name).ok())
                .collect::<Option<Vec<usize>>>()
        };

        let plan_properties = Arc::new(input.properties().as_ref().clone());
        Self {
            input,
            captured,
            projected_indices,
            plan_properties,
        }
    }
}

impl fmt::Debug for CaptureInputBatchesExec {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CaptureInputBatchesExec")
            .field("projected_indices", &self.projected_indices)
            .finish_non_exhaustive()
    }
}

impl DisplayAs for CaptureInputBatchesExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "CaptureInputBatchesExec")
    }
}

impl ExecutionPlan for CaptureInputBatchesExec {
    fn name(&self) -> &'static str {
        "CaptureInputBatchesExec"
    }

    fn schema(&self) -> SchemaRef {
        self.input.schema()
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.plan_properties
    }

    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(
            &Arc<dyn datafusion::physical_plan::PhysicalExpr>,
        )
            -> DataFusionResult<datafusion::common::tree_node::TreeNodeRecursion>,
    ) -> DataFusionResult<datafusion::common::tree_node::TreeNodeRecursion> {
        Ok(datafusion::common::tree_node::TreeNodeRecursion::Continue)
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.input]
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> DataFusionResult<Arc<dyn ExecutionPlan>> {
        let [input] = <[Arc<dyn ExecutionPlan>; 1]>::try_from(children).map_err(|children| {
            DataFusionError::Internal(format!(
                "CaptureInputBatchesExec wraps exactly one input plan, got {}",
                children.len()
            ))
        })?;
        let plan_properties = Arc::new(input.properties().as_ref().clone());
        Ok(Arc::new(Self {
            input,
            captured: Arc::clone(&self.captured),
            projected_indices: self.projected_indices.clone(),
            plan_properties,
        }))
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> DataFusionResult<SendableRecordBatchStream> {
        let schema = self.schema();
        let input_stream = self.input.execute(partition, context)?;
        let captured = Arc::clone(&self.captured);
        let projected_indices = self.projected_indices.clone();

        let stream = input_stream.map(move |batch_res| {
            if let Ok(ref batch) = batch_res
                && batch.num_rows() > 0
            {
                let to_store = match projected_indices.as_ref() {
                    Some(indices) => batch.project(indices).unwrap_or_else(|_| batch.clone()),
                    None => batch.clone(),
                };
                captured.push(to_store);
            }
            batch_res
        });

        Ok(Box::pin(RecordBatchStreamAdapter::new(schema, stream)))
    }
}

/// The direct SQL DML operation whose committed effect [`DirectWriteIndexSyncExec`]
/// mirrors into attached indexes.
#[derive(Clone)]
pub(crate) enum DirectWriteIndexOp {
    Insert {
        op: InsertOp,
        captured: Arc<CapturedInsertBatches>,
        superseded: Option<Arc<SupersededRows>>,
    },
    Delete {
        filters: Vec<Expr>,
    },
    Update {
        assignments: Vec<(String, Expr)>,
        filters: Vec<Expr>,
    },
    Truncate,
}

impl DirectWriteIndexOp {
    fn clear_captured(&self) {
        if let Self::Insert { captured, .. } = self {
            captured.clear();
        }
    }
}

impl fmt::Debug for DirectWriteIndexOp {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Insert { op, .. } => f.debug_struct("Insert").field("op", op).finish(),
            Self::Delete { filters } => f
                .debug_struct("Delete")
                .field("filters_len", &filters.len())
                .finish(),
            Self::Update {
                assignments,
                filters,
            } => f
                .debug_struct("Update")
                .field("assignments_len", &assignments.len())
                .field("filters_len", &filters.len())
                .finish(),
            Self::Truncate => write!(f, "Truncate"),
        }
    }
}

/// Captures a [`SessionState`] from `state` when available, falling back to a
/// default session state so pre/post-write key resolution can always run.
pub(crate) fn capture_session_state(state: &dyn Session) -> SessionState {
    if let Some(session_state) = state.as_any().downcast_ref::<SessionState>() {
        return session_state.clone();
    }
    SessionContext::new_with_config_rt(
        util::session_state::session_config(),
        Arc::clone(state.runtime_env()),
    )
    .state()
}

/// Wraps an accelerator write plan, holding the exclusive accelerator write
/// lock across pre-write resolution, base-table write, and post-write external
/// index synchronization inside a single cancellation-safe task.
pub(crate) struct DirectWriteIndexSyncExec {
    input: Arc<dyn ExecutionPlan>,
    accelerator: Arc<dyn TableProvider>,
    accelerator_write_mutex: Arc<AcceleratorWriteLock>,
    last_updated_at: Option<Arc<AtomicI64>>,
    superseded: Option<Arc<SupersededRows>>,
    needs_index_repair: Arc<AtomicBool>,
    indexes: Vec<Arc<dyn Index + Send + Sync>>,
    op: DirectWriteIndexOp,
    session_state: SessionState,
    dataset_name: TableReference,
    plan_properties: Arc<PlanProperties>,
}

impl DirectWriteIndexSyncExec {
    #[expect(clippy::too_many_arguments)]
    pub(crate) fn new(
        input: Arc<dyn ExecutionPlan>,
        accelerator: Arc<dyn TableProvider>,
        accelerator_write_mutex: Arc<AcceleratorWriteLock>,
        last_updated_at: Option<Arc<AtomicI64>>,
        superseded: Option<Arc<SupersededRows>>,
        needs_index_repair: Arc<AtomicBool>,
        indexes: Vec<Arc<dyn Index + Send + Sync>>,
        op: DirectWriteIndexOp,
        session_state: SessionState,
        dataset_name: TableReference,
    ) -> Self {
        let plan_properties = Arc::new(
            input
                .properties()
                .as_ref()
                .clone()
                .with_partitioning(Partitioning::UnknownPartitioning(1)),
        );
        Self {
            input,
            accelerator,
            accelerator_write_mutex,
            last_updated_at,
            superseded,
            needs_index_repair,
            indexes,
            op,
            session_state,
            dataset_name,
            plan_properties,
        }
    }
}

impl fmt::Debug for DirectWriteIndexSyncExec {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DirectWriteIndexSyncExec")
            .field("dataset", &self.dataset_name)
            .field("op", &self.op)
            .field("indexes_len", &self.indexes.len())
            .finish_non_exhaustive()
    }
}

impl DisplayAs for DirectWriteIndexSyncExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "DirectWriteIndexSyncExec: dataset={}", self.dataset_name)
    }
}

enum PreWriteState {
    None,
    DeleteKeys(Vec<(Arc<dyn Index + Send + Sync>, RecordBatch)>),
    ReplayAllIndexes,
    UpdatePlans(Vec<UpdateIndexPlan>),
}

enum UpdateIndexPlan {
    ReindexKeys {
        index: Arc<dyn Index + Send + Sync>,
        pk_cols: Vec<String>,
        keys: RecordBatch,
    },
    ReplayAll(Arc<dyn Index + Send + Sync>),
}

impl ExecutionPlan for DirectWriteIndexSyncExec {
    fn name(&self) -> &'static str {
        "DirectWriteIndexSyncExec"
    }

    fn schema(&self) -> SchemaRef {
        self.input.schema()
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.plan_properties
    }

    fn required_input_distribution(&self) -> Vec<Distribution> {
        vec![Distribution::SinglePartition]
    }

    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(
            &Arc<dyn datafusion::physical_plan::PhysicalExpr>,
        )
            -> DataFusionResult<datafusion::common::tree_node::TreeNodeRecursion>,
    ) -> DataFusionResult<datafusion::common::tree_node::TreeNodeRecursion> {
        Ok(datafusion::common::tree_node::TreeNodeRecursion::Continue)
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.input]
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> DataFusionResult<Arc<dyn ExecutionPlan>> {
        let [input] = <[Arc<dyn ExecutionPlan>; 1]>::try_from(children).map_err(|children| {
            DataFusionError::Internal(format!(
                "DirectWriteIndexSyncExec wraps exactly one write plan, got {}",
                children.len()
            ))
        })?;

        Ok(Arc::new(Self::new(
            input,
            Arc::clone(&self.accelerator),
            Arc::clone(&self.accelerator_write_mutex),
            self.last_updated_at.clone(),
            self.superseded.clone(),
            Arc::clone(&self.needs_index_repair),
            self.indexes.clone(),
            self.op.clone(),
            self.session_state.clone(),
            self.dataset_name.clone(),
        )))
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> DataFusionResult<SendableRecordBatchStream> {
        // Explicit transactions stage writes until COMMIT; updating external
        // indexes at statement EOF would publish uncommitted rows if the
        // transaction later aborts or conflicts. Refuse transactional DML on
        // tables with external indexes until commit-hook sync is supported.
        if resolve_request_context(&context, false)
            .is_some_and(|rc| data_accelerator_api::has_engine_transaction(&rc))
        {
            return Err(DataFusionError::Plan(format!(
                "Transactional DML on dataset '{}' is not supported while external search indexes are attached; run DML outside an explicit transaction.",
                self.dataset_name
            )));
        }

        let schema = self.schema();
        let input = Arc::clone(&self.input);
        let accelerator = Arc::clone(&self.accelerator);
        let accelerator_write_mutex = Arc::clone(&self.accelerator_write_mutex);
        let last_updated_at = self.last_updated_at.clone();
        let superseded = self.superseded.clone();
        let needs_index_repair = Arc::clone(&self.needs_index_repair);
        let indexes = self.indexes.clone();
        let op = self.op.clone();
        let session_state = self.session_state.clone();
        let dataset_name = self.dataset_name.clone();

        // Keep lock acquisition and pre-write resolution cancellable inside
        // the caller stream; once the base-table mutation starts, move the
        // write lock guard into a spawned task so cancellation cannot release
        // the lock before index synchronization/cleanup completes.
        let stream = futures::stream::once(async move {
            let guard = accelerator_write_mutex.lock_owned().await;
            tracing::debug!(
                "Holding the exclusive accelerator write lock for indexed direct write to dataset {dataset_name}"
            );

            let pre_state = match prepare_pre_write(
                &op,
                &accelerator,
                &indexes,
                &session_state,
                &dataset_name,
            )
            .await
            {
                Ok(state) => state,
                Err(e) => {
                    op.clear_captured();
                    return Err(e);
                }
            };

            let handle = tokio::spawn(async move {
                let _guard = guard;
                let mut input_stream = match input.execute(partition, context) {
                Ok(s) => s,
                Err(e) => {
                    op.clear_captured();
                    return Err(rewrite_internal_data_table_error(e, dataset_name.table()));
                }
            };

            let mut result_batches = Vec::new();
            while let Some(batch_res) = input_stream.next().await {
                match batch_res {
                    Ok(batch) => result_batches.push(batch),
                    Err(e) => {
                        // A multi-leg base write (e.g. DELETE + INSERT in UPDATE)
                        // may have partially committed before failing; mark the
                        // indexes dirty so the next write replays from live state.
                        needs_index_repair.store(true, Ordering::SeqCst);
                        op.clear_captured();
                        return Err(rewrite_internal_data_table_error(e, dataset_name.table()));
                    }
                }
            }

            let sync_res = if needs_index_repair.load(Ordering::SeqCst) {
                op.clear_captured();
                replay_all_indexes(&accelerator, &indexes, &session_state, &dataset_name, "DML")
                    .await
            } else {
                apply_post_write(
                    op,
                    pre_state,
                    &accelerator,
                    &indexes,
                    &session_state,
                    &dataset_name,
                )
                .await
            };
            if sync_res.is_err() {
                needs_index_repair.store(true, Ordering::SeqCst);
            } else {
                needs_index_repair.store(false, Ordering::SeqCst);
            }

            if let Some(last_updated_at) = last_updated_at.as_ref() {
                crate::accelerated::AcceleratedTable::set_timestamp_to_now(last_updated_at);
            }
            if let Some(superseded) = superseded.as_ref() {
                crate::accelerated::superseded::record(
                    &crate::accelerated::refresh_task::DatasetMetricLabels::new(&dataset_name),
                    superseded,
                );
            }

                sync_res?;
                Ok::<Vec<RecordBatch>, DataFusionError>(result_batches)
            });

            let batches = handle.await.map_err(|e| {
                DataFusionError::Execution(format!(
                    "Indexed direct write task failed: {e}"
                ))
            })??;
            Ok::<_, DataFusionError>(futures::stream::iter(batches.into_iter().map(Ok)))
        })
        .try_flatten();

        Ok(Box::pin(RecordBatchStreamAdapter::new(schema, stream)))
    }
}

fn table_pk_columns(accelerator: &Arc<dyn TableProvider>) -> Vec<String> {
    let schema = accelerator.schema();
    if let Some(constraints) = accelerator.constraints() {
        for constraint in constraints.iter() {
            if let Constraint::PrimaryKey(indices) = constraint {
                let cols: Vec<String> = indices
                    .iter()
                    .filter_map(|&idx| schema.fields().get(idx).map(|f| f.name().clone()))
                    .collect();
                if !cols.is_empty() {
                    return cols;
                }
            }
        }
    }
    Vec::new()
}

fn resolve_pk_columns(index: &dyn Index, accelerator: &Arc<dyn TableProvider>) -> Vec<String> {
    if let Some(pks) = index.primary_key_columns()
        && !pks.is_empty()
    {
        return pks;
    }
    table_pk_columns(accelerator)
}

fn filters_are_volatile(filters: &[Expr]) -> bool {
    filters.iter().any(|expr| {
        expr.exists(|node| {
            Ok(matches!(
                node,
                Expr::ScalarFunction(func) if func.func.signature().volatility == Volatility::Volatile
            ))
        })
        .unwrap_or(true)
    })
}

fn batch_has_null_keys(batch: &RecordBatch, pk_cols: &[String]) -> bool {
    pk_cols.iter().any(|col| {
        batch
            .column_by_name(col)
            .is_some_and(|arr| arr.null_count() > 0)
    })
}

async fn prepare_pre_write(
    op: &DirectWriteIndexOp,
    accelerator: &Arc<dyn TableProvider>,
    indexes: &[Arc<dyn Index + Send + Sync>],
    session_state: &SessionState,
    dataset_name: &TableReference,
) -> DataFusionResult<PreWriteState> {
    match op {
        DirectWriteIndexOp::Insert { .. } | DirectWriteIndexOp::Truncate => Ok(PreWriteState::None),
        DirectWriteIndexOp::Delete { filters } => {
            if filters.is_empty() {
                return Ok(PreWriteState::None);
            }
            if filters_are_volatile(filters) {
                return Ok(PreWriteState::ReplayAllIndexes);
            }
            let mut resolved = Vec::with_capacity(indexes.len());
            for index in indexes {
                let maybe_keys = index
                    .resolve_delete_keys(accelerator, session_state, filters.clone())
                    .await
                    .map_err(|e| {
                        DataFusionError::Execution(format!(
                            "Dataset {dataset_name}: index '{}' failed to resolve keys for DELETE before base write: {e}",
                            index.name()
                        ))
                    })?;
                if let Some(keys) = maybe_keys {
                    resolved.push((Arc::clone(index), keys));
                }
            }
            Ok(PreWriteState::DeleteKeys(resolved))
        }
        DirectWriteIndexOp::Update {
            assignments,
            filters,
        } => {
            let mut plans = Vec::with_capacity(indexes.len());
            for index in indexes {
                let required = index.required_columns();
                if !assignments
                    .iter()
                    .any(|(col, _)| required.iter().any(|req| req == col))
                {
                    continue;
                }

                let pk_cols = resolve_pk_columns(index.as_ref(), accelerator);
                if pk_cols.is_empty()
                    || filters_are_volatile(filters)
                    || assignments
                        .iter()
                        .any(|(col, _)| pk_cols.iter().any(|pk| pk == col))
                {
                    plans.push(UpdateIndexPlan::ReplayAll(Arc::clone(index)));
                    continue;
                }

                match resolve_keys_matching_predicate(
                    accelerator,
                    session_state,
                    filters.clone(),
                    &pk_cols,
                )
                .await
                {
                    Ok(keys) if keys.num_rows() == 0 => {}
                    Ok(keys) if batch_has_null_keys(&keys, &pk_cols) => {
                        plans.push(UpdateIndexPlan::ReplayAll(Arc::clone(index)));
                    }
                    Ok(keys) => {
                        plans.push(UpdateIndexPlan::ReindexKeys {
                            index: Arc::clone(index),
                            pk_cols,
                            keys,
                        });
                    }
                    Err(e) => {
                        tracing::warn!(
                            "Dataset {dataset_name}: index '{}' failed to resolve keys for UPDATE (falling back to full index replay): {e}",
                            index.name()
                        );
                        plans.push(UpdateIndexPlan::ReplayAll(Arc::clone(index)));
                    }
                }
            }
            Ok(PreWriteState::UpdatePlans(plans))
        }
    }
}

fn sync_error(
    dataset_name: &TableReference,
    index_name: &str,
    op_label: &str,
    err: &DataFusionError,
) -> DataFusionError {
    tracing::error!(
        "Dataset {dataset_name}: base table {op_label} committed, but failed to synchronize index '{index_name}': {err}"
    );
    DataFusionError::Execution(format!(
        "Dataset {dataset_name}: base table {op_label} committed, but failed to synchronize index '{index_name}': {err}"
    ))
}

async fn apply_post_write(
    op: DirectWriteIndexOp,
    pre_state: PreWriteState,
    accelerator: &Arc<dyn TableProvider>,
    indexes: &[Arc<dyn Index + Send + Sync>],
    session_state: &SessionState,
    dataset_name: &TableReference,
) -> DataFusionResult<()> {
    match op {
        DirectWriteIndexOp::Insert {
            op: insert_op,
            captured,
            superseded,
        } => {
            let (raw_batches, overflowed) = captured.take();
            let batches: Vec<RecordBatch> = raw_batches
                .into_iter()
                .filter(|b| b.num_rows() > 0)
                .collect();

            if overflowed || insert_op == InsertOp::Overwrite {
                let label = if insert_op == InsertOp::Overwrite {
                    "INSERT OVERWRITE"
                } else {
                    "INSERT"
                };
                for index in indexes {
                    replay_index_from_accelerator(accelerator, index, session_state)
                        .await
                        .map_err(|e| sync_error(dataset_name, index.name(), label, &e))?;
                }
                return Ok(());
            }

            if batches.is_empty() {
                return Ok(());
            }

            let table_pks = table_pk_columns(accelerator);
            let has_superseded = superseded
                .as_ref()
                .is_some_and(|s| SupersededReason::ALL.iter().any(|&r| s.get(r) > 0));

            for index in indexes {
                let index_pks = resolve_pk_columns(index.as_ref(), accelerator);
                // If the table has a primary key that differs from the index's
                // addressing key (e.g. table primary_key=id, FTS row_id=[slug]),
                // or if the table's constraints are unavailable (e.g. partitioned
                // tables) while rows were superseded by an upsert, an upsert on
                // the table key can replace a row whose old index key is not
                // present in the incoming batch. Replay from the committed
                // accelerator so superseded index entries are removed.
                let keys_differ = (!table_pks.is_empty() && index_pks != table_pks)
                    || (table_pks.is_empty() && has_superseded);
                if keys_differ {
                    replay_index_from_accelerator(accelerator, index, session_state)
                        .await
                        .map_err(|e| sync_error(dataset_name, index.name(), "INSERT", &e))?;
                    continue;
                }

                if !has_superseded {
                    index
                        .compute_index(batches.clone())
                        .await
                        .map_err(|e| sync_error(dataset_name, index.name(), "INSERT", &e))?;
                    continue;
                }

                if index_pks.is_empty() {
                    replay_index_from_accelerator(accelerator, index, session_state)
                        .await
                        .map_err(|e| sync_error(dataset_name, index.name(), "INSERT", &e))?;
                    continue;
                }

                let combined = concat_batches(&batches[0].schema(), &batches);
                match combined {
                    Ok(keys) if !batch_has_null_keys(&keys, &index_pks) => {
                        reindex_rows_by_keys(accelerator, index, &index_pks, &keys, session_state)
                            .await
                            .map_err(|e| sync_error(dataset_name, index.name(), "INSERT", &e))?;
                    }
                    _ => {
                        replay_index_from_accelerator(accelerator, index, session_state)
                            .await
                            .map_err(|e| sync_error(dataset_name, index.name(), "INSERT", &e))?;
                    }
                }
            }
            Ok(())
        }
        DirectWriteIndexOp::Delete { filters } => {
            if filters.is_empty() {
                for index in indexes {
                    index
                        .truncate()
                        .await
                        .map_err(|e| sync_error(dataset_name, index.name(), "DELETE", &e))?;
                }
            } else if matches!(pre_state, PreWriteState::ReplayAllIndexes) {
                replay_all_indexes(accelerator, indexes, session_state, dataset_name, "DELETE")
                    .await?;
            } else if let PreWriteState::DeleteKeys(resolved) = pre_state {
                for (index, keys) in resolved {
                    index
                        .delete_by_keys(keys)
                        .await
                        .map_err(|e| sync_error(dataset_name, index.name(), "DELETE", &e))?;
                }
            }
            Ok(())
        }
        DirectWriteIndexOp::Update { .. } => {
            if let PreWriteState::UpdatePlans(plans) = pre_state {
                for plan in plans {
                    match plan {
                        UpdateIndexPlan::ReindexKeys {
                            index,
                            pk_cols,
                            keys,
                        } => {
                            reindex_rows_by_keys(
                                accelerator,
                                &index,
                                &pk_cols,
                                &keys,
                                session_state,
                            )
                            .await
                            .map_err(|e| sync_error(dataset_name, index.name(), "UPDATE", &e))?;
                        }
                        UpdateIndexPlan::ReplayAll(index) => {
                            replay_index_from_accelerator(accelerator, &index, session_state)
                                .await
                                .map_err(|e| {
                                    sync_error(dataset_name, index.name(), "UPDATE", &e)
                                })?;
                        }
                    }
                }
            }
            Ok(())
        }
        DirectWriteIndexOp::Truncate => {
            for index in indexes {
                index
                    .truncate()
                    .await
                    .map_err(|e| sync_error(dataset_name, index.name(), "TRUNCATE", &e))?;
            }
            Ok(())
        }
    }
}

async fn reindex_rows_by_keys(
    accelerator: &Arc<dyn TableProvider>,
    index: &Arc<dyn Index + Send + Sync>,
    pk_cols: &[String],
    keys: &RecordBatch,
    session_state: &SessionState,
) -> DataFusionResult<()> {
    let Some(predicate) = build_key_match_predicate(keys, pk_cols)? else {
        return Ok(());
    };
    let updated = resolve_keys_matching_predicate(
        accelerator,
        session_state,
        vec![predicate],
        &index.required_columns(),
    )
    .await?;
    if updated.num_rows() > 0 {
        index.compute_index(vec![updated]).await?;
    }
    Ok(())
}

async fn replay_all_indexes(
    accelerator: &Arc<dyn TableProvider>,
    indexes: &[Arc<dyn Index + Send + Sync>],
    session_state: &SessionState,
    dataset_name: &TableReference,
    op_label: &str,
) -> DataFusionResult<()> {
    for index in indexes {
        replay_index_from_accelerator(accelerator, index, session_state)
            .await
            .map_err(|e| sync_error(dataset_name, index.name(), op_label, &e))?;
    }
    Ok(())
}

async fn replay_index_from_accelerator(
    accelerator: &Arc<dyn TableProvider>,
    index: &Arc<dyn Index + Send + Sync>,
    session_state: &SessionState,
) -> DataFusionResult<()> {
    let slice = std::slice::from_ref(index);
    prepare_indexes(
        DIRECT_WRITE_SINK_NAME,
        slice.iter(),
        WriteWindow::ReplaceAll,
    )
    .await?;

    let result: DataFusionResult<()> = async {
        let plan = accelerator.scan(session_state, None, &[], None).await?;
        let mut stream = execute_stream(plan, session_state.task_ctx())?;
        while let Some(batch) = stream.try_next().await? {
            if batch.num_rows() == 0 {
                continue;
            }
            index.compute_index(vec![batch]).await?;
        }
        Ok(())
    }
    .await;

    match result {
        Ok(()) => finalize_indexes(DIRECT_WRITE_SINK_NAME, slice.iter()).await,
        Err(e) => {
            rollback_indexes(DIRECT_WRITE_SINK_NAME, slice.iter()).await;
            Err(e)
        }
    }
}

#[cfg(test)]
mod tests {
    use std::any::Any;

    use arrow::array::{Int64Array, StringArray};
    use arrow::datatypes::{DataType, Field, Schema};
    use async_trait::async_trait;
    use datafusion::datasource::MemTable;
    use datafusion::physical_plan::{collect, empty::EmptyExec};
    use datafusion::prelude::{col, lit};

    use super::*;

    #[derive(Debug, Default)]
    struct TrackingIndex {
        pk: Vec<String>,
        search_col: String,
        indexed_rows: Mutex<Vec<(i64, String)>>,
        deleted_ids: Mutex<Vec<i64>>,
        truncated: AtomicBool,
        fail_on_compute: AtomicBool,
        replace_windows: Mutex<Vec<WriteWindow>>,
    }

    impl TrackingIndex {
        fn new() -> Arc<Self> {
            Arc::new(Self {
                pk: vec!["kb_id".to_string()],
                search_col: "answer".to_string(),
                ..Self::default()
            })
        }
    }

    #[async_trait]
    impl Index for TrackingIndex {
        async fn prepare_publish(
            &self,
        ) -> datafusion::error::Result<Option<Box<dyn spice_table::PreparedPublication>>> {
            Ok(None)
        }

        // `compute_index` records each row as soon as it is handed one.
        fn publication(&self, _window: WriteWindow) -> spice_table::IndexPublication {
            spice_table::IndexPublication::AsItWrites
        }

        fn name(&self) -> &'static str {
            "tracking"
        }

        fn required_columns(&self) -> Vec<String> {
            vec!["kb_id".to_string(), self.search_col.clone()]
        }

        fn primary_key_columns(&self) -> Option<Vec<String>> {
            Some(self.pk.clone())
        }

        fn requires_external_sync(&self) -> bool {
            true
        }

        async fn compute_index(
            &self,
            batches: Vec<RecordBatch>,
        ) -> DataFusionResult<Vec<RecordBatch>> {
            if self.fail_on_compute.load(Ordering::SeqCst) {
                return Err(DataFusionError::Execution(
                    "injected index failure".to_string(),
                ));
            }
            let mut rows = self.indexed_rows.lock();
            for batch in &batches {
                let ids = batch
                    .column_by_name("kb_id")
                    .and_then(|c| c.as_any().downcast_ref::<Int64Array>())
                    .expect("kb_id col");
                let answers = batch
                    .column_by_name(&self.search_col)
                    .and_then(|c| c.as_any().downcast_ref::<StringArray>())
                    .expect("answer col");
                for i in 0..batch.num_rows() {
                    rows.push((ids.value(i), answers.value(i).to_string()));
                }
            }
            Ok(batches)
        }

        async fn delete_by_keys(&self, keys: RecordBatch) -> DataFusionResult<()> {
            let ids = keys
                .column_by_name("kb_id")
                .and_then(|c| c.as_any().downcast_ref::<Int64Array>())
                .expect("kb_id col");
            let mut deleted = self.deleted_ids.lock();
            for i in 0..keys.num_rows() {
                deleted.push(ids.value(i));
            }
            Ok(())
        }

        async fn truncate(&self) -> DataFusionResult<()> {
            self.truncated.store(true, Ordering::SeqCst);
            Ok(())
        }

        async fn on_write_start(&self, window: WriteWindow) -> DataFusionResult<()> {
            self.replace_windows.lock().push(window);
            Ok(())
        }

        fn as_any(&self) -> &dyn Any {
            self
        }
    }

    fn make_batch(rows: &[(i64, &str, &str)]) -> RecordBatch {
        let schema = Arc::new(Schema::new(vec![
            Field::new("kb_id", DataType::Int64, false),
            Field::new("answer", DataType::Utf8, false),
            Field::new("topic", DataType::Utf8, false),
        ]));
        RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.0))),
                Arc::new(StringArray::from_iter_values(rows.iter().map(|r| r.1))),
                Arc::new(StringArray::from_iter_values(rows.iter().map(|r| r.2))),
            ],
        )
        .expect("valid batch")
    }

    fn make_exec(
        table: Arc<dyn TableProvider>,
        idx: &Arc<TrackingIndex>,
        op: DirectWriteIndexOp,
        ctx: &SessionContext,
    ) -> Arc<DirectWriteIndexSyncExec> {
        Arc::new(DirectWriteIndexSyncExec::new(
            Arc::new(EmptyExec::new(Arc::new(Schema::empty()))),
            table,
            Arc::new(AcceleratorWriteLock::new()),
            None,
            None,
            Arc::new(AtomicBool::new(false)),
            vec![Arc::clone(idx) as Arc<dyn Index + Send + Sync>],
            op,
            ctx.state(),
            TableReference::bare("kb"),
        ))
    }

    #[tokio::test]
    async fn delete_resolves_keys_before_write_and_deletes_after() {
        let batch = make_batch(&[
            (1, "reset password", "account"),
            (2, "search tips", "search"),
        ]);
        let table: Arc<dyn TableProvider> =
            Arc::new(MemTable::try_new(batch.schema(), vec![vec![batch]]).expect("memtable"));
        let idx = TrackingIndex::new();
        let ctx = SessionContext::new();
        let exec = make_exec(
            table,
            &idx,
            DirectWriteIndexOp::Delete {
                filters: vec![col("kb_id").eq(lit(1_i64))],
            },
            &ctx,
        );

        collect(exec, ctx.task_ctx()).await.expect("execute");
        assert_eq!(*idx.deleted_ids.lock(), vec![1]);
        assert!(!idx.truncated.load(Ordering::SeqCst));
    }

    #[tokio::test]
    async fn unfiltered_delete_truncates_index() {
        let batch = make_batch(&[(1, "reset password", "account")]);
        let table: Arc<dyn TableProvider> =
            Arc::new(MemTable::try_new(batch.schema(), vec![vec![batch]]).expect("memtable"));
        let idx = TrackingIndex::new();
        let ctx = SessionContext::new();
        let exec = make_exec(
            table,
            &idx,
            DirectWriteIndexOp::Delete { filters: vec![] },
            &ctx,
        );

        collect(exec, ctx.task_ctx()).await.expect("execute");
        assert!(idx.truncated.load(Ordering::SeqCst));
    }

    #[tokio::test]
    async fn update_unrelated_column_skips_index() {
        let batch = make_batch(&[(3, "duplicate charges", "billing")]);
        let table: Arc<dyn TableProvider> =
            Arc::new(MemTable::try_new(batch.schema(), vec![vec![batch]]).expect("memtable"));
        let idx = TrackingIndex::new();
        let ctx = SessionContext::new();
        let exec = make_exec(
            table,
            &idx,
            DirectWriteIndexOp::Update {
                assignments: vec![("topic".to_string(), lit("finance"))],
                filters: vec![col("kb_id").eq(lit(3_i64))],
            },
            &ctx,
        );

        collect(exec, ctx.task_ctx()).await.expect("execute");
        assert!(idx.indexed_rows.lock().is_empty());
        assert!(idx.replace_windows.lock().is_empty());
    }

    #[tokio::test]
    async fn truncate_calls_index_truncate() {
        let batch = make_batch(&[(1, "reset password", "account")]);
        let table: Arc<dyn TableProvider> =
            Arc::new(MemTable::try_new(batch.schema(), vec![vec![batch]]).expect("memtable"));
        let idx = TrackingIndex::new();
        let ctx = SessionContext::new();
        let exec = make_exec(table, &idx, DirectWriteIndexOp::Truncate, &ctx);

        collect(exec, ctx.task_ctx()).await.expect("execute");
        assert!(idx.truncated.load(Ordering::SeqCst));
    }

    #[tokio::test]
    async fn insert_overflow_falls_back_to_streaming_replay() {
        let batch = make_batch(&[(4, "rotate spicekey", "security")]);
        let table: Arc<dyn TableProvider> = Arc::new(
            MemTable::try_new(batch.schema(), vec![vec![batch.clone()]]).expect("memtable"),
        );
        let idx = TrackingIndex::new();
        let captured = Arc::new(CapturedInsertBatches::with_max_bytes(1));
        captured.push(batch);
        let ctx = SessionContext::new();
        let exec = make_exec(
            table,
            &idx,
            DirectWriteIndexOp::Insert {
                op: InsertOp::Append,
                captured,
                superseded: None,
            },
            &ctx,
        );

        collect(exec, ctx.task_ctx()).await.expect("execute");
        assert_eq!(*idx.replace_windows.lock(), vec![WriteWindow::ReplaceAll]);
        assert_eq!(
            *idx.indexed_rows.lock(),
            vec![(4, "rotate spicekey".to_string())]
        );
    }

    #[tokio::test]
    async fn failed_index_sync_returns_error_from_stream() {
        let batch = make_batch(&[(4, "rotate spicekey", "security")]);
        let table: Arc<dyn TableProvider> = Arc::new(
            MemTable::try_new(batch.schema(), vec![vec![batch.clone()]]).expect("memtable"),
        );
        let idx = TrackingIndex::new();
        idx.fail_on_compute.store(true, Ordering::SeqCst);
        let captured = Arc::new(CapturedInsertBatches::new());
        captured.push(batch);
        let ctx = SessionContext::new();
        let exec = make_exec(
            table,
            &idx,
            DirectWriteIndexOp::Insert {
                op: InsertOp::Append,
                captured,
                superseded: None,
            },
            &ctx,
        );

        let err = collect(exec, ctx.task_ctx())
            .await
            .expect_err("index sync failure must surface");
        assert!(
            err.to_string().contains("failed to synchronize index"),
            "unexpected error: {err}"
        );
    }
}
