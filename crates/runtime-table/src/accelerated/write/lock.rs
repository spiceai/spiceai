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

//! Serializes a direct user write against the accelerator write lock.
//!
//! Acceleration snapshot creation holds `accelerator_write_mutex` across the
//! checkpoint and the copy that follows it, so that what it captures is a row
//! set some single point in time produced. Refresh, CDC and the cache writer
//! take the same lock, so their writes wait for it. A direct `INSERT` /
//! `UPDATE` / `DELETE` did not.
//!
//! Taking the lock where the plan is *built* would not have closed that: a
//! `TableProvider`'s write methods return an `ExecutionPlan`, and the rows do
//! not move until `DataFusion` executes it, which is after those methods have
//! returned and any guard they held has been dropped. So the guard has to be
//! acquired inside `execute` and held for as long as the write's output stream
//! lives — which is what this plan does, and all it does.
//!
//! It also owns *when the table's freshness marker moves*. `last_updated_at`
//! used to be stamped where the plan was built, which was close enough to the
//! write while nothing made the two far apart. Holding the lock does make them
//! far apart, and the marker is what `SnapshotsCreationPolicy::OnChange` compares
//! against the last snapshot's own `snapshot_last_updated_at_ms` to decide
//! whether anything changed. A write that stamped at plan time and then waited
//! would hand its timestamp to the snapshot running ahead of it — which would
//! record it, having not written those rows — and the next on-change snapshot
//! would then read an unchanged marker and skip, leaving the acknowledged write
//! out of every snapshot until some later mutation moved the marker again. So
//! the stamp happens here, once the write's stream has ended without an error
//! and while the guard is still held.
//!
//! Two things about the scope of that hold, both deliberate and neither
//! obvious from the outside:
//!
//! - This wraps the *whole* write plan, so for `INSERT INTO <accelerated>
//!   SELECT … FROM <source>` the input scan runs inside the guarded window and
//!   a slow source stalls refresh, CDC and snapshot creation for the length of
//!   the read, not just the commit. There is no narrower placement: the sink
//!   streams rows to the accelerator as they arrive, so no point exists where
//!   the scan is finished and the write has yet to start.
//! - The unit is one `ExecutionPlan`, not one statement. A statement that
//!   composes two write plans — a `MERGE` that runs a delete and then an
//!   insert — acquires and releases once per plan, leaving a window between
//!   them. Anything composing writes that way has to decide whether it needs
//!   the guard across the pair.
//!
//! It also owns the write window of the dataset's search indexes for a write
//! that reaches the accelerator without passing through the source or a
//! refresh (`write_mode` resolving to accelerator-only, as for a `sink`). Those
//! rows are indexed on their way into the accelerator, so the window opens here,
//! under the guard and before the write's input runs, and closes here once the
//! write's stream has ended: committed when the accelerator has committed the
//! rows, discarded when the write failed or was abandoned. Opening it anywhere
//! the guard is not held would let two writes share one index's window, and
//! the second's start would discard what the first had staged.
//!
//! Lock ordering: this is taken *before* any lock the wrapped write takes
//! (a partitioned Cayenne dual write takes that table's write coordinator
//! inside its own write), which is the order snapshot creation and refresh
//! already use — `accelerator_write_mutex` first, then whatever the accelerator
//! needs underneath.

use std::fmt;
use std::sync::Arc;
use std::sync::atomic::AtomicI64;

use datafusion::common::TableReference;

use arrow_schema::SchemaRef;
use data_accelerator_api::pk_write_guard::rewrite_internal_data_table_error;
use datafusion::common::Result as DataFusionResult;
use datafusion::error::DataFusionError;
use datafusion::execution::TaskContext;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, Distribution, ExecutionPlan, Partitioning, PlanProperties,
    SendableRecordBatchStream,
};
use futures::{StreamExt, TryStreamExt};
use spice_table::{Index, WriteWindow};
use tokio::sync::{Mutex, OwnedMutexGuard};
use util::session_state::SupersededRows;

use crate::accelerated::sink::{finalize_indexes, prepare_indexes, rollback_indexes};

/// Names this write in the index lifecycle's diagnostics.
const SINK_NAME: &str = "DirectWrite";

/// The search indexes a direct write feeds as its rows flow to the accelerator,
/// and the kind of write it is.
#[derive(Debug)]
pub(crate) struct IndexedWrite {
    indexes: Vec<Arc<dyn Index + Send + Sync>>,
    window: WriteWindow,
}

impl IndexedWrite {
    pub(crate) fn new(indexes: Vec<Arc<dyn Index + Send + Sync>>, window: WriteWindow) -> Self {
        Self { indexes, window }
    }
}

/// What a write that completed without an error records.
struct Finished {
    last_updated_at: Option<Arc<AtomicI64>>,
    superseded: Option<Arc<SupersededRows>>,
    dataset_name: TableReference,
}

impl Finished {
    fn record(&self) {
        if let Some(last_updated_at) = self.last_updated_at.as_ref() {
            crate::accelerated::AcceleratedTable::set_timestamp_to_now(last_updated_at);
        }
        if let Some(superseded) = self.superseded.as_ref() {
            crate::accelerated::superseded::record(
                &crate::accelerated::refresh_task::DatasetMetricLabels::new(&self.dataset_name),
                superseded,
            );
        }
    }
}

/// Wraps a write plan so the accelerator write lock is held for the whole of
/// the write, rather than only while the plan was being built.
pub(crate) struct AcceleratorWriteLockExec {
    input: Arc<dyn ExecutionPlan>,
    accelerator_write_mutex: Arc<Mutex<()>>,
    /// Stamped when the write ends without an error, before the guard drops.
    /// `None` for write-back, whose sinks mark the table themselves once the
    /// accelerator accepts the write — stamping here too would move the marker
    /// for a write its own validation went on to refuse.
    last_updated_at: Option<Arc<AtomicI64>>,
    /// The rows the write did not keep, recorded once it completes.
    superseded: Option<Arc<SupersededRows>>,
    /// The indexes whose write window this write opens and closes, when its rows
    /// are indexed on their way into the accelerator.
    indexed: Option<Arc<IndexedWrite>>,
    dataset_name: TableReference,
    plan_properties: Arc<PlanProperties>,
}

impl AcceleratorWriteLockExec {
    /// A write sink emits one partition — a single row-count batch — so the
    /// guard is taken once per execution rather than once per partition. The
    /// declared distribution keeps that true for the input as well, so a plan
    /// that fanned out could not leave part of its write outside the lock.
    pub(crate) fn new(
        input: Arc<dyn ExecutionPlan>,
        accelerator_write_mutex: Arc<Mutex<()>>,
        last_updated_at: Option<Arc<AtomicI64>>,
        superseded: Option<Arc<SupersededRows>>,
        indexed: Option<Arc<IndexedWrite>>,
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
            accelerator_write_mutex,
            last_updated_at,
            superseded,
            indexed,
            dataset_name,
            plan_properties,
        }
    }
}

impl fmt::Debug for AcceleratorWriteLockExec {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "AcceleratorWriteLockExec(dataset={})", self.dataset_name)
    }
}

impl DisplayAs for AcceleratorWriteLockExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "AcceleratorWriteLockExec: dataset={}", self.dataset_name)
    }
}

impl ExecutionPlan for AcceleratorWriteLockExec {
    fn name(&self) -> &'static str {
        "AcceleratorWriteLockExec"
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
        ) -> datafusion::error::Result<
            datafusion::common::tree_node::TreeNodeRecursion,
        >,
    ) -> datafusion::error::Result<datafusion::common::tree_node::TreeNodeRecursion> {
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
                "AcceleratorWriteLockExec wraps exactly one write plan, got {}",
                children.len()
            ))
        })?;

        Ok(Arc::new(Self::new(
            input,
            Arc::clone(&self.accelerator_write_mutex),
            self.last_updated_at.clone(),
            self.superseded.clone(),
            self.indexed.clone(),
            self.dataset_name.clone(),
        )))
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> DataFusionResult<SendableRecordBatchStream> {
        let schema = self.schema();
        let input = Arc::clone(&self.input);
        let accelerator_write_mutex = Arc::clone(&self.accelerator_write_mutex);
        let last_updated_at = self.last_updated_at.clone();
        let superseded = self.superseded.clone();
        let indexed = self.indexed.clone();
        let dataset_name = self.dataset_name.clone();

        // The guard is threaded through the stream's own state, so it is
        // released exactly when the write's output stream is dropped —
        // including on an error or an early abort, which is when leaving it
        // held would wedge every later refresh and snapshot of this table.
        let stream = futures::stream::once(async move {
            let guard = accelerator_write_mutex.lock_owned().await;
            tracing::debug!(
                "Holding the accelerator write lock for a direct write to dataset {dataset_name}"
            );
            // Open the indexes' window before the input runs: the input indexes
            // the rows as they flow to the accelerator.
            if let Some(indexed) = &indexed {
                prepare_indexes(SINK_NAME, indexed.indexes.iter(), indexed.window).await?;
            }
            let mut state = WriteState {
                input_stream: None,
                window: indexed,
                guard: Some(guard),
                finished: Finished {
                    last_updated_at,
                    superseded,
                    dataset_name,
                },
                last_batch: None,
                failed: false,
                done: false,
            };
            match input.execute(partition, context) {
                Ok(input_stream) => state.input_stream = Some(input_stream),
                Err(error) => {
                    state.discard_window().await;
                    return Err(error);
                }
            }

            Ok::<_, DataFusionError>(futures::stream::unfold(state, WriteState::next))
        })
        .try_flatten();

        Ok(Box::pin(RecordBatchStreamAdapter::new(schema, stream)))
    }
}

/// The state of a guarded write's output stream.
///
/// Each batch the input yields is held back until the next one arrives, so the
/// last — a write sink's row count, which it yields once the accelerator has
/// committed — is handed on only after the write has been recorded and its
/// index window committed. A caller that stops reading at the row count has
/// therefore never left the window open on a committed write.
struct WriteState {
    input_stream: Option<SendableRecordBatchStream>,
    /// Open from before the input runs until the write ends; `None` once closed,
    /// or when the write indexes nothing.
    window: Option<Arc<IndexedWrite>>,
    guard: Option<OwnedMutexGuard<()>>,
    finished: Finished,
    last_batch: Option<arrow::array::RecordBatch>,
    failed: bool,
    done: bool,
}

impl WriteState {
    async fn next(mut self) -> Option<(DataFusionResult<arrow::array::RecordBatch>, WriteState)> {
        loop {
            if self.done {
                return None;
            }
            let item = match self.input_stream.as_mut() {
                Some(input_stream) => input_stream.next().await,
                None => None,
            };
            match item {
                // After a failure there is nothing left to commit: pass batches on.
                Some(Ok(batch)) if self.failed => return Some((Ok(batch), self)),
                Some(Ok(batch)) => {
                    if let Some(previous) = self.last_batch.replace(batch) {
                        return Some((Ok(previous), self));
                    }
                }
                Some(Err(error)) => {
                    // The accelerator did not commit this write: discard what the
                    // indexes staged for it before the caller sees the failure.
                    self.discard_window().await;
                    self.failed = true;
                    self.last_batch = None;
                    let dataset = self.finished.dataset_name.table();
                    return Some((Err(rewrite_internal_data_table_error(error, dataset)), self));
                }
                None => {
                    // The write has finished. Commit the indexes' window, move the
                    // freshness marker and record the rows the write did not keep
                    // here, under the guard, so the next holder of the lock — an
                    // acceleration snapshot — reads a timestamp that already
                    // accounts for these rows, and the next write opens a window
                    // on indexes that hold them.
                    self.done = true;
                    if self.failed {
                        self.guard = None;
                        return None;
                    }
                    if let Some(indexed) = self.window.take()
                        && let Err(error) =
                            finalize_indexes(SINK_NAME, indexed.indexes.iter()).await
                    {
                        self.guard = None;
                        self.last_batch = None;
                        return Some((Err(error), self));
                    }
                    self.finished.record();
                    self.guard = None;
                    let last = self.last_batch.take()?;
                    return Some((Ok(last), self));
                }
            }
        }
    }

    /// Closes the indexes' window without committing it.
    async fn discard_window(&mut self) {
        if let Some(indexed) = self.window.take() {
            rollback_indexes(SINK_NAME, indexed.indexes.iter()).await;
        }
    }
}

impl Drop for WriteState {
    /// A write abandoned before its stream ended was not committed by the
    /// accelerator, so what the indexes staged for it is discarded. The guard
    /// moves into that work, so no other write opens a window on these indexes
    /// before the staged rows are gone.
    fn drop(&mut self) {
        let Some(indexed) = self.window.take() else {
            return;
        };
        let guard = self.guard.take();
        let dataset_name = self.finished.dataset_name.clone();
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            handle.spawn(async move {
                rollback_indexes(SINK_NAME, indexed.indexes.iter()).await;
                drop(guard);
            });
        } else {
            // Every write stream is driven, and dropped, on the runtime. Off it, the
            // staged rows wait for the next window: a full-text index discards whatever
            // is staged when its next write starts.
            tracing::debug!(
                "A write to dataset {dataset_name} was abandoned outside the async runtime, so its search indexes could not discard the rows staged for it."
            );
        }
    }
}
