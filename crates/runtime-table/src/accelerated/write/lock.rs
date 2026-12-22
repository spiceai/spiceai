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
//! Where the accelerator orders concurrent writes to one table itself
//! (`Builder::orders_concurrent_direct_writes`), direct writes take the lock
//! shared, so they wait for and hold off every exclusive holder but not each
//! other; elsewhere they take it exclusively. The freshness marker each one stamps only moves
//! forward, so a write that finishes later never leaves it older.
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
use util::session_state::SupersededRows;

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
    accelerator_write_mutex: Arc<runtime_acceleration::write_lock::AcceleratorWriteLock>,
    /// Whether the write holds the lock shared with other direct writes
    /// (`Builder::orders_concurrent_direct_writes`), or exclusively.
    shared: bool,
    /// Stamped when the write ends without an error, before the guard drops.
    /// `None` for write-back, whose sinks mark the table themselves once the
    /// accelerator accepts the write — stamping here too would move the marker
    /// for a write its own validation went on to refuse.
    last_updated_at: Option<Arc<AtomicI64>>,
    /// The rows the write did not keep, recorded once it completes.
    superseded: Option<Arc<SupersededRows>>,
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
        accelerator_write_mutex: Arc<runtime_acceleration::write_lock::AcceleratorWriteLock>,
        shared: bool,
        last_updated_at: Option<Arc<AtomicI64>>,
        superseded: Option<Arc<SupersededRows>>,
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
            shared,
            last_updated_at,
            superseded,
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
            self.shared,
            self.last_updated_at.clone(),
            self.superseded.clone(),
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
        let shared = self.shared;
        let last_updated_at = self.last_updated_at.clone();
        let superseded = self.superseded.clone();
        let dataset_name = self.dataset_name.clone();

        // The guard is threaded through the stream's own state, so it is
        // released exactly when the write's output stream is dropped —
        // including on an error or an early abort, which is when leaving it
        // held would wedge every later refresh and snapshot of this table.
        let stream = futures::stream::once(async move {
            // Shared, where the accelerator orders concurrent direct writes
            // itself: they run alongside each other, and every exclusive
            // holder (snapshot, refresh, CDC, cache writer) waits for all of
            // them. Exclusive otherwise.
            let guard: Box<dyn Send> = if shared {
                Box::new(accelerator_write_mutex.shared_owned().await)
            } else {
                Box::new(accelerator_write_mutex.lock_owned().await)
            };
            tracing::debug!(
                "Holding the accelerator write lock for a direct write to dataset {dataset_name}"
            );
            let input_stream = input.execute(partition, context)?;
            let finished = Finished {
                last_updated_at,
                superseded,
                dataset_name,
            };

            Ok::<_, DataFusionError>(futures::stream::unfold(
                (input_stream, guard, finished, false),
                |(mut input_stream, guard, finished, failed)| async move {
                    let Some(batch) = input_stream.next().await else {
                        // The write has finished. Move the freshness marker,
                        // and record the rows it did not keep, here, under the guard, so the next holder of the lock
                        // — an acceleration snapshot — reads a timestamp that
                        // already accounts for these rows.
                        if !failed {
                            finished.record();
                        }
                        drop(guard);
                        return None;
                    };

                    let dataset = finished.dataset_name.table();
                    let batch =
                        batch.map_err(|error| rewrite_internal_data_table_error(error, dataset));
                    let failed = failed || batch.is_err();
                    Some((batch, (input_stream, guard, finished, failed)))
                },
            ))
        })
        .try_flatten();

        Ok(Box::pin(RecordBatchStreamAdapter::new(schema, stream)))
    }
}
