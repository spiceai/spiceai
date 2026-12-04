/*
Copyright 2024-2025 The Spice.ai OSS Authors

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

use std::{any::Any, fmt::Debug};

use async_trait::async_trait;
use datafusion::{
    common::Constraints, error::DataFusionError, logical_expr::TableProviderFilterPushDown,
    prelude::Expr, scalar::ScalarValue,
};
use snafu::prelude::*;

use crate::Partition;

/// What one attempt to plan a scan's partitions produced.
pub enum PlannedAttempt {
    /// Every partition's plan, made while the snapshot did not move.
    Planned(Vec<std::sync::Arc<dyn datafusion::physical_plan::ExecutionPlan>>),
    /// The snapshot moved: plan again.
    Moved,
    /// A partition could not be planned without waiting for a write that
    /// waits for the table's publication fence: plan again once this, run
    /// without the fence, finishes.
    Wait(futures::future::BoxFuture<'static, ()>),
}

/// The outcome of one attempt to plan a scan's partitions.
pub type PlanAttempt = Result<PlannedAttempt, DataFusionError>;

pub mod filename;

type StdError = Box<dyn std::error::Error + Send + Sync>;

pub trait AsAny: Any {
    fn as_any(&self) -> &dyn Any;
}

impl<T: Any> AsAny for T {
    fn as_any(&self) -> &dyn Any {
        self
    }
}

#[derive(Debug, Snafu)]
#[snafu(visibility(pub))]
pub enum Error {
    #[snafu(display("Failed to create an accelerated partition: {source}"))]
    CreatePartition { source: StdError },
    #[snafu(display("Failed to infer accelerated partitions: {source}"))]
    InferringPartitions { source: StdError },
    #[snafu(display(
        "The 'partition_by' expressions are different from the expressions used to create the existing partition files. Revert the 'partition_by' expressions, delete the partition files, or change the location the partition files are stored to create new partitions."
    ))]
    PartitionByExpressionsChanged,
    #[snafu(display("Failed to read the partitions at one snapshot: {source}"))]
    ReadingSnapshot { source: StdError },
}

#[async_trait]
pub trait PartitionCreator: AsAny + Debug + Send + Sync {
    /// Whether partitions this creator produces accept writes addressed to the
    /// partition table itself, rather than only through the creating engine's
    /// own insert path. Only such creators can be the target of a partitioned
    /// dual-write.
    ///
    /// Defaults to `false`: a creator opts in, so a new implementation is never
    /// silently treated as dual-writable.
    fn accepts_direct_partition_writes(&self) -> bool {
        false
    }
    /// Create a new [`Partition`] using the given partition values.
    ///
    /// For single-column partitions, pass a single-element vector.
    /// For composite partitions (e.g., `partition_by: [year, month]`), pass
    /// multiple values in the same order as the partition expressions.
    ///
    /// # Errors
    /// Returns an error when creating a [`Partition`] is unsuccessful.
    async fn create_partition(
        &self,
        partition_values: Vec<ScalarValue>,
    ) -> Result<Partition, Error>;

    /// Refuse a SQL mutation whose filter can touch partitions owned by another executor.
    /// Implementations and decorators must answer or forward this operation explicitly.
    /// # Errors
    /// Returns an error when the filter can touch a partition owned by another executor.
    async fn validate_mutation(
        &self,
        filters: &[Expr],
        assignments: &[(String, Expr)],
    ) -> Result<(), DataFusionError>;

    /// The plan for an `UPDATE` of the whole partitioned table that the engine
    /// runs itself, or `None` to run it as one `UPDATE` per partition.
    /// `coordinator` is the table's write coordinator. No default: a wrapper
    /// must forward this, or the engine's plan is silently skipped.
    ///
    /// # Errors
    /// Returns an error when the engine cannot plan the `UPDATE`.
    async fn plan_update(
        &self,
        state: &datafusion::execution::SessionState,
        assignments: &[(String, Expr)],
        filters: &[Expr],
        context: crate::insert::PartitionContext,
        coordinator: &std::sync::Arc<tokio::sync::Mutex<()>>,
    ) -> Result<Option<std::sync::Arc<dyn datafusion::physical_plan::ExecutionPlan>>, DataFusionError>;

    /// Find and load previously created [`Partition`]s
    ///
    /// # Errors
    /// Returns an error when [`Partition`]s cannot be inferred.
    async fn infer_existing_partitions(&self) -> Result<Vec<Partition>, Error>;

    /// See [`TableProvider::supports_filters_pushdown`].
    ///
    /// # Errors
    /// See [`TableProvider::supports_filters_pushdown`].
    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> Result<Vec<TableProviderFilterPushDown>, DataFusionError>;

    /// Returns the constraints (primary key, unique, etc.) for partitions.
    fn constraints(&self) -> Option<&Constraints> {
        None
    }

    /// The snapshot the partitions are read at, when each partition is read on
    /// its own and one write may change several of them: a scan plans every
    /// partition between two reads of it, and plans them again when they
    /// differ, so the plan never shows such a write in some partitions only.
    /// `None` (the default) when partitions are read independently of each
    /// other, as a creator whose writes change one partition at a time does.
    ///
    /// # Errors
    /// Returns an error when the snapshot cannot be read.
    async fn read_snapshot(&self) -> Result<Option<u64>, Error> {
        Ok(None)
    }

    /// Whether the partitions this table should serve differ from `served`,
    /// the partition values it serves now: another instance created or
    /// removed one since this table listed them. A scan then lists them again
    /// ([`Self::infer_existing_partitions`]) before planning. Called within
    /// each attempt to plan a scan, after its first read of the snapshot. The
    /// default, `false`, suits a creator whose partitions only this table
    /// creates.
    ///
    /// # Errors
    /// Returns an error when the partitions to serve cannot be read.
    async fn partitions_changed(
        &self,
        _served: &[Vec<datafusion::scalar::ScalarValue>],
    ) -> Result<bool, Error> {
        Ok(false)
    }

    /// Run one attempt to plan a scan's partitions, which the table runs
    /// holding its publication fence: its two reads of the snapshot
    /// ([`Self::read_snapshot`]) and the partitions' scans between them. A
    /// creator whose partitions follow one shared log runs them in a scope that
    /// follows it once, so every partition is planned at one state of it, and
    /// one whose partitions can wait for a write that waits for the fence ends
    /// the attempt with [`PlannedAttempt::Wait`] instead. The default runs the
    /// attempt as it is.
    async fn plan_attempt(
        &self,
        attempt: futures::future::BoxFuture<'_, PlanAttempt>,
    ) -> PlanAttempt {
        attempt.await
    }

    /// The error a scan returns when the snapshot moved at every one of its
    /// `attempts` to plan the partitions.
    fn snapshot_unsettled(&self, attempts: usize) -> Error {
        Error::ReadingSnapshot {
            source: format!(
                "writes across partitions changed them during each of {attempts} attempts to plan a scan; retry the query"
            )
            .into(),
        }
    }
}
