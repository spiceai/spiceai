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

//! A selective scan's in-memory branch, kept at the partitions it was built
//! with.
//!
//! A selective scan (a point lookup, or one an index narrowed) builds its
//! in-memory branches with one partition, because a selective predicate keeps
//! few of their rows and spreading the rows over the session's partitions costs
//! more than it saves. The distribution rule undoes that for a plain branch,
//! `FilterExec` over an in-memory source, once the source holds more rows than
//! one batch: it asks the source to split itself over `target_partitions`, and
//! where the source cannot, it puts a round-robin repartition under the
//! filter, which says it benefits from partitioned input. A point lookup then
//! starts that many tasks to filter rows one task filters in well under a
//! millisecond.
//!
//! The two types here are that branch with those two answers changed, and
//! nothing else: [`SelectiveMemorySource`] is the in-memory source that
//! declines to be split, and [`SelectiveFilterExec`] is the filter that asks
//! for no partitioning of its input. Each holds the stock node and hands every
//! other question to it, so the plan stays visible to the rules that read it
//! (the byte count is still taken at the source) and a plan sent to another
//! instance carries the stock nodes. The filter is also found as a
//! `FilterExec` by a downcast (`ExecutionPlan::downcast_delegate`), so a rule
//! that treats a filter by its type, as the sort-pushdown rule does, treats
//! this one the same way.

use std::fmt;
use std::sync::Arc;

use datafusion::config::ConfigOptions;
use datafusion::datasource::memory::MemorySourceConfig;
use datafusion::datasource::source::{DataSource, DataSourceExec};
use datafusion::execution::TaskContext;
use datafusion::physical_expr::projection::ProjectionExprs;
use datafusion::physical_expr::{EquivalenceProperties, Partitioning};
use datafusion::physical_plan::execution_plan::{CardinalityEffect, SchedulingType};
use datafusion::physical_plan::filter_pushdown::{
    ChildPushdownResult, FilterDescription, FilterPushdownPhase, FilterPushdownPropagation,
};
use datafusion::physical_plan::metrics::{ExecutionPlanMetricsSet, MetricsSet};
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::proto::ExecutionPlanEncodeCtx;
use datafusion::physical_plan::{
    ChildStats, ChildrenPropertiesMode, DisplayAs, DisplayFormatType, ExecutionPlan,
    PlanProperties, ReplaceChildrenOptions, SendableRecordBatchStream, StatisticsArgs,
};
use datafusion_common::tree_node::{Transformed, TransformedResult, TreeNode, TreeNodeRecursion};
use datafusion_common::{Result, Statistics};
use datafusion_physical_expr::PhysicalExpr;
use datafusion_physical_plan::filter::FilterExec;
use datafusion_proto::protobuf::PhysicalPlanNode;

/// `plan` with every stock in-memory source in it replaced by one that keeps
/// its partitions: the in-memory branch of a selective scan, before its filter
/// goes on.
pub(crate) fn keep_memory_partitions(
    plan: Arc<dyn ExecutionPlan>,
) -> Result<Arc<dyn ExecutionPlan>> {
    plan.transform_up(|node| {
        let rows = node
            .downcast_ref::<DataSourceExec>()
            .and_then(|scan| scan.data_source().downcast_ref::<MemorySourceConfig>());
        Ok(match rows {
            Some(rows) => {
                Transformed::yes(DataSourceExec::from_data_source(SelectiveMemorySource {
                    rows: rows.clone(),
                }) as Arc<dyn ExecutionPlan>)
            }
            None => Transformed::no(node),
        })
    })
    .data()
}

/// Rows held in memory that stay in the partitions they were given.
#[derive(Debug, Clone)]
pub(crate) struct SelectiveMemorySource {
    rows: MemorySourceConfig,
}

impl SelectiveMemorySource {
    fn over(rows: Arc<dyn DataSource>) -> Arc<dyn DataSource> {
        match rows.downcast_ref::<MemorySourceConfig>() {
            Some(rows) => Arc::new(Self { rows: rows.clone() }),
            None => rows,
        }
    }
}

impl DataSource for SelectiveMemorySource {
    fn open(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        self.rows.open(partition, context)
    }

    fn fmt_as(&self, t: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        self.rows.fmt_as(t, f)
    }

    /// Never split: the scan that built this source chose its partitions.
    fn repartitioned(
        &self,
        _target_partitions: usize,
        _repartition_file_min_size: usize,
        _output_ordering: Option<datafusion::physical_expr::LexOrdering>,
    ) -> Result<Option<Arc<dyn DataSource>>> {
        Ok(None)
    }

    fn output_partitioning(&self) -> Partitioning {
        self.rows.output_partitioning()
    }

    fn eq_properties(&self) -> EquivalenceProperties {
        self.rows.eq_properties()
    }

    fn scheduling_type(&self) -> SchedulingType {
        self.rows.scheduling_type()
    }

    fn partition_statistics(&self, partition: Option<usize>) -> Result<Arc<Statistics>> {
        self.rows.partition_statistics(partition)
    }

    fn with_fetch(&self, limit: Option<usize>) -> Option<Arc<dyn DataSource>> {
        self.rows.with_fetch(limit).map(Self::over)
    }

    fn fetch(&self) -> Option<usize> {
        self.rows.fetch()
    }

    fn metrics(&self) -> ExecutionPlanMetricsSet {
        self.rows.metrics()
    }

    fn try_swapping_with_projection(
        &self,
        projection: &ProjectionExprs,
    ) -> Result<Option<Arc<dyn DataSource>>> {
        Ok(self
            .rows
            .try_swapping_with_projection(projection)?
            .map(Self::over))
    }

    fn apply_expressions(
        &self,
        f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        self.rows.apply_expressions(f)
    }

    /// Sent as the stock source: the instance that runs a received plan does
    /// not plan it again, so nothing there would split it.
    fn try_to_proto(&self, ctx: &ExecutionPlanEncodeCtx<'_>) -> Result<Option<PhysicalPlanNode>> {
        self.rows.try_to_proto(ctx)
    }
}

/// A `FilterExec` that asks for no partitioning of its input.
pub(crate) struct SelectiveFilterExec {
    filter: Arc<FilterExec>,
}

impl SelectiveFilterExec {
    pub(crate) fn new(filter: FilterExec) -> Self {
        Self {
            filter: Arc::new(filter),
        }
    }

    /// `plan`, the result of a rewrite of the filter, as this node again when
    /// it is still a filter; a rewrite that removed the filter left a plan
    /// that needs no wrapping.
    fn over(plan: Arc<dyn ExecutionPlan>) -> Arc<dyn ExecutionPlan> {
        match plan.downcast_ref::<FilterExec>() {
            Some(filter) => Arc::new(Self::new(filter.clone())),
            None => plan,
        }
    }
}

impl fmt::Debug for SelectiveFilterExec {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SelectiveFilterExec")
            .field("filter", &self.filter)
            .finish()
    }
}

/// Prints the filter the way `FilterExec` prints itself.
struct AsFilter<'a>(&'a FilterExec, DisplayFormatType);

impl fmt::Display for AsFilter<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt_as(self.1, f)
    }
}

impl DisplayAs for SelectiveFilterExec {
    fn fmt_as(&self, t: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        // The filter's own line under this node's name, so a plan shows which
        // of the two it holds; the tree form prints no name.
        let line = AsFilter(&self.filter, t).to_string();
        match line.strip_prefix("FilterExec") {
            Some(rest) => write!(f, "SelectiveFilterExec{rest}"),
            None => write!(f, "{line}"),
        }
    }
}

impl ExecutionPlan for SelectiveFilterExec {
    fn name(&self) -> &'static str {
        "SelectiveFilterExec"
    }

    /// Seen as the `FilterExec` it holds by code that recognises a filter by
    /// its type. The sort-pushdown rule keeps a sort above a `FilterExec` and
    /// passes it through a node it does not know, which would sort every row
    /// held in memory before this filter drops all but the key's; a filter's
    /// statistics are estimated from its predicate; and this crate's plan
    /// readers find the predicate the same way.
    fn downcast_delegate(&self) -> Option<&dyn ExecutionPlan> {
        Some(self.filter.as_ref())
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        self.filter.properties()
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        self.filter.children()
    }

    fn apply_expressions(
        &self,
        f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        self.filter.apply_expressions(f)
    }

    fn maintains_input_order(&self) -> Vec<bool> {
        self.filter.maintains_input_order()
    }

    /// The one answer that differs from `FilterExec`'s: the rows are few, so
    /// the distribution rule is told not to spread them.
    fn benefits_from_input_partitioning(&self) -> Vec<bool> {
        vec![false]
    }

    fn replace_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
        options: ReplaceChildrenOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        Arc::clone(&self.filter)
            .replace_children(children, options)
            .map(Self::over)
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        self.replace_children(
            children,
            ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
        )
    }

    fn with_new_children_and_same_properties(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        self.replace_children(
            children,
            ReplaceChildrenOptions::new(ChildrenPropertiesMode::Keep),
        )
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        self.filter.execute(partition, context)
    }

    fn metrics(&self) -> Option<MetricsSet> {
        self.filter.metrics()
    }

    fn child_stats_requests(&self, partition: Option<usize>) -> Vec<ChildStats> {
        self.filter.child_stats_requests(partition)
    }

    fn statistics_from_inputs(
        &self,
        input_stats: &[Arc<Statistics>],
        args: &StatisticsArgs,
    ) -> Result<Arc<Statistics>> {
        self.filter.statistics_from_inputs(input_stats, args)
    }

    fn cardinality_effect(&self) -> CardinalityEffect {
        self.filter.cardinality_effect()
    }

    fn try_swapping_with_projection(
        &self,
        projection: &ProjectionExec,
    ) -> Result<Option<Arc<dyn ExecutionPlan>>> {
        Ok(self
            .filter
            .try_swapping_with_projection(projection)?
            .map(Self::over))
    }

    fn gather_filters_for_pushdown(
        &self,
        phase: FilterPushdownPhase,
        parent_filters: Vec<Arc<dyn PhysicalExpr>>,
        config: &ConfigOptions,
    ) -> Result<FilterDescription> {
        self.filter
            .gather_filters_for_pushdown(phase, parent_filters, config)
    }

    fn handle_child_pushdown_result(
        &self,
        phase: FilterPushdownPhase,
        child_pushdown_result: ChildPushdownResult,
        config: &ConfigOptions,
    ) -> Result<FilterPushdownPropagation<Arc<dyn ExecutionPlan>>> {
        let mut propagation =
            self.filter
                .handle_child_pushdown_result(phase, child_pushdown_result, config)?;
        propagation.updated_node = propagation.updated_node.map(Self::over);
        Ok(propagation)
    }

    fn fetch(&self) -> Option<usize> {
        ExecutionPlan::fetch(self.filter.as_ref())
    }

    fn with_fetch(&self, fetch: Option<usize>) -> Option<Arc<dyn ExecutionPlan>> {
        ExecutionPlan::with_fetch(self.filter.as_ref(), fetch).map(Self::over)
    }

    fn with_preserve_order(&self, preserve_order: bool) -> Option<Arc<dyn ExecutionPlan>> {
        self.filter
            .with_preserve_order(preserve_order)
            .map(Self::over)
    }

    /// Sent as the stock filter: the instance that runs a received plan does
    /// not plan it again, so nothing there would repartition its input.
    fn try_to_proto(&self, ctx: &ExecutionPlanEncodeCtx<'_>) -> Result<Option<PhysicalPlanNode>> {
        self.filter.try_to_proto(ctx)
    }
}
