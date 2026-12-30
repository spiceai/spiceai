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

//! [`HttpParamsPushdown`] rewrites `HashJoinExec` (semi-join) over `HttpExec`
//! by emitting a lazy [`HttpWithDeferredParamsExec`] node. The node defers
//! build-side materialization to execution time (fully async), then injects the
//! collected values as HTTP partition filters. This enables `IN (SELECT ...)`
//! subqueries against HTTP datasets to produce one HTTP request per subquery
//! value.

use std::fmt;
use std::sync::Arc;

use arrow::array::{LargeStringArray, StringArray, StringViewArray};
use arrow::datatypes::DataType;
use datafusion::common::stats::Statistics;
use datafusion::physical_expr::EquivalenceProperties;
use datafusion::physical_expr::PhysicalExpr;
use datafusion::{
    common::tree_node::{Transformed, TransformedResult, TreeNode},
    config::ConfigOptions,
    error::DataFusionError,
    execution::{SendableRecordBatchStream, TaskContext},
    physical_expr::expressions::{CastExpr, Column},
    physical_optimizer::PhysicalOptimizerRule,
    physical_plan::{
        ChildStats, DisplayAs, DisplayFormatType, Distribution, ExecutionPlan,
        InputDistributionRequirements, Partitioning, PlanProperties, ReplaceChildrenOptions,
        SortOrderPushdownResult, StatisticsArgs,
        coalesce_partitions::CoalescePartitionsExec,
        execution_plan::{
            Boundedness, CardinalityEffect, EmissionType, InvariantLevel, check_default_invariants,
        },
        expressions::PhysicalSortExpr,
        filter_pushdown::{
            ChildPushdownResult, FilterDescription, FilterPushdownPhase, FilterPushdownPropagation,
        },
        joins::HashJoinExec,
        metrics::MetricsSet,
        metrics::{ExecutionPlanMetricsSet, MetricBuilder},
        projection::ProjectionExec,
        stream::RecordBatchStreamAdapter,
    },
};
use datafusion_expr::JoinType;
use futures::TryStreamExt;
use indexmap::IndexSet;

use data_components::http::provider::HttpExec;

/// Maximum number of values to materialize from the build side of the join.
const MAX_MATERIALIZED_VALUES: usize = 20_000;

/// HTTP request parameter column names eligible for pushdown.
const HTTP_REQUEST_PARAM_COLUMNS: &[&str] = &[
    "request_headers",
    "request_path",
    "request_query",
    "request_body",
];

/// A [`PhysicalOptimizerRule`] that detects `HashJoinExec` nodes (`LeftSemi` or
/// `RightSemi`) where one side contains an `HttpExec` and the other side is a
/// small, materializable subquery. Instead of materializing during planning, it
/// emits an [`HttpWithDeferredParamsExec`] node that defers execution to
/// runtime.
#[derive(Debug)]
pub struct HttpParamsPushdown;

impl PhysicalOptimizerRule for HttpParamsPushdown {
    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        _config: &ConfigOptions,
    ) -> Result<Arc<dyn ExecutionPlan>, DataFusionError> {
        plan.transform_down(try_rewrite_hash_join).data()
    }

    fn name(&self) -> &'static str {
        "HttpParamsPushdown"
    }

    fn schema_check(&self) -> bool {
        // The rewrite replaces a semi-join with a node that reproduces the join's
        // output schema, so hold it to that: a schema change here reaches the caller
        // as a query result whose columns don't match the plan it asked for.
        true
    }
}

/// Attempt to rewrite a single plan node. Only fires when the node is a
/// `HashJoinExec(LeftSemi | RightSemi)` where one side contains an `HttpExec`
/// and the join key references an HTTP request parameter column.
///
/// `DataFusion` produces semi-joins for `IN (SELECT ...)` subqueries.
/// The optimizer may choose either orientation depending on cost estimates:
/// - `LeftSemi`:  `HttpExec` on left  (probe), subquery on right (build)
/// - `RightSemi`: subquery on left (build/collect), `HttpExec` on right (probe)
///   Returns an error if an unsupported join type (e.g. `Inner`) is used with
///   HTTP request parameter columns, since that would silently produce incorrect
///   results without the pushdown.
fn try_rewrite_hash_join(
    plan: Arc<dyn ExecutionPlan>,
) -> Result<Transformed<Arc<dyn ExecutionPlan>>, DataFusionError> {
    let Some(join_exec) = plan.downcast_ref::<HashJoinExec>() else {
        return Ok(Transformed::no(plan));
    };

    // Determine which side has HttpExec and which is the build side.
    // Also capture the build-side column index so we materialize the correct join key.
    //
    // Only semi-joins are supported. Inner joins are intentionally excluded because
    // the rewrite replaces the entire HashJoinExec with HttpWithDeferredParamsExec
    // which only outputs http_side.schema() — build-side columns are dropped,
    // changing the join output schema and potentially causing incorrect results
    // or downstream operator failures when build-side columns are referenced.
    let (http_side, build_side, col_name, build_col_index) = match join_exec.join_type() {
        JoinType::LeftSemi => {
            let on = join_exec.on();
            if on.len() != 1 {
                return Ok(Transformed::no(plan));
            }
            let (left_col_expr, right_col_expr) = &on[0];
            let Some(name) = http_param_column(join_exec.left(), left_col_expr) else {
                return Ok(Transformed::no(plan));
            };
            let Some(right_col) = right_col_expr.downcast_ref::<Column>() else {
                return Ok(Transformed::no(plan));
            };
            if !contains_http_exec(join_exec.left()) {
                return Ok(Transformed::no(plan));
            }
            (
                Arc::clone(join_exec.left()),
                Arc::clone(join_exec.right()),
                name,
                right_col.index(),
            )
        }
        JoinType::RightSemi => {
            let on = join_exec.on();
            if on.len() != 1 {
                return Ok(Transformed::no(plan));
            }
            let (left_col_expr, right_col_expr) = &on[0];
            let Some(left_col) = left_col_expr.downcast_ref::<Column>() else {
                return Ok(Transformed::no(plan));
            };
            let Some(name) = http_param_column(join_exec.right(), right_col_expr) else {
                return Ok(Transformed::no(plan));
            };
            if !contains_http_exec(join_exec.right()) {
                return Ok(Transformed::no(plan));
            }
            (
                Arc::clone(join_exec.right()),
                Arc::clone(join_exec.left()),
                name,
                left_col.index(),
            )
        }
        // Detect unsupported join types that reference HTTP request param
        // columns with an HttpExec child — these would silently produce
        // incorrect results without pushdown. Return a clear error so the
        // user can rewrite to `IN (SELECT ...)`.
        _ => {
            if let Some(col_name) = http_join_param_column(join_exec) {
                return Err(DataFusionError::Plan(format!(
                    "JOIN on HTTP request parameter column '{col_name}' is not supported. Use `WHERE {col_name} IN (SELECT ...)` instead."
                )));
            }
            return Ok(Transformed::no(plan));
        }
    };

    tracing::debug!(
        "HttpParamsPushdown: rewriting HashJoinExec for column '{col_name}' into HttpWithDeferredParamsExec"
    );

    let exec: Arc<dyn ExecutionPlan> = Arc::new(HttpWithDeferredParamsExec::new(
        http_side,
        build_side,
        col_name,
        build_col_index,
    ));
    let rewritten = reapply_join_projection(join_exec.projection.as_deref(), exec)?;
    Ok(Transformed::yes(rewritten))
}

/// Reapply a projection that the physical optimizer embedded into the `HashJoinExec`.
///
/// A `HashJoinExec` can carry its own projection, and when it does its output schema
/// is that projected schema rather than the full join schema. The rewritten node
/// outputs the http side's columns unprojected, so the projection has to be restored
/// above it — otherwise the rewrite widens (or reorders) the plan's output schema
/// relative to the logical plan it was planned from.
///
/// For `LeftSemi`/`RightSemi` the join's unprojected output schema is exactly the
/// http side's schema — `build_join_schema` keeps only the semi side's fields, and a
/// semi join never forces a field nullable — so the projection indices address the
/// rewritten node's columns directly.
fn reapply_join_projection(
    projection: Option<&[usize]>,
    exec: Arc<dyn ExecutionPlan>,
) -> Result<Arc<dyn ExecutionPlan>, DataFusionError> {
    let Some(indices) = projection else {
        return Ok(exec);
    };

    let schema = exec.schema();
    let exprs = indices
        .iter()
        .map(|&idx| {
            let field = schema.fields().get(idx).ok_or_else(|| {
                DataFusionError::Internal(format!(
                    "HttpParamsPushdown: join projection index {idx} is out of bounds for an HTTP side with {} column(s)",
                    schema.fields().len()
                ))
            })?;
            let expr: Arc<dyn PhysicalExpr> = Arc::new(Column::new(field.name(), idx));
            Ok((expr, field.name().clone()))
        })
        .collect::<Result<Vec<_>, DataFusionError>>()?;

    Ok(Arc::new(ProjectionExec::try_new(exprs, exec)?))
}

/// If the `HashJoinExec` has an `HttpExec` on one side and the join key is an
/// HTTP request parameter column, return the column name. Used to detect
/// unsupported join types that would silently produce incorrect results.
fn http_join_param_column(join_exec: &HashJoinExec) -> Option<String> {
    let on = join_exec.on();
    if on.len() != 1 {
        return None;
    }
    let (left_col_expr, right_col_expr) = &on[0];

    let left_has_http = contains_http_exec(join_exec.left());
    let right_has_http = contains_http_exec(join_exec.right());

    if left_has_http && !right_has_http {
        let col = left_col_expr.downcast_ref::<Column>()?;
        let name = col.name();
        if HTTP_REQUEST_PARAM_COLUMNS.contains(&name) {
            return Some(name.to_string());
        }
    } else if right_has_http && !left_has_http {
        let col = right_col_expr.downcast_ref::<Column>()?;
        let name = col.name();
        if HTTP_REQUEST_PARAM_COLUMNS.contains(&name) {
            return Some(name.to_string());
        }
    }
    None
}

/// The HTTP request column that the join key `key` on `http_side` reads, if any.
///
/// `IN (SELECT ...)` over a `Utf8View` or `LargeUtf8` subquery compares the `Utf8`
/// request column cast to that type, which the planner computes in a projection on
/// the HTTP side. A cast between string types keeps every value, so that key reads
/// the request column it casts.
fn http_param_column(
    http_side: &Arc<dyn ExecutionPlan>,
    key: &Arc<dyn PhysicalExpr>,
) -> Option<String> {
    let column = key.downcast_ref::<Column>()?;
    if HTTP_REQUEST_PARAM_COLUMNS.contains(&column.name()) {
        return Some(column.name().to_string());
    }
    let projection = top_projection(http_side)?;
    let cast = projection
        .expr()
        .get(column.index())?
        .expr
        .downcast_ref::<CastExpr>()?;
    if !matches!(
        cast.cast_type(),
        DataType::Utf8 | DataType::Utf8View | DataType::LargeUtf8
    ) {
        return None;
    }
    let source = cast.expr().downcast_ref::<Column>()?;
    HTTP_REQUEST_PARAM_COLUMNS
        .contains(&source.name())
        .then(|| source.name().to_string())
}

/// The first `ProjectionExec` in `plan`, looking through nodes such as
/// `RepartitionExec` that output the columns of their one input unchanged.
fn top_projection(plan: &Arc<dyn ExecutionPlan>) -> Option<&ProjectionExec> {
    let mut plan = plan;
    loop {
        if let Some(projection) = plan.downcast_ref::<ProjectionExec>() {
            return Some(projection);
        }
        let children = plan.children();
        let [child] = children.as_slice() else {
            return None;
        };
        if child.schema() != plan.schema() {
            return None;
        }
        plan = child;
    }
}

/// Recursively check whether `plan` or any descendant is an `HttpExec`.
fn contains_http_exec(plan: &Arc<dyn ExecutionPlan>) -> bool {
    if plan.is::<HttpExec>() {
        return true;
    }
    plan.children()
        .iter()
        .any(|child| contains_http_exec(child))
}

/// Find the first `HttpExec` in the plan tree and return a reference to it.
fn find_http_exec(plan: &Arc<dyn ExecutionPlan>) -> Option<&HttpExec> {
    if let Some(http_exec) = plan.downcast_ref::<HttpExec>() {
        return Some(http_exec);
    }
    for child in plan.children() {
        if let Some(found) = find_http_exec(child) {
            return found.into();
        }
    }
    None
}

/// Walk the plan tree and mark any `HttpExec` nodes with deferred partitions
/// so that EXPLAIN output shows `partitions=deferred` instead of the
/// static template partition list.
fn mark_http_exec_deferred(plan: Arc<dyn ExecutionPlan>) -> Arc<dyn ExecutionPlan> {
    let fallback = Arc::clone(&plan);
    plan.transform_down(|node| {
        let Some(http_exec) = node.downcast_ref::<HttpExec>() else {
            return Ok(Transformed::no(node));
        };
        let marked: Arc<dyn ExecutionPlan> = Arc::new(http_exec.clone().with_deferred_partitions());
        Ok(Transformed::yes(marked))
    })
    .data()
    .unwrap_or(fallback)
}

/// A lazy [`ExecutionPlan`] node that defers build-side materialization to
/// execution time. During `execute()`, it:
/// 1. Collects all string values from the build side (fully async).
/// 2. Deduplicates them.
/// 3. Validates against `max_request_partitions`.
/// 4. Replaces the `HttpExec` in the http side with expanded partitions.
/// 5. Executes the rewritten http side and streams results.
#[derive(Debug)]
struct HttpWithDeferredParamsExec {
    /// The subtree containing the `HttpExec` (probe side of the join).
    http_side: Arc<dyn ExecutionPlan>,
    /// The subquery/table to materialize (build side of the join).
    build_side: Arc<dyn ExecutionPlan>,
    /// Which HTTP virtual column to push the materialized values into.
    col_name: String,
    /// Column index in the build side output to materialize values from.
    build_col_index: usize,
    /// Cached plan properties derived from the http side.
    properties: Arc<PlanProperties>,
    /// Metrics populated at execution time for EXPLAIN ANALYZE visibility.
    metrics: ExecutionPlanMetricsSet,
}

impl HttpWithDeferredParamsExec {
    fn with_children(
        &self,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>, DataFusionError> {
        let [http_side, build_side]: [Arc<dyn ExecutionPlan>; 2] =
            children.try_into().map_err(|_| {
                DataFusionError::Internal(
                    "HttpWithDeferredParamsExec requires exactly 2 children".to_string(),
                )
            })?;
        Ok(Arc::new(Self::new(
            http_side,
            build_side,
            self.col_name.clone(),
            self.build_col_index,
        )))
    }

    fn new(
        http_side: Arc<dyn ExecutionPlan>,
        build_side: Arc<dyn ExecutionPlan>,
        col_name: String,
        build_col_index: usize,
    ) -> Self {
        // Always report 1 output partition. DataFusion reads properties()
        // at planning time to schedule downstream nodes, but the true
        // partition count isn't known until execute() materializes the build
        // side. We merge all rewritten partitions into one stream at
        // execution time (same pattern as CoalescePartitionsExec).
        let schema = http_side.schema();
        let properties = Arc::new(PlanProperties::new(
            EquivalenceProperties::new(schema),
            Partitioning::UnknownPartitioning(1),
            EmissionType::Final,
            Boundedness::Bounded,
        ));

        // Mark the template HttpExec as deferred so EXPLAIN shows
        // "partitions=deferred" instead of the static partition list.
        let http_side = mark_http_exec_deferred(http_side);

        Self {
            http_side,
            build_side,
            col_name,
            build_col_index,
            properties,
            metrics: ExecutionPlanMetricsSet::new(),
        }
    }
}

impl DisplayAs for HttpWithDeferredParamsExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        write!(
            f,
            "HttpWithDeferredParamsExec: deferred_param={}, build_side={}",
            self.col_name,
            self.build_side.name()
        )
    }
}

#[deny(clippy::missing_trait_methods)]
impl ExecutionPlan for HttpWithDeferredParamsExec {
    fn downcast_delegate(&self) -> Option<&dyn ExecutionPlan> {
        None
    }

    fn with_preserve_order(&self, _preserve_order: bool) -> Option<Arc<dyn ExecutionPlan>> {
        None
    }

    fn name(&self) -> &'static str {
        "HttpWithDeferredParamsExec"
    }

    fn static_name() -> &'static str
    where
        Self: Sized,
    {
        "HttpWithDeferredParamsExec"
    }

    fn schema(&self) -> arrow::datatypes::SchemaRef {
        Arc::clone(self.properties().eq_properties.schema())
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn check_invariants(&self, check: InvariantLevel) -> Result<(), DataFusionError> {
        check_default_invariants(self, check)
    }

    fn maintains_input_order(&self) -> Vec<bool> {
        vec![false, false]
    }

    /// No specific distribution required for either child.
    fn required_input_distribution(&self) -> Vec<Distribution> {
        vec![Distribution::UnspecifiedDistribution; 2]
    }

    /// No specific distribution required for either child.
    fn input_distribution_requirements(&self) -> InputDistributionRequirements {
        InputDistributionRequirements::new(vec![Distribution::UnspecifiedDistribution; 2])
    }

    /// Owns no dynamic filters.
    fn dynamic_expressions_produced(&self) -> Vec<Arc<dyn PhysicalExpr>> {
        Vec::new()
    }

    /// No ordering required for either child.
    fn required_input_ordering(
        &self,
    ) -> Vec<Option<datafusion::physical_expr::OrderingRequirements>> {
        vec![None, None]
    }

    /// Neither child benefits from increased parallelism
    fn benefits_from_input_partitioning(&self) -> Vec<bool> {
        vec![false, false]
    }

    /// Repartitioning is not supported — the true partition count is unknown
    /// until the build side is materialized at execution time.
    fn repartitioned(
        &self,
        _target_partitions: usize,
        _config: &ConfigOptions,
    ) -> Result<Option<Arc<dyn ExecutionPlan>>, DataFusionError> {
        Ok(None)
    }

    fn metrics(&self) -> Option<MetricsSet> {
        Some(self.metrics.clone_inner())
    }

    fn partition_statistics(
        &self,
        _partition: Option<usize>,
    ) -> Result<Arc<Statistics>, DataFusionError> {
        Ok(Arc::new(Statistics::new_unknown(&self.schema())))
    }

    /// The output depends on HTTP responses, so neither child's statistics say anything about it.
    fn child_stats_requests(&self, _partition: Option<usize>) -> Vec<ChildStats> {
        vec![ChildStats::Skip, ChildStats::Skip]
    }

    fn statistics_from_inputs(
        &self,
        _input_stats: &[Arc<Statistics>],
        _args: &StatisticsArgs,
    ) -> Result<Arc<Statistics>, DataFusionError> {
        Ok(Arc::new(Statistics::new_unknown(&self.schema())))
    }

    /// Limit pushdown is not supported — the output stream is assembled
    /// dynamically at execution time.
    fn supports_limit_pushdown(&self) -> bool {
        false
    }

    fn limit_behavior(&self) -> datafusion::physical_plan::execution_plan::LimitBehavior {
        datafusion::physical_plan::execution_plan::LimitBehavior::Stops
    }

    fn with_fetch(&self, _limit: Option<usize>) -> Option<Arc<dyn ExecutionPlan>> {
        None
    }

    fn fetch(&self) -> Option<usize> {
        None
    }

    fn cardinality_effect(&self) -> CardinalityEffect {
        CardinalityEffect::Unknown
    }

    fn try_swapping_with_projection(
        &self,
        _projection: &ProjectionExec,
    ) -> Result<Option<Arc<dyn ExecutionPlan>>, DataFusionError> {
        Ok(None)
    }

    fn gather_filters_for_pushdown(
        &self,
        _phase: FilterPushdownPhase,
        parent_filters: Vec<Arc<dyn PhysicalExpr>>,
        _config: &ConfigOptions,
    ) -> Result<FilterDescription, DataFusionError> {
        Ok(FilterDescription::all_unsupported(
            &parent_filters,
            &self.children(),
        ))
    }

    fn handle_child_pushdown_result(
        &self,
        _phase: FilterPushdownPhase,
        child_pushdown_result: ChildPushdownResult,
        _config: &ConfigOptions,
    ) -> Result<FilterPushdownPropagation<Arc<dyn ExecutionPlan>>, DataFusionError> {
        Ok(FilterPushdownPropagation::if_all(child_pushdown_result))
    }

    fn with_new_state(
        &self,
        _state: Arc<dyn std::any::Any + Send + Sync>,
    ) -> Option<Arc<dyn ExecutionPlan>> {
        None
    }

    fn try_pushdown_sort(
        &self,
        _order: &[PhysicalSortExpr],
    ) -> Result<SortOrderPushdownResult<Arc<dyn ExecutionPlan>>, DataFusionError> {
        Ok(SortOrderPushdownResult::Unsupported)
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
        vec![&self.http_side, &self.build_side]
    }

    /// Always rebuilds through `new`, which derives the properties from the HTTP side;
    /// that is correct whether or not the children's properties changed.
    fn replace_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
        _options: ReplaceChildrenOptions,
    ) -> Result<Arc<dyn ExecutionPlan>, DataFusionError> {
        self.with_children(children)
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>, DataFusionError> {
        self.with_children(children)
    }

    fn with_new_children_and_same_properties(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>, DataFusionError> {
        self.with_children(children)
    }

    fn reset_state(self: Arc<Self>) -> Result<Arc<dyn ExecutionPlan>, DataFusionError> {
        let children = self.children().into_iter().cloned().collect();
        self.with_children(children)
    }

    /// Not serializable: execution fans out HTTP requests from this process.
    fn try_to_proto(
        &self,
        _ctx: &datafusion::physical_plan::proto::ExecutionPlanEncodeCtx<'_>,
    ) -> Result<Option<datafusion_proto::protobuf::PhysicalPlanNode>, DataFusionError> {
        Ok(None)
    }

    fn execute(
        &self,
        _partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream, DataFusionError> {
        let http_side = Arc::clone(&self.http_side);
        let build_side = Arc::clone(&self.build_side);
        let col_name = self.col_name.clone();
        let build_col_index = self.build_col_index;
        let schema = Arc::clone(&self.http_side.schema());
        let ctx = Arc::clone(&context);
        let build_side_values =
            MetricBuilder::new(&self.metrics).global_counter("build_side_values");
        let http_partitions =
            MetricBuilder::new(&self.metrics).global_counter("http_exec_partitions");

        let stream = futures::stream::once(async move {
            // 1. Materialize build side (fully async).
            let values = materialize_string_values(&build_side, &ctx, build_col_index).await?;

            build_side_values.add(values.len());

            if values.is_empty() {
                tracing::debug!(
                    "HttpWithDeferredParamsExec: build side produced no values for column '{col_name}', returning empty"
                );
                let empty_stream: SendableRecordBatchStream =
                    Box::pin(RecordBatchStreamAdapter::new(
                        schema,
                        futures::stream::empty(),
                    ));
                return Ok::<SendableRecordBatchStream, DataFusionError>(empty_stream);
            }

            tracing::debug!(
                "HttpWithDeferredParamsExec: materialized {} unique values for column '{col_name}'",
                values.len(),
            );

            // 2. Rewrite HttpExec partitions with materialized values.
            let rewritten = replace_http_exec_with_expanded_params(&http_side, &col_name, &values)?;

            if let Some(http_exec) = find_http_exec(&rewritten) {
                http_partitions.add(http_exec.partitions().len());
            }

            // 3. Merge all rewritten partitions into a single output stream
            //    via CoalescePartitionsExec, which spawns each partition on
            //    the thread pool for true multi-threaded parallelism.
            let merged_plan: Arc<dyn ExecutionPlan> = Arc::new(
                CoalescePartitionsExec::new(rewritten),
            );
            let merged: SendableRecordBatchStream = merged_plan.execute(0, ctx)?;
            Ok(merged)
        })
        .try_flatten();

        Ok(Box::pin(RecordBatchStreamAdapter::new(
            self.http_side.schema(),
            stream,
        )))
    }
}

async fn materialize_string_values(
    plan: &Arc<dyn ExecutionPlan>,
    context: &Arc<TaskContext>,
    col_index: usize,
) -> Result<Vec<String>, DataFusionError> {
    try_materialize_string_values(plan, context, col_index, |count, _| {
        if count >= MAX_MATERIALIZED_VALUES {
            return Err(DataFusionError::Plan(format!(
                "HttpWithDeferredParamsExec: subquery produced more than {MAX_MATERIALIZED_VALUES} unique values, aborting pushdown"
            )));
        }
        Ok(())
    }).await
}

/// Execute the build-side plan asynchronously and collect all unique non-null,
/// deduplicated string values from the specified column. NULLs are skipped
/// (SQL `IN` never matches NULL), but empty strings are preserved — they are
/// valid SQL values and downstream `HttpExec`/provider validation decides
/// whether they are acceptable for the target column. Before allocating each
/// distinct string, call `reserve` with the current count and the new value.
///
/// # Errors
///
/// Returns an error if execution fails, the requested column is missing or
/// not a string, or the caller refuses the next value.
pub async fn try_materialize_string_values(
    plan: &Arc<dyn ExecutionPlan>,
    context: &Arc<TaskContext>,
    col_index: usize,
    mut reserve: impl FnMut(usize, &str) -> Result<(), DataFusionError>,
) -> Result<Vec<String>, DataFusionError> {
    // Retain distinct parameters in arrival order, without retaining each
    // source batch (including duplicates) for the life of the request.
    let mut batches =
        datafusion::physical_plan::execute_stream(Arc::clone(plan), Arc::clone(context))?;
    let mut values = IndexSet::new();
    let mut batch_index = 0;
    while let Some(batch) = batches.try_next().await? {
        if batch.num_columns() <= col_index {
            return Err(DataFusionError::Internal(format!(
                "HttpWithDeferredParamsExec: build-side batch {batch_index} is missing column index {col_index}; batch has {} columns",
                batch.num_columns()
            )));
        }
        let array = batch.column(col_index);
        // A prepared IN (SELECT NULL) can have an untyped NULL array. Like
        // a nullable string array containing only NULLs it supplies no keys.
        if array.data_type() == &DataType::Null {
            continue;
        }

        let string_iter: Box<dyn Iterator<Item = Option<&str>>> =
            if let Some(arr) = array.as_any().downcast_ref::<StringArray>() {
                Box::new(arr.iter())
            } else if let Some(arr) = array.as_any().downcast_ref::<LargeStringArray>() {
                Box::new(arr.iter())
            } else if let Some(arr) = array.as_any().downcast_ref::<StringViewArray>() {
                Box::new(arr.iter())
            } else {
                return Err(DataFusionError::Internal(format!(
                    "HttpWithDeferredParamsExec: expected string column, got {:?}",
                    array.data_type()
                )));
            };

        for val in string_iter.flatten() {
            if !values.contains(val) {
                reserve(values.len(), val)?;
                values.insert(val.to_string());
            }
        }
        batch_index += 1;
    }

    Ok(values.into_iter().collect())
}

/// Walk the `plan` tree, find the `HttpExec` leaf, and replace it with a new
/// `HttpExec` whose partitions include the materialized values for the given
/// column. Validates against `max_request_partitions`.
fn replace_http_exec_with_expanded_params(
    plan: &Arc<dyn ExecutionPlan>,
    col_name: &str,
    values: &[String],
) -> Result<Arc<dyn ExecutionPlan>, DataFusionError> {
    let col = col_name.to_string();
    let vals: Arc<[String]> = values.into();

    Arc::clone(plan)
        .transform_down(move |node| {
            let Some(http_exec) = node.downcast_ref::<HttpExec>() else {
                return Ok(Transformed::no(node));
            };

            let new_exec = http_exec.with_expanded_params(&col, &vals)?;
            Ok(Transformed::yes(Arc::new(new_exec)))
        })
        .data()
}

#[cfg(test)]
mod tests {
    use super::*;

    use arrow::array::{RecordBatch, StringArray};
    use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
    use datafusion::common::NullEquality;
    use datafusion::config::ConfigOptions;
    use datafusion::execution::TaskContext;
    use datafusion::physical_plan::joins::PartitionMode;
    use datafusion_datasource::memory::MemorySourceConfig;
    use reqwest::Client;
    use url::Url;

    use data_components::http::provider::HttpTableProvider;

    /// Build an `HttpExec` with one empty partition.
    ///
    /// Configures `allowed_request_paths` so that
    /// `with_expanded_params("request_path", …)` succeeds for paths
    /// matching `/*`.
    fn make_http_exec() -> Arc<dyn ExecutionPlan> {
        let provider = HttpTableProvider::new(
            Url::parse("http://localhost:9999/api").expect("valid url"),
            Client::new(),
            "json".to_string(),
            false,
        )
        .with_allowed_paths(["/*"])
        .expect("valid path glob");
        let provider = Arc::new(provider);
        let schema: SchemaRef = Arc::new(HttpTableProvider::base_table_schema());
        Arc::new(HttpExec::new(
            schema,
            provider,
            vec![(None, None, None, None)],
            None,
        ))
    }

    /// Build a simple in-memory `ExecutionPlan` producing the given string
    /// column (`col_name`) with the given values.
    fn make_memory_exec(col_name: &str, values: &[Option<&str>]) -> Arc<dyn ExecutionPlan> {
        let schema = Arc::new(Schema::new(vec![Field::new(
            col_name,
            DataType::Utf8,
            true,
        )]));
        let array = StringArray::from(values.to_vec());
        let batch =
            RecordBatch::try_new(Arc::clone(&schema), vec![Arc::new(array)]).expect("valid batch");
        MemorySourceConfig::try_new_exec(&[vec![batch]], schema, None).expect("valid memory exec")
    }

    /// Build a `HashJoinExec` (semi-join) for testing the optimizer rule.
    fn make_hash_join(
        left: Arc<dyn ExecutionPlan>,
        right: Arc<dyn ExecutionPlan>,
        left_col: &str,
        left_idx: usize,
        right_col: &str,
        right_idx: usize,
        join_type: JoinType,
    ) -> Arc<dyn ExecutionPlan> {
        make_hash_join_projected(
            left, right, left_col, left_idx, right_col, right_idx, join_type, None,
        )
    }

    /// As [`make_hash_join`], but with `projection` embedded in the join — the shape
    /// `ProjectionPushdown` produces when it pushes a projection into the join
    /// instead of leaving a `ProjectionExec` above it.
    #[expect(clippy::too_many_arguments)]
    fn make_hash_join_projected(
        left: Arc<dyn ExecutionPlan>,
        right: Arc<dyn ExecutionPlan>,
        left_col: &str,
        left_idx: usize,
        right_col: &str,
        right_idx: usize,
        join_type: JoinType,
        projection: Option<Vec<usize>>,
    ) -> Arc<dyn ExecutionPlan> {
        let on: Vec<(
            Arc<dyn datafusion::physical_expr::PhysicalExpr>,
            Arc<dyn datafusion::physical_expr::PhysicalExpr>,
        )> = vec![(
            Arc::new(Column::new(left_col, left_idx)),
            Arc::new(Column::new(right_col, right_idx)),
        )];
        Arc::new(
            HashJoinExec::try_new(
                left,
                right,
                on,
                None,
                &join_type,
                projection,
                PartitionMode::CollectLeft,
                NullEquality::NullEqualsNothing,
                false,
            )
            .expect("valid HashJoinExec"),
        )
    }

    // -----------------------------------------------------------------------
    // Optimizer rule rewrite tests
    // -----------------------------------------------------------------------

    /// The rewrite must reproduce the schema of the join it replaces, including a
    /// projection the physical optimizer embedded into the join.
    ///
    /// `SELECT content FROM http_table WHERE request_path IN (SELECT …)` plans as a
    /// `LeftSemi` join whose projection keeps only `content`, so the join's output
    /// schema is narrower than the http side's. Without the projection restored, the
    /// rewritten node emits all 8 http columns and the query fails with an internal
    /// schema mismatch against its own logical plan.
    ///
    /// Regression test for #11009.
    #[test]
    fn test_embedded_join_projection_is_restored() {
        let http = make_http_exec();
        let build = make_memory_exec("request_path", &[Some("/users/pg")]);

        // `content` is index 4 of the http base table schema.
        let join = make_hash_join_projected(
            http,
            build,
            "request_path",
            0,
            "request_path",
            0,
            JoinType::LeftSemi,
            Some(vec![4]),
        );

        let expected_schema = join.schema();
        assert_eq!(
            expected_schema.fields().len(),
            1,
            "the join under test must project a single column"
        );

        let result = HttpParamsPushdown
            .optimize(join, &ConfigOptions::new())
            .expect("optimize should succeed");

        assert_eq!(
            result.schema(),
            expected_schema,
            "rewrite changed the plan's output schema: got [{}]",
            result
                .schema()
                .fields()
                .iter()
                .map(|f| f.name().as_str())
                .collect::<Vec<_>>()
                .join(", ")
        );
        // The deferred node is still what does the work, now under the projection.
        assert!(
            result
                .children()
                .first()
                .is_some_and(|child| child.downcast_ref::<HttpWithDeferredParamsExec>().is_some()),
            "expected HttpWithDeferredParamsExec beneath the restored projection, got {}",
            result.name()
        );
    }

    /// An embedded projection may also reorder columns. Restoring it by position is
    /// what keeps the values under each output column correct — emitting the http
    /// side's own order here would return `request_path` values in the `content`
    /// column for any consumer that binds columns by index.
    #[test]
    fn test_embedded_join_projection_preserves_column_order() {
        let http = make_http_exec();
        let build = make_memory_exec("request_path", &[Some("/users/pg")]);

        // Reversed relative to the http schema: content (4) before request_path (0).
        let join = make_hash_join_projected(
            http,
            build,
            "request_path",
            0,
            "request_path",
            0,
            JoinType::LeftSemi,
            Some(vec![4, 0]),
        );

        let expected_schema = join.schema();
        let result = HttpParamsPushdown
            .optimize(join, &ConfigOptions::new())
            .expect("optimize should succeed");

        assert_eq!(result.schema(), expected_schema);
        assert_eq!(
            result
                .schema()
                .fields()
                .iter()
                .map(|f| f.name().clone())
                .collect::<Vec<_>>(),
            vec!["content".to_string(), "request_path".to_string()]
        );
    }

    /// A join with no embedded projection must be rewritten to the bare deferred
    /// node — no projection wrapper, so `EXPLAIN` and downstream rules are unchanged.
    #[test]
    fn test_rewrite_without_join_projection_is_unwrapped() {
        let http = make_http_exec();
        let build = make_memory_exec("request_path", &[Some("/users/pg")]);

        let join = make_hash_join(
            http,
            build,
            "request_path",
            0,
            "request_path",
            0,
            JoinType::LeftSemi,
        );
        let expected_schema = join.schema();

        let result = HttpParamsPushdown
            .optimize(join, &ConfigOptions::new())
            .expect("optimize should succeed");

        assert!(
            result
                .downcast_ref::<HttpWithDeferredParamsExec>()
                .is_some(),
            "expected a bare HttpWithDeferredParamsExec, got {}",
            result.name()
        );
        assert_eq!(result.schema(), expected_schema);
    }

    #[test]
    fn test_left_semi_rewrite_produces_deferred_exec() {
        // LeftSemi: HttpExec on left, subquery on right
        let http = make_http_exec();
        let build = make_memory_exec("request_headers", &[Some("hdr1"), Some("hdr2")]);

        // request_headers is column index 3 in HttpExec schema, index 0 in build
        let join = make_hash_join(
            http,
            build,
            "request_headers",
            3,
            "request_headers",
            0,
            JoinType::LeftSemi,
        );

        let rule = HttpParamsPushdown;
        let result = rule
            .optimize(join, &ConfigOptions::new())
            .expect("optimize should succeed");

        // The top-level node should be HttpWithDeferredParamsExec
        assert!(
            result
                .downcast_ref::<HttpWithDeferredParamsExec>()
                .is_some(),
            "expected HttpWithDeferredParamsExec, got {}",
            result.name()
        );
        assert_eq!(
            result.children().len(),
            2,
            "should have http_side and build_side children"
        );
    }

    #[test]
    fn test_right_semi_rewrite_produces_deferred_exec() {
        // RightSemi: subquery on left, HttpExec on right
        let build = make_memory_exec("request_path", &[Some("/a"), Some("/b")]);
        let http = make_http_exec();

        // In RightSemi: left_col is from build, right_col is from HttpExec
        let join = make_hash_join(
            build,
            http,
            "request_path",
            0,
            "request_path",
            0,
            JoinType::RightSemi,
        );

        let rule = HttpParamsPushdown;
        let result = rule
            .optimize(join, &ConfigOptions::new())
            .expect("optimize should succeed");

        let deferred = result
            .downcast_ref::<HttpWithDeferredParamsExec>()
            .expect("expected HttpWithDeferredParamsExec");
        assert_eq!(deferred.col_name, "request_path");
    }

    #[test]
    fn test_no_rewrite_for_non_http_param_column() {
        // Join on "content" (not an HTTP request param column) — should not rewrite
        let http = make_http_exec();
        let build = make_memory_exec("content", &[Some("hello")]);

        let join = make_hash_join(
            http,
            build,
            "content",
            4, // content is at index 4 in HttpExec schema
            "content",
            0,
            JoinType::LeftSemi,
        );

        let rule = HttpParamsPushdown;
        let result = rule
            .optimize(Arc::clone(&join), &ConfigOptions::new())
            .expect("optimize should succeed");

        // Should remain a HashJoinExec (no rewrite)
        assert!(
            result.is::<HashJoinExec>(),
            "expected HashJoinExec unchanged, got {}",
            result.name()
        );
    }

    #[test]
    fn test_no_rewrite_without_http_exec() {
        // Both sides are memory — no HttpExec present
        let left = make_memory_exec("request_headers", &[Some("a")]);
        let right = make_memory_exec("request_headers", &[Some("b")]);

        let join = make_hash_join(
            left,
            right,
            "request_headers",
            0,
            "request_headers",
            0,
            JoinType::LeftSemi,
        );

        let rule = HttpParamsPushdown;
        let result = rule
            .optimize(Arc::clone(&join), &ConfigOptions::new())
            .expect("optimize should succeed");

        assert!(
            result.is::<HashJoinExec>(),
            "expected HashJoinExec unchanged when no HttpExec is present"
        );
    }

    #[test]
    fn test_inner_join_on_http_param_returns_error() {
        let http = make_http_exec();
        let build = make_memory_exec("request_headers", &[Some("hdr1")]);

        let join = make_hash_join(
            http,
            build,
            "request_headers",
            3,
            "request_headers",
            0,
            JoinType::Inner,
        );

        let rule = HttpParamsPushdown;
        let err = rule
            .optimize(join, &ConfigOptions::new())
            .expect_err("inner join on HTTP param should error");
        // The error is the user's only signal that this join would return wrong
        // rows, so it must be the planning error that names the column and the fix.
        match err {
            DataFusionError::Plan(message) => assert_eq!(
                message,
                "JOIN on HTTP request parameter column 'request_headers' is not supported. Use `WHERE request_headers IN (SELECT ...)` instead."
            ),
            other => panic!("expected a planning error naming the column, got {other:?}"),
        }
    }

    // -----------------------------------------------------------------------
    // materialize_string_values tests
    // -----------------------------------------------------------------------

    #[tokio::test]
    async fn test_materialize_filters_nulls_preserves_empties() {
        let plan = make_memory_exec(
            "val",
            &[
                Some("a"),
                None,
                Some(""),
                Some("b"),
                None,
                Some("a"),
                Some(""),
            ],
        );
        let ctx = Arc::new(TaskContext::default());

        let values = materialize_string_values(&plan, &ctx, 0)
            .await
            .expect("materialize should succeed");

        // NULLs are skipped, empty strings are preserved, duplicates are removed
        assert_eq!(values.len(), 3, "expected 3 unique values, got {values:?}");
        assert!(values.contains(&"a".to_string()));
        assert!(values.contains(&"b".to_string()));
        assert!(values.contains(&String::new()));
    }

    #[tokio::test]
    async fn test_materialize_deduplicates() {
        let plan = make_memory_exec(
            "val",
            &[Some("x"), Some("y"), Some("x"), Some("z"), Some("y")],
        );
        let ctx = Arc::new(TaskContext::default());

        let values = materialize_string_values(&plan, &ctx, 0)
            .await
            .expect("materialize should succeed");

        assert_eq!(values.len(), 3, "expected 3 unique values");
    }

    #[tokio::test]
    async fn test_materialize_empty_build_side() {
        let plan = make_memory_exec("val", &[]);
        let ctx = Arc::new(TaskContext::default());

        let values = materialize_string_values(&plan, &ctx, 0)
            .await
            .expect("materialize should succeed");

        assert!(values.is_empty(), "expected empty vec for empty input");
    }

    #[tokio::test]
    async fn test_materialize_all_nulls_returns_empty() {
        let plan = make_memory_exec("val", &[None, None, None]);
        let ctx = Arc::new(TaskContext::default());

        let values = materialize_string_values(&plan, &ctx, 0)
            .await
            .expect("materialize should succeed");

        assert!(values.is_empty(), "all-null input should produce empty vec");
    }

    // -----------------------------------------------------------------------
    // replace_http_exec_with_partitions tests
    // -----------------------------------------------------------------------

    #[test]
    fn test_replace_http_exec_expands_partitions() {
        let http = make_http_exec();
        let values = vec!["/v1".to_string(), "/v2".to_string(), "/v3".to_string()];

        let rewritten = replace_http_exec_with_expanded_params(&http, "request_path", &values)
            .expect("replace should succeed");

        let http_exec = find_http_exec(&rewritten).expect("should contain HttpExec");
        assert_eq!(
            http_exec.partitions().len(),
            3,
            "expected 3 partitions from 1 × 3 values"
        );

        // Verify each partition has the correct path value
        for (i, val) in values.iter().enumerate() {
            assert_eq!(
                http_exec.partitions()[i].0,
                Some(val.clone()),
                "partition {i} should have request_path={val}"
            );
        }
    }

    // -----------------------------------------------------------------------
    // contains_http_exec / find_http_exec utility tests
    // -----------------------------------------------------------------------

    #[test]
    fn test_contains_http_exec_positive() {
        let http = make_http_exec();
        assert!(contains_http_exec(&http), "should find HttpExec directly");

        // Wrapped in CoalescePartitionsExec
        let wrapped: Arc<dyn ExecutionPlan> = Arc::new(CoalescePartitionsExec::new(http));
        assert!(
            contains_http_exec(&wrapped),
            "should find HttpExec inside CoalescePartitionsExec"
        );
    }

    #[test]
    fn test_contains_http_exec_negative() {
        let mem = make_memory_exec("col", &[Some("val")]);
        assert!(
            !contains_http_exec(&mem),
            "should not find HttpExec in memory exec"
        );
    }

    /// Serve `{"ok":true}` to every request and return the server's URL.
    async fn start_json_server() -> Url {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("mock server should bind");
        let address = listener.local_addr().expect("mock server should have addr");
        tokio::spawn(async move {
            while let Ok((mut stream, _)) = listener.accept().await {
                tokio::spawn(async move {
                    let mut buffer = [0_u8; 1024];
                    let _ = stream.read(&mut buffer).await;
                    let body = r#"{"ok":true}"#;
                    let response = format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                        body.len()
                    );
                    let _ = stream.write_all(response.as_bytes()).await;
                });
            }
        });
        Url::parse(&format!("http://{address}/items")).expect("mock URL should be valid")
    }

    /// `CAST(... AS VARCHAR)` makes the subquery `Utf8View`, so the planner compares
    /// the `Utf8` request column through a cast that a projection on the HTTP side
    /// computes. The rewrite still sends one request per subquery value, whether the
    /// join collects its build side or hash-partitions both of its inputs.
    #[tokio::test]
    async fn test_in_subquery_of_casted_values_sends_one_request_per_value() {
        use arrow::array::AsArray;
        use datafusion::execution::SessionStateBuilder;
        use datafusion::prelude::{SessionConfig, SessionContext};

        let collect_left = SessionConfig::new().with_target_partitions(4);
        let partitioned = SessionConfig::new()
            .with_target_partitions(4)
            .set_usize(
                "datafusion.optimizer.hash_join_single_partition_threshold",
                0,
            )
            .set_usize(
                "datafusion.optimizer.hash_join_single_partition_threshold_rows",
                0,
            );
        for (mode, config) in [("CollectLeft", collect_left), ("Partitioned", partitioned)] {
            let provider = HttpTableProvider::new(
                start_json_server().await,
                Client::new(),
                "json".to_string(),
                false,
            )
            .enable_query_filters(1024);
            let state = SessionStateBuilder::new()
                .with_config(config)
                .with_default_features()
                .with_physical_optimizer_rule(Arc::new(HttpParamsPushdown))
                .build();
            let ctx = SessionContext::new_with_state(state);
            ctx.register_table("items", Arc::new(provider))
                .expect("table should register");
            ctx.sql("CREATE TABLE ids (id BIGINT) AS VALUES (1), (2)")
                .await
                .expect("ids table should plan")
                .collect()
                .await
                .expect("ids table should be created");

            let results = ctx
                .sql(
                    "SELECT request_query FROM items \
                     WHERE request_query IN (SELECT 'id=' || CAST(id AS VARCHAR) FROM ids)",
                )
                .await
                .expect("query should plan")
                .collect()
                .await
                .expect("query should execute");

            let mut request_queries: Vec<Option<&str>> = results
                .iter()
                .flat_map(|batch| batch.column(0).as_string::<i32>().iter())
                .collect();
            request_queries.sort_unstable();
            assert_eq!(
                request_queries,
                vec![Some("id=1"), Some("id=2")],
                "{mode} join"
            );
        }
    }
}
