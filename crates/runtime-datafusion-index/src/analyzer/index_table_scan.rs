/*
Copyright 2025 The Spice.ai OSS Authors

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

use std::{
    any::Any,
    cmp::Ordering,
    collections::HashSet,
    fmt,
    hash::{Hash, Hasher},
    sync::Arc,
};

use async_trait::async_trait;
use datafusion::{
    arrow::{
        datatypes::{Schema, SchemaRef},
        record_batch::RecordBatch,
    },
    catalog::Session,
    common::{
        DFSchemaRef, Statistics,
        tree_node::{Transformed, TreeNode, TreeNodeRecursion},
    },
    config::ConfigOptions,
    datasource::DefaultTableSource,
    error::{DataFusionError, Result},
    execution::{SendableRecordBatchStream, TaskContext},
    logical_expr::{
        Extension, LogicalPlan, UserDefinedLogicalNode, UserDefinedLogicalNodeCore,
        physical_planning_context::PhysicalPlanningContext,
    },
    optimizer::{OptimizerConfig, OptimizerRule},
    physical_plan::{
        ChildStats, DisplayAs, DisplayFormatType, Distribution, ExecutionPlan,
        InputDistributionRequirements, PhysicalExpr, ReplaceChildrenOptions, StatisticsArgs,
        StatisticsContext,
        execution_plan::{
            CardinalityEffect, InvariantLevel, LimitBehavior, check_default_invariants,
        },
        filter_pushdown::{
            ChildPushdownResult, FilterDescription, FilterPushdownPhase, FilterPushdownPropagation,
        },
        metrics::MetricsSet,
        projection::ProjectionExec,
        stream::RecordBatchStreamAdapter,
    },
    physical_planner::{ExtensionPlanner, PhysicalPlanner},
    prelude::Expr,
};
use futures::{StreamExt, TryStreamExt};
use itertools::Itertools;

use spice_table::{Index, SpiceTable};

/// [`OptimizerRule`] that looks for indexed tables and adds an [`IndexTableScanNode`].
#[derive(Debug, Default)]
pub struct IndexTableScanOptimizerRule {}

impl IndexTableScanOptimizerRule {
    #[must_use]
    pub fn new() -> Self {
        Self {}
    }
}

impl OptimizerRule for IndexTableScanOptimizerRule {
    fn name(&self) -> &'static str {
        "IndexTableScanOptimizerRule"
    }

    fn rewrite(
        &self,
        plan: LogicalPlan,
        _config: &dyn OptimizerConfig,
    ) -> Result<Transformed<LogicalPlan>> {
        plan.transform_down(|plan| match plan {
            LogicalPlan::Extension(extension) => {
                if extension
                    .node
                    .as_any()
                    .downcast_ref::<IndexTableScanNode>()
                    .is_some()
                {
                    Ok(Transformed::new(
                        LogicalPlan::Extension(extension),
                        false,
                        TreeNodeRecursion::Jump, // Don't process any further children of this sub-tree.
                    ))
                } else {
                    Ok(Transformed::no(LogicalPlan::Extension(extension)))
                }
            }
            LogicalPlan::TableScan(table_scan) => {
                let Some(default_source) = table_scan
                    .source
                    .downcast_ref::<DefaultTableSource>()
                else {
                    return Ok(Transformed::no(LogicalPlan::TableScan(table_scan)));
                };
                let underlying = Arc::clone(&default_source.table_provider);
                let Some(indexes) = underlying
                    .downcast_ref::<SpiceTable>()
                    .map(spice_table::SpiceTable::indexes)
                    .filter(|indexes| !indexes.is_empty())
                else {
                    return Ok(Transformed::no(LogicalPlan::TableScan(table_scan)));
                };
                let projected_schema = Arc::clone(&table_scan.projected_schema);

                // Filter to just the indexes that can be served by the projected schema
                let available_indexes: Vec<_> = indexes
                    .iter()
                    .filter(|index| {
                        // Check if all required columns for this index are in the projected schema
                        index
                            .required_columns()
                            .iter()
                            .all(|col| projected_schema.has_column_with_unqualified_name(col))
                    })
                    .cloned()
                    .collect();

                if available_indexes.is_empty() {
                    // No indexes can be served by the projected schema
                    let required_columns = indexes.iter().flat_map(|i| i.required_columns()).collect::<HashSet<_>>().into_iter().join(",");
                    let projected_schema_columns = projected_schema.fields().iter().map(|c| c.name()).join(",");
                    tracing::warn!(
                        "Could not index table {}, did not find expected columns [{required_columns}] in the projected schema [{projected_schema_columns}]",
                        table_scan.table_name.table(),
                    );
                    return Ok(Transformed::no(LogicalPlan::TableScan(table_scan)));
                }

                // Create new node with just the available indexes
                let new_node =
                    IndexTableScanNode::new(LogicalPlan::TableScan(table_scan), available_indexes);

                let plan = LogicalPlan::Extension(Extension {
                    node: Arc::new(new_node),
                });

                // We don't need to process the TableScan we just processed, so we jump to the next node.
                Ok(Transformed::new(plan, true, TreeNodeRecursion::Jump))
            }
            _ => Ok(Transformed::no(plan)),
        })
    }
}

#[derive(Debug)]
pub struct IndexTableScanNode {
    input: LogicalPlan,
    indexes: Vec<Arc<dyn Index + Send + Sync>>,
}

impl IndexTableScanNode {
    #[must_use]
    pub fn new(input: LogicalPlan, indexes: Vec<Arc<dyn Index + Send + Sync>>) -> Self {
        Self { input, indexes }
    }

    #[must_use]
    pub fn indexes(&self) -> &[Arc<dyn Index + Send + Sync>] {
        &self.indexes
    }
    #[must_use]
    pub fn input(&self) -> &LogicalPlan {
        &self.input
    }
}

impl Hash for IndexTableScanNode {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.input.hash(state);
        for index in &self.indexes {
            index.name().hash(state);
        }
    }
}

impl PartialEq for IndexTableScanNode {
    fn eq(&self, other: &Self) -> bool {
        self.input == other.input
            && self.indexes.iter().all(|index| {
                other
                    .indexes
                    .iter()
                    .any(|other_index| index.name() == other_index.name())
            })
    }
}

impl Eq for IndexTableScanNode {}

impl PartialOrd for IndexTableScanNode {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        self.input.partial_cmp(&other.input)
    }
}

impl UserDefinedLogicalNodeCore for IndexTableScanNode {
    fn name(&self) -> &'static str {
        "IndexTableScanNode"
    }

    fn inputs(&self) -> Vec<&LogicalPlan> {
        vec![&self.input]
    }

    fn schema(&self) -> &DFSchemaRef {
        self.input.schema()
    }

    fn expressions(&self) -> Vec<Expr> {
        Vec::new()
    }

    fn fmt_for_explain(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "IndexTableScanNode")?;
        for index in &self.indexes {
            write!(f, " index:{}", index.name())?;
        }
        Ok(())
    }

    /// Returns the necessary input columns for this node required to compute
    /// the columns in the output schema
    ///
    /// This is used for projection push-down when `DataFusion` has determined that
    /// only a subset of the output columns of this node are needed by its parents.
    /// This API is used to tell `DataFusion` which, if any, of the input columns are no longer
    /// needed.
    ///
    /// Return `None`, the default, if this information can not be determined.
    /// Returns `Some(_)` with the column indices for each child of this node that are
    /// needed to compute `output_columns`
    fn necessary_children_exprs(&self, output_columns: &[usize]) -> Option<Vec<Vec<usize>>> {
        // Since the input & output schema is the same, output columns require their corresponding index in the input columns.
        Some(vec![output_columns.to_vec()])
    }

    /// A list of output columns (e.g. the names of columns in
    /// `self.schema()`) for which predicates can not be pushed below
    /// this node without changing the output.
    ///
    /// By default, this returns all columns and thus prevents any
    /// predicates from being pushed below this node.
    fn prevent_predicate_push_down_columns(&self) -> HashSet<String> {
        // Allow filters for all columns to be pushed down
        HashSet::new()
    }

    fn with_exprs_and_inputs(&self, exprs: Vec<Expr>, inputs: Vec<LogicalPlan>) -> Result<Self> {
        if inputs.len() != 1 {
            return Err(DataFusionError::External(
                crate::Error::MultipleInputs {
                    input_len: inputs.len(),
                }
                .into(),
            ));
        }

        if !exprs.is_empty() {
            return Err(DataFusionError::External(
                crate::Error::NoExpressions {
                    expr_len: exprs.len(),
                }
                .into(),
            ));
        }

        let Some(input) = inputs.into_iter().next() else {
            unreachable!("should have one input");
        };

        Ok(Self {
            input,
            indexes: self.indexes.clone(),
        })
    }
}

/// On a versioned refresh the sink indexes the selected rows. A scan can
/// still compute derived columns, but must leave those external stores alone.
#[derive(Debug)]
pub struct DeferredIndexes(pub Vec<Arc<dyn Index + Send + Sync>>);

#[derive(Debug, Default)]
pub struct IndexTableScanExtensionPlanner {}

impl IndexTableScanExtensionPlanner {
    #[must_use]
    pub fn new() -> Self {
        Self {}
    }
}

#[async_trait]
impl ExtensionPlanner for IndexTableScanExtensionPlanner {
    async fn plan_extension(
        &self,
        _planner: &dyn PhysicalPlanner,
        node: &dyn UserDefinedLogicalNode,
        logical_inputs: &[&LogicalPlan],
        physical_inputs: &[Arc<dyn ExecutionPlan>],
        session_state: &dyn Session,
        _planning_ctx: &PhysicalPlanningContext,
    ) -> Result<Option<Arc<dyn ExecutionPlan>>> {
        let Some(index_table_scan_node) = node.as_any().downcast_ref::<IndexTableScanNode>() else {
            return Ok(None);
        };

        if logical_inputs.len() != 1 {
            return Err(datafusion::error::DataFusionError::Internal(format!(
                "IndexTableScanNode should have 1 logical input, got {}",
                logical_inputs.len()
            )));
        }

        if physical_inputs.len() != 1 {
            return Err(datafusion::error::DataFusionError::Internal(format!(
                "IndexTableScanNode should have 1 physical input, got {}",
                physical_inputs.len()
            )));
        }

        let input = Arc::clone(&physical_inputs[0]);
        let mut indexes = index_table_scan_node.indexes.clone();
        if let Some(deferred) = session_state.config().get_extension::<DeferredIndexes>() {
            // Keep the scan's schema check before any selection or cast,
            // even when all index writes move downstream.
            indexes.retain(|index| !deferred.0.iter().any(|pending| Arc::ptr_eq(index, pending)));
        }
        Ok(Some(Arc::new(IndexerExec::new(input, indexes))))
    }
}

#[derive(Debug)]
pub(crate) struct IndexerExec {
    input_exec: Arc<dyn ExecutionPlan>,
    indexes: Vec<Arc<dyn Index + Send + Sync>>,
}

impl IndexerExec {
    pub(crate) fn new(
        input_exec: Arc<dyn ExecutionPlan>,
        indexes: Vec<Arc<dyn Index + Send + Sync>>,
    ) -> Self {
        Self {
            input_exec,
            indexes,
        }
    }
}

impl IndexerExec {
    fn with_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        if children.len() != 1 {
            return Err(datafusion::error::DataFusionError::Internal(
                "IndexerExec requires exactly one input".to_string(),
            ));
        }
        let input = children.into_iter().next().ok_or_else(|| {
            datafusion::error::DataFusionError::Internal(
                "IndexerExec requires exactly one input".to_string(),
            )
        })?;
        Ok(Arc::new(Self {
            input_exec: input,
            indexes: self.indexes.clone(),
        }))
    }
}

impl DisplayAs for IndexerExec {
    fn fmt_as(&self, t: DisplayFormatType, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "IndexerExec")?;
        for index in &self.indexes {
            if matches!(t, DisplayFormatType::TreeRender) {
                writeln!(f, "index:{}", index.name())?;
            } else {
                write!(f, " index:{}", index.name())?;
            }
        }
        write!(f, " input:")?;
        self.input_exec.fmt_as(t, f)?;
        Ok(())
    }
}
#[deny(clippy::missing_trait_methods)]
impl ExecutionPlan for IndexerExec {
    /// Not serializable. Forwarding to the input would ship a plan without the
    /// indexing this node adds, so a remote executor would silently skip it.
    fn try_to_proto(
        &self,
        _ctx: &datafusion::physical_plan::proto::ExecutionPlanEncodeCtx<'_>,
    ) -> datafusion::common::Result<Option<datafusion_proto::protobuf::PhysicalPlanNode>> {
        Ok(None)
    }

    fn with_preserve_order(&self, _preserve_order: bool) -> Option<Arc<dyn ExecutionPlan>> {
        None
    }

    fn downcast_delegate(&self) -> Option<&dyn ExecutionPlan> {
        None
    }

    fn name(&self) -> &'static str {
        "IndexerExec"
    }

    fn static_name() -> &'static str
    where
        Self: Sized,
    {
        "IndexerExec"
    }

    fn schema(&self) -> SchemaRef {
        Arc::clone(self.properties().eq_properties.schema())
    }

    fn properties(&self) -> &Arc<datafusion::physical_plan::PlanProperties> {
        self.input_exec.properties()
    }

    fn check_invariants(&self, check: InvariantLevel) -> Result<()> {
        check_default_invariants(self, check)
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.input_exec]
    }

    fn required_input_ordering(
        &self,
    ) -> Vec<Option<datafusion::physical_expr::OrderingRequirements>> {
        vec![None; self.children().len()]
    }

    /// Require single partition input to ensure limit is correctly applied before indexing.
    /// This also allows the indexer to manage its own thread pool/batching optimally
    /// and avoid thread contention and overhead when processing small batches in parallel.
    fn required_input_distribution(&self) -> Vec<Distribution> {
        vec![Distribution::SinglePartition]
    }

    /// See [`Self::required_input_distribution`]: the input must be a single partition.
    fn input_distribution_requirements(&self) -> InputDistributionRequirements {
        InputDistributionRequirements::new(vec![Distribution::SinglePartition])
    }

    fn dynamic_expressions_produced(&self) -> Vec<Arc<dyn PhysicalExpr>> {
        Vec::new()
    }

    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    fn maintains_input_order(&self) -> Vec<bool> {
        vec![true; self.children().len()]
    }

    /// Prevents the introduction of additional `RepartitionExec` that does not support limit pushdown
    fn benefits_from_input_partitioning(&self) -> Vec<bool> {
        vec![false]
    }

    fn repartitioned(
        &self,
        _target_partitions: usize,
        _config: &ConfigOptions,
    ) -> Result<Option<Arc<dyn ExecutionPlan>>> {
        Ok(None)
    }

    fn reset_state(self: Arc<Self>) -> Result<Arc<dyn ExecutionPlan>> {
        let children = self.children().into_iter().cloned().collect();
        self.with_children(children)
    }

    fn replace_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
        _options: ReplaceChildrenOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        // `properties()` is always read from the input, so there is nothing to keep or recompute.
        self.with_children(children)
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        self.with_children(children)
    }

    fn with_new_children_and_same_properties(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        self.with_children(children)
    }

    fn supports_limit_pushdown(&self) -> bool {
        true
    }

    // Allow optimizer to push limits through to inputs
    fn limit_behavior(&self) -> LimitBehavior {
        LimitBehavior::MoveToInput
    }

    fn cardinality_effect(&self) -> CardinalityEffect {
        CardinalityEffect::Equal
    }

    fn try_pushdown_sort(
        &self,
        _order: &[datafusion::physical_expr::PhysicalSortExpr],
    ) -> Result<datafusion::physical_plan::SortOrderPushdownResult<Arc<dyn ExecutionPlan>>> {
        Ok(datafusion::physical_plan::SortOrderPushdownResult::Unsupported)
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> datafusion::error::Result<SendableRecordBatchStream> {
        let schema = self.input_exec.schema();
        let stream = self.input_exec.execute(partition, context)?;
        let indexes = self.indexes.clone();
        let advertised_schema = Arc::clone(&schema);
        let stream = stream
            .and_then(move |batch| {
                let indexes = indexes.clone();
                let advertised_schema = Arc::clone(&advertised_schema);
                async move {
                    let b = batch;

                    // Verify the incoming batch fields match the advertised schema.
                    // Ignore field and schema-level metadata.
                    if let Err(e) = arrow_tools::schema::verify_schema(
                        advertised_schema.fields(),
                        b.schema().fields(),
                    ) {
                        let exp = schema_signature(advertised_schema.as_ref());
                        let got = schema_signature(b.schema().as_ref());
                        return Err(DataFusionError::Execution(format!(
                            "Input stream produced batch with unexpected schema ({e}). \
                            Expected fields ({}): {} \
                            Got fields ({}): {}",
                            advertised_schema.fields().len(),
                            exp,
                            b.schema().fields().len(),
                            got,
                        )));
                    }

                    index_batch(&indexes, b).await
                }
            })
            .boxed();
        Ok(Box::pin(RecordBatchStreamAdapter::new(schema, stream)))
    }

    fn metrics(&self) -> Option<MetricsSet> {
        self.input_exec.metrics()
    }

    fn partition_statistics(&self, partition: Option<usize>) -> Result<Arc<Statistics>> {
        StatisticsContext::new().compute(
            self.input_exec.as_ref(),
            &StatisticsArgs::new().with_partition(partition),
        )
    }

    fn child_stats_requests(&self, partition: Option<usize>) -> Vec<ChildStats> {
        vec![ChildStats::At(partition)]
    }

    /// Indexing neither adds nor removes rows, so the input's statistics hold unchanged.
    fn statistics_from_inputs(
        &self,
        input_stats: &[Arc<Statistics>],
        _args: &StatisticsArgs,
    ) -> Result<Arc<Statistics>> {
        input_stats.first().map(Arc::clone).ok_or_else(|| {
            DataFusionError::Internal("IndexerExec requires exactly one input".to_string())
        })
    }

    fn with_fetch(&self, limit: Option<usize>) -> Option<Arc<dyn ExecutionPlan>> {
        // Propagate the fetch limit to the child input if it supports it
        if let Some(child_with_fetch) = self.input_exec.with_fetch(limit) {
            return Some(Arc::new(Self::new(child_with_fetch, self.indexes.clone())));
        }
        None
    }

    fn fetch(&self) -> Option<usize> {
        self.input_exec.fetch()
    }

    fn try_swapping_with_projection(
        &self,
        _projection: &ProjectionExec,
    ) -> Result<Option<Arc<dyn ExecutionPlan>>> {
        Ok(None)
    }

    fn gather_filters_for_pushdown(
        &self,
        _phase: FilterPushdownPhase,
        parent_filters: Vec<Arc<dyn PhysicalExpr>>,
        _config: &ConfigOptions,
    ) -> Result<FilterDescription> {
        FilterDescription::from_children(parent_filters, &self.children())
    }

    fn handle_child_pushdown_result(
        &self,
        _phase: FilterPushdownPhase,
        child_pushdown_result: ChildPushdownResult,
        _config: &ConfigOptions,
    ) -> Result<FilterPushdownPropagation<Arc<dyn ExecutionPlan>>> {
        Ok(FilterPushdownPropagation::if_all(child_pushdown_result))
    }

    fn with_new_state(&self, _state: Arc<dyn Any + Send + Sync>) -> Option<Arc<dyn ExecutionPlan>> {
        None
    }
}

impl DeferredIndexes {
    /// Index selected versions in order. A zero-row selection still reaches
    /// the sink, but cannot supply columns omitted by a projected refresh.
    #[must_use]
    pub fn index_selected(
        self: Arc<Self>,
        input: SendableRecordBatchStream,
    ) -> SendableRecordBatchStream {
        let schema = input.schema();
        let stream = input.and_then(move |batch| {
            let indexes = Arc::clone(&self);
            async move {
                if batch.num_rows() == 0 {
                    return Ok(batch);
                }
                index_batch(&indexes.0, batch).await
            }
        });
        Box::pin(RecordBatchStreamAdapter::new(schema, stream))
    }

    /// Only a complete document can restore a missing index entry. A
    /// projected re-read may match the stored key and time while omitting
    /// the very columns whose terms we would replace.
    #[must_use]
    pub fn for_replay(&self, schema: &Schema) -> Option<Arc<Self>> {
        let indexes: Vec<_> = self
            .0
            .iter()
            .filter(|index| {
                index
                    .required_columns()
                    .iter()
                    .all(|name| schema.index_of(name).is_ok())
            })
            .cloned()
            .collect();
        (!indexes.is_empty()).then(|| Arc::new(Self(indexes)))
    }

    /// Reapply stored rows to external indexes without writing them again.
    ///
    /// # Errors
    ///
    /// Returns any index computation or schema error to the refresh.
    pub async fn replay(&self, batch: RecordBatch) -> Result<()> {
        index_batch(&self.0, batch).await.map(|_| ())
    }
}

async fn index_batch(
    indexes: &[Arc<dyn Index + Send + Sync>],
    mut b: RecordBatch,
) -> Result<RecordBatch> {
    // Each index consumes the record batch and produces a new record batch with
    // the same schema. The indexes are executed in order, with the output of the
    // first index becoming the input of the second, etc.
    for idx in indexes {
        let schema_before = b.schema();
        let mut out = idx.compute_index(vec![b]).await?;

        match out.len() {
            1 => {
                b = out
                    .pop()
                    .unwrap_or_else(|| unreachable!("length is checked"));
                if let Err(e) =
                    arrow_tools::schema::verify_schema(schema_before.fields(), b.schema().fields())
                {
                    let exp = schema_signature(schema_before.as_ref());
                    let got = schema_signature(b.schema().as_ref());
                    return Err(DataFusionError::Execution(format!(
                        "Index {} changed schema ({e}). \
                        Expected fields ({}): {} \
                        Got fields ({}): {}",
                        idx.name(),
                        schema_before.fields().len(),
                        exp,
                        b.schema().fields().len(),
                        got,
                    )));
                }
            }
            0 => {
                return Err(DataFusionError::Execution(format!(
                    "Index {} produced no record batch",
                    idx.name()
                )));
            }
            _ => {
                return Err(DataFusionError::Execution(format!(
                    "Index {} produced {} record batches; expected 1",
                    idx.name(),
                    out.len()
                )));
            }
        }
    }

    Ok(b)
}

/// Returns a human-readable summary of schema fields for use in error messages.
/// Intentionally omits field metadata so that the output reflects only the structural
/// shape (name, type, nullability) — this keeps error messages readable and avoids
/// exposing internal index metadata to users.
fn schema_signature(s: &Schema) -> String {
    use std::fmt::Write;
    let mut buf = String::new();
    for (i, f) in s.fields().iter().enumerate() {
        if i > 0 {
            buf.push_str(", ");
        }
        let _ = write!(
            &mut buf,
            "{}: {:?}{}",
            f.name(),
            f.data_type(),
            if f.is_nullable() { "?" } else { "" }
        );
    }
    buf
}

#[cfg(test)]
mod test {
    use std::{
        any::Any,
        sync::{
            Arc,
            atomic::{AtomicUsize, Ordering},
        },
    };

    use async_trait::async_trait;
    use datafusion::{
        arrow::{
            self,
            array::{ArrayRef, Int64Array, RecordBatch, StringArray},
            datatypes::{DataType, Field, Schema},
        },
        catalog::Session,
        catalog::{MemTable, TableProvider},
        error::DataFusionError,
        execution::{SessionStateBuilder, context::QueryPlanner},
        logical_expr::LogicalPlan,
        physical_plan::ExecutionPlan,
        physical_planner::{DefaultPhysicalPlanner, PhysicalPlanner},
        prelude::SessionContext,
    };

    use crate::analyzer::{IndexTableScanExtensionPlanner, IndexTableScanOptimizerRule};
    use spice_table::{Index, IndexLayer, SpiceTable};

    #[derive(Debug, Default)]
    pub struct TestQueryPlanner {}

    impl TestQueryPlanner {
        #[must_use]
        pub fn new() -> Self {
            Self {}
        }
    }

    #[async_trait]
    impl QueryPlanner for TestQueryPlanner {
        async fn create_physical_plan(
            &self,
            logical_plan: &LogicalPlan,
            session_state: &dyn Session,
        ) -> datafusion::error::Result<Arc<dyn ExecutionPlan>> {
            let physical_planner = DefaultPhysicalPlanner::with_extension_planners(vec![Arc::new(
                IndexTableScanExtensionPlanner::new(),
            )]);
            physical_planner
                .create_physical_plan(logical_plan, session_state)
                .await
        }
    }

    pub struct TestIndex {
        required_cols: Vec<String>,
        #[expect(clippy::type_complexity)]
        compute_index_cb: Option<fn(Vec<RecordBatch>) -> Result<Vec<RecordBatch>, DataFusionError>>,
        calls: AtomicUsize,
    }

    impl TestIndex {
        #[expect(clippy::type_complexity)]
        fn new(
            required_cols: Vec<String>,
            compute_index_cb: Option<
                fn(Vec<RecordBatch>) -> Result<Vec<RecordBatch>, DataFusionError>,
            >,
        ) -> Self {
            Self {
                required_cols,
                compute_index_cb,
                calls: AtomicUsize::default(),
            }
        }

        fn compute_index_calls(&self) -> usize {
            self.calls.load(Ordering::SeqCst)
        }
    }

    impl std::fmt::Debug for TestIndex {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.debug_struct("TestIndex")
                .field("required_cols", &self.required_cols)
                .finish_non_exhaustive()
        }
    }

    #[async_trait]
    impl Index for TestIndex {
        async fn prepare_publish(
            &self,
        ) -> datafusion::error::Result<Option<Box<dyn spice_table::PreparedPublication>>> {
            Ok(None)
        }

        fn publication(&self, _window: spice_table::WriteWindow) -> spice_table::IndexPublication {
            spice_table::IndexPublication::AsItWrites
        }
        fn name(&self) -> &'static str {
            "s3_vector_index"
        }

        fn as_any(&self) -> &dyn Any {
            self
        }

        fn required_columns(&self) -> Vec<String> {
            self.required_cols.clone()
        }

        async fn compute_index(
            &self,
            batches: Vec<RecordBatch>,
        ) -> Result<Vec<RecordBatch>, DataFusionError> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            if let Some(compute_index_cb) = self.compute_index_cb {
                return compute_index_cb(batches);
            }
            Ok(batches)
        }
    }

    fn get_ctx() -> SessionContext {
        let state = SessionStateBuilder::new()
            .with_default_features()
            .with_query_planner(Arc::new(TestQueryPlanner::new()))
            .with_optimizer_rule(Arc::new(IndexTableScanOptimizerRule::new()))
            .build();

        SessionContext::new_with_state(state)
    }

    fn test_schema() -> Arc<Schema> {
        Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("region", DataType::Utf8, false),
            Field::new("value", DataType::Int64, false),
        ]))
    }

    fn test_empty_batch() -> RecordBatch {
        let empty_columns: Vec<ArrayRef> = test_schema()
            .fields()
            .iter()
            .map(|f| arrow::array::new_empty_array(f.data_type()))
            .collect();

        RecordBatch::try_new(test_schema(), empty_columns).expect("valid batch")
    }

    fn mem_table() -> Arc<dyn TableProvider> {
        let empty_batch = test_empty_batch();
        let mem_table = Arc::new(
            MemTable::try_new(empty_batch.schema(), vec![vec![empty_batch]]).expect("valid table"),
        );
        mem_table as Arc<dyn TableProvider>
    }

    fn index_table(
        index: Arc<dyn Index + Send + Sync>,
        table: Arc<dyn TableProvider>,
    ) -> Arc<dyn TableProvider> {
        (SpiceTable::over(Arc::new(IndexLayer::new().add_index(index)), table))
            as Arc<dyn TableProvider>
    }

    fn test_one_row_batch() -> RecordBatch {
        use datafusion::arrow::array::{Int64Array, StringArray};
        let schema = test_schema();
        let id: ArrayRef = Arc::new(Int64Array::from(vec![1]));
        let region: ArrayRef = Arc::new(StringArray::from(vec!["A"]));
        let value: ArrayRef = Arc::new(Int64Array::from(vec![10]));
        RecordBatch::try_new(schema, vec![id, region, value]).expect("valid batch")
    }

    fn mem_table_from_batches(batches: Vec<RecordBatch>) -> Arc<dyn TableProvider> {
        let schema = batches[0].schema();
        Arc::new(MemTable::try_new(schema, vec![batches]).expect("valid table"))
            as Arc<dyn TableProvider>
    }

    fn one_row_batch() -> RecordBatch {
        let schema = test_schema();
        let id: ArrayRef = Arc::new(Int64Array::from(vec![1]));
        let region: ArrayRef = Arc::new(StringArray::from(vec!["A"]));
        let value: ArrayRef = Arc::new(Int64Array::from(vec![10]));
        RecordBatch::try_new(schema, vec![id, region, value]).expect("valid batch")
    }

    #[tokio::test]
    async fn optimizer_rule_happy_path() {
        let ctx = get_ctx();
        let index = Arc::new(TestIndex::new(vec!["id".to_string()], None));
        let index_table = index_table(
            Arc::clone(&index) as Arc<dyn Index + Send + Sync>,
            mem_table(),
        );

        ctx.register_table("test_idx_table", index_table)
            .expect("valid table");

        let df = ctx.table("test_idx_table").await.expect("valid");

        let _results = df.collect().await.expect("should complete");
        assert_eq!(1, index.compute_index_calls());
    }

    #[tokio::test]
    async fn optimizer_rule_indexer_error() {
        let ctx = get_ctx();
        let index = Arc::new(TestIndex::new(
            vec!["id".to_string()],
            Some(|_| {
                Err(DataFusionError::Execution(
                    "Some error while indexing".to_string(),
                ))
            }),
        ));
        let index_table = index_table(
            Arc::clone(&index) as Arc<dyn Index + Send + Sync>,
            mem_table(),
        );

        ctx.register_table("test_idx_table", index_table)
            .expect("valid table");

        let df = ctx.table("test_idx_table").await.expect("valid");

        let err = df
            .collect()
            .await
            .expect_err("should return an error on indexing");
        assert!(matches!(err, DataFusionError::Execution(_)));
        assert_eq!(
            err.to_string(),
            "Execution error: Some error while indexing".to_string()
        );
        assert_eq!(1, index.compute_index_calls());
    }

    #[tokio::test]
    async fn pipelines_multiple_indexes_in_order_and_passes_batch() {
        let ctx = get_ctx();

        // index #1: set value column to 100
        let idx1 = Arc::new(TestIndex::new(
            vec!["id".to_string()],
            Some(|batches| {
                let b = batches.into_iter().next().expect("one batch in");
                let id = Arc::clone(b.column(0));
                let region = Arc::clone(b.column(1));
                let new_value: ArrayRef =
                    Arc::new(datafusion::arrow::array::Int64Array::from(vec![100]));
                let out = RecordBatch::try_new(b.schema(), vec![id, region, new_value])
                    .map_err(|e| DataFusionError::Execution(e.to_string()))?;
                Ok(vec![out])
            }),
        ));

        // index #2: assert it sees 100, then set to 200
        let idx2 = Arc::new(TestIndex::new(
            vec!["id".to_string()],
            Some(|batches| {
                let b = batches.into_iter().next().expect("one batch in");
                let v = b
                    .column(2)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .expect("valid array")
                    .value(0);
                if v != 100 {
                    return Err(DataFusionError::Execution(format!("expected 100, got {v}")));
                }
                let id = Arc::clone(b.column(0));
                let region = Arc::clone(b.column(1));
                let new_value: ArrayRef =
                    Arc::new(datafusion::arrow::array::Int64Array::from(vec![200]));
                let out = RecordBatch::try_new(b.schema(), vec![id, region, new_value])
                    .map_err(|e| DataFusionError::Execution(e.to_string()))?;
                Ok(vec![out])
            }),
        ));

        // table with a single non-empty batch so we can assert data changes
        let table = mem_table_from_batches(vec![test_one_row_batch()]);

        // build an IndexedTableProvider with *two* indexes, in order
        let provider = SpiceTable::over(
            Arc::new(
                IndexLayer::new()
                    .add_index(Arc::clone(&idx1) as Arc<dyn Index + Send + Sync>)
                    .add_index(Arc::clone(&idx2) as Arc<dyn Index + Send + Sync>),
            ),
            table,
        );

        ctx.register_table("pipeline_idx_table", provider as Arc<dyn TableProvider>)
            .expect("valid table");

        let df = ctx.table("pipeline_idx_table").await.expect("valid");
        let results = df.collect().await.expect("should complete");
        assert_eq!(results.len(), 1);
        let out = &results[0];

        // final value should be 200 (idx2 saw 100 from idx1 and set to 200)
        let out_val = out
            .column(2)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("valid array")
            .value(0);
        assert_eq!(out_val, 200);

        // each index called exactly once
        assert_eq!(1, idx1.compute_index_calls());
        assert_eq!(1, idx2.compute_index_calls());
    }

    #[tokio::test]
    async fn pipeline_errors_when_index_returns_zero_batches() {
        let ctx = get_ctx();

        // index returns zero batches (violates contract)
        let bad_idx = Arc::new(TestIndex::new(vec!["id".to_string()], Some(|_| Ok(vec![]))));

        let table = mem_table(); // empty batch is fine; the error is from the index
        let provider = SpiceTable::over(
            Arc::new(
                IndexLayer::new().add_index(Arc::clone(&bad_idx) as Arc<dyn Index + Send + Sync>),
            ),
            table,
        );

        ctx.register_table("zero_batches_idx_table", provider as Arc<dyn TableProvider>)
            .expect("valid table");

        let df = ctx.table("zero_batches_idx_table").await.expect("valid");
        let err = df
            .collect()
            .await
            .expect_err("should error due to zero batches");
        assert_eq!(
            err.to_string(),
            "Execution error: Index s3_vector_index produced no record batch"
        );
        assert_eq!(1, bad_idx.compute_index_calls());
    }

    #[tokio::test]
    async fn pipeline_errors_when_index_returns_multiple_batches() {
        let ctx = get_ctx();

        // index returns two batches (violates contract)
        let bad_idx = Arc::new(TestIndex::new(
            vec!["id".to_string()],
            Some(|batches| {
                let b = batches.into_iter().next().expect("one batch in");
                Ok(vec![b.clone(), b])
            }),
        ));

        let table = mem_table(); // any input works
        let provider = SpiceTable::over(
            Arc::new(
                IndexLayer::new().add_index(Arc::clone(&bad_idx) as Arc<dyn Index + Send + Sync>),
            ),
            table,
        );

        ctx.register_table(
            "multi_batches_idx_table",
            provider as Arc<dyn TableProvider>,
        )
        .expect("valid table");

        let df = ctx.table("multi_batches_idx_table").await.expect("valid");
        let err = df
            .collect()
            .await
            .expect_err("should error due to multiple batches");
        assert_eq!(
            err.to_string(),
            "Execution error: Index s3_vector_index produced 2 record batches; expected 1"
        );
        assert_eq!(1, bad_idx.compute_index_calls());
    }

    #[tokio::test]
    async fn pipeline_stops_when_later_index_errors() {
        let ctx = get_ctx();

        let pass_through = Arc::new(TestIndex::new(vec!["id".to_string()], None));
        let failing = Arc::new(TestIndex::new(
            vec!["id".to_string()],
            Some(|_| Err(DataFusionError::Execution("boom".to_string()))),
        ));

        let table = mem_table_from_batches(vec![test_one_row_batch()]);
        let provider = SpiceTable::over(
            Arc::new(
                IndexLayer::new()
                    .add_index(Arc::clone(&pass_through) as Arc<dyn Index + Send + Sync>)
                    .add_index(Arc::clone(&failing) as Arc<dyn Index + Send + Sync>),
            ),
            table,
        );

        ctx.register_table("late_fail_idx_table", provider as Arc<dyn TableProvider>)
            .expect("valid table");

        let df = ctx.table("late_fail_idx_table").await.expect("valid");
        let err = df
            .collect()
            .await
            .expect_err("should error from second index");
        assert_eq!("Execution error: boom", err.to_string());

        // first ran once, second ran once
        assert_eq!(1, pass_through.compute_index_calls());
        assert_eq!(1, failing.compute_index_calls());
    }

    #[tokio::test]
    async fn pipeline_errors_when_index_changes_datatype() {
        let ctx = get_ctx();

        // Index that changes the type of "value" from Int64 -> Utf8
        let idx = Arc::new(TestIndex::new(
            vec!["id".to_string()],
            Some(|batches| {
                let b = batches.into_iter().next().expect("one batch");
                // reuse id & region; replace value with Utf8
                let id = Arc::clone(b.column(0));
                let region = Arc::clone(b.column(1));
                let new_value: ArrayRef = Arc::new(StringArray::from(vec!["10"]));
                let new_schema = Arc::new(Schema::new(vec![
                    Field::new("id", DataType::Int64, false),
                    Field::new("region", DataType::Utf8, false),
                    Field::new("value", DataType::Utf8, false),
                ]));
                let out = RecordBatch::try_new(new_schema, vec![id, region, new_value])
                    .map_err(|e| DataFusionError::Execution(e.to_string()))?;
                Ok(vec![out])
            }),
        ));

        let table = mem_table_from_batches(vec![one_row_batch()]);
        let provider = SpiceTable::over(
            Arc::new(IndexLayer::new().add_index(Arc::clone(&idx) as Arc<dyn Index + Send + Sync>)),
            table,
        );
        ctx.register_table("schema_change_type", provider as Arc<dyn TableProvider>)
            .expect("valid");

        let df = ctx.table("schema_change_type").await.expect("valid");
        let err = df
            .collect()
            .await
            .expect_err("should error due to schema change");
        let msg = err.to_string();

        assert!(msg.contains("changed schema"));
        assert!(msg.contains("Expected fields"));
        assert!(msg.contains("Got fields"));
        assert!(msg.contains("value: Int64")); // from expected
        assert!(msg.contains("value: Utf8")); // from got

        assert_eq!(1, idx.compute_index_calls());
    }

    #[tokio::test]
    async fn pipeline_errors_when_index_adds_or_drops_columns() {
        let ctx = get_ctx();

        // Index that adds a new column "extra"
        let idx_add = Arc::new(TestIndex::new(
            vec!["id".to_string()],
            Some(|batches| {
                let b = batches.into_iter().next().expect("one batch");
                let id = Arc::clone(b.column(0));
                let region = Arc::clone(b.column(1));
                let value = Arc::clone(b.column(2));
                let extra: ArrayRef = Arc::new(Int64Array::from(vec![999]));
                let new_schema = Arc::new(Schema::new(vec![
                    Field::new("id", DataType::Int64, false),
                    Field::new("region", DataType::Utf8, false),
                    Field::new("value", DataType::Int64, false),
                    Field::new("extra", DataType::Int64, false),
                ]));
                let out = RecordBatch::try_new(new_schema, vec![id, region, value, extra])
                    .map_err(|e| DataFusionError::Execution(e.to_string()))?;
                Ok(vec![out])
            }),
        ));

        let table = mem_table_from_batches(vec![one_row_batch()]);
        let provider = SpiceTable::over(
            Arc::new(
                IndexLayer::new().add_index(Arc::clone(&idx_add) as Arc<dyn Index + Send + Sync>),
            ),
            table,
        );

        ctx.register_table("schema_change_add", provider as Arc<dyn TableProvider>)
            .expect("valid");

        let df = ctx.table("schema_change_add").await.expect("valid");
        let err = df
            .collect()
            .await
            .expect_err("should error due to schema change");
        let msg = err.to_string();

        assert!(msg.contains("changed schema"));
        assert!(msg.contains("Expected fields (3)"));
        assert!(msg.contains("Got fields (4)"));
        assert!(msg.contains("extra: Int64"));

        assert_eq!(1, idx_add.compute_index_calls());
    }

    /// Regression test for #10223: a field-level metadata difference (e.g. FTS attaching
    /// metadata to indexed fields) must not trigger a false "unexpected schema" error.
    /// Arrow's `Field` `PartialEq` includes field-level metadata, so the old `fields() != fields()`
    /// check would fail even when names, types, and nullability are identical.
    #[tokio::test]
    async fn pipeline_tolerates_field_level_metadata_difference() {
        let ctx = get_ctx();

        // Index callback that rebuilds the batch with extra field-level metadata on one field,
        // simulating what FTS does when it marks indexed columns. The column data is identical;
        // only the metadata attached to the Field differs.
        let idx = Arc::new(TestIndex::new(
            vec!["id".to_string()],
            Some(|batches| {
                let b = batches.into_iter().next().expect("one batch");
                // Rebuild the schema with metadata added to the first field only.
                let new_fields: Vec<Field> = b
                    .schema()
                    .fields()
                    .iter()
                    .enumerate()
                    .map(|(i, f)| {
                        if i == 0 {
                            let mut meta = f.metadata().clone();
                            meta.insert("fts_index_marker".to_string(), "enabled".to_string());
                            f.as_ref().clone().with_metadata(meta)
                        } else {
                            f.as_ref().clone()
                        }
                    })
                    .collect();
                let new_schema = Arc::new(Schema::new(new_fields));
                let columns: Vec<ArrayRef> = (0..b.num_columns())
                    .map(|i| Arc::clone(b.column(i)))
                    .collect();
                let out = RecordBatch::try_new(new_schema, columns)
                    .map_err(|e| DataFusionError::Execution(e.to_string()))?;
                Ok(vec![out])
            }),
        ));

        let table = mem_table_from_batches(vec![one_row_batch()]);
        let provider = SpiceTable::over(
            Arc::new(IndexLayer::new().add_index(Arc::clone(&idx) as Arc<dyn Index + Send + Sync>)),
            table,
        );

        ctx.register_table("field_meta_diff_table", provider as Arc<dyn TableProvider>)
            .expect("valid");

        let df = ctx.table("field_meta_diff_table").await.expect("valid");
        // Must succeed — field-level metadata differences are benign.
        let results = df
            .collect()
            .await
            .expect("field-level metadata difference should not error");
        assert_eq!(results.len(), 1);
        assert_eq!(1, idx.compute_index_calls());
    }

    /// Regression test for #10223: a metadata-only schema difference introduced
    /// by the index must not trigger a false "changed schema" error.
    /// This test rebuilds the output `RecordBatch` with identical fields and
    /// columns but additional schema-level metadata.
    #[tokio::test]
    async fn pipeline_tolerates_metadata_only_schema_difference() {
        let ctx = get_ctx();

        // Index callback that rebuilds the batch with extra schema-level metadata.
        // The fields and column data are identical; only schema metadata differs.
        let idx = Arc::new(TestIndex::new(
            vec!["id".to_string()],
            Some(|batches| {
                let b = batches.into_iter().next().expect("one batch");
                let mut metadata = b.schema().metadata().clone();
                metadata.insert("extra_key".to_string(), "extra_value".to_string());
                let new_schema =
                    Arc::new(Schema::new(b.schema().fields().to_vec()).with_metadata(metadata));
                let columns: Vec<ArrayRef> = (0..b.num_columns())
                    .map(|i| Arc::clone(b.column(i)))
                    .collect();
                let out = RecordBatch::try_new(new_schema, columns)
                    .map_err(|e| DataFusionError::Execution(e.to_string()))?;
                Ok(vec![out])
            }),
        ));

        let table = mem_table_from_batches(vec![one_row_batch()]);
        let provider = SpiceTable::over(
            Arc::new(IndexLayer::new().add_index(Arc::clone(&idx) as Arc<dyn Index + Send + Sync>)),
            table,
        );

        ctx.register_table("metadata_diff_table", provider as Arc<dyn TableProvider>)
            .expect("valid");

        let df = ctx.table("metadata_diff_table").await.expect("valid");
        // Must succeed — metadata-only differences are benign.
        let results = df
            .collect()
            .await
            .expect("metadata-only difference should not error");
        assert_eq!(results.len(), 1);
        assert_eq!(1, idx.compute_index_calls());
    }
}
