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

//! Bind HTTP request parameters before opening a caching scan. Decorrelation
//! would otherwise turn them into joins above a scan that has already chosen
//! its request. Keep the subqueries as inputs so they run once per execution,
//! including when the same plan is reused.

use std::{fmt, sync::Arc};

use async_trait::async_trait;
use datafusion::{
    catalog::Session,
    common::{
        DFSchemaRef,
        tree_node::{Transformed, TreeNode, TreeNodeRecursion},
    },
    datasource::DefaultTableSource,
    error::{DataFusionError, Result},
    execution::{SendableRecordBatchStream, SessionState, TaskContext},
    logical_expr::{
        Expr, Extension, Filter, LogicalPlan, Operator, Subquery, UserDefinedLogicalNode,
        UserDefinedLogicalNodeCore, lit,
        physical_planning_context::PhysicalPlanningContext,
        utils::{conjunction, split_conjunction},
    },
    optimizer::{ApplyOrder, OptimizerConfig, OptimizerRule},
    physical_expr::EquivalenceProperties,
    physical_plan::{
        DisplayAs, DisplayFormatType, ExecutionPlan, Partitioning, PhysicalExpr, PlanProperties,
        execute_stream,
        execution_plan::{Boundedness, EmissionType},
        stream::RecordBatchStreamAdapter,
    },
    physical_planner::{ExtensionPlanner, PhysicalPlanner},
    scalar::ScalarValue,
};
use datafusion_optimizer_rules::physical_plan::http_subquery_pushdown::materialize_string_values;
use futures::TryStreamExt;

use super::super::{AcceleratedTable, RefreshMode};

#[derive(Debug)]
pub struct RequestSubqueries;

fn caching_scan(mut plan: &LogicalPlan) -> Option<&AcceleratedTable> {
    while let LogicalPlan::SubqueryAlias(alias) = plan {
        plan = &alias.input;
    }
    let LogicalPlan::TableScan(scan) = plan else {
        return None;
    };
    let source = scan.source.downcast_ref::<DefaultTableSource>()?;
    // The federation analyzer can already have pushed a request expression
    // into the scan. That scan already handles or rejects the expression.
    if scan
        .filters
        .iter()
        .any(util::expr::cannot_be_evaluated_at_scan)
    {
        return None;
    }
    spice_table::find_layer::<AcceleratedTable>(
        source.table_provider.as_ref(),
        spice_table::LayerWalk::Read,
    )
    .filter(|table| table.refresh_mode == RefreshMode::Caching)
}

impl OptimizerRule for RequestSubqueries {
    fn name(&self) -> &'static str {
        "caching_request_subqueries"
    }

    fn apply_order(&self) -> Option<ApplyOrder> {
        Some(ApplyOrder::BottomUp)
    }

    fn rewrite(
        &self,
        plan: LogicalPlan,
        _: &dyn OptimizerConfig,
    ) -> Result<Transformed<LogicalPlan>> {
        let LogicalPlan::Filter(filter) = &plan else {
            return Ok(Transformed::no(plan));
        };
        if !util::expr::cannot_be_evaluated_at_scan(&filter.predicate)
            || caching_scan(&filter.input).is_none()
        {
            return Ok(Transformed::no(plan));
        }
        // Leave response predicates to normal decorrelation. Every part of
        // the request, including literal path/body constraints, belongs to
        // the same lookup.
        let (request, residual): (Vec<_>, Vec<_>) = split_conjunction(&filter.predicate)
            .into_iter()
            .cloned()
            .partition(super::names_request_column);
        let Some(predicate) = conjunction(request) else {
            return Ok(Transformed::no(plan));
        };
        let mut inputs = vec![Arc::clone(&filter.input)];
        collect_inputs(&predicate, &mut inputs)?;
        if inputs.len() == 1 {
            return Ok(Transformed::no(plan));
        }
        let node = LogicalPlan::Extension(Extension {
            node: Arc::new(Request { predicate, inputs }),
        });
        let plan = if let Some(rest) = conjunction(residual) {
            LogicalPlan::Filter(Filter::try_new(rest, Arc::new(node))?)
        } else {
            node
        };
        Ok(Transformed::yes(plan))
    }
}

fn unsupported() -> DataFusionError {
    DataFusionError::NotImplemented(
        "Cannot determine the HTTP request from this subquery. Use a request column with an uncorrelated IN subquery or a literal request value.".into(),
    )
}

// Only positive membership tests permit dropping NULLs from the list: FALSE
// and UNKNOWN both fail a WHERE condition composed of AND and OR.
fn collect_inputs(expr: &Expr, inputs: &mut Vec<Arc<LogicalPlan>>) -> Result<()> {
    if !util::expr::cannot_be_evaluated_at_scan(expr) {
        return Ok(());
    }
    let query: &Subquery = match expr {
        Expr::BinaryExpr(binary) if matches!(binary.op, Operator::And | Operator::Or) => {
            collect_inputs(&binary.left, inputs)?;
            return collect_inputs(&binary.right, inputs);
        }
        Expr::Exists(exists) => &exists.subquery,
        Expr::InSubquery(list) if !list.negated && request_column(&list.expr).is_some() => {
            &list.subquery
        }
        Expr::BinaryExpr(binary) if binary.op == Operator::Eq => {
            match (binary.left.as_ref(), binary.right.as_ref()) {
                (column, Expr::ScalarSubquery(query)) if request_column(column).is_some() => query,
                _ => return Err(unsupported()),
            }
        }
        _ => return Err(unsupported()),
    };
    if !query.outer_ref_columns.is_empty() {
        return Err(unsupported());
    }
    inputs.push(Arc::clone(&query.subquery));
    Ok(())
}

fn request_column(expr: &Expr) -> Option<&Expr> {
    match expr {
        Expr::Column(_) if super::names_request_column(expr) => Some(expr),
        Expr::Cast(cast) if cast.field.data_type().is_string() => request_column(&cast.expr),
        _ => None,
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd)]
struct Request {
    predicate: Expr,
    // The scan stays visible to dependency tracking. Subsequent inputs are
    // the parameter sources, in expression traversal order.
    inputs: Vec<Arc<LogicalPlan>>,
}

impl UserDefinedLogicalNodeCore for Request {
    fn name(&self) -> &'static str {
        "CachingRequest"
    }
    fn inputs(&self) -> Vec<&LogicalPlan> {
        self.inputs.iter().map(AsRef::as_ref).collect()
    }
    fn schema(&self) -> &DFSchemaRef {
        self.inputs[0].schema()
    }
    fn expressions(&self) -> Vec<Expr> {
        Vec::new()
    }

    fn fmt_for_explain(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(
            f,
            "CachingRequest: {} parameter sources",
            self.inputs.len() - 1
        )
    }

    fn with_exprs_and_inputs(&self, exprs: Vec<Expr>, inputs: Vec<LogicalPlan>) -> Result<Self> {
        if !exprs.is_empty() || inputs.len() != self.inputs.len() {
            return Err(DataFusionError::Internal(
                "Invalid caching request inputs".into(),
            ));
        }
        Ok(Self {
            predicate: self.predicate.clone(),
            inputs: inputs.into_iter().map(Arc::new).collect(),
        })
    }
}

#[async_trait]
impl ExtensionPlanner for RequestSubqueries {
    async fn plan_extension(
        &self,
        _: &dyn PhysicalPlanner,
        node: &dyn UserDefinedLogicalNode,
        _: &[&LogicalPlan],
        physical_inputs: &[Arc<dyn ExecutionPlan>],
        session: &dyn Session,
        _: &PhysicalPlanningContext,
    ) -> Result<Option<Arc<dyn ExecutionPlan>>> {
        let Some(request) = node.as_any().downcast_ref::<Request>() else {
            return Ok(None);
        };
        let Some((scan, sources)) = physical_inputs.split_first() else {
            return Err(DataFusionError::Internal(
                "Missing caching request scan".into(),
            ));
        };
        let state = session
            .as_any()
            .downcast_ref::<SessionState>()
            .ok_or_else(|| {
                DataFusionError::Internal("Missing session for caching request".into())
            })?;
        let table = caching_scan(&request.inputs[0]).ok_or_else(unsupported)?;
        let source = table.get_federated_table_ref().table_provider().await;
        let properties = PlanProperties::new(
            EquivalenceProperties::new(scan.schema()),
            Partitioning::UnknownPartitioning(1),
            EmissionType::Final,
            Boundedness::Bounded,
        );
        Ok(Some(Arc::new(RequestExec {
            plan: Arc::clone(&request.inputs[0]),
            predicate: request.predicate.clone(),
            sources: sources.to_vec(),
            request_limit: super::RequestEntryRestriction::request_limit(source.as_ref()),
            state: Arc::new(state.clone()),
            properties: Arc::new(properties),
        })))
    }
}

#[derive(Clone)]
struct RequestExec {
    plan: Arc<LogicalPlan>,
    predicate: Expr,
    sources: Vec<Arc<dyn ExecutionPlan>>,
    request_limit: usize,
    state: Arc<SessionState>,
    properties: Arc<PlanProperties>,
}

impl fmt::Debug for RequestExec {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        self.fmt_as(DisplayFormatType::Default, f)
    }
}

impl DisplayAs for RequestExec {
    fn fmt_as(&self, _: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        write!(
            f,
            "CachingRequestExec: {} parameter sources",
            self.sources.len()
        )
    }
}

impl ExecutionPlan for RequestExec {
    fn name(&self) -> &'static str {
        "CachingRequestExec"
    }
    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }
    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        self.sources.iter().collect()
    }

    fn apply_expressions(
        &self,
        _: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    fn with_new_children(
        self: Arc<Self>,
        sources: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        if sources.len() != self.sources.len() {
            return Err(DataFusionError::Internal(
                "Invalid caching request sources".into(),
            ));
        }
        Ok(Arc::new(Self {
            sources,
            ..self.as_ref().clone()
        }))
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        if partition != 0 {
            return Err(DataFusionError::Internal(
                "Caching request has one partition".into(),
            ));
        }
        let request = self.clone();
        let stream = futures::stream::once(async move {
            let mut sources = request.sources.iter();
            let mut bindings = Vec::new();
            request.predicate.apply(|expr| {
                if matches!(
                    expr,
                    Expr::Exists(_) | Expr::InSubquery(_) | Expr::ScalarSubquery(_)
                ) {
                    let source = sources.next().ok_or_else(|| {
                        DataFusionError::Internal("Missing request parameter source".into())
                    })?;
                    bindings.push(bind(
                        expr.clone(),
                        Arc::clone(source),
                        Arc::clone(&context),
                        request.request_limit,
                    ));
                }
                Ok(TreeNodeRecursion::Continue)
            })?;
            let values = futures::future::try_join_all(bindings).await?;
            let mut values = values.into_iter();
            let predicate = request
                .predicate
                .transform_down(|expr| {
                    if matches!(
                        expr,
                        Expr::Exists(_) | Expr::InSubquery(_) | Expr::ScalarSubquery(_)
                    ) {
                        return Ok(Transformed::yes(values.next().ok_or_else(unsupported)?));
                    }
                    Ok(Transformed::no(expr))
                })?
                .data;
            // Plan the literal predicate through the normal cache path. This
            // preserves method selection, TTL, residual filters and limits.
            let plan = LogicalPlan::Filter(Filter::try_new(predicate, request.plan)?);
            let mut state = Arc::unwrap_or_clone(request.state);
            *state.config_mut() = context.session_config().clone();
            let physical = state.create_physical_plan(&plan).await?;
            execute_stream(physical, context)
        })
        .try_flatten();
        Ok(Box::pin(RecordBatchStreamAdapter::new(
            self.schema(),
            stream,
        )))
    }
}

async fn bind(
    expr: Expr,
    source: Arc<dyn ExecutionPlan>,
    context: Arc<TaskContext>,
    request_limit: usize,
) -> Result<Expr> {
    match expr {
        Expr::InSubquery(list) => {
            let column = request_column(&list.expr).ok_or_else(unsupported)?;
            let values = materialize_string_values(&source, &context, 0, request_limit).await?;
            if values.is_empty() {
                return Ok(lit(false));
            }
            Ok(column
                .clone()
                .in_list(values.into_iter().map(lit).collect(), false))
        }
        Expr::Exists(exists) => {
            let mut rows = execute_stream(source, context)?;
            while let Some(batch) = rows.try_next().await? {
                if batch.num_rows() > 0 {
                    return Ok(lit(!exists.negated));
                }
            }
            Ok(lit(exists.negated))
        }
        Expr::ScalarSubquery(_) => {
            let schema = source.schema();
            let mut rows = execute_stream(source, context)?;
            let mut value = None;
            while let Some(batch) = rows.try_next().await? {
                if batch.num_rows() == 0 {
                    continue;
                }
                if value.is_some() || batch.num_rows() > 1 {
                    return Err(DataFusionError::Execution(
                        "Scalar subquery returned more than one row".into(),
                    ));
                }
                value = Some(ScalarValue::try_from_array(batch.column(0), 0)?);
            }
            Ok(lit(value.unwrap_or(ScalarValue::try_from(
                schema.field(0).data_type(),
            )?)))
        }
        _ => Err(unsupported()),
    }
}
