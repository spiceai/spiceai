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
    config::ConfigOptions,
    datasource::DefaultTableSource,
    error::{DataFusionError, Result},
    execution::{
        SendableRecordBatchStream, SessionState, TaskContext,
        memory_pool::{MemoryConsumer, MemoryReservation},
    },
    logical_expr::{
        Expr, Extension, Filter, LogicalPlan, LogicalPlanBuilder, Operator, UserDefinedLogicalNode,
        UserDefinedLogicalNodeCore, lit,
        physical_planning_context::PhysicalPlanningContext,
        utils::{conjunction, split_conjunction},
    },
    optimizer::{
        AnalyzerRule, ApplyOrder, OptimizerConfig, OptimizerRule, push_down_filter::PushDownFilter,
        simplify_expressions::SimplifyExpressions,
    },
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
use datafusion_optimizer_rules::physical_plan::http_subquery_pushdown::try_materialize_string_values;
use futures::{StreamExt, TryStreamExt};

use super::super::{AcceleratedTable, RefreshMode};

#[derive(Debug)]
pub struct RequestSubqueries;

fn caching_scan(mut plan: &LogicalPlan) -> bool {
    while let LogicalPlan::SubqueryAlias(alias) = plan {
        plan = &alias.input;
    }
    if let LogicalPlan::Extension(ext) = plan {
        return ext.node.as_any().is::<PartitionedScan>();
    }
    let LogicalPlan::TableScan(scan) = plan else {
        return false;
    };
    let Some(source) = scan.source.downcast_ref::<DefaultTableSource>() else {
        return false;
    };
    if !scan
        .source
        .schema()
        .metadata()
        .contains_key(arrow_tools::metadata_keys::HTTP_RESPONSE_STATUS_METADATA_KEY)
    {
        return false;
    }
    // The federation analyzer can already have pushed a request expression
    // into the scan. That scan already handles or rejects the expression.
    if scan
        .filters
        .iter()
        .any(util::expr::cannot_be_evaluated_at_scan)
    {
        return false;
    }
    spice_table::find_layer::<AcceleratedTable>(
        source.table_provider.as_ref(),
        spice_table::LayerWalk::Read,
    )
    .is_some_and(|table| table.refresh_mode == RefreshMode::Caching)
}

// A scheduler replaces the accelerated table with Flight SQL scans during
// analysis. Mark its location until optimization, so the same rule can bind
// requests after normal type coercion and checked expression simplification
// on both the scheduler and a single instance.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd)]
struct PartitionedScan(Arc<LogicalPlan>);

impl UserDefinedLogicalNodeCore for PartitionedScan {
    fn name(&self) -> &'static str {
        "PartitionedCachingScan"
    }

    fn inputs(&self) -> Vec<&LogicalPlan> {
        vec![&self.0]
    }

    fn schema(&self) -> &DFSchemaRef {
        self.0.schema()
    }

    fn expressions(&self) -> Vec<Expr> {
        Vec::new()
    }

    fn fmt_for_explain(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str("PartitionedCachingScan")
    }

    fn with_exprs_and_inputs(
        &self,
        exprs: Vec<Expr>,
        mut inputs: Vec<LogicalPlan>,
    ) -> Result<Self> {
        if !exprs.is_empty() || inputs.len() != 1 {
            return Err(DataFusionError::Internal(
                "Invalid partitioned caching scan".into(),
            ));
        }
        Ok(Self(Arc::new(inputs.remove(0))))
    }
}

fn mark_scan(plan: LogicalPlan) -> Result<Transformed<LogicalPlan>> {
    match plan {
        LogicalPlan::TableScan(_) => Ok(Transformed::yes(LogicalPlan::Extension(Extension {
            node: Arc::new(PartitionedScan(Arc::new(plan))),
        }))),
        LogicalPlan::Projection(_) | LogicalPlan::SubqueryAlias(_) | LogicalPlan::Filter(_) => {
            plan.map_children(mark_scan)
        }
        _ => Ok(Transformed::no(plan)),
    }
}

impl AnalyzerRule for RequestSubqueries {
    fn name(&self) -> &'static str {
        "partitioned_caching_request_subqueries"
    }

    fn analyze(&self, plan: LogicalPlan, _: &ConfigOptions) -> Result<LogicalPlan> {
        Ok(plan
            .transform_up_with_subqueries(|plan| {
                if let LogicalPlan::Filter(f) = &plan
                    && util::expr::cannot_be_evaluated_at_scan(&f.predicate)
                    && request_below(&f.input, true)
                {
                    return mark_scan(plan);
                }
                Ok(Transformed::no(plan))
            })?
            .data)
    }
}

// Let DataFusion translate column names through projection and alias layers
// before taking ownership of any part of the request.
fn request_below(mut plan: &LogicalPlan, mut subquery: bool) -> bool {
    loop {
        match plan {
            LogicalPlan::Projection(p) => plan = &p.input,
            LogicalPlan::SubqueryAlias(a) => plan = &a.input,
            LogicalPlan::Filter(f) => {
                subquery |= util::expr::cannot_be_evaluated_at_scan(&f.predicate);
                plan = &f.input;
            }
            _ => return subquery && caching_scan(plan),
        }
    }
}

impl OptimizerRule for RequestSubqueries {
    fn name(&self) -> &'static str {
        "caching_request_subqueries"
    }

    fn apply_order(&self) -> Option<ApplyOrder> {
        Some(ApplyOrder::TopDown)
    }

    fn rewrite(
        &self,
        plan: LogicalPlan,
        config: &dyn OptimizerConfig,
    ) -> Result<Transformed<LogicalPlan>> {
        if let LogicalPlan::Extension(ext) = &plan
            && let Some(scan) = ext.node.as_any().downcast_ref::<PartitionedScan>()
        {
            return Ok(Transformed::yes(scan.0.as_ref().clone()));
        }
        let LogicalPlan::Filter(filter) = &plan else {
            return Ok(Transformed::no(plan));
        };
        let subquery = util::expr::cannot_be_evaluated_at_scan(&filter.predicate);
        if !request_below(&filter.input, subquery) {
            return Ok(Transformed::no(plan));
        }
        let direct = caching_scan(&filter.input);
        // Keep ordinary response filters with the lookup. A conditional
        // request can simplify to TRUE, leaving just those filters. Response
        // subqueries still go through DataFusion's normal decorrelation.
        let mut request = Vec::new();
        let mut residual = Vec::new();
        for expr in split_conjunction(&filter.predicate) {
            if !util::expr::cannot_be_evaluated_at_scan(expr) {
                request.push(expr.clone());
            } else if !direct && correlated(expr) {
                if references_request(expr, &filter.input)? {
                    return Err(unsupported());
                }
                residual.push(expr.clone());
            } else if !direct || super::names_request_column(expr) {
                request.push(expr.clone());
            } else {
                residual.push(expr.clone());
            }
        }
        let Some(predicate) = conjunction(request) else {
            return Ok(Transformed::no(plan));
        };
        // Outer references in a response subquery name the original
        // projection. Hold that conjunct above the projection, even when a
        // separate request constraint can be pushed through it.
        if let Some(rest) = conjunction(residual) {
            let request =
                LogicalPlan::Filter(Filter::try_new(predicate, Arc::clone(&filter.input))?);
            let rewritten = self.rewrite(request, config)?;
            if !rewritten.transformed {
                return Ok(Transformed::no(plan));
            }
            return Ok(Transformed::yes(LogicalPlan::Filter(Filter::try_new(
                rest,
                Arc::new(rewritten.data),
            )?)));
        }
        if let LogicalPlan::Filter(inner) = filter.input.as_ref() {
            let predicate = inner.predicate.clone().and(filter.predicate.clone());
            return self.rewrite(
                LogicalPlan::Filter(Filter::try_new(predicate, Arc::clone(&inner.input))?),
                config,
            );
        }
        if !direct {
            return PushDownFilter::new().rewrite(plan, config);
        }

        if !subquery {
            return Ok(Transformed::no(plan));
        }
        // Substitution through a projection can reveal a constant boolean
        // that removes a whole branch, including its parameter source.
        let simplified = SimplifyExpressions::new().rewrite(plan, config)?;
        let LogicalPlan::Filter(filter) = &simplified.data else {
            return Ok(simplified);
        };
        if !util::expr::cannot_be_evaluated_at_scan(&filter.predicate) {
            return Ok(simplified);
        }
        let mut parts = Parts::default();
        let condition = parts.parse(&filter.predicate)?;
        let mut inputs = vec![Arc::clone(&filter.input)];
        inputs.extend(parts.sources);
        let node = LogicalPlan::Extension(Extension {
            node: Arc::new(Request {
                condition,
                parameters: parts.parameters,
                expressions: parts.expressions,
                inputs,
            }),
        });
        Ok(Transformed::yes(node))
    }
}

// Correlated predicates must stay above their defining projection. Follow
// aliases by field index without moving the predicate through that scope.
fn references_request(expr: &Expr, input: &LogicalPlan) -> Result<bool> {
    expr.exists(|e| {
        let outer = match e {
            Expr::Column(column) | Expr::OuterReferenceColumn(_, column) => {
                let index = input.schema().index_of_column(column)?;
                let mut plan = input;
                loop {
                    match plan {
                        LogicalPlan::SubqueryAlias(a) => plan = &a.input,
                        LogicalPlan::Filter(f) => plan = &f.input,
                        LogicalPlan::Projection(p) => {
                            return references_request(&p.expr[index], &p.input);
                        }
                        _ => {
                            let name = plan.schema().field(index).name().as_str();
                            return Ok(super::REQUEST_KEY_COLUMNS.contains(&name)
                                || name == "request_headers");
                        }
                    }
                }
            }
            Expr::Exists(query) => &query.subquery.outer_ref_columns,
            Expr::InSubquery(list) => &list.subquery.outer_ref_columns,
            Expr::ScalarSubquery(query) => &query.outer_ref_columns,
            _ => return Ok(false),
        };
        for column in outer {
            if references_request(column, input)? {
                return Ok(true);
            }
        }
        Ok(false)
    })
}

fn correlated(expr: &Expr) -> bool {
    expr.exists(|e| {
        Ok(match e {
            Expr::Exists(query) => !query.subquery.outer_ref_columns.is_empty(),
            Expr::InSubquery(list) => !list.subquery.outer_ref_columns.is_empty(),
            Expr::ScalarSubquery(query) => !query.outer_ref_columns.is_empty(),
            Expr::OuterReferenceColumn(_, _) | Expr::SetComparison(_) => true,
            _ => false,
        })
    })
    .unwrap_or(true)
}

fn unsupported() -> DataFusionError {
    DataFusionError::NotImplemented(
        "Cannot determine the HTTP request from this subquery. Use a request column with an uncorrelated IN subquery or a literal request value.".into(),
    )
}

// Keep ordinary expressions visible for parameter substitution (PREPARE).
// Only the shape of AND/OR and the source of each parameter are opaque to
// decorrelation. Each leaf indexes either a static expression or a subquery.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd)]
enum Condition {
    And(Box<Self>, Box<Self>),
    Or(Box<Self>, Box<Self>),
    Static(usize),
    Parameter(usize),
}

impl Condition {
    fn resolve(&self, expressions: &[Expr], values: &[Expr]) -> Result<Expr> {
        match self {
            Self::And(l, r) => Ok(l
                .resolve(expressions, values)?
                .and(r.resolve(expressions, values)?)),
            Self::Or(l, r) => Ok(l
                .resolve(expressions, values)?
                .or(r.resolve(expressions, values)?)),
            Self::Static(i) => expressions.get(*i).cloned().ok_or_else(unsupported),
            Self::Parameter(i) => values.get(*i).cloned().ok_or_else(unsupported),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd)]
enum Parameter {
    In(Expr),
    Exists { negated: bool },
    Equal(Expr),
}

#[derive(Default)]
struct Parts {
    expressions: Vec<Expr>,
    parameters: Vec<Parameter>,
    sources: Vec<Arc<LogicalPlan>>,
}

impl Parts {
    fn parse(&mut self, expr: &Expr) -> Result<Condition> {
        if !util::expr::cannot_be_evaluated_at_scan(expr) {
            self.expressions.push(expr.clone());
            return Ok(Condition::Static(self.expressions.len() - 1));
        }
        let (parameter, query) = match expr {
            Expr::BinaryExpr(b) if matches!(b.op, Operator::And | Operator::Or) => {
                let left = Box::new(self.parse(&b.left)?);
                let right = Box::new(self.parse(&b.right)?);
                return Ok(if b.op == Operator::And {
                    Condition::And(left, right)
                } else {
                    Condition::Or(left, right)
                });
            }
            Expr::Exists(exists) => (
                Parameter::Exists {
                    negated: exists.negated,
                },
                &exists.subquery,
            ),
            Expr::InSubquery(list) if !list.negated => (
                Parameter::In(request_column(&list.expr).ok_or_else(unsupported)?.clone()),
                &list.subquery,
            ),
            Expr::BinaryExpr(b) if b.op == Operator::Eq => {
                let ((column, Expr::ScalarSubquery(query)) | (Expr::ScalarSubquery(query), column)) =
                    (b.left.as_ref(), b.right.as_ref())
                else {
                    return Err(unsupported());
                };
                (
                    Parameter::Equal(request_column(column).ok_or_else(unsupported)?.clone()),
                    query,
                )
            }
            _ => return Err(unsupported()),
        };
        if !query.outer_ref_columns.is_empty() {
            return Err(unsupported());
        }
        // EXISTS needs only cardinality. Let projection pruning discard
        // unused expressions while preserving grouping, LIMIT and OFFSET.
        let source = if matches!(parameter, Parameter::Exists { .. }) {
            Arc::new(
                LogicalPlanBuilder::new_from_arc(Arc::clone(&query.subquery))
                    .project([lit(true)])?
                    .build()?,
            )
        } else {
            Arc::clone(&query.subquery)
        };
        self.sources.push(source);
        self.parameters.push(parameter);
        Ok(Condition::Parameter(self.parameters.len() - 1))
    }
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
    condition: Condition,
    parameters: Vec<Parameter>,
    expressions: Vec<Expr>,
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
        self.expressions.clone()
    }

    fn fmt_for_explain(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(
            f,
            "CachingRequest: {} parameter sources",
            self.inputs.len() - 1
        )
    }

    fn with_exprs_and_inputs(&self, exprs: Vec<Expr>, inputs: Vec<LogicalPlan>) -> Result<Self> {
        if exprs.len() != self.expressions.len() || inputs.len() != self.inputs.len() {
            return Err(DataFusionError::Internal(
                "Invalid caching request inputs".into(),
            ));
        }
        Ok(Self {
            condition: self.condition.clone(),
            parameters: self.parameters.clone(),
            expressions: exprs,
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
        let properties = PlanProperties::new(
            EquivalenceProperties::new(scan.schema()),
            Partitioning::UnknownPartitioning(1),
            EmissionType::Final,
            Boundedness::Bounded,
        );
        Ok(Some(Arc::new(RequestExec {
            plan: Arc::clone(&request.inputs[0]),
            condition: request.condition.clone(),
            parameters: request.parameters.clone(),
            expressions: request.expressions.clone(),
            sources: sources.to_vec(),
            state: Arc::new(state.clone()),
            properties: Arc::new(properties),
        })))
    }
}

#[derive(Clone)]
struct RequestExec {
    plan: Arc<LogicalPlan>,
    condition: Condition,
    parameters: Vec<Parameter>,
    expressions: Vec<Expr>,
    sources: Vec<Arc<dyn ExecutionPlan>>,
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
        let stream =
            futures::stream::once(async move {
                let memory =
                    MemoryConsumer::new("HTTP request parameters").register(context.memory_pool());
                let bindings = request.parameters.into_iter().zip(request.sources).map(
                    |(parameter, source)| bind(parameter, source, Arc::clone(&context), &memory),
                );
                let values = futures::future::try_join_all(bindings).await?;
                let predicate = request.condition.resolve(&request.expressions, &values)?;
                // Plan the literal predicate through the normal cache path. This
                // preserves method selection, TTL, residual filters and limits.
                let plan = LogicalPlan::Filter(Filter::try_new(predicate, request.plan)?);
                let mut state = Arc::unwrap_or_clone(request.state);
                *state.config_mut() = context.session_config().clone();
                let physical = state.create_physical_plan(&plan).await?;
                let stream = execute_stream(physical, context)?;
                // The scan retains parameter values until the response
                // stream finishes or the caller cancels it.
                Ok::<_, DataFusionError>(stream.map(move |batch| {
                    let _keep_alive = &memory;
                    batch
                }))
            })
            .try_flatten();
        Ok(Box::pin(RecordBatchStreamAdapter::new(
            self.schema(),
            stream,
        )))
    }
}

async fn bind(
    parameter: Parameter,
    source: Arc<dyn ExecutionPlan>,
    context: Arc<TaskContext>,
    memory: &MemoryReservation,
) -> Result<Expr> {
    match parameter {
        Parameter::In(column) => {
            // Raw values are not request counts. Only the connector can
            // enforce the configured bound after normalization and combining
            // all request columns. Charge distinct values while building IN.
            let values = try_materialize_string_values(&source, &context, 0, |_, value| {
                memory.try_grow(value.len().saturating_add(size_of::<Expr>()))
            })
            .await?;
            if values.is_empty() {
                return Ok(lit(false));
            }
            Ok(column.in_list(values.into_iter().map(lit).collect(), false))
        }
        Parameter::Exists { negated } => {
            let mut rows = execute_stream(source, context)?;
            while let Some(batch) = rows.try_next().await? {
                if batch.num_rows() > 0 {
                    return Ok(lit(!negated));
                }
            }
            Ok(lit(negated))
        }
        Parameter::Equal(column) => {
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
                let scalar = ScalarValue::try_from_array(batch.column(0), 0)?;
                memory.try_grow(scalar.size())?;
                value = Some(scalar);
            }
            // Positive comparisons under AND/OR can replace UNKNOWN with
            // FALSE in WHERE. In particular, never open a scan on NULL.
            Ok(match value {
                Some(value) if !value.is_null() => column.eq(lit(value)),
                _ => lit(false),
            })
        }
    }
}
