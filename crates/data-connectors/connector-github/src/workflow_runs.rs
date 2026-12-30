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

use crate::github::{Error as GithubError, GithubRestClient};
use crate::identity::push_identity_fields;
use async_trait::async_trait;
use datafusion::{
    catalog::Session,
    common::{Column, Statistics},
    config::ConfigOptions,
    datasource::{TableProvider, TableType},
    error::DataFusionError,
    execution::{SendableRecordBatchStream, TaskContext},
    logical_expr::{Expr, Operator, TableProviderFilterPushDown},
    physical_expr::{self, EquivalenceProperties},
    physical_plan::{
        DisplayAs, ExecutionPlan, Partitioning, PhysicalExpr, PlanProperties,
        SortOrderPushdownResult,
        execution_plan::{
            Boundedness, CardinalityEffect, EmissionType, InvariantLevel, check_default_invariants,
        },
        expressions::PhysicalSortExpr,
        filter_pushdown::{
            ChildPushdownResult, FilterDescription, FilterPushdownPhase, FilterPushdownPropagation,
        },
        projection::ProjectionExec,
        stream::RecordBatchStreamAdapter,
    },
    scalar::ScalarValue,
};
use futures::{TryFutureExt, TryStreamExt};
use runtime_component::dataset::DatasetSpec;
use std::{any::Any, collections::HashMap, sync::Arc};

use arrow::datatypes::{DataType, Field, Schema, SchemaRef, TimeUnit};

use super::ConnectorComponent;

#[derive(Debug, Clone, Default)]
pub struct WorkflowRunFilters {
    pub branch: Option<String>,
    pub status: Option<String>,
    pub head_sha: Option<String>,
    pub created: Option<String>,
}

impl WorkflowRunFilters {
    fn from_filters(filters: &[Expr]) -> (Self, Vec<Expr>) {
        let mut workflow_filters = Self::default();
        let mut unsupported_filters = Vec::new();

        for filter in filters {
            if let Some((column, value, op)) = extract_filter_column_value_op(filter) {
                match (column.name.as_str(), op) {
                    ("head_branch", Operator::Eq) => {
                        if let Some(val) = scalar_to_string(&value)
                            && workflow_filters.branch.is_none()
                        {
                            workflow_filters.branch = Some(val);
                            continue;
                        }
                    }
                    ("status", Operator::Eq) => {
                        if let Some(val) = scalar_to_string(&value)
                            && workflow_filters.status.is_none()
                        {
                            workflow_filters.status = Some(val);
                            continue;
                        }
                    }
                    ("head_sha", Operator::Eq) => {
                        if let Some(val) = scalar_to_string(&value)
                            && workflow_filters.head_sha.is_none()
                        {
                            workflow_filters.head_sha = Some(val);
                            continue;
                        }
                    }
                    (
                        "run_started_at",
                        Operator::Gt | Operator::GtEq | Operator::Lt | Operator::LtEq,
                    ) => {
                        if let Some(val) = format_created_filter(&value, op)
                            && workflow_filters.created.is_none()
                        {
                            workflow_filters.created = Some(val);
                            continue;
                        }
                    }
                    _ => {}
                }
            }
            unsupported_filters.push(filter.clone());
        }

        (workflow_filters, unsupported_filters)
    }

    pub fn to_query_params(&self) -> HashMap<String, String> {
        let mut params = HashMap::new();

        if let Some(ref branch) = self.branch {
            params.insert("branch".to_string(), branch.clone());
        }
        if let Some(ref status) = self.status {
            params.insert("status".to_string(), status.clone());
        }
        if let Some(ref head_sha) = self.head_sha {
            params.insert("head_sha".to_string(), head_sha.clone());
        }
        if let Some(ref created) = self.created {
            params.insert("created".to_string(), created.clone());
        }

        params
    }
}

fn extract_filter_column_value_op(expr: &Expr) -> Option<(Column, ScalarValue, Operator)> {
    match expr {
        Expr::BinaryExpr(binary_expr) => {
            if let (Expr::Column(col), Expr::Literal(val, _)) =
                (&*binary_expr.left, &*binary_expr.right)
            {
                Some((col.clone(), val.clone(), binary_expr.op))
            } else if let (Expr::Literal(val, _), Expr::Column(col)) =
                (&*binary_expr.left, &*binary_expr.right)
            {
                // Reverse the operator for reversed comparisons
                let reversed_op = match binary_expr.op {
                    Operator::Gt => Operator::Lt,
                    Operator::GtEq => Operator::LtEq,
                    Operator::Lt => Operator::Gt,
                    Operator::LtEq => Operator::GtEq,
                    op => op,
                };
                Some((col.clone(), val.clone(), reversed_op))
            } else {
                None
            }
        }
        _ => None,
    }
}

fn scalar_to_string(scalar: &ScalarValue) -> Option<String> {
    match scalar {
        ScalarValue::Utf8(Some(s))
        | ScalarValue::LargeUtf8(Some(s))
        | ScalarValue::Utf8View(Some(s)) => Some(s.clone()),
        _ => None,
    }
}

fn format_created_filter(scalar: &ScalarValue, op: Operator) -> Option<String> {
    // Extract timestamp and convert to ISO 8601 format with operator
    let timestamp_ms = match scalar {
        ScalarValue::TimestampMillisecond(Some(ts), _) => *ts,
        ScalarValue::TimestampSecond(Some(ts), _) => ts * 1000,
        _ => return None,
    };

    // Convert to datetime string in ISO 8601 format
    let datetime = chrono::DateTime::from_timestamp_millis(timestamp_ms)?;
    let iso_string = datetime.format("%Y-%m-%dT%H:%M:%SZ").to_string();

    // GitHub uses comparison operators in the created parameter
    // Format: >2024-01-01, >=2024-01-01, <2024-01-01, <=2024-01-01
    let operator_str = match op {
        Operator::Gt => ">",
        Operator::GtEq => ">=",
        Operator::Lt => "<",
        Operator::LtEq => "<=",
        _ => return None,
    };

    Some(format!("{operator_str}{iso_string}"))
}

#[derive(Debug)]
pub struct WorkflowRunsTableProvider {
    client: Arc<GithubRestClient>,
    owner: Arc<str>,
    repo: Arc<str>,
    workflow_id: Arc<str>,
    schema: SchemaRef,
    fetch_logs: bool,
    /// The dataset's name, which a refused log names.
    dataset_name: Arc<str>,
}

impl WorkflowRunsTableProvider {
    pub async fn new(
        client: GithubRestClient,
        owner: &str,
        repo: &str,
        workflow_id: &str,
        fetch_logs: bool,
        dataset: &DatasetSpec,
    ) -> data_connector_api::DataConnectorResult<Self> {
        let mut fields = vec![
            Field::new("id", DataType::Int64, false),
            Field::new("name", DataType::Utf8, true),
            Field::new("head_branch", DataType::Utf8, true),
            Field::new("head_sha", DataType::Utf8, false),
            Field::new("run_number", DataType::Int64, false),
            Field::new("display_title", DataType::Utf8, false),
            Field::new("event", DataType::Utf8, false),
            Field::new("status", DataType::Utf8, true),
            Field::new("conclusion", DataType::Utf8, true),
            Field::new("workflow_id", DataType::Int64, false),
            Field::new(
                "run_started_at",
                DataType::Timestamp(TimeUnit::Millisecond, None),
                true,
            ),
            Field::new("jobs_url", DataType::Utf8, false),
        ];

        if fetch_logs {
            fields.push(Field::new(
                "logs",
                DataType::Map(
                    Arc::new(Field::new(
                        "entries",
                        DataType::Struct(
                            vec![
                                Field::new("keys", DataType::Utf8, false),
                                Field::new("values", DataType::Utf8, true),
                            ]
                            .into(),
                        ),
                        false,
                    )),
                    false,
                ),
                true,
            ));
        }

        push_identity_fields(&mut fields, true);

        let schema = Arc::new(Schema::new(fields));
        let component = ConnectorComponent::from(dataset);

        // Validate access by fetching a limited set of workflow runs
        let client = Arc::new(client);
        if let Err(e) = Arc::clone(&client)
            .fetch_workflow_runs(
                owner.into(),
                repo.into(),
                workflow_id.into(),
                None,
                Some(1),
                None,
            )
            .await
        {
            if e.downcast_ref::<GithubError>()
                .is_some_and(|err| matches!(err, GithubError::RateLimited { .. }))
            {
                return Err(super::DataConnectorError::RateLimited {
                    dataconnector: "github".to_string(),
                    connector_component: component,
                    source: e,
                });
            } else if e
                .downcast_ref::<GithubError>()
                .is_some_and(crate::github::Error::is_transient)
            {
                tracing::warn!(
                    "GitHub workflow runs provider initialization for {component} could not validate access because GitHub is temporarily unavailable: {e} The dataset will retry on the next query or refresh."
                );
            } else {
                return Err(super::DataConnectorError::UnableToGetReadProvider {
                    dataconnector: "github".to_string(),
                    connector_component: component,
                    source: e,
                });
            }
        }

        Ok(Self {
            client,
            owner: owner.into(),
            repo: repo.into(),
            workflow_id: workflow_id.into(),
            schema,
            fetch_logs,
            dataset_name: Arc::from(dataset.name.to_string()),
        })
    }
}

#[async_trait]
impl TableProvider for WorkflowRunsTableProvider {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> std::result::Result<Vec<TableProviderFilterPushDown>, DataFusionError> {
        let mut pushdown_support = Vec::new();

        for filter in filters {
            if let Some((column, _, op)) = extract_filter_column_value_op(filter) {
                let support = match (column.name.as_str(), op) {
                    ("head_branch" | "status" | "head_sha", Operator::Eq)
                    | (
                        "run_started_at",
                        Operator::Gt | Operator::GtEq | Operator::Lt | Operator::LtEq,
                    ) => TableProviderFilterPushDown::Inexact, // Inexact, because a user could specify multiple values but the REST API only supports single value filtering
                    _ => TableProviderFilterPushDown::Unsupported,
                };
                pushdown_support.push(support);
            } else {
                pushdown_support.push(TableProviderFilterPushDown::Unsupported);
            }
        }

        Ok(pushdown_support)
    }

    async fn scan(
        &self,
        _state: &dyn Session,
        projection: Option<&[usize]>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> datafusion::error::Result<Arc<dyn ExecutionPlan>> {
        let (workflow_filters, remaining_filters) = WorkflowRunFilters::from_filters(filters);

        let query_params = workflow_filters.to_query_params();

        tracing::debug!(
            owner = %self.owner,
            repo = %self.repo,
            workflow_id = %self.workflow_id,
            pushed_down_filters = ?query_params,
            remaining_filters = ?remaining_filters,
            "Computed GitHub workflow run filter pushdown"
        );

        let github_plan = Arc::new(WorkflowRunsExecutionPlan {
            owner: Arc::clone(&self.owner),
            repo: Arc::clone(&self.repo),
            workflow_id: Arc::clone(&self.workflow_id),
            query_params: if query_params.is_empty() {
                None
            } else {
                Some(query_params)
            },
            limit,
            fetch_logs: self.fetch_logs,
            dataset_name: Arc::clone(&self.dataset_name),
            schema: Arc::clone(&self.schema),
            client: Arc::clone(&self.client),
            properties: Arc::new(PlanProperties::new(
                EquivalenceProperties::new(Arc::clone(&self.schema)),
                Partitioning::UnknownPartitioning(1),
                EmissionType::Final,
                Boundedness::Bounded,
            )),
        });

        if let Some(projection) = projection {
            let mut projection_expr = Vec::with_capacity(projection.len());
            for idx in projection {
                let col_name = self.schema.field(*idx).name();
                projection_expr.push((
                    Arc::new(physical_expr::expressions::Column::new(col_name, *idx))
                        as Arc<dyn PhysicalExpr>,
                    col_name.clone(),
                ));
            }

            let projection_exec = ProjectionExec::try_new(projection_expr, github_plan)?;
            return Ok(Arc::new(projection_exec));
        }

        Ok(github_plan)
    }
}

#[derive(Debug)]
struct WorkflowRunsExecutionPlan {
    owner: Arc<str>,
    repo: Arc<str>,
    workflow_id: Arc<str>,
    query_params: Option<HashMap<String, String>>,
    limit: Option<usize>,
    fetch_logs: bool,
    dataset_name: Arc<str>,
    schema: SchemaRef,
    client: Arc<GithubRestClient>,
    properties: Arc<PlanProperties>,
}

impl DisplayAs for WorkflowRunsExecutionPlan {
    fn fmt_as(
        &self,
        _t: datafusion::physical_plan::DisplayFormatType,
        f: &mut std::fmt::Formatter,
    ) -> std::fmt::Result {
        write!(
            f,
            "GitHubWorkflowRunsExecutionPlan: {}/{} workflow_id={} fetch_logs={} limit={:?} query_params={:?}",
            self.owner, self.repo, self.workflow_id, self.fetch_logs, self.limit, self.query_params
        )
    }
}

#[deny(clippy::missing_trait_methods)]
impl ExecutionPlan for WorkflowRunsExecutionPlan {
    fn with_preserve_order(&self, _preserve_order: bool) -> Option<Arc<dyn ExecutionPlan>> {
        None
    }

    fn name(&self) -> &'static str {
        "GitHubWorkflowRunsExecutionPlan"
    }

    fn static_name() -> &'static str
    where
        Self: Sized,
    {
        "GitHubWorkflowRunsExecutionPlan"
    }

    fn downcast_delegate(&self) -> Option<&dyn ExecutionPlan> {
        None
    }

    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn check_invariants(&self, check: InvariantLevel) -> datafusion::error::Result<()> {
        check_default_invariants(self, check)
    }

    fn required_input_distribution(&self) -> Vec<datafusion::physical_plan::Distribution> {
        vec![]
    }

    /// A leaf: no children, so no distribution requirements.
    fn input_distribution_requirements(
        &self,
    ) -> datafusion::physical_plan::InputDistributionRequirements {
        datafusion::physical_plan::InputDistributionRequirements::new(vec![])
    }

    fn dynamic_expressions_produced(&self) -> Vec<Arc<dyn PhysicalExpr>> {
        Vec::new()
    }

    fn required_input_ordering(
        &self,
    ) -> Vec<Option<datafusion::physical_expr::OrderingRequirements>> {
        vec![]
    }

    fn maintains_input_order(&self) -> Vec<bool> {
        vec![]
    }

    fn benefits_from_input_partitioning(&self) -> Vec<bool> {
        vec![]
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

    fn replace_children(
        self: Arc<Self>,
        _children: Vec<Arc<dyn ExecutionPlan>>,
        _options: datafusion::physical_plan::ReplaceChildrenOptions,
    ) -> datafusion::error::Result<Arc<dyn ExecutionPlan>> {
        // this plan has no children
        Ok(self)
    }

    fn with_new_children(
        self: Arc<Self>,
        _children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> datafusion::error::Result<Arc<dyn ExecutionPlan>> {
        // this plan has no children
        Ok(self)
    }

    fn with_new_children_and_same_properties(
        self: Arc<Self>,
        _children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> datafusion::error::Result<Arc<dyn ExecutionPlan>> {
        // this plan has no children
        Ok(self)
    }

    fn reset_state(self: Arc<Self>) -> datafusion::error::Result<Arc<dyn ExecutionPlan>> {
        Ok(self)
    }

    fn repartitioned(
        &self,
        _target_partitions: usize,
        _config: &datafusion::config::ConfigOptions,
    ) -> datafusion::error::Result<Option<Arc<dyn ExecutionPlan>>> {
        Ok(None)
    }

    fn execute(
        &self,
        _partition: usize,
        context: Arc<TaskContext>,
    ) -> datafusion::error::Result<SendableRecordBatchStream> {
        let owner = Arc::clone(&self.owner);
        let repo = Arc::clone(&self.repo);
        let workflow_id = Arc::clone(&self.workflow_id);
        let query_params = self.query_params.clone();
        let limit = self.limit;
        // Logs are charged to this query's memory pool while they are held.
        let logs = self.fetch_logs.then(|| crate::github::WorkflowLogs {
            memory_pool: Arc::clone(context.memory_pool()),
            dataset_name: Arc::clone(&self.dataset_name),
        });
        let client = Arc::clone(&self.client);

        let stream = futures::stream::once(
            client
                .fetch_workflow_runs(owner, repo, workflow_id, query_params, limit, logs)
                .map_err(|e| match e.downcast::<DataFusionError>() {
                    Ok(error) => *error,
                    Err(e) => DataFusionError::External(e),
                }),
        )
        .try_flatten();

        Ok(Box::pin(RecordBatchStreamAdapter::new(
            self.schema(),
            stream,
        )))
    }

    fn metrics(&self) -> Option<datafusion::physical_plan::metrics::MetricsSet> {
        None
    }

    fn partition_statistics(
        &self,
        _partition: Option<usize>,
    ) -> datafusion::error::Result<Arc<Statistics>> {
        Ok(Arc::new(Statistics::new_unknown(&self.schema())))
    }

    /// A leaf: there are no children whose statistics to request.
    fn child_stats_requests(
        &self,
        _partition: Option<usize>,
    ) -> Vec<datafusion::physical_plan::ChildStats> {
        Vec::new()
    }

    fn statistics_from_inputs(
        &self,
        _input_stats: &[Arc<Statistics>],
        _args: &datafusion::physical_plan::StatisticsArgs,
    ) -> datafusion::error::Result<Arc<Statistics>> {
        Ok(Arc::new(Statistics::new_unknown(&self.schema())))
    }

    fn supports_limit_pushdown(&self) -> bool {
        true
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
        CardinalityEffect::Unknown // this plan has no inputs
    }

    fn try_swapping_with_projection(
        &self,
        _projection: &ProjectionExec,
    ) -> datafusion::error::Result<Option<Arc<dyn ExecutionPlan>>> {
        Ok(None)
    }

    fn gather_filters_for_pushdown(
        &self,
        _phase: FilterPushdownPhase,
        parent_filters: Vec<Arc<dyn PhysicalExpr>>,
        _config: &ConfigOptions,
    ) -> datafusion::error::Result<FilterDescription> {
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
    ) -> datafusion::error::Result<FilterPushdownPropagation<Arc<dyn ExecutionPlan>>> {
        Ok(FilterPushdownPropagation::if_all(child_pushdown_result))
    }

    fn with_new_state(&self, _state: Arc<dyn Any + Send + Sync>) -> Option<Arc<dyn ExecutionPlan>> {
        None
    }

    fn try_pushdown_sort(
        &self,
        _order: &[PhysicalSortExpr],
    ) -> Result<SortOrderPushdownResult<Arc<dyn ExecutionPlan>>, DataFusionError> {
        Ok(SortOrderPushdownResult::Unsupported)
    }

    /// Not serializable: execution calls the GitHub API with this process's client.
    fn try_to_proto(
        &self,
        _ctx: &datafusion::physical_plan::proto::ExecutionPlanEncodeCtx<'_>,
    ) -> datafusion::error::Result<Option<datafusion_proto::protobuf::PhysicalPlanNode>> {
        Ok(None)
    }
}
