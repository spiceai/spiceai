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
use crate::{
    component::view::View, dataaccelerator::spice_sys::dataset_checkpointer,
    datafusion::TableInstance, embeddings::index::table::wrap_table_as_index,
    search::full_text::table::add_full_text_search_to_table, status::RuntimeStatus,
};
use ::datafusion::sql::parser;
use arrow_schema::SchemaRef;
use arrow_tools::schema::schema_difference;
use async_trait::async_trait;
use datafusion::{
    catalog::TableProvider,
    common::TableReference,
    datasource::ViewTable,
    error::{DataFusionError, Result},
    logical_expr::LogicalPlan,
    prelude::SessionContext,
};
use runtime_acceleration::dataset_checkpoint::DatasetCheckpointer;
use runtime_acceleration::sidecar::OpenOption;
use runtime_acceleration::snapshot::SnapshotBehavior;
use runtime_component::dataset::acceleration::RefreshMode;
use runtime_search::embeddings::{table::EmbeddingTable, warm_index_on_zero_results};
use runtime_table::refresh_source::{RefreshSource, RefreshSourceError};
use snafu::ResultExt;
use spicepod::component::embeddings::ColumnEmbeddingConfig;
use std::collections::HashSet;
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};

pub(crate) use runtime_datafusion::dependent_tables::{
    FunctionCall, function_calls, get_dependent_table_names, table_function_arguments,
};

/// The tables a view reads: the tables its SQL names, and the arguments of its
/// table-function calls that name a dataset or view, like the `docs` of
/// `text_search(docs, 'fox')`. Every dataset and view has a status from the start
/// of loading, before its table is registered.
pub(crate) fn get_view_dependencies(
    statement: &parser::Statement,
    status: &RuntimeStatus,
) -> Vec<TableReference> {
    let mut tables = get_dependent_table_names(statement);
    let declared: HashSet<_> = status
        .get_dataset_statuses()
        .into_keys()
        .chain(status.get_view_statuses().into_keys())
        .map(crate::datafusion::resolve_table_reference)
        .collect();
    for argument in table_function_arguments(statement) {
        if declared.contains(&crate::datafusion::resolve_table_reference(
            argument.clone(),
        )) && !tables.contains(&argument)
        {
            tables.push(argument);
        }
    }
    tables
}

/// A Spicepod view that follows the schemas of the tables it reads.
///
/// A dataset's schema can change while the view stays registered: a live
/// schema evolution from a change stream widens a column on the writer, and a
/// replica takes up the schema its writer committed. A plan built when the view
/// was registered still reads the old column types, and a query of the view
/// then fails on the difference in schemas. So whenever a table the plan scans
/// no longer has the columns the plan was built against, the plan is resolved
/// again over the tables as they are now, keeping the view's columns: every
/// scan is rebuilt from its table and every node above it recomputes its
/// schema. A plan that cannot be resolved again (a column it reads is gone) is
/// kept, and queries of the view fail as they would have.
#[derive(Debug)]
pub(crate) struct SchemaFollowingView {
    current: parking_lot::RwLock<Arc<ViewTable>>,
    definition: Option<String>,
}

impl SchemaFollowingView {
    pub(crate) fn new(plan: LogicalPlan, definition: Option<String>) -> Self {
        Self {
            current: parking_lot::RwLock::new(Arc::new(ViewTable::new(plan, definition.clone()))),
            definition,
        }
    }

    /// The view's plan over the tables' current schemas.
    fn current(&self) -> Arc<ViewTable> {
        let view = Arc::clone(&self.current.read());
        if crate::datafusion::plan_matches_scanned_tables(view.logical_plan()) {
            return view;
        }
        match resolve_scans_again(view.logical_plan()) {
            Ok(plan) => {
                let resolved = Arc::new(ViewTable::new(plan, self.definition.clone()));
                *self.current.write() = Arc::clone(&resolved);
                resolved
            }
            Err(error) => {
                tracing::debug!(
                    "Keeping the plan of view {:?}: it cannot be resolved over the current schemas of its tables: {error}",
                    self.definition
                );
                view
            }
        }
    }
}

/// `plan` with every table scan rebuilt from its table's current schema, and
/// every node above recomputing its schema from its inputs.
fn resolve_scans_again(plan: &LogicalPlan) -> Result<LogicalPlan> {
    use datafusion::common::tree_node::Transformed;
    use datafusion::logical_expr::logical_plan::TableScanBuilder;
    plan.clone()
        .transform_up_with_subqueries(|node| match node {
            LogicalPlan::TableScan(scan) => Ok(Transformed::yes(LogicalPlan::TableScan(
                TableScanBuilder::new(scan.table_name, scan.source)
                    .with_projection(scan.projection)
                    .with_filters(scan.filters)
                    .with_fetch(scan.fetch)
                    .with_statistics_requests(scan.statistics_requests)
                    .build()?,
            ))),
            other => Ok(Transformed::yes(other.recompute_schema()?)),
        })
        .map(|transformed| transformed.data)
}

#[async_trait]
impl TableProvider for SchemaFollowingView {
    fn schema(&self) -> SchemaRef {
        self.current().schema()
    }

    fn table_type(&self) -> datafusion::datasource::TableType {
        datafusion::datasource::TableType::View
    }

    fn get_logical_plan(&self) -> Option<std::borrow::Cow<'_, LogicalPlan>> {
        Some(std::borrow::Cow::Owned(
            self.current().logical_plan().clone(),
        ))
    }

    fn get_table_definition(&self) -> Option<&str> {
        self.definition.as_deref()
    }

    fn supports_filters_pushdown(
        &self,
        filters: &[&datafusion::logical_expr::Expr],
    ) -> Result<Vec<datafusion::logical_expr::TableProviderFilterPushDown>> {
        self.current().supports_filters_pushdown(filters)
    }

    async fn scan(
        &self,
        state: &dyn datafusion::catalog::Session,
        projection: Option<&Vec<usize>>,
        filters: &[datafusion::logical_expr::Expr],
        limit: Option<usize>,
    ) -> Result<Arc<dyn datafusion::physical_plan::ExecutionPlan>> {
        self.current().scan(state, projection, filters, limit).await
    }
}

pub(crate) async fn prepare_view(
    ctx: &SessionContext,
    statement: &parser::Statement,
    view: &Arc<View>,
) -> Result<Arc<dyn TableProvider>> {
    // Keep the spellings of float tokens the planned `f64` literals lose, as the
    // query planner does, so a view filtering a decimal column on such a literal
    // matches what its SQL says.
    let plan = runtime_datafusion::analyzer_rule::exact_float_decimal_cast::FloatLiteralSpellings::collect(statement)
        .retain(ctx.state().statement_to_plan(statement.clone()).await?)?;
    let view_table = SchemaFollowingView::new(plan, Some(view.sql.to_string()));
    let mut tbl_provider = Arc::new(view_table) as Arc<dyn TableProvider>;

    // Add any embedding columns (and vector engine, if applicable)
    if view.has_embeddings() {
        let file_format = view.params.get("file_format").map(String::as_str);
        if let Some(ref vectors) = view.vectors
            && vectors.enabled
        {
            let on_zero_results = warm_index_on_zero_results(view.acceleration.as_ref());

            tbl_provider = wrap_table_as_index(
                &Arc::new(ctx.clone()),
                &view.runtime.embeds(),
                &view.runtime.secrets(),
                &view.name,
                &view.columns,
                file_format,
                tbl_provider,
                vectors,
                on_zero_results,
            )
            .await?;
        } else {
            tbl_provider = EmbeddingTable::from_spicepod_columns(
                tbl_provider,
                view.columns
                    .iter()
                    .flat_map(|col| {
                        col.embeddings.iter().map(|emb| ColumnEmbeddingConfig {
                            column: col.name.clone(),
                            model: emb.model.clone(),
                            primary_keys: emb.row_ids.clone(),
                            chunking: emb.chunking.clone(),
                            vector_size: emb.vector_size,
                            aggregation: emb.aggregation,
                            max_elements_per_row: emb.max_elements_per_row,
                        })
                    })
                    .collect(),
                &view.runtime.embeds(),
                file_format,
            )
            .await
            .boxed()
            .map_err(DataFusionError::External)?;
        }
    }

    // Configure full-text search
    if view.has_full_text_column() {
        tbl_provider =
            add_full_text_search_to_table(&tbl_provider, &view.columns, &view.name, false)?
                as Arc<dyn TableProvider>;
    }

    Ok(tbl_provider)
}

/// How [`crate::datafusion::DataFusion::register_view`] may start an accelerated view.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ViewStart {
    /// Serve its existing acceleration, if it has one, while its plan is built.
    ExistingAcceleration,
    /// Build its plan first: its existing acceleration was built from another
    /// definition.
    Definition,
}

/// The source of an accelerated view registered from its existing acceleration
/// before the tables it reads have loaded: the view's own plan, built once every
/// table it reads is ready. `read_provider` waits for them rather than failing, so
/// the plan resolves as soon as they are ready instead of at the next backoff step.
///
/// A plan whose schema is not the acceleration's means the view was redefined since
/// the acceleration was built: the view is registered again from its definition, and
/// this source never resolves.
pub(crate) struct ViewRefreshSource {
    ctx: Arc<SessionContext>,
    statement: parser::Statement,
    view: Arc<View>,
    reads: Vec<TableReference>,
    status: Arc<RuntimeStatus>,
    served_schema: SchemaRef,
    redefined: AtomicBool,
    registered: tokio::sync::watch::Sender<Option<TableInstance>>,
}

impl ViewRefreshSource {
    pub(crate) fn new_arc(
        ctx: Arc<SessionContext>,
        statement: parser::Statement,
        view: Arc<View>,
        reads: Vec<TableReference>,
        status: Arc<RuntimeStatus>,
        served_schema: SchemaRef,
    ) -> Arc<Self> {
        Arc::new(Self {
            ctx,
            statement,
            view,
            reads,
            status,
            served_schema,
            redefined: AtomicBool::new(false),
            registered: tokio::sync::watch::Sender::new(None),
        })
    }

    /// Records the table the view is registered as against this source. A redefined
    /// view is registered again only after that, so the new registration replaces this
    /// one rather than being replaced by it, and only while that table is still the
    /// one registered.
    pub(crate) fn mark_registered(&self, instance: TableInstance) {
        self.registered.send_replace(Some(instance));
    }

    /// The view's plan, built once every table it reads is ready, or `None` when it does
    /// not serve the acceleration's schema: the view was redefined.
    pub(crate) async fn plan_on_served_schema(&self) -> Result<Option<Arc<dyn TableProvider>>> {
        let provider = self.plan().await?;
        Ok(schema_difference(&self.served_schema, &provider.schema())
            .is_none()
            .then_some(provider))
    }

    async fn plan(&self) -> Result<Arc<dyn TableProvider>> {
        crate::datafusion::wait_until_dependent_tables_are_ready(
            &self.view.name,
            &self.reads,
            &self.status,
        )
        .await;
        prepare_view(&self.ctx, &self.statement, &self.view).await
    }
}

impl std::fmt::Debug for ViewRefreshSource {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ViewRefreshSource")
            .field("view", &self.view.name)
            .field("reads", &self.reads)
            .finish_non_exhaustive()
    }
}

#[async_trait]
impl RefreshSource for ViewRefreshSource {
    fn resolve_refresh_mode(&self, _requested: Option<RefreshMode>) -> RefreshMode {
        // `ViewBuilder::try_from` rejects every refresh mode but `full`.
        RefreshMode::Full
    }

    async fn read_provider(
        &self,
    ) -> std::result::Result<Arc<dyn TableProvider>, RefreshSourceError> {
        let provider = self
            .plan()
            .await
            .map_err(|e| Box::new(e) as RefreshSourceError)?;
        if schema_difference(&self.served_schema, &provider.schema()).is_some() {
            if !self.redefined.swap(true, Ordering::SeqCst) {
                let mut registered = self.registered.subscribe();
                if let Ok(instance) = registered.wait_for(Option::is_some).await
                    && let Some(instance) = instance.clone()
                {
                    tokio::spawn(
                        Arc::clone(&self.view.runtime)
                            .reregister_view_from_definition(Arc::clone(&self.view), instance),
                    );
                }
            }
            std::future::pending::<()>().await;
        }
        Ok(provider)
    }

    async fn checkpointer(&self) -> Option<Arc<dyn DatasetCheckpointer>> {
        dataset_checkpointer(
            self.view.as_ref(),
            self.view.runtime.accelerator_engine_registry(),
            OpenOption::OpenExisting,
            SnapshotBehavior::Disabled,
        )
        .await
        .ok()
    }
}
