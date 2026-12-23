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
    catalog::{CatalogProviderList, TableProvider, cte_worktable::CteWorkTable},
    common::TableReference,
    datasource::{ViewTable, provider_as_source, source_as_provider},
    error::{DataFusionError, Result},
    execution::SessionState,
    logical_expr::{LogicalPlan, logical_plan::TableScan},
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
    Arc, Weak,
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

/// A Spicepod view that follows the tables it reads.
///
/// A plan holds the table each of its scans resolved when it was built. The
/// table registered under a name can be replaced while the view stays
/// registered: a change of writer replaces a shared acceleration's table, and
/// the table it replaced can stop changing. A table's schema can also change in
/// place: a live schema evolution from a change stream widens a column on the
/// writer, and a replica takes up the schema its writer committed. So whenever
/// a table the plan scans was replaced, or no longer has the columns the plan
/// was built against, the plan is resolved again over the tables registered
/// now, keeping the view's columns: every scan is rebuilt from its table and
/// every node above it recomputes its schema. A plan that cannot be resolved
/// again over a changed schema (a column it reads is gone) is kept, and
/// queries of the view fail as they would have. One that cannot be resolved
/// over a replacement fails queries of the view with the reason, rather than
/// read the table it replaced.
#[derive(Debug)]
pub(crate) struct SchemaFollowingView {
    current: parking_lot::RwLock<Arc<ViewTable>>,
    name: TableReference,
    definition: Option<String>,
    tables: RegisteredTables,
}

impl SchemaFollowingView {
    pub(crate) fn new(
        plan: LogicalPlan,
        name: TableReference,
        definition: Option<String>,
        session: &SessionState,
    ) -> Self {
        let tables = RegisteredTables::of(session, &plan);
        Self {
            current: parking_lot::RwLock::new(Arc::new(ViewTable::new(plan, definition.clone()))),
            name,
            definition,
            tables,
        }
    }

    /// The view's plan over the tables registered now, with their current schemas.
    fn current(&self) -> Result<Arc<ViewTable>> {
        let view = Arc::clone(&self.current.read());
        let replaced = self.tables.replaced_scan(view.logical_plan());
        if replaced.is_none() && crate::datafusion::plan_matches_scanned_tables(view.logical_plan())
        {
            return Ok(view);
        }
        match resolve_scans_again(view.logical_plan(), &self.tables) {
            Ok(plan) => {
                let resolved = Arc::new(ViewTable::new(plan, self.definition.clone()));
                *self.current.write() = Arc::clone(&resolved);
                Ok(resolved)
            }
            Err(error) => {
                if let Some(table) = replaced {
                    return Err(DataFusionError::Plan(replaced_table_message(
                        &self.name, &table, &error,
                    )));
                }
                tracing::debug!(
                    "Keeping the plan of view '{}': it cannot be resolved over the current schemas of its tables: {error}",
                    self.name
                );
                Ok(view)
            }
        }
    }
}

/// The error a query of view `view` fails with when its plan cannot be
/// resolved over the table that replaced `table`.
fn replaced_table_message(
    view: &TableReference,
    table: &TableReference,
    cause: &DataFusionError,
) -> String {
    format!(
        "Failed to plan view '{view}' over the tables it reads, so queries of the view fail. '{table}' was replaced, and the view's SQL may read columns that the tables no longer have. Update the view's SQL to match them. For details, visit: https://spiceai.org/docs/components/views. Cause: {cause}"
    )
}

/// Finds the table registered now under a name a plan scans.
#[derive(Debug)]
struct RegisteredTables {
    /// Weak: a view is itself registered in these catalogs.
    catalogs: Weak<dyn CatalogProviderList>,
    default_catalog: String,
    default_schema: String,
    /// The addresses of the tables the plan's table function scans read. Such
    /// a scan carries the function's bare name, which a table can share, so it
    /// never follows a replacement. The plan holds each of these tables, so no
    /// address is reused.
    function_scans: HashSet<usize>,
}

/// The address of `table`, which identifies it while it is held.
fn address(table: &Arc<dyn TableProvider>) -> usize {
    Arc::as_ptr(table).cast::<()>().addr()
}

impl RegisteredTables {
    /// The tables registered in `session`'s catalogs. A scan in `plan` is a
    /// table function's when its bare name is a table function's and it does
    /// not read the table registered under that name.
    fn of(session: &SessionState, plan: &LogicalPlan) -> Self {
        use datafusion::common::tree_node::TreeNodeRecursion;
        let options = session.config_options();
        let mut tables = Self {
            catalogs: Arc::downgrade(session.catalog_list()),
            default_catalog: options.catalog.default_catalog.clone(),
            default_schema: options.catalog.default_schema.clone(),
            function_scans: HashSet::new(),
        };
        let functions: HashSet<String> = session
            .table_functions()
            .keys()
            .map(|name| name.to_lowercase())
            .collect();
        let mut function_scans = HashSet::new();
        let _ = plan.apply_with_subqueries(|node| {
            if let LogicalPlan::TableScan(scan) = node
                && matches!(scan.table_name, TableReference::Bare { .. })
                && functions.contains(&scan.table_name.table().to_lowercase())
                && let Ok(table) = source_as_provider(&scan.source)
                && tables
                    .registered(&scan.table_name)
                    .is_none_or(|registered| address(&registered) != address(&table))
            {
                function_scans.insert(address(&table));
            }
            Ok(TreeNodeRecursion::Continue)
        });
        tables.function_scans = function_scans;
        tables
    }

    /// The table registered under `name` now, from a schema that holds its
    /// tables in memory: a lookup in any other may have to wait.
    fn registered(&self, name: &TableReference) -> Option<Arc<dyn TableProvider>> {
        let name = name
            .clone()
            .resolve(&self.default_catalog, &self.default_schema);
        let schema = self
            .catalogs
            .upgrade()?
            .catalog(&name.catalog)?
            .schema(&name.schema)?;
        runtime_execution_plans::sync_table::resolve_table_sync(schema.as_ref(), &name.table)
    }

    /// The table `scan` reads instead of the one it resolved, when another
    /// has been registered under its name since. A recursive CTE's scan of its
    /// previous step's rows carries the CTE's name, which a table can share,
    /// so it never follows a table either.
    fn replacement(&self, scan: &TableScan) -> Option<Arc<dyn TableProvider>> {
        let resolved = source_as_provider(&scan.source).ok()?;
        if self.function_scans.contains(&address(&resolved)) || resolved.is::<CteWorkTable>() {
            return None;
        }
        let registered = self.registered(&scan.table_name)?;
        (address(&registered) != address(&resolved)).then_some(registered)
    }

    /// The name of a table `plan` scans that has been replaced, if any.
    fn replaced_scan(&self, plan: &LogicalPlan) -> Option<TableReference> {
        use datafusion::common::tree_node::TreeNodeRecursion;
        let mut replaced = None;
        let _ = plan.apply_with_subqueries(|node| {
            if let LogicalPlan::TableScan(scan) = node
                && self.replacement(scan).is_some()
            {
                replaced = Some(scan.table_name.clone());
                return Ok(TreeNodeRecursion::Stop);
            }
            Ok(TreeNodeRecursion::Continue)
        });
        replaced
    }
}

/// `plan` with every table scan rebuilt from the table registered under its
/// name now and that table's current schema, and every node above recomputing
/// its schema from its inputs.
fn resolve_scans_again(plan: &LogicalPlan, tables: &RegisteredTables) -> Result<LogicalPlan> {
    use datafusion::common::tree_node::Transformed;
    use datafusion::logical_expr::logical_plan::TableScanBuilder;
    plan.clone()
        .transform_up_with_subqueries(|node| match node {
            LogicalPlan::TableScan(scan) => {
                let (source, projection) = if let Some(table) = tables.replacement(&scan) {
                    // A projection names columns by position in the replaced
                    // table: the replacement's positions come from their names.
                    let current = table.schema();
                    let projection = scan
                        .projection
                        .is_some()
                        .then(|| {
                            scan.projected_schema
                                .fields()
                                .iter()
                                .map(|field| current.index_of(field.name()))
                                .collect::<Result<Vec<_>, _>>()
                        })
                        .transpose()?;
                    (provider_as_source(table), projection)
                } else {
                    (scan.source, scan.projection)
                };
                Ok(Transformed::yes(LogicalPlan::TableScan(
                    TableScanBuilder::new(scan.table_name, source)
                        .with_projection(projection)
                        .with_filters(scan.filters)
                        .with_fetch(scan.fetch)
                        .with_statistics_requests(scan.statistics_requests)
                        .build()?,
                )))
            }
            other => Ok(Transformed::yes(other.recompute_schema()?)),
        })
        .map(|transformed| transformed.data)
}

#[async_trait]
impl TableProvider for SchemaFollowingView {
    fn schema(&self) -> SchemaRef {
        // A view that cannot read its tables keeps its columns; its queries fail.
        match self.current() {
            Ok(view) => view.schema(),
            Err(_) => self.current.read().schema(),
        }
    }

    fn table_type(&self) -> datafusion::datasource::TableType {
        datafusion::datasource::TableType::View
    }

    fn get_logical_plan(&self) -> Option<std::borrow::Cow<'_, LogicalPlan>> {
        // Without a plan to inline, a query scans the view, which returns the error.
        let view = self.current().ok()?;
        Some(std::borrow::Cow::Owned(view.logical_plan().clone()))
    }

    fn get_table_definition(&self) -> Option<&str> {
        self.definition.as_deref()
    }

    fn supports_filters_pushdown(
        &self,
        filters: &[&datafusion::logical_expr::Expr],
    ) -> Result<Vec<datafusion::logical_expr::TableProviderFilterPushDown>> {
        self.current()?.supports_filters_pushdown(filters)
    }

    async fn scan(
        &self,
        state: &dyn datafusion::catalog::Session,
        projection: Option<&Vec<usize>>,
        filters: &[datafusion::logical_expr::Expr],
        limit: Option<usize>,
    ) -> Result<Arc<dyn datafusion::physical_plan::ExecutionPlan>> {
        self.current()?
            .scan(state, projection, filters, limit)
            .await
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
    let session = ctx.state();
    let plan = runtime_datafusion::analyzer_rule::exact_float_decimal_cast::FloatLiteralSpellings::collect(statement)
        .retain(session.statement_to_plan(statement.clone()).await?)?;
    let view_table = SchemaFollowingView::new(
        plan,
        view.name.clone(),
        Some(view.sql.to_string()),
        &session,
    );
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

    // Configure full-text search. Cayenne's native index needs no wrapper: the
    // acceleration writes and reads it, as for a dataset.
    if view.has_full_text_column() && !view.uses_native_full_text(view.runtime.cayenne_vnext()) {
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
    /// Reopen the acceleration while the registered view continues serving queries.
    WriterChanged,
    /// Load after unregistering the old view and initializing its deferred recreate.
    WriterRecreate,
    /// Build its plan first: its existing acceleration was built from another
    /// definition.
    Definition,
}

pub(crate) fn view_reopen_warning(name: &TableReference, cause: impl std::fmt::Display) -> String {
    format!(
        "Failed to reopen accelerated view '{name}' after its writer changed, so this instance continues serving its existing rows, which may be stale, and refuses refreshes until the view reopens. Spice retries every {} seconds. Cause: {cause}. See https://spiceai.org/docs/components/data-accelerators/cayenne",
        crate::datafusion::WRITER_ROLE_RELOAD_RETRY.as_secs(),
    )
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

    /// None: a view's columns take the types of the tables it reads as this build
    /// registers them. A view whose plan no longer matches its acceleration is
    /// registered again from its definition (see [`Self::read_provider`]).
    async fn retyped_columns(
        &self,
    ) -> std::result::Result<Vec<arrow_tools::type_mapping::RetypedColumn>, RefreshSourceError>
    {
        Ok(Vec::new())
    }
}

#[cfg(test)]
mod tests {
    use super::{SchemaFollowingView, view_reopen_warning};
    use arrow::array::{Int32Array, Int64Array, RecordBatch};
    use arrow_schema::{DataType, Field, Schema};
    use datafusion::{
        catalog::{TableFunctionImpl, TableProvider},
        common::TableReference,
        datasource::MemTable,
        error::Result,
        logical_expr::Expr,
        prelude::SessionContext,
    };
    use runtime_datafusion::schema_provider::SpiceSchemaProvider;
    use std::sync::Arc;

    #[test]
    fn reopen_warning_explains_reads_refresh_and_retry() {
        assert_eq!(
            view_reopen_warning(
                &TableReference::bare("orders"),
                "state location is unreachable"
            ),
            "Failed to reopen accelerated view 'orders' after its writer changed, so this instance continues serving its existing rows, which may be stale, and refuses refreshes until the view reopens. Spice retries every 15 seconds. Cause: state location is unreachable. See https://spiceai.org/docs/components/data-accelerators/cayenne"
        );
    }

    fn items(ids: &[i32]) -> Arc<dyn TableProvider> {
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Int32Array::from(ids.to_vec()))],
        )
        .expect("batch");
        Arc::new(MemTable::try_new(schema, vec![vec![batch]]).expect("table"))
    }

    /// A context whose default schema overwrites a table registered again
    /// under its name, as Spice's schemas do.
    fn context() -> SessionContext {
        let ctx = SessionContext::new();
        ctx.catalog("datafusion")
            .expect("default catalog")
            .register_schema("public", Arc::new(SpiceSchemaProvider::new()))
            .expect("schema");
        ctx
    }

    async fn register_view(ctx: &SessionContext, name: &str, sql: &str) {
        let session = ctx.state();
        let plan = session.create_logical_plan(sql).await.expect("plan");
        let view = SchemaFollowingView::new(
            plan,
            TableReference::bare(name),
            Some(sql.to_string()),
            &session,
        );
        ctx.register_table(name, Arc::new(view))
            .expect("register view");
    }

    async fn view_rows(ctx: &SessionContext) -> i64 {
        let batches = ctx
            .sql("SELECT count(*) FROM item_view")
            .await
            .expect("query")
            .collect()
            .await
            .expect("collect");
        batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("count")
            .value(0)
    }

    #[tokio::test]
    async fn a_view_reads_the_table_registered_in_place_of_the_one_it_planned_against() {
        let ctx = context();
        ctx.register_table("items", items(&[1, 2]))
            .expect("register");
        register_view(&ctx, "item_view", "SELECT id FROM items").await;

        ctx.register_table("items", items(&[1, 2, 3]))
            .expect("replace");

        assert_eq!(
            view_rows(&ctx).await,
            3,
            "the view reads the replacement table"
        );
    }

    #[tokio::test]
    async fn a_view_reads_a_table_replaced_while_the_view_was_planned() {
        let ctx = context();
        ctx.register_table("items", items(&[1, 2]))
            .expect("register");
        let session = ctx.state();
        let plan = session
            .create_logical_plan("SELECT id FROM items")
            .await
            .expect("plan");
        ctx.register_table("items", items(&[1, 2, 3]))
            .expect("replace");
        let view =
            SchemaFollowingView::new(plan, TableReference::bare("item_view"), None, &session);
        ctx.register_table("item_view", Arc::new(view))
            .expect("register view");

        assert_eq!(view_rows(&ctx).await, 3, "the view reads the replacement");
    }

    #[tokio::test]
    async fn a_view_fails_rather_than_read_a_replaced_table_its_sql_cannot_read() {
        let ctx = context();
        ctx.register_table("items", items(&[1, 2]))
            .expect("register");
        register_view(&ctx, "item_view", "SELECT id FROM items").await;

        let schema = Arc::new(Schema::new(vec![Field::new(
            "other",
            DataType::Int32,
            false,
        )]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Int32Array::from(vec![1, 2, 3]))],
        )
        .expect("batch");
        ctx.register_table(
            "items",
            Arc::new(MemTable::try_new(schema, vec![vec![batch]]).expect("table")),
        )
        .expect("replace");

        let result = match ctx.sql("SELECT count(*) FROM item_view").await {
            Ok(frame) => frame.collect().await.map(|_| ()),
            Err(error) => Err(error),
        };
        let Err(error) = result else {
            panic!("a query of the view read the replaced table");
        };
        assert!(
            error
                .to_string()
                .contains("Failed to plan view 'item_view' over the tables it reads"),
            "{error}"
        );
    }

    #[derive(Debug)]
    struct Ids;

    impl TableFunctionImpl for Ids {
        fn call(&self, _args: &[Expr]) -> Result<Arc<dyn TableProvider>> {
            Ok(items(&[1, 2, 3]))
        }
    }

    #[tokio::test]
    async fn a_table_function_scan_never_reads_the_table_sharing_its_name() {
        let ctx = context();
        ctx.register_udtf("items", Arc::new(Ids));
        ctx.register_table("items", items(&[1])).expect("register");
        register_view(&ctx, "item_view", "SELECT id FROM LATERAL items()").await;

        assert_eq!(
            view_rows(&ctx).await,
            3,
            "the view reads the function's rows"
        );
    }

    #[tokio::test]
    async fn a_view_of_a_view_never_reads_the_table_sharing_a_table_functions_name() {
        let ctx = context();
        ctx.register_udtf("items", Arc::new(Ids));
        ctx.register_table("items", items(&[1])).expect("register");
        register_view(&ctx, "inner_view", "SELECT id FROM LATERAL items()").await;
        register_view(&ctx, "item_view", "SELECT id FROM inner_view").await;

        assert_eq!(
            view_rows(&ctx).await,
            3,
            "the view reads the function's rows"
        );
    }

    #[tokio::test]
    async fn a_view_of_a_table_sharing_a_table_functions_name_reads_its_replacement() {
        let ctx = context();
        ctx.register_udtf("items", Arc::new(Ids));
        ctx.register_table("items", items(&[1])).expect("register");
        register_view(&ctx, "item_view", "SELECT id FROM items").await;
        ctx.register_table("items", items(&[1, 2]))
            .expect("replace");

        assert_eq!(view_rows(&ctx).await, 2, "the view reads the replacement");
    }

    fn edges(pairs: &[(i32, i32)]) -> Arc<dyn TableProvider> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("src", DataType::Int32, false),
            Field::new("dst", DataType::Int32, false),
        ]));
        let (src, dst): (Vec<i32>, Vec<i32>) = pairs.iter().copied().unzip();
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int32Array::from(src)),
                Arc::new(Int32Array::from(dst)),
            ],
        )
        .expect("batch");
        Arc::new(MemTable::try_new(schema, vec![vec![batch]]).expect("table"))
    }

    /// The ids reachable from 1 over `edges`, in a CTE named like the table
    /// `items`.
    const REACHABLE_ITEMS: &str = "WITH RECURSIVE items AS (SELECT CAST(1 AS INT) AS id UNION \
         SELECT edges.dst FROM edges JOIN items ON edges.src = items.id) \
         SELECT id FROM items";

    #[tokio::test]
    async fn a_recursive_cte_never_reads_the_table_sharing_its_name() {
        let ctx = context();
        ctx.register_table("items", items(&[1])).expect("register");
        ctx.register_table("edges", edges(&[(1, 2), (2, 3)]))
            .expect("register");
        register_view(&ctx, "item_view", REACHABLE_ITEMS).await;

        assert_eq!(
            view_rows(&ctx).await,
            3,
            "the recursion reads its previous step's rows"
        );
    }

    #[tokio::test]
    async fn a_recursive_cte_reads_a_replaced_table() {
        let ctx = context();
        ctx.register_table("items", items(&[1])).expect("register");
        ctx.register_table("edges", edges(&[(1, 2), (2, 3)]))
            .expect("register");
        register_view(&ctx, "item_view", REACHABLE_ITEMS).await;

        ctx.register_table("edges", edges(&[(1, 2), (2, 3), (3, 4)]))
            .expect("replace");

        assert_eq!(
            view_rows(&ctx).await,
            4,
            "the recursion reads the replacement table"
        );
    }
}
