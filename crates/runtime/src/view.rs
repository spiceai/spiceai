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
    catalog::{
        CatalogProviderList, TableFunction, TableFunctionArgs, TableFunctionImpl, TableProvider,
        cte_worktable::CteWorkTable,
    },
    common::{DFSchema, TableReference, plan_err},
    datasource::{DefaultTableSource, ViewTable, source_as_provider},
    error::{DataFusionError, Result},
    execution::SessionState,
    logical_expr::{Expr, LogicalPlan, TableSource, Volatility, logical_plan::TableScan},
    physical_plan::table_function::TableFunctionBinding,
    prelude::SessionContext,
};
use runtime_acceleration::dataset_checkpoint::DatasetCheckpointer;
use runtime_acceleration::sidecar::OpenOption;
use runtime_acceleration::snapshot::SnapshotBehavior;
use runtime_component::dataset::acceleration::RefreshMode;
use runtime_datafusion::{error::find_datafusion_root, schema_provider::table_changes};
use runtime_search::embeddings::{table::EmbeddingTable, warm_index_on_zero_results};
use runtime_table::refresh_source::{RefreshSource, RefreshSourceError};
use search::generation::text_search::index::IndexLifetime;
use snafu::ResultExt;
use spicepod::component::embeddings::ColumnEmbeddingConfig;
use std::collections::{HashMap, HashSet};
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
///
/// A table function resolves the tables it reads when it is called, and its scan
/// does not say which. So a view that calls one makes the same call again once any
/// table was registered or removed, and fails while that is not possible.
pub(crate) struct SchemaFollowingView {
    current: parking_lot::RwLock<Arc<Planned>>,
    name: TableReference,
    definition: Option<String>,
    /// Weak: the session holds the catalogs the view is registered in.
    session: Weak<parking_lot_0_13::RwLock<SessionState>>,
}

impl std::fmt::Debug for SchemaFollowingView {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SchemaFollowingView")
            .field("name", &self.name)
            .field("current", &self.current)
            .finish_non_exhaustive()
    }
}

#[derive(Debug)]
struct Planned {
    view: Arc<ViewTable>,
    tables: RegisteredTables,
    /// The table function calls the plan scans, its inner views' included.
    calls: Vec<TableFunctionCall>,
    /// [`table_changes`] from before the plan was made.
    changes: u64,
}

impl SchemaFollowingView {
    /// The view `plan`, which was made with `calls` after `changes` was read from
    /// [`table_changes`].
    fn new(
        ctx: &SessionContext,
        (plan, calls): (LogicalPlan, Vec<TableFunctionCall>),
        changes: u64,
        name: TableReference,
        definition: Option<String>,
    ) -> Self {
        let planned = Planned {
            tables: RegisteredTables::of(&ctx.state(), &plan),
            calls,
            view: Arc::new(ViewTable::new(plan, definition.clone())),
            changes,
        };
        Self {
            current: parking_lot::RwLock::new(Arc::new(planned)),
            name,
            definition,
            session: ctx.state_weak_ref(),
        }
    }

    /// The view's plan over the tables registered now, with their current schemas.
    fn current(&self) -> Result<Arc<Planned>> {
        let planned = Arc::clone(&self.current.read());
        let changes = table_changes();
        if !planned.calls.is_empty() && planned.changes != changes {
            return self.call_again(&planned, changes).map_err(|error| {
                let message = format!(
                    "Failed to plan view '{}' again after a table was registered or removed, so queries of the view fail until it can be. Check that the tables its SQL reads are loaded and have the columns it reads. For details, visit: https://spiceai.org/docs/components/views",
                    self.name
                );
                match find_datafusion_root(error) {
                    // Its type tells a client whether to retry.
                    cause @ DataFusionError::External(_) => cause.context(message),
                    cause => DataFusionError::Plan(format!("{message}. Cause: {cause}")),
                }
            });
        }
        let view = &planned.view;
        let replaced = planned.tables.replaced_scan(view.logical_plan());
        if replaced.is_none() && crate::datafusion::plan_matches_scanned_tables(view.logical_plan())
        {
            return Ok(planned);
        }
        match resolve_scans_again(view.logical_plan(), &planned.tables, &HashMap::new()) {
            Ok(plan) => Ok(self.replace(
                plan,
                planned.tables.clone(),
                planned.calls.clone(),
                planned.changes,
            )),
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
                Ok(planned)
            }
        }
    }

    fn replace(
        &self,
        plan: LogicalPlan,
        tables: RegisteredTables,
        calls: Vec<TableFunctionCall>,
        changes: u64,
    ) -> Arc<Planned> {
        let planned = Arc::new(Planned {
            view: Arc::new(ViewTable::new(plan, self.definition.clone())),
            tables,
            calls,
            changes,
        });
        let mut current = self.current.write();
        // Another query can have resolved the view over later changes meanwhile.
        if current.changes <= changes {
            *current = Arc::clone(&planned);
        }
        planned
    }

    /// The view's plan over the tables registered now, with its table functions called
    /// again.
    fn call_again(&self, planned: &Planned, changes: u64) -> Result<Arc<Planned>> {
        let Some(session) = self.session.upgrade() else {
            return plan_err!("the runtime is shutting down");
        };
        let session = session.read().clone();
        let mut calls = Vec::with_capacity(planned.calls.len());
        let mut called = HashMap::with_capacity(planned.calls.len());
        for call in &planned.calls {
            // A call comes after those its arguments make.
            let args = call
                .args
                .iter()
                .map(|arg| resolve_argument_again(arg, &planned.tables, &called))
                .collect::<Result<Vec<_>>>()?;
            let again = TableFunctionCall {
                function: Arc::clone(&call.function),
                table: call
                    .function
                    .create_table_provider_with_args(TableFunctionArgs::new(&args, &session))?,
                args,
            };
            called.insert(address(&call.table), again.clone());
            calls.push(again);
        }
        let plan = resolve_scans_again(planned.view.logical_plan(), &planned.tables, &called)?;
        let mut tables = planned.tables.clone();
        tables.function_scans = tables
            .function_scans
            .iter()
            .map(|scanned| {
                called
                    .get(scanned)
                    .map_or(*scanned, |call| address(&call.table))
            })
            .collect();
        Ok(self.replace(plan, tables, calls, changes))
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

/// A call of a table function in a view's SQL, and the table it returned.
#[derive(Debug, Clone)]
struct TableFunctionCall {
    function: Arc<TableFunction>,
    args: Vec<Expr>,
    table: Arc<dyn TableProvider>,
}

tokio::task_local! {
    /// The table function calls of the view being planned, and of the views it reads.
    static CALLS: parking_lot::Mutex<Vec<TableFunctionCall>>;
}

/// Records the calls of a table function while a view is planned.
#[derive(Debug)]
struct RecordedFunction(Arc<TableFunction>);

#[deny(clippy::missing_trait_methods)]
impl TableFunctionImpl for RecordedFunction {
    fn volatility(&self) -> Volatility {
        self.0.function().volatility()
    }

    fn bind_with_input(
        &self,
        args: TableFunctionArgs,
        input: &DFSchema,
    ) -> Result<Option<TableFunctionBinding>> {
        self.0.function().bind_with_input(args, input)
    }

    fn call(&self, args: &[Expr]) -> Result<Arc<dyn TableProvider>> {
        #[expect(deprecated)]
        self.0.function().call(args)
    }

    fn call_with_args(&self, args: TableFunctionArgs) -> Result<Arc<dyn TableProvider>> {
        let exprs = args.exprs().to_vec();
        let table = self.0.create_table_provider_with_args(args)?;
        let _ = CALLS.try_with(|calls| {
            calls.lock().push(TableFunctionCall {
                function: Arc::clone(&self.0),
                args: exprs,
                table: Arc::clone(&table),
            });
        });
        Ok(table)
    }
}

/// The plan of `statement` and the table function calls in it.
///
/// It keeps the spellings of float tokens the planned `f64` literals lose, as the query
/// planner does, so a view filtering a decimal column on such a literal matches what its
/// SQL says.
async fn plan_statement(
    mut session: SessionState,
    statement: &parser::Statement,
) -> Result<(LogicalPlan, Vec<TableFunctionCall>)> {
    let functions = session.table_functions().clone();
    for (name, function) in functions {
        session.register_udtf(&name, Arc::new(RecordedFunction(function)));
    }
    CALLS
        .scope(parking_lot::Mutex::default(), async {
            let plan = session.statement_to_plan(statement.clone()).await?;
            let plan = runtime_datafusion::analyzer_rule::exact_float_decimal_cast::FloatLiteralSpellings::collect(statement)
                .retain(plan)?;
            Ok((plan, CALLS.with(|calls| std::mem::take(&mut *calls.lock()))))
        })
        .await
}

/// Finds the table registered now under a name a plan scans.
#[derive(Debug, Clone)]
struct RegisteredTables {
    /// Weak: a view is itself registered in these catalogs.
    catalogs: Weak<dyn CatalogProviderList>,
    default_catalog: String,
    default_schema: String,
    /// The addresses of the tables the plan's table function scans read. Such
    /// a scan is named like the call, `f(1, 2)`, which a table can be too, so it
    /// never follows a replacement. The plan holds each of these tables, so no
    /// address is reused.
    function_scans: HashSet<usize>,
}

/// The address of `table`, which identifies it while it is held.
fn address(table: &Arc<dyn TableProvider>) -> usize {
    Arc::as_ptr(table).cast::<()>().addr()
}

/// The function a scan named `name` calls, if it is named like a call.
fn called_function(name: &TableReference) -> Option<&str> {
    match name {
        TableReference::Bare { table } => table.split_once('(').map(|(function, _)| function),
        _ => None,
    }
}

impl RegisteredTables {
    /// The tables registered in `session`'s catalogs. A scan in `plan` is a
    /// table function's when its bare name is a call of a table function and it
    /// does not read the table registered under that name.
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
                && let Some(function) = called_function(&scan.table_name)
                && functions.contains(&function.to_lowercase())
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
        // A function can return a table that is also registered.
        let of_function = called_function(&scan.table_name).is_some()
            && self.function_scans.contains(&address(&resolved));
        if of_function || resolved.is::<CteWorkTable>() {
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

/// `arg` of a table function call with the plans of its subqueries resolved again.
fn resolve_argument_again(
    arg: &Expr,
    tables: &RegisteredTables,
    called: &HashMap<usize, TableFunctionCall>,
) -> Result<Expr> {
    use datafusion::common::tree_node::{Transformed, TreeNode};
    arg.clone()
        .transform_up(|expr| match expr {
            Expr::ScalarSubquery(subquery) => {
                let plan = resolve_scans_again(&subquery.subquery, tables, called)?;
                Ok(Transformed::yes(Expr::ScalarSubquery(
                    subquery.with_plan(Arc::new(plan)),
                )))
            }
            other => Ok(Transformed::no(other)),
        })
        .map(|arg| arg.data)
}

/// `plan` with every table scan rebuilt from the table registered under its
/// name now and that table's current schema, and every node above recomputing
/// its schema from its inputs. `called` holds the table function calls made again, by
/// the address of the table each returned before.
fn resolve_scans_again(
    plan: &LogicalPlan,
    tables: &RegisteredTables,
    called: &HashMap<usize, TableFunctionCall>,
) -> Result<LogicalPlan> {
    use datafusion::common::tree_node::Transformed;
    use datafusion::logical_expr::logical_plan::TableScanBuilder;
    plan.clone()
        .transform_up_with_subqueries(|node| match node {
            LogicalPlan::TableScan(scan) => {
                let call = source_as_provider(&scan.source)
                    .ok()
                    .and_then(|table| called.get(&address(&table)))
                    .filter(|call| {
                        called_function(&scan.table_name)
                            .is_some_and(|name| name.eq_ignore_ascii_case(call.function.name()))
                    });
                let replacement = match call {
                    Some(call) => Some(Arc::clone(&call.table)),
                    None => tables.replacement(&scan),
                };
                let (source, projection) = if let Some(table) = replacement {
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
                    let source =
                        DefaultTableSource::new(table).with_volatile(scan.source.is_volatile());
                    (Arc::new(source) as Arc<dyn TableSource>, projection)
                } else {
                    (scan.source, scan.projection)
                };
                Ok(Transformed::yes(LogicalPlan::TableScan(
                    TableScanBuilder::new(scan.table_name, source)
                        .with_projection(projection)
                        .with_filters(scan.filters)
                        .with_fetch(scan.fetch)
                        .with_skip(scan.skip)
                        .with_statistics_requests(*scan.statistics_requests)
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
            Ok(planned) => planned.view.schema(),
            Err(_) => self.current.read().view.schema(),
        }
    }

    fn table_type(&self) -> datafusion::datasource::TableType {
        datafusion::datasource::TableType::View
    }

    fn get_logical_plan(&self) -> Option<std::borrow::Cow<'_, LogicalPlan>> {
        // Without a plan to inline, a query scans the view, which returns the error.
        let planned = self.current().ok()?;
        let _ = CALLS.try_with(|calls| calls.lock().extend(planned.calls.iter().cloned()));
        Some(std::borrow::Cow::Owned(planned.view.logical_plan().clone()))
    }

    fn get_table_definition(&self) -> Option<&str> {
        self.definition.as_deref()
    }

    fn supports_filters_pushdown(
        &self,
        filters: &[&datafusion::logical_expr::Expr],
    ) -> Result<Vec<datafusion::logical_expr::TableProviderFilterPushDown>> {
        self.current()?.view.supports_filters_pushdown(filters)
    }

    async fn scan(
        &self,
        state: &dyn datafusion::catalog::Session,
        projection: Option<&[usize]>,
        filters: &[datafusion::logical_expr::Expr],
        limit: Option<usize>,
    ) -> Result<Arc<dyn datafusion::physical_plan::ExecutionPlan>> {
        self.current()?
            .view
            .scan(state, projection, filters, limit)
            .await
    }
}

/// Whether the view that failed with `error` can be prepared later: a dataset it searches
/// cannot be searched yet, or its index directory cannot be created now.
pub(crate) fn can_be_prepared_later(error: &(dyn std::error::Error + 'static)) -> bool {
    use runtime_datafusion::error::SpiceExternalError;
    use search::generation::text_search::Error as TextSearchError;
    std::iter::successors(Some(error), |error| error.source()).any(|error| {
        matches!(
            error.downcast_ref::<SpiceExternalError>(),
            Some(
                SpiceExternalError::FullTextIndexAwaitsSource { .. }
                    | SpiceExternalError::AccelerationNotReady { .. }
            )
        ) || matches!(
            error.downcast_ref::<TextSearchError>(),
            Some(TextSearchError::InstanceDirectoryError { .. })
        )
    })
}

pub(crate) async fn prepare_view(
    ctx: &SessionContext,
    statement: &parser::Statement,
    view: &Arc<View>,
) -> Result<Arc<dyn TableProvider>> {
    let changes = table_changes();
    let plan = plan_statement(ctx.state(), statement).await?;
    let view_table = SchemaFollowingView::new(
        ctx,
        plan,
        changes,
        view.name.clone(),
        Some(view.sql.to_string()),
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
        // As for a dataset (`dataset_index_lifetime`); a view is never cached.
        let lifetime = if view.runtime.cayenne_vnext() && view.is_file_accelerated() {
            IndexLifetime::TableInstance
        } else {
            IndexLifetime::Durable
        };
        tbl_provider = add_full_text_search_to_table(
            &tbl_provider,
            &view.columns,
            &view.name,
            false,
            lifetime,
        )? as Arc<dyn TableProvider>;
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
}

#[cfg(test)]
mod tests {
    use super::{SchemaFollowingView, plan_statement, view_reopen_warning};
    use arrow::array::{Int32Array, Int64Array, RecordBatch};
    use arrow_schema::{DataType, Field, Schema};
    use datafusion::{
        catalog::{SchemaProvider, TableFunctionImpl, TableProvider},
        common::TableReference,
        datasource::MemTable,
        error::Result,
        execution::SessionState,
        logical_expr::Expr,
        prelude::SessionContext,
    };
    use runtime_datafusion::schema_provider::{SpiceSchemaProvider, table_changes};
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

    /// A disk problem can pass, so the view is tried again; its configuration cannot.
    #[test]
    fn a_view_waits_for_its_index_directory_and_not_for_its_configuration() {
        use search::generation::text_search::Error;
        let wrapped = |error: Error| datafusion::error::DataFusionError::External(Box::new(error));
        assert!(super::can_be_prepared_later(&wrapped(
            Error::InstanceDirectoryError {
                source: Box::new(std::io::Error::from(std::io::ErrorKind::StorageFull)),
                path: "/data/fts".to_string(),
            }
        )));
        assert!(!super::can_be_prepared_later(&wrapped(Error::NoPrimaryKey)));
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
        let view = planned_view(ctx, name, sql).await;
        ctx.register_table(name, Arc::new(view))
            .expect("register view");
    }

    async fn planned_view(ctx: &SessionContext, name: &str, sql: &str) -> SchemaFollowingView {
        let session = ctx.state();
        let dialect = session.config().options().sql_parser.dialect;
        let statement = session.sql_to_statement(sql, &dialect).expect("statement");
        let changes = table_changes();
        let plan = plan_statement(session, &statement).await.expect("plan");
        SchemaFollowingView::new(
            ctx,
            plan,
            changes,
            TableReference::bare(name),
            Some(sql.to_string()),
        )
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
        let changes = table_changes();
        let plan = ctx
            .state()
            .create_logical_plan("SELECT id FROM items")
            .await
            .expect("plan");
        ctx.register_table("items", items(&[1, 2, 3]))
            .expect("replace");
        let view = SchemaFollowingView::new(
            &ctx,
            (plan, Vec::new()),
            changes,
            TableReference::bare("item_view"),
            None,
        );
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
        for table in ["items", "items()"] {
            ctx.register_table(TableReference::bare(table), items(&[1]))
                .expect("register");
        }
        for call in ["LATERAL items()", "items()"] {
            register_view(&ctx, "item_view", &format!("SELECT id FROM {call}")).await;

            assert_eq!(
                view_rows(&ctx).await,
                3,
                "the view reads the function's rows: {call}"
            );
        }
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

    /// Reads the table `docs` as it is registered when the function is called, as a search
    /// function does.
    #[derive(Debug)]
    struct Search(std::sync::Weak<parking_lot_0_13::RwLock<SessionState>>);

    impl TableFunctionImpl for Search {
        fn call(&self, _args: &[Expr]) -> Result<Arc<dyn TableProvider>> {
            let session = self.0.upgrade().expect("session");
            let schema = session
                .read()
                .catalog_list()
                .catalog("datafusion")
                .and_then(|catalog| catalog.schema("public"))
                .expect("schema");
            runtime_execution_plans::sync_table::resolve_table_sync(schema.as_ref(), "docs")
                .ok_or_else(|| {
                    datafusion::error::DataFusionError::Plan(
                        "Table 'docs' does not exist.".to_string(),
                    )
                })
        }
    }

    fn context_with_search() -> SessionContext {
        let ctx = context();
        ctx.register_udtf("search", Arc::new(Search(ctx.state_weak_ref())));
        ctx
    }

    /// Regression test for a view over `text_search` that kept the index of a replaced table.
    #[tokio::test]
    async fn a_view_calls_its_table_function_again_once_a_table_is_replaced() {
        let ctx = context_with_search();
        ctx.register_table("docs", items(&[1, 2]))
            .expect("register");
        register_view(&ctx, "inner_view", "SELECT id FROM search()").await;
        register_view(&ctx, "item_view", "SELECT id FROM inner_view").await;
        assert_eq!(view_rows(&ctx).await, 2);

        ctx.register_table("docs", items(&[1, 2, 3]))
            .expect("replace");
        assert_eq!(view_rows(&ctx).await, 3, "the view reads the replacement");

        ctx.deregister_table("docs").expect("deregister");
        let error = match ctx.sql("SELECT count(*) FROM item_view").await {
            Ok(frame) => frame.collect().await.map(|_| ()),
            Err(error) => Err(error),
        }
        .expect_err("a removed table is not read");
        assert!(
            error.to_string().contains("Table 'docs' does not exist"),
            "{error}"
        );

        ctx.register_table("docs", items(&[4])).expect("register");
        assert_eq!(view_rows(&ctx).await, 1, "the view recovers");
    }

    #[tokio::test]
    async fn a_view_named_like_the_table_function_it_calls_never_reads_itself() {
        let ctx = context_with_search();
        ctx.catalog("datafusion")
            .expect("default catalog")
            .register_schema("other", Arc::new(SpiceSchemaProvider::new()))
            .expect("schema");
        ctx.register_table("other.search", items(&[1, 2]))
            .expect("register");
        ctx.register_table("docs", items(&[1])).expect("register");
        register_view(
            &ctx,
            "search",
            "SELECT s.id FROM search() s JOIN other.search o ON s.id = o.id",
        )
        .await;
        register_view(&ctx, "item_view", "SELECT id FROM search").await;
        assert_eq!(view_rows(&ctx).await, 1);

        ctx.register_table("docs", items(&[1, 2])).expect("replace");
        assert_eq!(view_rows(&ctx).await, 2, "the view reads the replacement");
    }

    #[tokio::test]
    async fn a_view_tells_a_table_function_from_a_table_named_like_its_call() {
        let ctx = context_with_search();
        ctx.register_table("docs", items(&[1])).expect("register");
        ctx.register_table(
            datafusion::common::TableReference::bare("search()"),
            items(&[7, 8]),
        )
        .expect("register");
        register_view(
            &ctx,
            "item_view",
            "SELECT id FROM \"search()\" UNION ALL SELECT id FROM search()",
        )
        .await;
        assert_eq!(view_rows(&ctx).await, 3);

        ctx.register_table("docs", items(&[1, 2, 3]))
            .expect("replace");
        assert_eq!(
            view_rows(&ctx).await,
            5,
            "the function reads the replacement"
        );
    }

    /// The optimizer refuses to merge or repeat the scan of a volatile function.
    #[tokio::test]
    async fn a_view_keeps_the_volatility_of_a_table_function_called_again() {
        use datafusion::common::tree_node::TreeNodeRecursion;
        use datafusion::logical_expr::LogicalPlan;
        let ctx = context_with_search();
        ctx.register_table("docs", items(&[1])).expect("register");
        let view = Arc::new(planned_view(&ctx, "item_view", "SELECT id FROM search()").await);
        ctx.register_table("item_view", Arc::clone(&view) as Arc<dyn TableProvider>)
            .expect("register view");
        let volatile_scans = || {
            let mut scans = Vec::new();
            view.get_logical_plan()
                .expect("plan")
                .apply_with_subqueries(|node| {
                    if let LogicalPlan::TableScan(scan) = node {
                        scans.push(scan.source.is_volatile());
                    }
                    Ok(TreeNodeRecursion::Continue)
                })
                .expect("walk");
            scans
        };
        assert_eq!(volatile_scans(), [true]);

        ctx.register_table("docs", items(&[1, 2])).expect("replace");
        assert_eq!(view_rows(&ctx).await, 2, "the function was called again");
        assert_eq!(volatile_scans(), [true]);
    }

    /// The function returns the very table that `other` also names.
    #[tokio::test]
    async fn a_view_keeps_a_table_its_table_function_returned_too() {
        let ctx = context_with_search();
        let shared = items(&[1]);
        ctx.register_table("docs", Arc::clone(&shared))
            .expect("register");
        ctx.register_table("other", shared).expect("register");
        register_view(
            &ctx,
            "item_view",
            "SELECT s.id FROM search() s CROSS JOIN other o WHERE o.id = 1",
        )
        .await;
        assert_eq!(view_rows(&ctx).await, 1);

        ctx.register_table("docs", items(&[2, 3])).expect("replace");
        assert_eq!(
            view_rows(&ctx).await,
            2,
            "the function reads the replacement, and `other` still holds 1"
        );
    }

    /// A search of a dataset that is still loading once `docs` is gone.
    #[derive(Debug)]
    struct LoadingSearch(Search);

    impl TableFunctionImpl for LoadingSearch {
        fn call(&self, args: &[Expr]) -> Result<Arc<dyn TableProvider>> {
            use runtime_datafusion::error::SpiceExternalError;
            #[expect(deprecated)] // `TableFunctionImpl::call`, as the planner calls it
            self.0.call(args).map_err(|_| {
                datafusion::error::DataFusionError::External(
                    SpiceExternalError::acceleration_not_ready("docs".to_string()),
                )
            })
        }
    }

    /// Clients retry a query of a dataset that is not ready yet.
    #[tokio::test]
    async fn a_view_passes_on_that_a_dataset_it_searches_is_not_ready_yet() {
        let ctx = context();
        ctx.register_udtf(
            "search",
            Arc::new(LoadingSearch(Search(ctx.state_weak_ref()))),
        );
        ctx.register_table("docs", items(&[1])).expect("register");
        let view = planned_view(&ctx, "item_view", "SELECT id FROM search()").await;
        ctx.deregister_table("docs").expect("deregister");

        let error = view.current().expect_err("the dataset is not ready");
        assert!(super::can_be_prepared_later(&error), "{error}");
        assert!(
            matches!(
                runtime_datafusion::error::find_datafusion_root(error),
                datafusion::error::DataFusionError::External(_)
            ),
            "the cause keeps its type"
        );
    }

    /// Returns the table its subquery argument reads.
    #[derive(Debug)]
    struct RowsOf;

    impl TableFunctionImpl for RowsOf {
        fn call(&self, args: &[Expr]) -> Result<Arc<dyn TableProvider>> {
            use datafusion::{common::tree_node::TreeNodeRecursion, logical_expr::LogicalPlan};
            let [Expr::ScalarSubquery(subquery)] = args else {
                return datafusion::common::plan_err!("expects a subquery");
            };
            let mut table = None;
            subquery.subquery.apply_with_subqueries(|node| {
                if let LogicalPlan::TableScan(scan) = node {
                    table = Some(datafusion::datasource::source_as_provider(&scan.source)?);
                }
                Ok(TreeNodeRecursion::Continue)
            })?;
            Ok(table.expect("the subquery scans a table"))
        }
    }

    #[tokio::test]
    async fn a_view_resolves_the_subquery_arguments_of_a_table_function_again() {
        let ctx = context();
        ctx.register_udtf("rows_of", Arc::new(RowsOf));
        ctx.register_table("items", items(&[1])).expect("register");
        register_view(
            &ctx,
            "item_view",
            "SELECT id FROM rows_of((SELECT id FROM items))",
        )
        .await;
        assert_eq!(view_rows(&ctx).await, 1);

        ctx.register_table("items", items(&[1, 2]))
            .expect("replace");
        assert_eq!(
            view_rows(&ctx).await,
            2,
            "the argument reads the replacement"
        );
    }

    /// A schema whose lookups never finish at once, as those of an external catalog.
    #[derive(Debug)]
    struct Remote(Arc<dyn TableProvider>);

    #[async_trait::async_trait]
    impl SchemaProvider for Remote {
        fn table_names(&self) -> Vec<String> {
            vec!["orders".to_string()]
        }

        async fn table(&self, name: &str) -> Result<Option<Arc<dyn TableProvider>>> {
            tokio::task::yield_now().await;
            Ok((name == "orders").then(|| Arc::clone(&self.0)))
        }

        fn table_exist(&self, name: &str) -> bool {
            name == "orders"
        }
    }

    #[tokio::test]
    async fn a_view_planned_again_keeps_its_external_tables_and_its_columns() {
        let ctx = context_with_search();
        ctx.catalog("datafusion")
            .expect("default catalog")
            .register_schema("remote", Arc::new(Remote(items(&[1, 2, 3]))))
            .expect("schema");
        ctx.register_table("docs", items(&[1])).expect("register");
        register_view(
            &ctx,
            "item_view",
            "SELECT DISTINCT s.* FROM search() s JOIN remote.orders o ON s.id = o.id",
        )
        .await;
        assert_eq!(view_rows(&ctx).await, 1);

        let schema = Arc::new(Schema::new(vec![
            Field::new("added", DataType::Int32, false),
            Field::new("id", DataType::Int32, false),
        ]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int32Array::from(vec![10, 20, 30])),
                Arc::new(Int32Array::from(vec![2, 2, 3])),
            ],
        )
        .expect("batch");
        ctx.register_table(
            "docs",
            Arc::new(MemTable::try_new(schema, vec![vec![batch]]).expect("table")),
        )
        .expect("replace");

        let rows = ctx
            .sql("SELECT * FROM item_view ORDER BY id")
            .await
            .expect("query")
            .collect()
            .await
            .expect("collect");
        let rows = datafusion::arrow::util::pretty::pretty_format_batches(&rows)
            .expect("format")
            .to_string();
        assert_eq!(rows, "+----+\n| id |\n+----+\n| 2  |\n| 3  |\n+----+");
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
