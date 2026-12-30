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

//! Federation for `SqlTable`-backed connectors (`PostgreSQL`, Snowflake,
//! `ClickHouse`, ODBC, …) that keeps Spice-only functions like `json_get_str` out
//! of the SQL sent to the remote engine.

use std::sync::Arc;

use datafusion::{arrow::datatypes::SchemaRef, common::TableReference};
use datafusion_federation::{
    FederatedTableProviderAdaptor, FederatedTableSource,
    sql::{RemoteTableRef, SQLExecutor, SQLFederationProvider, SQLTableSource},
};
use datafusion_table_providers::sql::sql_provider_datafusion::SqlTable;

use crate::function_support::FunctionSupport;

/// Build a [`FederatedTableProviderAdaptor`] for a [`SqlTable`] whose
/// `function_support` policy keeps the functions it denies (e.g. `json_get_str`)
/// out of the remote engine's SQL.
///
/// As in [`SqlTable::create_federated_table_provider`], the one `SqlTable` is both
/// the federation executor and the adaptor's fallback scan, so a single policy
/// answers both questions federation asks of it:
///
/// - `can_execute_plan` decides which sub-plans federate. It refuses a plan that
///   calls a denied function, and the federation analyzer then federates the
///   largest sub-plans beneath it, so only the nodes that call the function run
///   locally: `json_get_str(min(doc), 'a')` sends `SELECT min(doc)` and applies
///   `json_get_str` to the one row that comes back.
/// - `supports_filters_pushdown` decides which filters the fallback scan unparses
///   into its `WHERE` clause. A filtered scan is pushed down there before
///   `can_execute_plan` ever sees it, so a denied function in a filter is kept
///   local by this answer alone.
///
/// The table is taken by value so the policy can be installed on it. A table that
/// already carries a policy keeps it when `function_support` is `None`.
#[must_use]
pub fn create_spice_federated_table_provider<T: 'static, P: 'static>(
    table: SqlTable<T, P>,
    schema: SchemaRef,
    table_reference: TableReference,
    function_support: Option<FunctionSupport>,
) -> FederatedTableProviderAdaptor {
    let table = Arc::new(match function_support {
        Some(policy) => table.with_function_support(Some(policy)),
        None => table,
    });
    let executor = Arc::clone(&table) as Arc<dyn SQLExecutor>;
    let fed_provider = Arc::new(SQLFederationProvider::new(executor));
    let table_source: Arc<dyn FederatedTableSource> = Arc::new(SQLTableSource::new_with_schema(
        fed_provider,
        RemoteTableRef::from(table_reference),
        schema,
    ));
    FederatedTableProviderAdaptor::new_with_provider(table_source, table)
}

#[cfg(test)]
mod tests {
    use std::any::Any;
    use std::error::Error;

    use crate::function_support::{FunctionRestriction, FunctionSupport};
    use async_trait::async_trait;
    use datafusion::arrow::datatypes::SchemaRef;
    use datafusion::arrow::datatypes::{DataType, Field, IntervalMonthDayNano, Schema, TimeUnit};
    use datafusion::catalog::Session;
    use datafusion::common::Column;
    use datafusion::common::TableReference;
    use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
    use datafusion::config::ConfigOptions;
    use datafusion::datasource::DefaultTableSource;
    use datafusion::datasource::TableProvider;
    use datafusion::datasource::empty::EmptyTable;
    use datafusion::error::{DataFusionError, Result as DataFusionResult};
    use datafusion::execution::context::SessionContext;
    use datafusion::functions::expr_fn::{date_part, date_trunc};
    use datafusion::functions_aggregate::expr_fn::count;
    use datafusion::logical_expr::TableType;
    use datafusion::logical_expr::{
        ColumnarValue, Expr, JoinType, LogicalPlan, LogicalPlanBuilder, ScalarUDF, TableSource,
        Volatility, builder::LogicalTableSource, cast, create_udf, expr::ScalarFunction,
    };
    use datafusion::logical_expr::{DmlStatement, WriteOp};
    use datafusion::logical_expr::{exists, not_exists};
    use datafusion::optimizer::analyzer::AnalyzerRule;
    use datafusion::physical_plan::ExecutionPlan;
    use datafusion::prelude::{col, lit};
    use datafusion::scalar::ScalarValue;
    use datafusion::sql::unparser::Unparser;
    use datafusion::sql::unparser::dialect::{
        BigQueryDialect, CustomDialect, CustomDialectBuilder, DefaultDialect, Dialect,
        DuckDBDialect, MySqlDialect, PostgreSqlDialect, SqliteDialect,
    };
    use datafusion_federation::FederationAnalyzerRule;
    use datafusion_federation::sql::SQLExecutor;
    use datafusion_table_providers::sql::db_connection_pool::{
        DbConnectionPool, JoinPushDown, dbconnection::DbConnection,
    };

    use super::*;

    struct MockConn {}

    impl DbConnection<(), &'static dyn ToString> for MockConn {
        fn as_any(&self) -> &dyn Any {
            self
        }

        fn as_any_mut(&mut self) -> &mut dyn Any {
            self
        }
    }

    struct MockPool {}

    #[async_trait]
    impl DbConnectionPool<(), &'static dyn ToString> for MockPool {
        async fn connect(
            &self,
        ) -> Result<Box<dyn DbConnection<(), &'static dyn ToString>>, Box<dyn Error + Send + Sync>>
        {
            Ok(Box::new(MockConn {}))
        }

        fn join_push_down(&self) -> JoinPushDown {
            JoinPushDown::Disallow
        }
    }

    fn test_sql_table() -> Arc<SqlTable<(), &'static dyn ToString>> {
        Arc::new(owned_test_sql_table())
    }

    #[expect(
        clippy::disallowed_methods,
        reason = "test fixture over a mock pool: each test chooses the policy it exercises"
    )]
    fn owned_test_sql_table() -> SqlTable<(), &'static dyn ToString> {
        let pool: Arc<dyn DbConnectionPool<(), &'static dyn ToString> + Send + Sync> =
            Arc::new(MockPool {});
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("val", DataType::Utf8, true),
        ]));
        SqlTable::new_with_schema("test", &pool, schema, TableReference::bare("t"), None)
    }

    fn stub_udf(name: &str) -> Arc<ScalarUDF> {
        Arc::new(create_udf(
            name,
            vec![DataType::Utf8],
            DataType::Utf8,
            Volatility::Immutable,
            Arc::new(|args: &[ColumnarValue]| Ok(args[0].clone())),
        ))
    }

    fn table_source(fields: Vec<Field>) -> Arc<dyn TableSource> {
        Arc::new(LogicalTableSource::new(Arc::new(Schema::new(fields))))
    }

    fn deny_support(names: &[&str]) -> FunctionSupport {
        FunctionSupport::new(
            Some(FunctionRestriction::Deny(
                names.iter().map(|s| (*s).to_string()).collect(),
            )),
            None,
            None,
        )
    }

    fn test_executor() -> impl SQLExecutor + 'static {
        owned_test_sql_table()
    }

    #[test]
    fn create_spice_federated_table_provider_wires_deny_list() {
        // Regression test for #10703: the adaptor federates through, and falls
        // back to, the `SqlTable` that carries the deny-list.
        let table = owned_test_sql_table();
        let schema = table.schema();
        let adaptor = create_spice_federated_table_provider(
            table,
            Arc::clone(&schema),
            TableReference::bare("t"),
            Some(deny_support(&["json_get_str"])),
        );

        // The adaptor's TableProvider fallback must be the underlying SqlTable
        // so non-federation contexts still scan correctly.
        assert!(adaptor.table_provider.is_some(), "fallback provider wired");

        // Federation source schema must match the SqlTable schema verbatim.
        assert_eq!(adaptor.source.schema().as_ref(), schema.as_ref());
    }

    /// The SQL `plan`'s only remote node would send: a `SqlExec` when the scan
    /// serves the table itself, a `VirtualExecutionPlan` when the plan federated.
    fn pushed_sql(plan: &Arc<dyn ExecutionPlan>) -> String {
        let rendered = datafusion::physical_plan::displayable(plan.as_ref())
            .indent(true)
            .to_string();
        let line = rendered
            .lines()
            .find(|line| line.contains("SqlExec") || line.contains("VirtualExecutionPlan"))
            .unwrap_or_else(|| panic!("expected a remote scan in:\n{rendered}"));
        line.split_once("sql=").map_or_else(
            || panic!("expected the scan to render its SQL: {line}"),
            |(_, sql)| sql.trim().to_string(),
        )
    }

    /// Regression test for the filter half of #13664: a Spice-only function in a
    /// `WHERE` clause must be evaluated locally, not unparsed into the SQL the
    /// remote scan sends.
    ///
    /// The executor's deny-list only decides whether a *plan* federates, and a
    /// filtered scan never reaches that decision: the federation analyzer's
    /// filter pushdown moves the predicate into the scan first, through the
    /// adaptor's `supports_filters_pushdown`, which asks the wrapped `SqlTable`.
    /// A `SqlTable` built without its own copy of the policy answers `Exact` for
    /// anything the dialect can spell, so the remote engine was sent `WHERE
    /// json_get_str(...) = 'x'` and failed with an unknown-function error — on
    /// every `PostgreSQL`, Snowflake and `ClickHouse` table built through this
    /// helper. A built-in the remote engine does have keeps pushing down.
    #[tokio::test]
    async fn a_denied_function_in_a_where_clause_is_not_pushed_into_the_scan() {
        use datafusion::execution::session_state::SessionStateBuilder;
        use datafusion::functions::string::expr_fn::upper;
        use datafusion::logical_expr::TableProviderFilterPushDown;
        use datafusion_federation::FederatedQueryPlanner;

        let table = owned_test_sql_table();
        let schema = table.schema();
        let provider = Arc::new(create_spice_federated_table_provider(
            table,
            schema,
            TableReference::bare("t"),
            Some(deny_support(&["json_get_str"])),
        ));

        let denied = Expr::ScalarFunction(ScalarFunction::new_udf(
            stub_udf("json_get_str"),
            vec![col("val")],
        ))
        .eq(lit("x"));
        let allowed = upper(col("val")).eq(lit("X"));
        assert_eq!(
            provider
                .supports_filters_pushdown(&[&denied, &allowed])
                .expect("pushdown verdicts"),
            vec![
                TableProviderFilterPushDown::Unsupported,
                TableProviderFilterPushDown::Exact
            ],
            "the deny-listed call must stay local; the built-in must still push down"
        );

        let state = SessionStateBuilder::new()
            .with_default_features()
            .with_analyzer_rule(Arc::new(FederationAnalyzerRule::new()))
            .with_query_planner(Arc::new(FederatedQueryPlanner::new()))
            .build();
        let ctx = SessionContext::new_with_state(state);
        ctx.register_udf(stub_udf("json_get_str").as_ref().clone());
        ctx.register_table("t", provider)
            .expect("register the federated table");

        let denied_plan = ctx
            .sql("SELECT id FROM t WHERE json_get_str(val) = 'x'")
            .await
            .expect("plan the denied query")
            .create_physical_plan()
            .await
            .expect("physical plan for the denied query");
        assert_eq!(
            pushed_sql(&denied_plan),
            "SELECT t.id, t.val FROM t",
            "the remote scan must not be asked to evaluate json_get_str: it returns `val` and \
             the filter runs locally"
        );

        let allowed_plan = ctx
            .sql("SELECT id FROM t WHERE upper(val) = 'X'")
            .await
            .expect("plan the control query")
            .create_physical_plan()
            .await
            .expect("physical plan for the control query");
        assert_eq!(
            pushed_sql(&allowed_plan),
            "SELECT t.id FROM t WHERE (upper(t.val) = 'X')",
            "a built-in the remote engine has must keep pushing down"
        );
    }

    /// A pool whose tables all share one remote compute context, so a join
    /// between them can federate as one statement.
    struct SharedContextPool {}

    #[async_trait]
    impl DbConnectionPool<(), &'static dyn ToString> for SharedContextPool {
        async fn connect(
            &self,
        ) -> Result<Box<dyn DbConnection<(), &'static dyn ToString>>, Box<dyn Error + Send + Sync>>
        {
            Ok(Box::new(MockConn {}))
        }

        fn join_push_down(&self) -> JoinPushDown {
            JoinPushDown::AllowedFor("shared".to_string())
        }
    }

    #[expect(
        clippy::disallowed_methods,
        reason = "test fixture over a mock pool: the caller installs the policy through `create_spice_federated_table_provider`"
    )]
    fn shared_context_sql_table(
        pool: &Arc<dyn DbConnectionPool<(), &'static dyn ToString> + Send + Sync>,
        name: &'static str,
    ) -> SqlTable<(), &'static dyn ToString> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("val", DataType::Utf8, true),
        ]));
        SqlTable::new_with_schema("test", pool, schema, TableReference::bare(name), None)
    }

    /// The SQL of every remote scan in `plan`, in plan order.
    fn all_pushed_sql(plan: &Arc<dyn ExecutionPlan>) -> Vec<String> {
        datafusion::physical_plan::displayable(plan.as_ref())
            .indent(true)
            .to_string()
            .lines()
            .filter(|line| line.contains("SqlExec") || line.contains("VirtualExecutionPlan"))
            .map(|line| {
                line.split_once("sql=").map_or_else(
                    || format!("no SQL: {line}"),
                    |(_, sql)| sql.trim().to_string(),
                )
            })
            .collect()
    }

    /// Regression test for #13770: a Spice-only function keeps only the plan
    /// node that calls it local. The aggregate or join beneath it carries no
    /// such function and must still federate, instead of the whole plan
    /// falling back to one scan per table plus a local aggregate or join.
    #[tokio::test]
    async fn a_denied_function_keeps_only_its_own_node_local() {
        use datafusion::execution::session_state::SessionStateBuilder;
        use datafusion_federation::FederatedQueryPlanner;
        use datafusion_federation::sql::federation_analyzer_rule;

        let pool: Arc<dyn DbConnectionPool<(), &'static dyn ToString> + Send + Sync> =
            Arc::new(SharedContextPool {});
        let state = SessionStateBuilder::new()
            .with_default_features()
            .with_analyzer_rule(Arc::new(federation_analyzer_rule()))
            .with_query_planner(Arc::new(FederatedQueryPlanner::new()))
            .build();
        let ctx = SessionContext::new_with_state(state);
        ctx.register_udf(stub_udf("json_get_str").as_ref().clone());
        for name in ["t", "u"] {
            let table = shared_context_sql_table(&pool, name);
            let schema = table.schema();
            let provider = Arc::new(create_spice_federated_table_provider(
                table,
                schema,
                TableReference::bare(name),
                Some(deny_support(&["json_get_str"])),
            ));
            ctx.register_table(name, provider)
                .expect("register the federated table");
        }

        for (sql, expected_remote, expected_local) in [
            (
                "SELECT json_get_str(min(val)) FROM t",
                vec!["SELECT min(t.val) FROM t"],
                Some("json_get_str"),
            ),
            (
                "SELECT json_get_str(max(t.val)) FROM t JOIN u ON t.id = u.id",
                vec!["SELECT max(t.val) FROM t INNER JOIN u ON (t.id = u.id)"],
                Some("json_get_str"),
            ),
            // The function directly over a scan has nothing below it to
            // federate but the scan itself.
            (
                "SELECT json_get_str(val) FROM t",
                vec!["SELECT t.val FROM t"],
                Some("json_get_str"),
            ),
            // A built-in the remote engine has federates with the whole plan.
            (
                "SELECT upper(min(val)) FROM t",
                vec!["SELECT upper(min(t.val)) FROM t"],
                None,
            ),
        ] {
            let plan = ctx
                .sql(sql)
                .await
                .unwrap_or_else(|e| panic!("plan {sql}: {e}"))
                .create_physical_plan()
                .await
                .unwrap_or_else(|e| panic!("physical plan for {sql}: {e}"));
            let rendered = datafusion::physical_plan::displayable(plan.as_ref())
                .indent(true)
                .to_string();
            assert_eq!(
                all_pushed_sql(&plan),
                expected_remote,
                "remote SQL for {sql}; plan:\n{rendered}"
            );
            if let Some(function) = expected_local {
                assert!(
                    rendered
                        .lines()
                        .any(|line| line.contains("ProjectionExec") && line.contains(function)),
                    "{function} must be evaluated by a local ProjectionExec for {sql}; plan:\n{rendered}"
                );
            }
        }
    }

    /// Unparse a plan the way a federated connector would, and demand it
    /// succeed. See `federated_sql_result` for what these guards are for.
    fn federated_sql(plan: &LogicalPlan) -> String {
        federated_sql_result(plan).expect("plan should unparse")
    }

    /// The seam every guard below unparses through, fallible so a guard can pin
    /// a refusal as well as a rendering.
    ///
    /// Each guard below is a canary for one unparser correctness fix that only a
    /// Spice patch to the `spiceai/datafusion` fork carries: without the fix the
    /// plan renders as SQL that means something other than the plan, so a
    /// federated query returns wrong rows or fails to bind. Nothing else in this
    /// repository notices if such a fix is lost, so every one of them wants a
    /// guard here — #13081 is the earlier instance of this gap, and the fixes it
    /// named are guarded below.
    ///
    /// This unparses through the federation executor, which supplies no dialect
    /// here, so the SQL is the default dialect's rather than any one connector's.
    /// The plan shapes, not the spelling, are what these assert.
    fn federated_sql_result(plan: &LogicalPlan) -> DataFusionResult<String> {
        Unparser::new(test_executor().dialect().as_ref())
            .plan_to_sql(plan)
            .map(|statement| statement.to_string())
    }

    /// Assert `first` is rendered before `second`, which pins the clause order
    /// without pinning the formatting around it.
    fn assert_precedes(sql: &str, first: &str, second: &str) {
        let (Some(at_first), Some(at_second)) = (sql.find(first), sql.find(second)) else {
            panic!("expected both `{first}` and `{second}` in: {sql}");
        };
        assert!(
            at_first < at_second,
            "expected `{first}` before `{second}` in: {sql}"
        );
    }

    /// Regression test for #12406: a `fetch` the optimizer pushes into a join
    /// input bounds that input, not the join's output. Dropping it asks the
    /// remote engine for the whole table and evaluates the join over it, so the
    /// query can return more rows than the plan it came from.
    ///
    /// The scan carries a filter as well as the fetch, which is the shape the
    /// issue reports and the one the join-input transform rebuilds.
    #[test]
    fn a_fetch_pushed_into_a_join_input_survives_unparsing() {
        let left = LogicalPlanBuilder::table_scan(
            datafusion::logical_expr::TableScanBuilder::new(
                "left_table",
                table_source(vec![
                    Field::new("id", DataType::Utf8, false),
                    Field::new("name", DataType::Utf8, true),
                ]),
            )
            .with_filters(vec![col("left_table.id").eq(lit("a"))])
            .with_fetch(Some(5))
            .build()
            .expect("scan builds"),
        )
        .expect("scan left");
        let right = LogicalPlanBuilder::scan(
            "right_table",
            table_source(vec![
                Field::new("id", DataType::Utf8, false),
                Field::new("age", DataType::Int32, true),
            ]),
            None,
        )
        .expect("scan right")
        .build()
        .expect("build right");
        let plan = left
            .join_on(
                right,
                JoinType::Inner,
                [col("left_table.id").eq(col("right_table.id"))],
            )
            .expect("join")
            .build()
            .expect("build join");

        // The fetch bounds the input, so it is rendered inside that input's own
        // scope rather than trailing the join.
        assert_precedes(&federated_sql(&plan), "LIMIT 5", "INNER JOIN");
    }

    /// Regression test for #12591: SQL evaluates `WHERE` before `LIMIT`, so a
    /// `Filter` above a `Limit` rendered as one `SELECT` carrying both means the
    /// opposite of the plan — it can keep rows the plan excludes, and more rows
    /// than the plan can produce.
    #[test]
    fn a_filter_above_a_limit_keeps_the_limit_scoped() {
        let plan = LogicalPlanBuilder::scan(
            "t",
            table_source(vec![
                Field::new("id", DataType::Utf8, false),
                Field::new("name", DataType::Utf8, true),
            ]),
            None,
        )
        .expect("scan")
        .limit(0, Some(5))
        .expect("limit")
        .filter(col("t.id").eq(lit("a")))
        .expect("filter")
        .build()
        .expect("build");

        // The limit has to be taken first, so it is rendered in a scope the
        // filter sits outside of.
        assert_precedes(&federated_sql(&plan), "LIMIT 5", "WHERE");
    }

    /// Two `Int32` columns, matching the schema the upstream `EXISTS` bound
    /// cases use so these plans are the same shapes.
    fn exists_fetch_fields() -> Vec<Field> {
        vec![
            Field::new("c", DataType::Int32, false),
            Field::new("d", DataType::Int32, false),
        ]
    }

    fn exists_scan(name: &str) -> LogicalPlanBuilder {
        scan_named(name, exists_fetch_fields())
    }

    /// The same correlation still pushes down when there is no bound to scope,
    /// so the refusal stays gated on the bound rather than on the correlation's
    /// shape.
    ///
    /// Only sound where the unbounded rendering is correct in its own right. It
    /// is for a correlation naming several build inputs — every qualifier binds
    /// to the relation it came from — and it is not for the probe-qualified
    /// self-join, whose unbounded form loses the correlation to shadowing.
    fn assert_unbounded_exists_pushdown(plan: &LogicalPlan) {
        let sql = federated_sql_result(plan)
            .expect("an unbounded build side has no bound to scope, so it still unparses");
        assert!(
            sql.contains("EXISTS") && !sql.contains("LIMIT"),
            "expected an unbounded EXISTS pushdown, got: {sql}"
        );
    }

    /// `LeftSemi Join: t1.c = t2.c AND t1.d = t3.d` over a `t2 INNER JOIN t3`
    /// build side, bounded only when asked — the correlation names both of the
    /// build side's inputs.
    fn a_correlation_naming_two_build_inputs(fetch: Option<usize>) -> LogicalPlan {
        let build = exists_scan("t2")
            .join_on(
                exists_scan("t3").build().expect("build t3"),
                JoinType::Inner,
                [col("t2.c").eq(col("t3.c"))],
            )
            .expect("join build inputs");
        // Applied only when asked, so the unbounded plan carries no `Limit` node
        // at all — the shape a plan with no bound actually has, and the one
        // upstream's own fixture builds. The unparser reads `limit(0, None)` as
        // no bound either, so this is fidelity rather than a change of outcome.
        let build = match fetch {
            Some(fetch) => build.limit(0, Some(fetch)).expect("limit build side"),
            None => build,
        }
        .build()
        .expect("build build side");

        exists_scan("t1")
            .project(vec![col("t1.d")])
            .expect("project")
            .join_on(
                build,
                JoinType::LeftSemi,
                [col("t1.c").eq(col("t2.c")), col("t1.d").eq(col("t3.d"))],
            )
            .expect("semi join")
            .build()
            .expect("build plan")
    }

    /// `LeftSemi Join: t.c = t.c` where the build side is the same relation as
    /// the probe, bounded only when asked — the correlation's only qualifier is
    /// one the probe side also answers to.
    fn a_correlation_qualified_by_the_probe(fetch: Option<usize>) -> LogicalPlan {
        let build = LogicalPlanBuilder::table_scan(
            datafusion::logical_expr::TableScanBuilder::new(
                "t",
                table_source(exists_fetch_fields()),
            )
            .with_fetch(fetch)
            .build()
            .expect("scan builds"),
        )
        .expect("scan build side")
        .build()
        .expect("build build side");

        exists_scan("t")
            .project(vec![col("t.d")])
            .expect("project")
            .join_on(build, JoinType::LeftSemi, [col("t.c").eq(col("t.c"))])
            .expect("semi join")
            .build()
            .expect("build plan")
    }

    /// Regression test for #13277: a row bound on an `EXISTS`-style build side
    /// has to be moved into a scope of its own, and the scope can carry only one
    /// relation name. When the correlation names both of the build side's inputs,
    /// no name keeps every reference bound to the relation it came from.
    ///
    /// Leaving the bound beside the correlation is not a safe fallback: that SQL
    /// binds — `t1` to the outer query, `t2`/`t3` to the subquery's own inputs —
    /// so the remote engine runs it and answers from rows outside the bound. A
    /// semi join then reports a match on a row the plan never read. Refusing
    /// costs the pushdown instead of returning wrong rows.
    #[test]
    fn a_bounded_exists_refuses_a_correlation_naming_two_build_inputs() {
        let err = federated_sql_result(&a_correlation_naming_two_build_inputs(Some(5)))
            .expect_err("a correlation naming two build-side inputs must be refused");
        assert!(
            err.to_string().contains(
                "not supported when the correlation names more than one of the build side's inputs"
            ),
            "expected the refusal to name the unscopable correlation, got: {err}"
        );

        assert_unbounded_exists_pushdown(&a_correlation_naming_two_build_inputs(None));
    }

    /// The refusal every capture below is reported through. Asserted by one
    /// helper so a reword upstream is a one-place edit here, and matched on the
    /// whole sentence so a message that merely mentions `EXISTS` cannot pass for
    /// it.
    fn assert_captured_correlation_refused(plan: &LogicalPlan, context: &str) {
        let err = federated_sql_result(plan).expect_err(context);
        assert!(
            err.to_string().contains(
                "Unparsing an EXISTS-style join is not supported when a FROM the emitted SQL \
                 introduces would capture the correlation"
            ),
            "{context}, got: {err}"
        );
    }

    /// The keep direction, mirroring [`assert_captured_correlation_refused`]: the
    /// correlation is not captured, so the join still renders as a pushed-down
    /// `EXISTS`. Named for what it pins rather than asserted inline, so the two
    /// directions read as one pair.
    fn assert_exists_pushdown_kept(plan: &LogicalPlan, context: &str) {
        let sql = federated_sql(plan);
        assert!(sql.contains("EXISTS"), "{context}, got: {sql}");
    }

    /// Scan `name` with the given schema. [`exists_scan`] is this with
    /// [`exists_fetch_fields`]; the shapes whose relations need a schema of
    /// their own call it directly.
    fn scan_named(name: &str, fields: Vec<Field>) -> LogicalPlanBuilder {
        LogicalPlanBuilder::scan(name, table_source(fields), None).expect("scan should build")
    }

    /// Regression test for #13277 and #12840: the correlation's only qualifier is
    /// one the subquery's own `FROM` also answers to, so the reference binds
    /// inside the body instead of to the query it was written against.
    ///
    /// `"t"."c" = "t"."c"` is then an inner tautology: `EXISTS` degenerates to
    /// "this relation has a row", so the semi join this builds keeps every probe
    /// row — including rows that match nothing — while an anti join over the same
    /// SQL drops every row instead. That is valid SQL, so the remote engine runs
    /// it and answers from the wrong rows rather than failing.
    ///
    /// **The bound is not what decides this.** SQL's name scoping captures the
    /// reference on its own, so both the bounded and unbounded plans have to be
    /// refused, and asserting both is the point of this test: the refusal used to
    /// live in `exists_scope_name`, which the caller consults only when a row
    /// bound has to be moved into a scope of its own, so the unbounded plan kept
    /// emitting the shadowed SQL. Refusing costs the pushdown — and, because
    /// `datafusion-federation` wraps the plan before unparsing it, costs the
    /// query — instead of returning wrong rows.
    ///
    /// Refusing is not repairing. Emitting these correctly needs the correlated
    /// qualifiers rewritten onto the scope a derived table introduces, which is
    /// what #12840 still tracks.
    #[test]
    fn an_exists_refuses_a_correlation_the_probe_qualifier_captures_at_any_bound() {
        assert_captured_correlation_refused(
            &a_correlation_qualified_by_the_probe(Some(5)),
            "a bounded correlation qualified by the probe side must be refused",
        );
        assert_captured_correlation_refused(
            &a_correlation_qualified_by_the_probe(None),
            "an unbounded correlation qualified by the probe side must be refused too, \
             because the capture is decided by name scoping rather than by the bound",
        );
    }

    /// The probe side for the unqualified-correlation guards: `p`, projected so
    /// both of its outputs carry a bare name. That projection is what leaves the
    /// join key unqualified.
    fn an_unqualified_correlation_semi_join(build_columns: &[&str]) -> LogicalPlan {
        let probe = exists_scan("p")
            .project(vec![col("p.c").alias("c"), col("p.d").alias("d")])
            .expect("project probe")
            .build()
            .expect("build probe");
        let build = scan_named(
            "b",
            build_columns
                .iter()
                .map(|name| Field::new(*name, DataType::Int32, false))
                .collect(),
        )
        .build()
        .expect("build build side");

        LogicalPlanBuilder::from(probe)
            .join(
                build,
                JoinType::LeftSemi,
                (vec!["c"], vec![build_columns[0]]),
                None,
            )
            .expect("semi join")
            .build()
            .expect("build plan")
    }

    /// Regression test for #12840: a capture needs no shared relation name. An
    /// unqualified reference names no relation to disagree with, so it binds to
    /// whichever relation the innermost scope exposes the *column* on.
    ///
    /// `p` and `b` share no name here, but the probe projects its key to a bare
    /// `c` and `b` has a column called `c`, so the body's own `FROM "b"` answers
    /// to the reference and both halves of `("c" = "c")` bind to `b.c` — the same
    /// inner tautology the self-join reaches, arrived at without either side
    /// naming the other.
    #[test]
    fn an_exists_refuses_an_unqualified_correlation_the_body_exposes() {
        assert_captured_correlation_refused(
            &an_unqualified_correlation_semi_join(&["c", "d"]),
            "an unqualified correlation the build side exposes a column for must be refused",
        );
    }

    /// The keep direction for the same mechanism, which is what stops the guard
    /// above from being satisfied by refusing everything: an unqualified
    /// reference to a name the body does *not* expose binds outward, so it keeps
    /// its pushdown.
    ///
    /// Identical to the test above except for `b`'s column names. The name has to
    /// be absent from the *relation* rather than merely unprojected, because `b`
    /// is emitted bare and `FROM "b"` exposes every column it has whatever the
    /// plan projects — hence a different relation rather than the same one
    /// projected differently.
    #[test]
    fn an_exists_keeps_an_unqualified_correlation_the_body_lacks() {
        assert_exists_pushdown_kept(
            &an_unqualified_correlation_semi_join(&["e", "f"]),
            "a correlation no relation in the body exposes must keep its pushdown",
        );
    }

    /// The keep direction for the qualifier mechanism, and the reason it is here
    /// rather than left to upstream: this is the shape the federated TPC-H and
    /// TPC-DS benchmarks push down. A refusal reaches those as a query *failure*
    /// rather than a fallback, because `datafusion-federation` wraps the plan in
    /// a `FederatedPlanNode` before it tries to unparse it.
    ///
    /// TPC-H Q22 is `NOT EXISTS (SELECT * FROM orders WHERE o_custkey =
    /// c_custkey)`: the correlated reference is qualified by `customer`, the
    /// body's only relation is `orders`, and no column name is shared. Nothing
    /// about that is captured, so it has to keep rendering.
    #[test]
    fn an_exists_keeps_a_correlation_no_relation_in_the_body_answers_to() {
        let build = scan_named(
            "orders",
            vec![
                Field::new("o_orderkey", DataType::Int32, false),
                Field::new("o_custkey", DataType::Int32, false),
            ],
        )
        .build()
        .expect("build orders");

        let plan = scan_named(
            "customer",
            vec![
                Field::new("c_custkey", DataType::Int32, false),
                Field::new("c_phone", DataType::Utf8, false),
            ],
        )
        .project(vec![col("customer.c_phone")])
        .expect("project")
        .join_on(
            build,
            JoinType::LeftAnti,
            [col("customer.c_custkey").eq(col("orders.o_custkey"))],
        )
        .expect("anti join")
        .build()
        .expect("build plan");

        assert_exists_pushdown_kept(
            &plan,
            "a correlation the body neither answers to nor exposes a column for must keep \
             its pushdown",
        );
    }

    /// The build relation in this self-join answers to the outer reference's
    /// qualifier. Emitting it as a correlated `EXISTS` would therefore bind the
    /// reference to the inner relation and silently return wrong rows. The
    /// capture guard from `DataFusion` fork PR #207 must refuse the shape even
    /// without a row bound.
    #[test]
    fn an_unbounded_exists_refuses_a_correlation_shadowed_by_its_build_relation() {
        assert_captured_correlation_refused(
            &a_correlation_qualified_by_the_probe(None),
            "a build relation that shadows the correlation must be refused",
        );
    }

    /// The unparser dialects this workspace hands to the unparser, plus a
    /// `CustomDialect` standing in for the family its connectors build — Snowflake,
    /// Oracle, Spark and ODBC each construct one with `CustomDialectBuilder`, and
    /// upstream's `SnowflakeDialect` is not used anywhere here.
    ///
    /// Across this set the renderings differ in identifier quoting and in whether
    /// `NULLS LAST` is emitted, which is why the guards below match bare relation
    /// names and nesting depth instead of a rendered string. They do *not* differ in
    /// the derived-table alias, the empty select list, or fully qualified columns:
    /// the scope-introducing paths alias unconditionally, and no dialect in this
    /// workspace enables `full_qualified_col`.
    ///
    /// The three fixes are each decided in dialect-free code, so this sweep guards
    /// the rendering rather than the decision. It is still the dimension this
    /// boundary adds: upstream pins these fixes against its own default dialect, so
    /// asserting that spelling here would restate an upstream assertion and pass by
    /// construction.
    /// `t1(c)` as the build side of a `RightMark` join against `t2(c, d)` on
    /// `t1.c = t2.c`, projected to `t2.d` and filtered on the mark, bounded on
    /// the build side only when asked. `RightMark` returns a row for each row of
    /// the *right* input, so the outer query has to read `t2` and the `EXISTS`
    /// body `t1` — the same swap `RightSemi` and `RightAnti` take.
    fn a_right_mark_join(build_fetch: Option<usize>) -> LogicalPlan {
        let build = LogicalPlanBuilder::table_scan(
            datafusion::logical_expr::TableScanBuilder::new(
                "t1",
                table_source(exists_fetch_fields()),
            )
            .with_projection(Some(vec![0]))
            .with_fetch(build_fetch)
            .build()
            .expect("scan builds"),
        )
        .expect("scan build side")
        .build()
        .expect("build build side");
        let probe = exists_scan("t2").build().expect("build probe side");

        LogicalPlanBuilder::from(build)
            .join_on(probe, JoinType::RightMark, [col("t1.c").eq(col("t2.c"))])
            .expect("right mark join")
            .project(vec![col("t2.d")])
            .expect("project")
            .filter(col("mark").or(col("t2.d").lt(lit(0))))
            .expect("filter on the mark")
            .build()
            .expect("build plan")
    }

    /// Regression test for #13022, fixed by fork PR #230: a `RightMark` join was
    /// left out of the unparser's input swap, so the outer query was built from
    /// the build side and the `EXISTS` body from the probe — `SELECT t1.c, t1.d
    /// FROM t1` for a join that returns `t2`'s rows: the wrong relation, no mark
    /// column, and no `EXISTS` at all. That SQL binds, so a federated pushdown
    /// answers from it rather than failing.
    ///
    /// Pinned in both bounds, because the swap and the build-side scope are decided
    /// together: the outer `FROM` names the probe at the top level, the build
    /// relation is read only inside the `EXISTS`, and a build-side bound lands
    /// inside that body rather than on the outer query.
    #[test]
    fn a_right_mark_join_reads_the_relation_it_returns() {
        for (bound, fetch) in [("unbounded", None), ("bounded", Some(5))] {
            let sql = federated_sql(&a_right_mark_join(fetch)).replace('"', "");
            let probe_at = first_offset_of(&sql, "FROM t2");
            assert_eq!(
                paren_depth_at(&sql, probe_at),
                0,
                "{bound}: t2 is read inside a subquery rather than by the outer query: {sql}"
            );
            let exists_at = first_offset_of(&sql, "EXISTS (SELECT 1 FROM ");
            let build_at = first_offset_of(&sql, "FROM t1");
            assert!(
                build_at > exists_at && paren_depth_at(&sql, build_at) >= 1,
                "{bound}: t1 has to be read by the EXISTS body, not the outer query: {sql}"
            );
            if fetch.is_none() {
                assert!(!sql.contains("LIMIT"), "{bound}: no bound to emit: {sql}");
            } else {
                let limit_at = first_offset_of(&sql, "LIMIT 5");
                assert!(
                    limit_at > exists_at && paren_depth_at(&sql, limit_at) >= 2,
                    "{bound}: the build-side bound has to sit in the EXISTS body's own \
                     derived table, not on the outer query: {sql}"
                );
            }
        }
    }

    /// Regression test for #13493, fixed by fork PR #232: `SELECT 1` replaces the
    /// build side's projection when it becomes an `EXISTS` body, so a join key that
    /// projection renamed — `b.x AS p.c` — no longer exists there, and a spelling
    /// that also names the probe binds to the probe instead: `WHERE (p.c = p.c)`,
    /// which is always true, so a semi join returns every row and an anti join
    /// none. The unparser refuses such a key rather than emit it; a key the body
    /// answers to — a column of its relation, or of the scan an alias is pushed
    /// down onto — still federates.
    #[test]
    fn an_exists_refuses_a_build_key_only_the_build_projection_binds() {
        /// The refusal fork PR #232 reports such a key through, mirroring
        /// [`assert_captured_correlation_refused`]: matched on the whole phrase so
        /// a refusal for another reason cannot pass for it.
        fn assert_build_key_refused(plan: &LogicalPlan, context: &str) {
            let err = federated_sql_result(plan).expect_err(context);
            assert!(
                err.to_string()
                    .contains("names an output only the build side's projection binds"),
                "{context}, got: {err}"
            );
        }
        let probe = || {
            LogicalPlanBuilder::scan("p", table_source(exists_fetch_fields()), Some(vec![0, 1]))
                .expect("scan probe")
                .build()
                .expect("build probe")
        };
        let build_x = || {
            LogicalPlanBuilder::scan(
                "b",
                table_source(vec![Field::new("x", DataType::Int32, false)]),
                Some(vec![0]),
            )
            .expect("scan build")
        };
        let renamed_onto_probe = || {
            build_x()
                .project(vec![col("b.x").alias_qualified(Some("p"), "c")])
                .expect("project the build key under the probe's qualifier")
                .build()
                .expect("build")
        };

        for join_type in [JoinType::LeftSemi, JoinType::LeftAnti, JoinType::LeftMark] {
            let plan = LogicalPlanBuilder::from(probe())
                .join(
                    renamed_onto_probe(),
                    join_type,
                    (vec!["p.c"], vec!["p.c"]),
                    None,
                )
                .expect("exists-style join")
                .build()
                .expect("build plan");
            assert_build_key_refused(
                &plan,
                &format!("{join_type:?} must refuse a key only the build projection binds"),
            );
        }

        // The swapped family: the build side is the left input.
        let plan = LogicalPlanBuilder::from(renamed_onto_probe())
            .join(
                probe(),
                JoinType::RightSemi,
                (vec!["p.c"], vec!["p.c"]),
                None,
            )
            .expect("right semi join")
            .build()
            .expect("build plan");
        assert_build_key_refused(
            &plan,
            "RightSemi must refuse a key only the build projection binds",
        );

        // The keep direction: a key naming a column the build relation has binds
        // inside the body whatever its projection did.
        let plan = LogicalPlanBuilder::from(probe())
            .join(
                build_x()
                    .project(vec![col("b.x")])
                    .expect("project")
                    .build()
                    .expect("build"),
                JoinType::LeftSemi,
                (vec!["p.c"], vec!["b.x"]),
                None,
            )
            .expect("semi join")
            .build()
            .expect("build plan");
        assert_exists_pushdown_kept(&plan, "a key the build relation answers to must federate");
    }

    /// One `Utf8` column, `id`, for the `FULL JOIN` shapes below.
    fn id_source() -> Arc<dyn TableSource> {
        table_source(vec![Field::new("id", DataType::Utf8, false)])
    }

    /// A scan of `name(id)` carrying `name.id = 'x'` as a scan filter, and one
    /// without, for the `FULL JOIN` shapes below.
    fn filtered_id_scan(name: &str) -> LogicalPlan {
        LogicalPlanBuilder::table_scan(
            datafusion::logical_expr::TableScanBuilder::new(name, id_source())
                .with_projection(Some(vec![0]))
                .with_filters(vec![col(format!("{name}.id")).eq(lit("x"))])
                .build()
                .expect("scan builds"),
        )
        .expect("filtered scan")
        .build()
        .expect("build filtered scan")
    }

    fn plain_id_scan(name: &str) -> LogicalPlan {
        LogicalPlanBuilder::scan(name, id_source(), Some(vec![0]))
            .expect("scan")
            .build()
            .expect("build scan")
    }

    fn id_join(
        left: LogicalPlan,
        right: LogicalPlan,
        join_type: JoinType,
        keys: (&str, &str),
    ) -> LogicalPlan {
        LogicalPlanBuilder::from(left)
            .join(right, join_type, (vec![keys.0], vec![keys.1]), None)
            .expect("join")
            .build()
            .expect("build join")
    }

    /// Regression test for #12593, fixed by fork PR #231: a `FULL JOIN` input that
    /// is itself a join had its scan filters lifted onto the enclosing query's
    /// `WHERE`, which SQL evaluates *after* the `FULL JOIN` — so the rows the join
    /// null-extends from its other input are discarded, and the remote engine
    /// returns fewer rows than the plan (1 where the plan returns 2, measured
    /// on `SQLite`). Each filtered scan keeps its filter in a derived table of
    /// its own, whatever the nested join's type and depth; a predicate on such an
    /// input that no scan applies has no clause that keeps the rows, and is
    /// refused rather than emitted.
    #[test]
    fn a_full_join_input_that_is_a_join_keeps_its_scan_filters_scoped() {
        let shapes = [
            (
                "nested inner join, both scans filtered",
                id_join(
                    id_join(
                        filtered_id_scan("a"),
                        filtered_id_scan("b"),
                        JoinType::Inner,
                        ("a.id", "b.id"),
                    ),
                    plain_id_scan("c"),
                    JoinType::Full,
                    ("a.id", "c.id"),
                ),
            ),
            (
                "nested left join, both scans filtered",
                id_join(
                    id_join(
                        filtered_id_scan("a"),
                        filtered_id_scan("b"),
                        JoinType::Left,
                        ("a.id", "b.id"),
                    ),
                    plain_id_scan("c"),
                    JoinType::Full,
                    ("a.id", "c.id"),
                ),
            ),
            (
                "nested right join, left scan filtered",
                id_join(
                    id_join(
                        filtered_id_scan("a"),
                        plain_id_scan("b"),
                        JoinType::Right,
                        ("a.id", "b.id"),
                    ),
                    plain_id_scan("c"),
                    JoinType::Full,
                    ("a.id", "c.id"),
                ),
            ),
            (
                "two joins down",
                id_join(
                    id_join(
                        id_join(
                            filtered_id_scan("a"),
                            plain_id_scan("b"),
                            JoinType::Inner,
                            ("a.id", "b.id"),
                        ),
                        plain_id_scan("c"),
                        JoinType::Inner,
                        ("b.id", "c.id"),
                    ),
                    plain_id_scan("d"),
                    JoinType::Full,
                    ("c.id", "d.id"),
                ),
            ),
        ];
        for (shape, plan) in shapes {
            let sql = federated_sql(&plan);
            assert!(
                sql.contains("FULL JOIN"),
                "{shape}: the FULL JOIN is gone: {sql}"
            );
            for (at, _) in sql.match_indices("WHERE ") {
                assert!(
                    paren_depth_at(&sql, at) >= 1,
                    "{shape}: a scan filter reached the enclosing query's WHERE, where it is \
                     evaluated after the FULL JOIN and discards the rows the join preserves: {sql}"
                );
                // The scope has to be the scan's own: a derived table around the
                // nested join would still evaluate the filter after that join.
                let scope_start = sql[..at].rfind("(SELECT ").unwrap_or(0);
                assert!(
                    !sql[scope_start..at].contains(" JOIN "),
                    "{shape}: a scan filter is applied by a scope holding a join rather than by \
                     its own scan's derived table, so it still runs after that join: {sql}"
                );
            }
            assert_eq!(
                sql.matches("WHERE ").count(),
                sql.matches("= 'x'").count(),
                "{shape}: every scan filter has to be applied in its own scan's derived table: {sql}"
            );
        }

        // A predicate above the nested join, reading both of its sides: no scan
        // applies it and the enclosing WHERE would discard rows, so it is refused.
        let filtered_join = LogicalPlanBuilder::from(id_join(
            plain_id_scan("a"),
            plain_id_scan("b"),
            JoinType::Left,
            ("a.id", "b.id"),
        ))
        .filter(col("a.id").not_eq(col("b.id")))
        .expect("filter over the nested join")
        .build()
        .expect("build");
        let plan = id_join(
            filtered_join,
            plain_id_scan("c"),
            JoinType::Full,
            ("a.id", "c.id"),
        );
        let err = federated_sql_result(&plan)
            .expect_err("a predicate no scan of a FULL JOIN input applies must be refused");
        assert!(
            err.to_string().contains(
                "predicate on a FULL JOIN input that is not applied by one of its table scans"
            ),
            "refused for another reason: {err}"
        );
    }

    /// A scan of `name(id)` holding `ids`. Unlike `id_source`'s, `DataFusion` can
    /// execute it, so a guard can set what the plan returns beside what its
    /// unparsed SQL returns from a real engine.
    fn id_table(name: &str, ids: &[&str]) -> LogicalPlan {
        use datafusion::arrow::array::{RecordBatch, StringArray};
        use datafusion::datasource::{MemTable, provider_as_source};

        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Utf8, false)]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(StringArray::from(ids.to_vec()))],
        )
        .expect("build the id batch");
        let table = MemTable::try_new(schema, vec![vec![batch]]).expect("build the id table");
        LogicalPlanBuilder::scan(name, provider_as_source(Arc::new(table)), Some(vec![0]))
            .expect("scan")
            .build()
            .expect("build scan")
    }

    /// `id_table(name, ids)` keeping only the row whose `id` is `kept`.
    fn id_table_where(name: &str, ids: &[&str], kept: &str) -> LogicalPlan {
        LogicalPlanBuilder::from(id_table(name, ids))
            .filter(col(format!("{name}.id")).eq(lit(kept)))
            .expect("filter")
            .build()
            .expect("build filter")
    }

    /// Sorted rows as text, with `None` for NULL, so two engines' answers compare
    /// as multisets.
    type Rows = Vec<Vec<Option<String>>>;

    /// What `DataFusion` returns for `plan`: the oracle the unparsed SQL is held
    /// to. Executing a plan shares no code with unparsing it.
    async fn datafusion_rows(plan: &LogicalPlan) -> Rows {
        let batches = SessionContext::new()
            .execute_logical_plan(plan.clone())
            .await
            .expect("plan the oracle")
            .collect()
            .await
            .expect("execute the oracle");
        rows_of(&batches)
    }

    /// `batches` as sorted text rows.
    fn rows_of(batches: &[datafusion::arrow::array::RecordBatch]) -> Rows {
        let mut rows = rows_in_order(batches);
        rows.sort();
        rows
    }

    /// `batches` as text rows, in the order they hold them.
    fn rows_in_order(batches: &[datafusion::arrow::array::RecordBatch]) -> Rows {
        use datafusion::arrow::array::{Array, AsArray};
        use datafusion::arrow::compute::cast;

        let mut rows = Rows::new();
        for batch in batches {
            let columns = batch
                .columns()
                .iter()
                .map(|column| cast(column, &DataType::Utf8).expect("render a column as text"))
                .collect::<Vec<_>>();
            for row in 0..batch.num_rows() {
                rows.push(
                    columns
                        .iter()
                        .map(|column| {
                            let column = column.as_string::<i32>();
                            (!column.is_null(row)).then(|| column.value(row).to_string())
                        })
                        .collect(),
                );
            }
        }
        rows
    }

    /// What `SQLite` returns for `sql` over `tables`, each `name(id TEXT)`. A
    /// `schema.table` name is created in an attached database of that name.
    fn sqlite_rows(tables: &[(&str, &[&str])], sql: &str) -> Rows {
        let conn = rusqlite::Connection::open_in_memory().expect("open SQLite");
        let mut schemas: Vec<&str> = tables
            .iter()
            .filter_map(|(name, _)| name.split_once('.').map(|(schema, _)| schema))
            .collect();
        schemas.sort_unstable();
        schemas.dedup();
        for schema in schemas {
            conn.execute(&format!("ATTACH DATABASE ':memory:' AS {schema}"), [])
                .expect("attach a schema");
        }
        for (name, ids) in tables {
            conn.execute(&format!("CREATE TABLE {name} (id TEXT NOT NULL)"), [])
                .expect("create a table");
            for id in *ids {
                conn.execute(&format!("INSERT INTO {name} VALUES (?1)"), [id])
                    .expect("insert a row");
            }
        }
        let mut statement = conn
            .prepare(sql)
            .unwrap_or_else(|error| panic!("SQLite refused {sql}: {error}"));
        let width = statement.column_count();
        let mut rows = statement
            .query_map([], |row| {
                (0..width)
                    .map(|index| row.get::<_, Option<String>>(index))
                    .collect::<Result<Vec<_>, _>>()
            })
            .unwrap_or_else(|error| panic!("SQLite could not run {sql}: {error}"))
            .collect::<Result<Rows, _>>()
            .unwrap_or_else(|error| panic!("SQLite failed reading the rows of {sql}: {error}"));
        rows.sort();
        rows
    }

    /// Unparses `plan` for `SQLite`, runs it over `tables`, and demands the rows
    /// `DataFusion` returns for the plan itself.
    async fn assert_sqlite_returns_the_plans_rows(
        shape: &str,
        plan: &LogicalPlan,
        tables: &[(&str, &[&str])],
    ) {
        let expected = datafusion_rows(plan).await;
        assert!(
            expected.len() > 1,
            "{shape}: the plan returns {} row(s), too few for a wrong scope to change",
            expected.len()
        );
        let sql = unparse_with("sqlite", &SqliteDialect {}, plan);
        assert_eq!(
            sqlite_rows(tables, &sql),
            expected,
            "{shape}: SQLite returned other rows than the plan for: {sql}"
        );
    }

    /// Regression test for #14373, fixed by fork PR #233: a join that is the
    /// *right* input of another join was linearised into the enclosing `FROM`
    /// with its right side first — `a ⋈ (b ⋈ c)` came out as
    /// `FROM a INNER JOIN c ON b.id = c.id … JOIN b ON a.id = b.id`, naming `b`
    /// before it is in scope. `PostgreSQL`, `DuckDB` and `SQLite` reject it, and an
    /// engine that binds lazily runs a different join tree. The nested join stays
    /// a parenthesised joined table on the right, and a LEFT JOIN folds a filter
    /// from inside it into its own `ON`, since the shared `WHERE` would discard
    /// the left rows the LEFT JOIN preserves.
    #[tokio::test]
    async fn a_join_that_is_another_joins_right_input_stays_on_its_right() {
        let a: &[&str] = &["1", "2", "3"];
        let b: &[&str] = &["1", "2"];
        let c: &[&str] = &["1", "2", "4"];
        let nested = |b_input: LogicalPlan, outer: JoinType| {
            LogicalPlanBuilder::from(id_table("a", a))
                .join(
                    id_join(b_input, id_table("c", c), JoinType::Inner, ("b.id", "c.id")),
                    outer,
                    (vec!["a.id"], vec!["b.id"]),
                    None,
                )
                .expect("outer join")
                .project(vec![col("a.id"), col("b.id"), col("c.id")])
                .expect("projection")
                .build()
                .expect("build")
        };
        let shapes = [
            (
                "a INNER JOIN (b JOIN c)",
                nested(id_table("b", b), JoinType::Inner),
            ),
            (
                "a FULL JOIN (b JOIN c)",
                nested(id_table("b", b), JoinType::Full),
            ),
            (
                "a LEFT JOIN (b[id = '1'] JOIN c)",
                nested(id_table_where("b", b, "1"), JoinType::Left),
            ),
        ];
        {
            let tables = [("a", a), ("b", b), ("c", c)];
            for (shape, plan) in &shapes {
                assert_sqlite_returns_the_plans_rows(shape, plan, &tables).await;
            }
        }

        for (shape, plan) in &shapes {
            let sql = federated_sql(plan);
            // `b` has to be in scope where the outer join's `ON` names it, so the
            // nested join is introduced, parenthesised, before that `ON`.
            assert_precedes(&sql, "JOIN (b", "ON a.id = b.id");
            assert!(
                !sql.contains("WHERE"),
                "{shape}: a filter from the nested input reached the enclosing WHERE: {sql}"
            );
        }
    }

    /// Regression test for #14375, fixed by fork PR #234: a `Limit` that is a join
    /// input got a scope of its own only when the enclosing `SELECT` already had a
    /// `WHERE` or a projection. Without either, its `LIMIT` landed on the enclosing
    /// query and bounded the join's output instead of one input — with
    /// `b = {1, 2}` and `c = {1}`, `b FULL JOIN (c LIMIT 1)` returns two rows and
    /// the SQL returned one. The limited input is derived under its scan's own
    /// name, which the join's `ON` and the select list already use.
    #[tokio::test]
    async fn a_limit_on_a_join_input_bounds_that_input_rather_than_the_join() {
        let b: &[&str] = &["1", "2"];
        let c: &[&str] = &["1"];
        let limited = |name: &str, ids: &[&str]| {
            LogicalPlanBuilder::from(id_table(name, ids))
                .limit(0, Some(1))
                .expect("limit")
                .build()
                .expect("build limit")
        };
        let shapes = [
            (
                "b FULL JOIN (c LIMIT 1)",
                id_join(
                    id_table("b", b),
                    limited("c", c),
                    JoinType::Full,
                    ("b.id", "c.id"),
                ),
            ),
            (
                "b LEFT JOIN (c LIMIT 1)",
                id_join(
                    id_table("b", b),
                    limited("c", c),
                    JoinType::Left,
                    ("b.id", "c.id"),
                ),
            ),
            (
                "(c LIMIT 1) RIGHT JOIN b",
                id_join(
                    limited("c", c),
                    id_table("b", b),
                    JoinType::Right,
                    ("c.id", "b.id"),
                ),
            ),
        ];
        {
            let tables = [("b", b), ("c", c)];
            for (shape, plan) in &shapes {
                assert_sqlite_returns_the_plans_rows(shape, plan, &tables).await;
            }
        }

        for (shape, plan) in &shapes {
            let sql = federated_sql(plan);
            assert!(
                paren_depth_at(&sql, first_offset_of(&sql, "LIMIT 1")) >= 1,
                "{shape}: the input's LIMIT bounds the whole join instead of a derived table \
                 of its own: {sql}"
            );
        }
    }

    /// A `SessionContext` holding `tables`, each `name(id TEXT)`; a
    /// `schema.table` name is created in a schema of that name.
    async fn id_session(tables: &[(&str, &[&str])]) -> SessionContext {
        use datafusion::arrow::array::{RecordBatch, StringArray};
        use datafusion::datasource::MemTable;

        let ctx = SessionContext::new();
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Utf8, false)]));
        for (name, ids) in tables {
            if let Some((schema_name, _)) = name.split_once('.') {
                ctx.sql(&format!("CREATE SCHEMA IF NOT EXISTS {schema_name}"))
                    .await
                    .expect("create a schema");
            }
            let batch = RecordBatch::try_new(
                Arc::clone(&schema),
                vec![Arc::new(StringArray::from(ids.to_vec()))],
            )
            .expect("build the id batch");
            let table = MemTable::try_new(Arc::clone(&schema), vec![vec![batch]])
                .expect("build the id table");
            ctx.register_table(*name, Arc::new(table))
                .expect("register a table");
        }
        ctx
    }

    /// A plan `SessionContext` builds from `sql` over `tables`, each
    /// `name(id TEXT)`, analyzed but not optimized: the shape the SQL spells.
    async fn sql_plan(tables: &[(&str, &[&str])], sql: &str) -> LogicalPlan {
        id_session(tables)
            .await
            .sql(sql)
            .await
            .expect("plan the SQL")
            .logical_plan()
            .clone()
    }

    /// Unparses `plan` and runs the SQL on `DataFusion` and on `SQLite` over
    /// `tables`, demanding the rows `DataFusion` returns for the plan itself.
    async fn assert_unparsed_sql_returns_the_plans_rows(
        shape: &str,
        plan: &LogicalPlan,
        tables: &[(&str, &[&str])],
    ) {
        let expected = datafusion_rows(plan).await;
        assert!(
            expected.len() > 1,
            "{shape}: the plan returns {} row(s), too few for a wrong scope to change",
            expected.len()
        );
        let sql = unparse_with("default", &DefaultDialect {}, plan);
        let batches = id_session(tables)
            .await
            .sql(&sql)
            .await
            .unwrap_or_else(|error| panic!("{shape}: DataFusion refused {sql}: {error}"))
            .collect()
            .await
            .unwrap_or_else(|error| panic!("{shape}: DataFusion could not run {sql}: {error}"));
        assert_eq!(
            rows_of(&batches),
            expected,
            "{shape}: DataFusion returned other rows than the plan for: {sql}"
        );
        assert_sqlite_returns_the_plans_rows(shape, plan, tables).await;
    }

    /// Regression test for #17396: unparsing is top-down, and each row limit was
    /// written over the one already on the query, so `LIMIT 3 OFFSET 2` over
    /// `LIMIT 5` came out as `LIMIT 5 OFFSET 2` and returned five rows. Stacked
    /// limits are merged, and a limit that runs before another clause reads its
    /// rows from a named derived table (spiceai/datafusion#269), so the outer
    /// clause cannot decide which rows the limit keeps. Guards the fork's
    /// row-limit fixes (spiceai/datafusion#331, spiceai/datafusion#269).
    #[tokio::test]
    async fn stacked_row_limits_return_the_plans_rows() {
        let a: &[&str] = &["1", "2", "3", "4", "5", "6", "7", "8"];
        let sorted = || {
            LogicalPlanBuilder::from(id_table("a", a))
                .sort(vec![col("a.id").sort(true, false)])
                .expect("sort")
        };
        let shapes = [
            (
                "LIMIT 3 OFFSET 2 over LIMIT 5",
                sorted()
                    .limit(0, Some(5))
                    .expect("inner limit")
                    .limit(2, Some(3))
                    .expect("outer limit")
                    .build()
                    .expect("build"),
            ),
            (
                "LIMIT 2 over ORDER BY id DESC over ORDER BY id ASC",
                sorted()
                    .sort(vec![col("a.id").sort(false, false)])
                    .expect("outer sort")
                    .limit(0, Some(2))
                    .expect("limit")
                    .build()
                    .expect("build"),
            ),
            (
                // A sort over a limit runs after it. One `SELECT` cannot state that,
                // because its `ORDER BY` would decide which rows the `LIMIT` keeps,
                // so the limited rows come from a derived table.
                "ORDER BY id DESC over LIMIT 3 over ORDER BY id ASC",
                sorted()
                    .limit(0, Some(3))
                    .expect("limit")
                    .sort(vec![col("a.id").sort(false, false)])
                    .expect("outer sort")
                    .build()
                    .expect("build"),
            ),
            (
                // Rows are compared as sets, so the outer limit is what makes a
                // lost outer sort visible: it keeps 3 and 2, not 1 and 2.
                "LIMIT 2 over ORDER BY id DESC over LIMIT 3 over ORDER BY id ASC",
                sorted()
                    .limit(0, Some(3))
                    .expect("limit")
                    .sort(vec![col("a.id").sort(false, false)])
                    .expect("outer sort")
                    .limit(0, Some(2))
                    .expect("outer limit")
                    .build()
                    .expect("build"),
            ),
            (
                "UNION ALL of (a LIMIT 1) and b",
                LogicalPlanBuilder::from(
                    sorted()
                        .limit(0, Some(1))
                        .expect("limit")
                        .build()
                        .expect("build"),
                )
                .union(id_table("b", &["x", "y"]))
                .expect("union")
                .build()
                .expect("build"),
            ),
        ];
        let tables = [("a", a), ("b", &["x", "y"][..])];
        for (shape, plan) in &shapes {
            assert_unparsed_sql_returns_the_plans_rows(shape, plan, &tables).await;
        }
    }

    /// Regression test for #17399: a join input that projects a filtered scan
    /// was emitted as a derived table, which hides the scan's name from the
    /// join's `ON` (`no such column: a.id`). Guards the fork's join-input fix
    /// (spiceai/datafusion#331).
    #[tokio::test]
    async fn a_join_input_projecting_a_filtered_scan_keeps_its_name() {
        let a: &[&str] = &["1", "2", "3"];
        let b: &[&str] = &["2", "3", "4"];
        let input = LogicalPlanBuilder::from(id_table("a", a))
            .filter(col("a.id").gt(lit("1")))
            .expect("filter")
            .project(vec![col("a.id")])
            .expect("projection")
            .build()
            .expect("build input");
        let plan = LogicalPlanBuilder::from(input)
            .join(
                id_table("b", b),
                JoinType::Inner,
                (vec!["a.id"], vec!["b.id"]),
                None,
            )
            .expect("join")
            .project(vec![col("a.id"), col("b.id")])
            .expect("projection")
            .build()
            .expect("build");
        assert_unparsed_sql_returns_the_plans_rows(
            "(a WHERE id > '1') JOIN b",
            &plan,
            &[("a", a), ("b", b)],
        )
        .await;
    }

    /// A volatile filter on a join input is drawn once per row of that input in
    /// the plan. Written into the join's `ON` or `WHERE`, it would be drawn once
    /// per joined row, keeping a row for some of its matches and dropping it for
    /// others, so the unparser refuses the input. Guards the fork's refusal
    /// (spiceai/datafusion#332).
    #[test]
    fn a_volatile_filter_on_a_join_input_is_refused() {
        use datafusion::functions::expr_fn::random;

        for projected in [true, false] {
            for join_type in [JoinType::Inner, JoinType::Left] {
                let filtered = LogicalPlanBuilder::from(id_table("b", &["1"]))
                    .filter(random().lt(lit(0.5)))
                    .expect("filter");
                let filtered = if projected {
                    filtered.project(vec![col("b.id")]).expect("project")
                } else {
                    filtered
                };
                let plan = LogicalPlanBuilder::from(id_table("a", &["1", "1"]))
                    .join(
                        filtered.build().expect("build input"),
                        join_type,
                        (vec!["a.id"], vec!["b.id"]),
                        None,
                    )
                    .expect("join")
                    .project(vec![col("a.id"), col("b.id")])
                    .expect("project")
                    .build()
                    .expect("build");
                let error = Unparser::new(&DefaultDialect {})
                    .plan_to_sql(&plan)
                    .map(|statement| statement.to_string())
                    .expect_err("a volatile filter on a join input must be refused");
                assert!(
                    error
                        .to_string()
                        .contains("Unparsing a volatile filter on a join input is not supported"),
                    "projected={projected} {join_type}: refused for another reason: {error}"
                );
            }
        }
    }

    /// `SQLite` flattens a derived table into the query that selects from it and
    /// then evaluates a volatile output once for each reference to it, unless a
    /// `LIMIT` inside the derived table stops it. So the `ORDER BY` and `LIMIT`
    /// below a projection must stay inside the derived table, or each row of
    /// `SELECT r AS s, r AS u FROM (SELECT id, random() AS r FROM t ORDER BY id
    /// LIMIT 10)` holds two different values. Runs the unparsed SQL on `SQLite`,
    /// which draws a new `random()` on every call. Guards spiceai/datafusion#343.
    #[test]
    fn a_row_limit_beside_a_volatile_output_keeps_one_value_per_row() {
        use rusqlite::types::Value;

        let ids: Vec<String> = (1..=20).map(|id| format!("{id:02}")).collect();
        let id_refs: Vec<&str> = ids.iter().map(String::as_str).collect();
        let plan = LogicalPlanBuilder::from(id_table("t", &id_refs))
            .project(vec![col("t.id"), random_call().alias("r")])
            .expect("project")
            .sort(vec![col("t.id").sort(true, false)])
            .expect("sort")
            .limit(0, Some(10))
            .expect("limit")
            .project(vec![
                col("t.id").alias("k"),
                col("r").alias("s"),
                col("r").alias("u"),
            ])
            .expect("project twice")
            .build()
            .expect("build");
        let sql = unparse_with("sqlite", &SqliteDialect {}, &plan);

        let conn = rusqlite::Connection::open_in_memory().expect("open SQLite");
        conn.execute("CREATE TABLE t (id TEXT NOT NULL)", [])
            .expect("create t");
        for id in &ids {
            conn.execute("INSERT INTO t VALUES (?1)", [id])
                .expect("insert a row");
        }
        let mut statement = conn
            .prepare(&sql)
            .unwrap_or_else(|error| panic!("SQLite refused {sql}: {error}"));
        let rows = statement
            .query_map([], |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, Value>(1)?,
                    row.get::<_, Value>(2)?,
                ))
            })
            .unwrap_or_else(|error| panic!("SQLite could not run {sql}: {error}"))
            .collect::<Result<Vec<_>, _>>()
            .unwrap_or_else(|error| panic!("SQLite failed reading the rows of {sql}: {error}"));

        let keys: Vec<&str> = rows.iter().map(|(k, _, _)| k.as_str()).collect();
        assert_eq!(
            keys,
            id_refs[..10],
            "the first ten ids, in order, for: {sql}"
        );
        for (k, s, u) in &rows {
            assert!(
                matches!(s, Value::Integer(_)),
                "row {k}: `s` is {s:?}, not the value of SQLite's random(), for: {sql}"
            );
            assert_eq!(
                s, u,
                "row {k}: one output read twice gave two values, for: {sql}"
            );
        }
    }

    /// The rows `SQLite` returns for `sql` over `t(id, g, v)` and `u(id, g)`
    /// holding the rows of [`substrait_round_trip_context`], as text in the order
    /// `SQLite` returns them.
    fn sqlite_rows_over_t_and_u(sql: &str) -> Result<Rows, String> {
        use rusqlite::types::ValueRef;

        let conn = rusqlite::Connection::open_in_memory().expect("open SQLite");
        conn.execute_batch(
            "CREATE TABLE t (id INTEGER NOT NULL, g TEXT, v INTEGER);
             INSERT INTO t VALUES (1, 'a', 10), (2, 'b', 20), (3, 'a', 30), (4, 'c', 40), (5, 'b', 50), (6, NULL, 60);
             CREATE TABLE u (id INTEGER NOT NULL, g TEXT);
             INSERT INTO u VALUES (1, 'a'), (2, 'c'), (3, 'd'), (4, NULL);",
        )
        .expect("create t and u");
        let mut statement = conn
            .prepare(sql)
            .map_err(|error| format!("SQLite refused it: {error}"))?;
        let width = statement.column_count();
        let rows = statement
            .query_map([], |row| {
                (0..width)
                    .map(|index| {
                        Ok(match row.get_ref(index)? {
                            ValueRef::Null => None,
                            ValueRef::Integer(value) => Some(value.to_string()),
                            ValueRef::Real(value) => Some(value.to_string()),
                            ValueRef::Text(text) | ValueRef::Blob(text) => {
                                Some(String::from_utf8_lossy(text).into_owned())
                            }
                        })
                    })
                    .collect::<Result<Vec<_>, rusqlite::Error>>()
            })
            .and_then(Iterator::collect::<Result<Rows, _>>)
            .map_err(|error| format!("SQLite failed running it: {error}"))?;
        Ok(rows)
    }

    /// `t(id, g, v)` and `u(id, g)`: `t` has groups `a`, `b`, `c` with two rows in
    /// `a` and `b`, and `u` shares `a` and `c` with it and adds `d`, so a join that
    /// lost its grouping returns duplicate rows. Each has a row whose `g` is NULL,
    /// which is a group of its own, sorts last, and joins nothing.
    fn substrait_round_trip_context() -> SessionContext {
        use datafusion::arrow::array::{Int32Array, RecordBatch, StringArray};
        use datafusion::datasource::MemTable;

        let ctx = SessionContext::new();
        let t = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("g", DataType::Utf8, true),
            Field::new("v", DataType::Int32, true),
        ]));
        let t_rows = RecordBatch::try_new(
            Arc::clone(&t),
            vec![
                Arc::new(Int32Array::from(vec![1, 2, 3, 4, 5, 6])),
                Arc::new(StringArray::from(vec![
                    Some("a"),
                    Some("b"),
                    Some("a"),
                    Some("c"),
                    Some("b"),
                    None,
                ])),
                Arc::new(Int32Array::from(vec![10, 20, 30, 40, 50, 60])),
            ],
        )
        .expect("build t");
        ctx.register_table(
            "t",
            Arc::new(MemTable::try_new(t, vec![vec![t_rows]]).expect("t")),
        )
        .expect("register t");
        let u = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("g", DataType::Utf8, true),
        ]));
        let u_rows = RecordBatch::try_new(
            Arc::clone(&u),
            vec![
                Arc::new(Int32Array::from(vec![1, 2, 3, 4])),
                Arc::new(StringArray::from(vec![
                    Some("a"),
                    Some("c"),
                    Some("d"),
                    None,
                ])),
            ],
        )
        .expect("build u");
        ctx.register_table(
            "u",
            Arc::new(MemTable::try_new(u, vec![vec![u_rows]]).expect("u")),
        )
        .expect("register u");
        ctx
    }

    /// Regression test for #17555, #17556 and #17557. A sidecar sends its
    /// optimized plan to the upstream as Substrait, which has no subquery alias,
    /// so the plan the upstream decodes has derived tables with no name while the
    /// columns above them still name the relation inside; the unparser must name
    /// those derived tables so the columns still bind. Each query goes the
    /// sidecar's way, through Substrait, and the decoded plan, as decoded and once
    /// optimized again as the upstream does, is unparsed for `SQLite` and must
    /// return `DataFusion`'s rows for the query, in order for a query that sorts.
    /// Guards spiceai/datafusion#344 and spiceai/datafusion#346.
    #[tokio::test]
    async fn a_plan_decoded_from_substrait_unparses_to_the_querys_rows() {
        use datafusion_substrait::logical_plan::consumer::from_substrait_plan;
        use datafusion_substrait::logical_plan::producer::to_substrait_plan;

        let ctx = substrait_round_trip_context();
        let mut failures = Vec::new();
        // Rows are compared in order for the queries whose top level sorts on a
        // unique key, and as a multiset for the rest.
        let ordered = [
            "SELECT g, count(*) AS n FROM t GROUP BY g ORDER BY g",
            "SELECT g, sum(v) AS s FROM t GROUP BY g ORDER BY s DESC, g",
        ];
        let queries = [
            ordered[0],
            ordered[1],
            "SELECT u.id, s.total FROM (SELECT g, sum(v) AS total FROM t GROUP BY g) s JOIN u ON u.g = s.g",
            "SELECT u.id FROM (SELECT DISTINCT g FROM t) s JOIN u ON u.g = s.g",
            "SELECT g FROM t WHERE v > 15 INTERSECT SELECT g FROM u",
            "SELECT g FROM t INTERSECT SELECT g FROM u",
            "SELECT g FROM t EXCEPT SELECT g FROM u",
            "SELECT g FROM u EXCEPT SELECT g FROM t WHERE v > 15",
            "SELECT o.id, u.g FROM (SELECT id, g FROM t ORDER BY id LIMIT 2) o JOIN u ON o.g = u.g",
            "SELECT o.id, u.g FROM (SELECT * FROM t ORDER BY id LIMIT 2) o JOIN u ON o.g = u.g",
            "SELECT s.g, s.n FROM (SELECT g, count(*) AS n FROM t GROUP BY g ORDER BY g LIMIT 2) s JOIN u ON u.g = s.g",
            "SELECT t.id FROM (SELECT DISTINCT g FROM t) s JOIN t ON t.g = s.g",
        ];
        for query in queries {
            let in_order = ordered.contains(&query);
            let batches = ctx
                .sql(query)
                .await
                .unwrap_or_else(|error| panic!("plan {query}: {error}"))
                .collect()
                .await
                .unwrap_or_else(|error| panic!("run {query}: {error}"));
            let expected = if in_order {
                rows_in_order(&batches)
            } else {
                rows_of(&batches)
            };
            assert!(!expected.is_empty(), "{query}: the oracle returned no rows");
            let sent = ctx
                .sql(query)
                .await
                .expect("plan")
                .into_optimized_plan()
                .unwrap_or_else(|error| panic!("optimize {query}: {error}"));
            let substrait = to_substrait_plan(&sent, &ctx.state())
                .unwrap_or_else(|error| panic!("encode {query} as Substrait: {error}"));
            let decoded = from_substrait_plan(&ctx.state(), &substrait)
                .await
                .unwrap_or_else(|error| panic!("decode {query} from Substrait: {error}"));
            let optimized = ctx
                .state()
                .optimize(&decoded)
                .unwrap_or_else(|error| panic!("optimize the decoded {query}: {error}"));
            for (stage, plan) in [("decoded", &decoded), ("optimized", &optimized)] {
                let sql = match Unparser::new(&SqliteDialect {}).plan_to_sql(plan) {
                    Ok(statement) => statement.to_string(),
                    Err(error) => {
                        failures.push(format!("{query} ({stage}): not unparsed: {error}"));
                        continue;
                    }
                };
                match sqlite_rows_over_t_and_u(&sql).map(|mut rows| {
                    if !in_order {
                        rows.sort();
                    }
                    rows
                }) {
                    Ok(rows) if rows == expected => {}
                    Ok(rows) => failures.push(format!(
                        "{query} ({stage}): SQLite returned {rows:?}, not {expected:?}, for {sql}"
                    )),
                    Err(error) => failures.push(format!("{query} ({stage}): {error}: {sql}")),
                }
            }
        }
        assert!(
            failures.is_empty(),
            "{} of {} unparsed queries did not return the query's rows:\n{}",
            failures.len(),
            2 * queries.len(),
            failures.join("\n")
        );
    }

    /// Regression test for #17402: a derived table wrote a window column as its
    /// bare expression, while the enclosing query reads it by the plan's name
    /// for it, which the source then cannot resolve. A limit, a sort or a
    /// `DISTINCT` in the subquery makes the derived table as well. Guards the
    /// fork's window naming fix (spiceai/datafusion#331).
    #[tokio::test]
    async fn a_window_column_read_through_a_derived_table_is_named() {
        let tables = [("a", &["1", "2", "3"][..])];
        for (shape, subquery) in [
            (
                "projection",
                "SELECT id, row_number() OVER (ORDER BY id) FROM a",
            ),
            (
                "limit",
                "SELECT id, row_number() OVER (ORDER BY id) FROM a LIMIT 5",
            ),
            (
                "sort",
                "SELECT id, row_number() OVER (ORDER BY id) FROM a ORDER BY id DESC",
            ),
            (
                "sort with fetch",
                "SELECT id, row_number() OVER (ORDER BY id) FROM a ORDER BY id LIMIT 2",
            ),
            (
                "distinct",
                "SELECT DISTINCT id, row_number() OVER (ORDER BY id) FROM a",
            ),
        ] {
            let plan = sql_plan(
                &tables,
                &format!(
                    r#"SELECT id, CAST("row_number() ORDER BY [a.id ASC NULLS LAST] RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW" + count(*) OVER () AS VARCHAR) AS x FROM ({subquery})"#
                ),
            )
            .await;
            // `DataFusion` names the window column as the plan does, so only the
            // name in the SQL tells a derived table that leaves it unnamed apart.
            let sql = unparse_with("default", &DefaultDialect {}, &plan);
            assert!(
                sql.contains(") AS \"row_number() ORDER BY"),
                "{shape}: the derived table leaves its window column unnamed: {sql}"
            );
            assert_unparsed_sql_returns_the_plans_rows(shape, &plan, &tables).await;
        }
    }

    /// A join input that is a sort with a fetch selects that input's top rows.
    /// Written on the enclosing query, its `ORDER BY` and `LIMIT` would order and
    /// bound the join's output instead, and return one row. Guards the fork's
    /// join-input sort fix (spiceai/datafusion#331).
    #[tokio::test]
    async fn a_join_input_keeps_its_own_top_rows() {
        let ids: &[&str] = &["1", "2", "3"];
        let top_c = || {
            LogicalPlanBuilder::from(id_table("c", ids))
                .sort_with_limit(vec![col("c.id").sort(false, false)], Some(1))
                .expect("sort")
                .build()
                .expect("build")
        };
        for (shape, join_type) in [("FULL JOIN", JoinType::Full), ("LEFT JOIN", JoinType::Left)] {
            let plan = LogicalPlanBuilder::from(id_table("b", ids))
                .join(top_c(), join_type, (vec!["b.id"], vec!["c.id"]), None)
                .expect("join")
                .build()
                .expect("build");
            assert_unparsed_sql_returns_the_plans_rows(
                &format!("b {shape} (top row of c)"),
                &plan,
                &[("b", ids), ("c", ids)],
            )
            .await;
        }
    }

    /// Under `SELECT *`, a join input's projection decides which of its columns
    /// the query returns, so it stays a derived table rather than being read as
    /// the table it projects. Guards the fork's join-input projection fix
    /// (spiceai/datafusion#331).
    #[tokio::test]
    async fn a_join_input_projection_is_kept_under_a_wildcard() {
        use datafusion::arrow::array::{RecordBatch, StringArray};
        use datafusion::datasource::{MemTable, provider_as_source};

        let ctx = SessionContext::new();
        let source = |name: &str, columns: &[&str]| {
            let schema = Arc::new(Schema::new(
                columns
                    .iter()
                    .map(|column| Field::new(*column, DataType::Utf8, false))
                    .collect::<Vec<_>>(),
            ));
            let batch = RecordBatch::try_new(
                Arc::clone(&schema),
                columns
                    .iter()
                    .map(|column| {
                        Arc::new(StringArray::from(vec![
                            format!("{column}1"),
                            format!("{column}2"),
                        ])) as datafusion::arrow::array::ArrayRef
                    })
                    .collect(),
            )
            .expect("build a batch");
            let table =
                Arc::new(MemTable::try_new(schema, vec![vec![batch]]).expect("build a table"));
            ctx.register_table(name, Arc::clone(&table) as Arc<dyn TableProvider>)
                .expect("register a table");
            LogicalPlanBuilder::scan(name, provider_as_source(table), None).expect("scan")
        };
        let a = source("a", &["id"]).build().expect("build");
        let b = source("b", &["x", "y", "z"])
            .project(vec![col("b.y"), col("b.x")])
            .expect("projection")
            .build()
            .expect("build");
        let plan = LogicalPlanBuilder::from(a)
            .cross_join(b)
            .expect("cross join")
            .alias("q")
            .expect("alias")
            .build()
            .expect("build");

        let expected = rows_of(
            &ctx.execute_logical_plan(plan.clone())
                .await
                .expect("plan the oracle")
                .collect()
                .await
                .expect("execute the oracle"),
        );
        let sql = unparse_with("default", &DefaultDialect {}, &plan);
        let actual = rows_of(
            &ctx.sql(&sql)
                .await
                .unwrap_or_else(|error| panic!("DataFusion refused {sql}: {error}"))
                .collect()
                .await
                .unwrap_or_else(|error| panic!("DataFusion could not run {sql}: {error}")),
        );
        assert_eq!(expected.len(), 4, "the plan's rows: {expected:?}");
        assert_eq!(
            actual, expected,
            "DataFusion returned other rows than the plan for: {sql}"
        );
    }

    /// The clauses between a projection and the UNNEST it reads are written
    /// once, and a dialect that could only place a limit over the UNNEST's
    /// input, bounding the source rows rather than the unnested ones, refuses
    /// the plan. Guards the fork's UNNEST fix (spiceai/datafusion#331).
    #[test]
    fn unnest_clauses_are_written_once() {
        use datafusion::sql::unparser::dialect::SnowflakeDialect;

        let schema = Schema::new(vec![Field::new(
            "items",
            DataType::List(Arc::new(Field::new_list_field(DataType::Utf8, true))),
            true,
        )]);
        let unnest = || {
            datafusion::logical_expr::table_scan(Some("source"), &schema, None)
                .expect("scan")
                .project(vec![col("items").alias("__unnest_placeholder(items)")])
                .expect("projection")
                .unnest_column("__unnest_placeholder(items)")
                .expect("unnest")
        };
        let over_filter = unnest()
            .filter(col("__unnest_placeholder(items)").is_not_null())
            .expect("filter")
            .limit(1, Some(2))
            .expect("limit")
            .project(vec![col("__unnest_placeholder(items)").alias("item")])
            .expect("projection")
            .build()
            .expect("build");
        for (name, dialect) in [
            (
                "snowflake",
                Arc::new(SnowflakeDialect::new()) as Arc<dyn Dialect>,
            ),
            ("bigquery", Arc::new(BigQueryDialect::new())),
        ] {
            let sql = unparse_with(name, dialect.as_ref(), &over_filter);
            assert_eq!(sql.matches("LIMIT 2 OFFSET 1").count(), 1, "{name}: {sql}");
        }

        let direct = unnest()
            .limit(1, Some(2))
            .expect("limit")
            .project(vec![col("__unnest_placeholder(items)")])
            .expect("projection")
            .build()
            .expect("build");
        let error = Unparser::new(&DefaultDialect {})
            .plan_to_sql(&direct)
            .expect_err("a limit between a projection and its UNNEST is refused");
        assert!(
            error.to_string().contains(
                "Unparsing a row limit or sort between a projection and the UNNEST it reads is not supported"
            ),
            "refused for another reason: {error}"
        );
    }

    /// Regression test for #17399 on 2.4: a join of two schema-qualified tables
    /// sharing a column name lost the column qualifiers, which named no relation
    /// in the `FROM` by the table's full name, and sent an ambiguous
    /// `SELECT id, id`. Guards the fork's dangling-qualifier fix
    /// (spiceai/datafusion#246).
    #[tokio::test]
    async fn a_join_of_schema_qualified_tables_keeps_its_qualifiers() {
        let a: &[&str] = &["1", "2", "3"];
        let b: &[&str] = &["2", "3"];
        let plan = LogicalPlanBuilder::from(id_table("s.a", a))
            .join(
                id_table("s.b", b),
                JoinType::Inner,
                (vec!["s.a.id"], vec!["s.b.id"]),
                None,
            )
            .expect("join")
            .project(vec![col("s.a.id"), col("s.b.id")])
            .expect("projection")
            .build()
            .expect("build");
        assert_unparsed_sql_returns_the_plans_rows(
            "s.a JOIN s.b",
            &plan,
            &[("s.a", a), ("s.b", b)],
        )
        .await;
    }

    /// The rows of `sql` read back by `DataFusion` over `ctx`'s tables, or the
    /// error it gives.
    async fn rows_read_back(ctx: &SessionContext, sql: &str) -> Result<Rows, String> {
        let frame = ctx
            .sql(sql)
            .await
            .map_err(|error| format!("DataFusion refused it: {error}"))?;
        let batches = frame
            .collect()
            .await
            .map_err(|error| format!("DataFusion could not run it: {error}"))?;
        Ok(rows_of(&batches))
    }

    /// The `SELECT` list of a join has the columns of the plan's schema, in its
    /// order. A consumer reads a remote result by position, so a list that is
    /// short or out of order hands it one column's values under another's name. A
    /// scan with no projection wrote no columns, an input projected to none wrote
    /// a placeholder the plan does not have, and an aggregate wrote its aggregates
    /// before its group keys. Runs on `DataFusion` and on `SQLite` and compares
    /// with the rows of the plan itself. Guards the fork's join-input column fix
    /// (spiceai/datafusion#264).
    #[tokio::test]
    async fn a_join_lists_every_column_its_inputs_have() {
        use datafusion::functions_aggregate::expr_fn::max;

        let ctx = substrait_round_trip_context();
        let mut scans = Vec::new();
        for name in ["t", "u"] {
            scans.push(
                ctx.table(name)
                    .await
                    .expect("read the table")
                    .into_unoptimized_plan(),
            );
        }
        for scan in &scans {
            assert!(
                matches!(scan, LogicalPlan::TableScan(scan) if scan.projection.is_none()),
                "the guard needs a scan that lists no columns: {scan}"
            );
        }
        let t = || LogicalPlanBuilder::from(scans[0].clone());
        let u = || LogicalPlanBuilder::from(scans[1].clone());
        let build = |builder: LogicalPlanBuilder| builder.build().expect("build");
        let same_id = || vec![col("t.id").eq(col("u.id"))];
        let doubled_u = || {
            build(
                u().project(vec![col("u.id"), (col("u.id") * lit(2)).alias("doubled")])
                    .expect("projection"),
            )
        };
        let max_v_by_g = || {
            t().aggregate(vec![col("t.g")], vec![max(col("t.v")).alias("m")])
                .expect("aggregate")
        };

        let mut failures = Vec::new();
        for (shape, plan) in [
            (
                "a bare scan joined to a projection",
                build(
                    t().join_on(doubled_u(), JoinType::Inner, same_id())
                        .expect("join"),
                ),
            ),
            (
                "a filtered scan joined to a projection",
                build(
                    t().filter(col("t.v").gt(lit(10)))
                        .expect("filter")
                        .join_on(doubled_u(), JoinType::Inner, same_id())
                        .expect("join"),
                ),
            ),
            (
                "a projection joined to a bare scan",
                build(
                    LogicalPlanBuilder::from(doubled_u())
                        .join_on(build(t()), JoinType::Inner, same_id())
                        .expect("join"),
                ),
            ),
            (
                "a bare scan under a semi join",
                build(
                    t().join_on(build(u()), JoinType::LeftSemi, same_id())
                        .expect("join"),
                ),
            ),
            (
                "a bare scan joined to an input with no columns",
                build(
                    u().cross_join(build(
                        t().project(Vec::<Expr>::new()).expect("empty projection"),
                    ))
                    .expect("join"),
                ),
            ),
            ("an aggregate with no projection", build(max_v_by_g())),
            (
                "a bare scan joined to an aliased aggregate",
                build(
                    u().join_on(
                        build(max_v_by_g().alias("a").expect("alias")),
                        JoinType::Inner,
                        vec![col("u.g").eq(col("a.g"))],
                    )
                    .expect("join"),
                ),
            ),
        ] {
            let expected = datafusion_rows(&plan).await;
            assert!(expected.len() > 1, "{shape}: too few rows: {expected:?}");

            let sql = unparse_with("default", &DefaultDialect {}, &plan);
            let rows = rows_read_back(&ctx, &sql).await;
            if rows.as_ref() != Ok(&expected) {
                failures.push(format!("{shape}: DataFusion gave {rows:?} for: {sql}"));
            }
            let sql = unparse_with("sqlite", &SqliteDialect {}, &plan);
            let rows = sorted_sqlite_rows(&sql);
            if rows.as_ref() != Ok(&expected) {
                failures.push(format!("{shape}: SQLite gave {rows:?} for: {sql}"));
            }
        }
        assert!(
            failures.is_empty(),
            "other rows than the plan's:\n{}",
            failures.join("\n")
        );
    }

    /// Two relations that answer to one name are read by one `*`, since `x.*, x.*`
    /// reads each of them twice, and a join of two inputs with no columns still
    /// writes a `SELECT` list, which `SQLite` requires. Guards the join's own list
    /// in spiceai/datafusion#264.
    #[tokio::test]
    async fn a_join_reads_each_input_once_when_its_inputs_share_a_name_or_have_no_columns() {
        let (left, right): (&[&str], &[&str]) = (&["1", "2"], &["3", "4"]);
        let tables = [("s1.x", left), ("s2.x", right)];
        let ctx = id_session(&tables).await;
        let [left, right] = ["s1.x", "s2.x"].map(|name| ctx.table(name));
        let left = left.await.expect("read s1.x").into_unoptimized_plan();
        let right = right.await.expect("read s2.x").into_unoptimized_plan();
        let cross_join = |left: LogicalPlan, right: LogicalPlan| {
            LogicalPlanBuilder::from(left)
                .cross_join(right)
                .expect("join")
                .build()
                .expect("build")
        };
        assert_sqlite_returns_the_plans_rows(
            "two relations named x",
            &cross_join(left.clone(), right.clone()),
            &tables,
        )
        .await;

        let without_columns = |plan: LogicalPlan| {
            LogicalPlanBuilder::from(plan)
                .project(Vec::<Expr>::new())
                .expect("empty projection")
                .build()
                .expect("build")
        };
        let plan = cross_join(without_columns(left), without_columns(right));
        let sql = unparse_with("sqlite", &SqliteDialect {}, &plan);
        assert_eq!(
            sqlite_rows(&tables, &format!("SELECT 'pair' FROM ({sql})")),
            vec![vec![Some("pair".to_string())]; 4],
            "one row for each pair, for: {sql}"
        );
    }

    /// The rows `SQLite` gives for `sql`, sorted.
    fn sorted_sqlite_rows(sql: &str) -> Result<Rows, String> {
        sqlite_rows_over_t_and_u(sql).map(|mut rows| {
            rows.sort();
            rows
        })
    }

    /// A filter that a scan applies filters that input of an outer join and no
    /// other: in `ON` it removes no row of a preserved input, and in `WHERE` it
    /// removes the unmatched rows of the other one. `SQLite` runs the unparsed SQL
    /// and a statement written with each filtered input in a subquery of its own.
    /// Guards the fork's routing of scan filters by join side.
    #[test]
    fn an_outer_joins_scan_filter_applies_to_its_own_input() {
        let scan = |name: &str, filter: Option<Expr>| {
            let schema = if name == "t" {
                vec![
                    Field::new("id", DataType::Int32, false),
                    Field::new("g", DataType::Utf8, true),
                    Field::new("v", DataType::Int32, true),
                ]
            } else {
                vec![
                    Field::new("id", DataType::Int32, false),
                    Field::new("g", DataType::Utf8, true),
                ]
            };
            let columns = (0..schema.len()).collect();
            LogicalPlanBuilder::table_scan(
                datafusion::logical_expr::TableScanBuilder::new(name, table_source(schema))
                    .with_projection(Some(columns))
                    .with_filters(filter.into_iter().collect::<Vec<_>>())
                    .build()
                    .expect("scan builds"),
            )
            .expect("scan")
        };
        let t = || scan("t", None);
        let u = || scan("u", None);
        let some_t = || scan("t", Some(col("t.v").gt(lit(20))));
        let some_u = || scan("u", Some(col("u.id").gt(lit(1))));
        let join = |left: LogicalPlanBuilder, right: LogicalPlanBuilder, join_type| {
            left.join(
                right.build().expect("build"),
                join_type,
                (vec!["t.id"], vec!["u.id"]),
                None,
            )
            .expect("join")
        };
        let other_t = || t().alias("w").expect("alias").build().expect("build");
        let joined = || join(some_t(), u(), JoinType::Inner);

        let filtered_t = "(SELECT * FROM t WHERE v > 20) AS t";
        let over_one_u = "(SELECT * FROM u WHERE id > 1) AS u";
        let joined_sql = "(SELECT t.id AS a, t.g AS b, t.v AS c, u.id AS d, u.g AS e \
             FROM t JOIN u ON t.id = u.id WHERE t.v > 20) AS q";
        let mut failures = Vec::new();
        for (shape, plan, reference) in [
            (
                "LEFT JOIN, preserved input filtered",
                join(some_t(), u(), JoinType::Left),
                format!("SELECT * FROM {filtered_t} LEFT JOIN u ON t.id = u.id"),
            ),
            (
                "LEFT JOIN, other input filtered",
                join(t(), some_u(), JoinType::Left),
                format!("SELECT * FROM t LEFT JOIN {over_one_u} ON t.id = u.id"),
            ),
            (
                "RIGHT JOIN, preserved input filtered",
                join(t(), some_u(), JoinType::Right),
                format!("SELECT * FROM t RIGHT JOIN {over_one_u} ON t.id = u.id"),
            ),
            (
                "RIGHT JOIN, other input filtered",
                join(some_t(), u(), JoinType::Right),
                format!("SELECT * FROM {filtered_t} RIGHT JOIN u ON t.id = u.id"),
            ),
            (
                "FULL JOIN, left input filtered",
                join(some_t(), u(), JoinType::Full),
                format!("SELECT * FROM {filtered_t} FULL JOIN u ON t.id = u.id"),
            ),
            (
                "FULL JOIN, right input filtered",
                join(t(), some_u(), JoinType::Full),
                format!("SELECT * FROM t FULL JOIN {over_one_u} ON t.id = u.id"),
            ),
            (
                "an inner join under a RIGHT JOIN",
                joined()
                    .join(
                        other_t(),
                        JoinType::Right,
                        (vec!["t.id"], vec!["w.id"]),
                        None,
                    )
                    .expect("join"),
                format!("SELECT q.*, w.* FROM {joined_sql} RIGHT JOIN t AS w ON q.a = w.id"),
            ),
            (
                "an inner join under a RIGHT JOIN with USING",
                joined()
                    .join_using(
                        other_t(),
                        JoinType::Right,
                        vec![Column::new_unqualified("v")],
                    )
                    .expect("join"),
                format!("SELECT q.*, w.* FROM {joined_sql} RIGHT JOIN t AS w ON q.c = w.v"),
            ),
        ] {
            let plan = plan.build().expect("build");
            let expected = sorted_sqlite_rows(&reference).expect("the reference runs");
            assert!(expected.len() > 1, "{shape}: too few rows: {expected:?}");
            let sql = unparse_with("sqlite", &SqliteDialect {}, &plan);
            let rows = sorted_sqlite_rows(&sql);
            if rows.as_ref() != Ok(&expected) {
                failures.push(format!("{shape}: {rows:?} for: {sql}"));
            }
        }
        assert!(
            failures.is_empty(),
            "other rows than the plan's:\n{}",
            failures.join("\n")
        );
    }

    /// A sort key over a `SELECT DISTINCT` reads the list's outputs. Over
    /// `-v AS a`, the key `-a` is `v` again although it looks like the output's
    /// own expression; left beside the `DISTINCT` it orders by `-v` and a limit
    /// keeps the other end of the table. `SQLite` runs the unparsed SQL and a
    /// statement whose key can only read the output. Guards the look-alike key of
    /// spiceai/datafusion#281.
    #[tokio::test]
    async fn a_sort_key_that_looks_like_a_distinct_output_reads_that_output() {
        let scan = substrait_round_trip_context()
            .table("t")
            .await
            .expect("read t")
            .into_unoptimized_plan();
        let plan = LogicalPlanBuilder::from(scan)
            .project(vec![col("t.v").alias("a")])
            .expect("inner projection")
            .project(vec![(-col("a")).alias("a")])
            .expect("outer projection")
            .distinct()
            .expect("distinct")
            .sort_with_limit(vec![(-col("a")).sort(true, true)], Some(3))
            .expect("sort")
            .build()
            .expect("build");

        let expected = sqlite_rows_over_t_and_u(
            "SELECT q.a FROM (SELECT DISTINCT -v AS a FROM t) AS q ORDER BY -q.a LIMIT 3",
        );
        let row = |value: &str| vec![Some(value.to_string())];
        assert_eq!(expected, Ok(vec![row("-10"), row("-20"), row("-30")]));
        let dialects: [(&str, &dyn Dialect); 3] = [
            ("sqlite", &SqliteDialect {}),
            ("postgresql", &PostgreSqlDialect {}),
            ("default", &DefaultDialect {}),
        ];
        for (dialect_name, dialect) in dialects {
            let sql = unparse_with(dialect_name, dialect, &plan);
            assert_eq!(
                sqlite_rows_over_t_and_u(&sql),
                expected,
                "{dialect_name}: other rows than the plan's for: {sql}"
            );
        }
    }

    /// A `CASE` whose operand or `ELSE` has no SQL form is refused. Written without
    /// that part it is a statement with another meaning: a searched `CASE`, or one
    /// that gives NULL for the rows no `WHEN` takes. Guards the fork's `CASE` fix.
    #[test]
    fn a_case_with_an_operand_or_else_that_has_no_sql_form_is_refused() {
        use datafusion::logical_expr::expr::Case;

        let without_sql_form = || {
            Some(Box::new(cast(
                cast(col("t.a"), DataType::Duration(TimeUnit::Second)),
                DataType::Int64,
            )))
        };
        let mut written = Vec::new();
        for (part, case) in [
            (
                "operand",
                Case::new(
                    without_sql_form(),
                    vec![(Box::new(lit(1_i64)), Box::new(lit(10_i64)))],
                    Some(Box::new(lit(20_i64))),
                ),
            ),
            (
                "ELSE",
                Case::new(
                    None,
                    vec![(Box::new(col("t.a").eq(lit(1))), Box::new(lit(10_i64)))],
                    without_sql_form(),
                ),
            ),
        ] {
            let plan = LogicalPlanBuilder::scan("t", two_column_source(), None)
                .expect("scan t")
                .project(vec![Expr::Case(case).alias("c")])
                .expect("project")
                .build()
                .expect("build");
            for (dialect_name, dialect) in federation_dialects() {
                match Unparser::new(dialect.as_ref()).plan_to_sql(&plan) {
                    Ok(sql) => {
                        written.push(format!("{dialect_name}: the {part} is lost in: {sql}"));
                    }
                    Err(error) => assert!(
                        error
                            .to_string()
                            .contains("Unsupported DataType: conversion: Duration"),
                        "{dialect_name}: the {part} is refused for another reason: {error}"
                    ),
                }
            }
        }
        assert!(written.is_empty(), "{}", written.join("\n"));
    }

    /// A higher-order function that declares `volatility`. It is planned, never run.
    #[derive(Debug, PartialEq, Eq, Hash)]
    struct DeclaredHigherOrder {
        signature: datafusion::logical_expr::HigherOrderSignature,
    }

    impl datafusion::logical_expr::HigherOrderUDFImpl for DeclaredHigherOrder {
        fn name(&self) -> &'static str {
            "declared_higher_order"
        }

        fn signature(&self) -> &datafusion::logical_expr::HigherOrderSignature {
            &self.signature
        }

        fn lambda_parameters(
            &self,
            _step: usize,
            _fields: &[datafusion::logical_expr::ValueOrLambda<
                datafusion::arrow::datatypes::FieldRef,
                Option<datafusion::arrow::datatypes::FieldRef>,
            >],
        ) -> DataFusionResult<datafusion::logical_expr::LambdaParametersProgress> {
            Err(DataFusionError::Internal("takes no lambda".to_string()))
        }

        fn return_field_from_args(
            &self,
            _args: datafusion::logical_expr::HigherOrderReturnFieldArgs,
        ) -> DataFusionResult<datafusion::arrow::datatypes::FieldRef> {
            Ok(Arc::new(Field::new("r", DataType::Float64, true)))
        }

        fn invoke_with_args(
            &self,
            _args: datafusion::logical_expr::HigherOrderFunctionArgs,
        ) -> DataFusionResult<ColumnarValue> {
            Err(DataFusionError::Internal("not run".to_string()))
        }
    }

    /// A source can run an `EXISTS` subquery again for every outer row, so an
    /// inner side that computes a volatile value is refused, whichever kind of
    /// function computes it. The same join over an immutable function is written
    /// as an `EXISTS`, so the refusal is the volatility's. Guards spiceai/datafusion#271
    /// for functions that are not scalar.
    #[test]
    fn an_exists_over_a_volatile_function_that_is_not_scalar_is_refused() {
        use datafusion::logical_expr::expr::{HigherOrderFunction, WindowFunction};
        use datafusion::logical_expr::{
            HigherOrderSignature, HigherOrderUDF, WindowFunctionDefinition, create_udaf,
            create_udwf,
        };

        let scan = |name: &str| {
            LogicalPlanBuilder::scan(
                name,
                table_source(vec![Field::new("x", DataType::Float64, false)]),
                Some(vec![0]),
            )
            .expect("scan")
        };
        let windowed = |function: WindowFunctionDefinition| {
            let call = WindowFunction::new(function, vec![col("b.x")]);
            scan("b")
                .window(vec![Expr::WindowFunction(Box::new(call)).alias("r")])
                .expect("window")
                .project(vec![col("r")])
                .expect("project")
        };
        // Whether each kind of function, declared with `volatility`, is refused as
        // the inner side of the join, or the SQL it is written as.
        let unparse_each_kind = |volatility: Volatility| {
            let aggregate = Arc::new(create_udaf(
                "declared_aggregate",
                vec![DataType::Float64],
                Arc::new(DataType::Float64),
                volatility,
                Arc::new(|_| Err(DataFusionError::Internal("not run".to_string()))),
                Arc::new(vec![DataType::Float64]),
            ));
            let window = Arc::new(create_udwf(
                "declared_window",
                DataType::Float64,
                Arc::new(DataType::Float64),
                volatility,
                Arc::new(|| Err(DataFusionError::Internal("not run".to_string()))),
            ));
            let higher_order = Arc::new(HigherOrderUDF::new_from_impl(DeclaredHigherOrder {
                signature: HigherOrderSignature::variadic_any(volatility),
            }));
            [
                (
                    "aggregate",
                    scan("b")
                        .aggregate(
                            Vec::<Expr>::new(),
                            vec![aggregate.call(vec![col("b.x")]).alias("r")],
                        )
                        .expect("aggregate"),
                ),
                (
                    "aggregate over a window",
                    windowed(WindowFunctionDefinition::AggregateUDF(aggregate)),
                ),
                (
                    "window",
                    windowed(WindowFunctionDefinition::WindowUDF(window)),
                ),
                (
                    "higher-order",
                    scan("b")
                        .project(vec![
                            Expr::HigherOrderFunction(HigherOrderFunction::new(
                                higher_order,
                                vec![col("b.x")],
                            ))
                            .alias("r"),
                        ])
                        .expect("project"),
                ),
            ]
            .map(|(kind, inner)| {
                let inner = inner.alias("s").expect("alias").build().expect("build");
                let plan = scan("p")
                    .join_on(inner, JoinType::LeftSemi, vec![col("p.x").lt(col("s.r"))])
                    .expect("join")
                    .build()
                    .expect("build");
                let sql = Unparser::new(&PostgreSqlDialect {})
                    .plan_to_sql(&plan)
                    .map(|sql| sql.to_string())
                    .map_err(|error| error.to_string());
                (kind, sql)
            })
        };

        let mut written = Vec::new();
        for (kind, sql) in unparse_each_kind(Volatility::Volatile) {
            match sql {
                Ok(sql) => written.push(format!("{kind}: {sql}")),
                Err(error) => assert!(
                    error.contains(
                        "Unparsing an EXISTS-style join with a volatile build input requires \
                         independent materialization"
                    ),
                    "{kind}: refused for another reason: {error}"
                ),
            }
        }
        assert!(
            written.is_empty(),
            "a volatile inner side is written as:\n{}",
            written.join("\n")
        );
        for (kind, sql) in unparse_each_kind(Volatility::Immutable) {
            let sql = sql.unwrap_or_else(|error| panic!("{kind}: refused if immutable: {error}"));
            assert!(
                sql.contains("WHERE EXISTS (SELECT 1 FROM "),
                "{kind}: not written as an EXISTS: {sql}"
            );
        }
    }

    fn federation_dialects() -> Vec<(&'static str, Arc<dyn Dialect>)> {
        vec![
            ("default", Arc::new(DefaultDialect {})),
            ("postgres", Arc::new(PostgreSqlDialect {})),
            ("mysql", Arc::new(MySqlDialect {})),
            ("sqlite", Arc::new(SqliteDialect {})),
            ("duckdb", Arc::new(DuckDBDialect::new())),
            ("bigquery", Arc::new(BigQueryDialect::new())),
            ("connector-custom", Arc::new(connector_style_dialect())),
        ]
    }

    /// A `CustomDialect` shaped like the ones this crate's connectors build: a quote
    /// style, and nothing that moves a clause.
    fn connector_style_dialect() -> CustomDialect {
        CustomDialectBuilder::new()
            .with_identifier_quote_style('"')
            .build()
    }

    fn unparse_with(dialect_name: &str, dialect: &dyn Dialect, plan: &LogicalPlan) -> String {
        Unparser::new(dialect)
            .plan_to_sql(plan)
            .unwrap_or_else(|error| {
                panic!("{dialect_name} dialect should unparse the plan: {error}")
            })
            .to_string()
    }

    /// Byte offset of the first `needle`, or a failure naming what was looked for.
    fn first_offset_of(sql: &str, needle: &str) -> usize {
        let Some(at) = sql.find(needle) else {
            panic!("expected `{needle}` in: {sql}");
        };
        at
    }

    /// Byte offset of the last `needle`.
    fn last_offset_of(sql: &str, needle: &str) -> usize {
        let Some(at) = sql.rfind(needle) else {
            panic!("expected `{needle}` in: {sql}");
        };
        at
    }

    /// Parenthesis nesting depth at `at`, so a guard can assert *where* a clause
    /// landed rather than how a dialect spelled the identifiers around it. Depth 0
    /// is the statement itself; deeper means inside a derived table or subquery.
    fn paren_depth_at(sql: &str, at: usize) -> usize {
        sql[..at].bytes().fold(0usize, |depth, byte| match byte {
            b'(' => depth + 1,
            b')' => depth.saturating_sub(1),
            _ => depth,
        })
    }

    /// A `Sort` sandwiched between two `Projection`s, which is the shape the hoist
    /// applies to.
    /// The same shape with the inner projection supplied, so a guard can give it an
    /// alias for the sort key to reference. The hoist replaces that projection's
    /// expressions, which is what drops the alias.
    fn sorted_between_projections_over(inner: Vec<Expr>, sort_key: Expr) -> LogicalPlan {
        LogicalPlanBuilder::scan(
            "person",
            table_source(vec![
                Field::new("id", DataType::Int32, false),
                Field::new("age", DataType::Int32, true),
            ]),
            None,
        )
        .expect("scan person")
        .project(inner)
        .expect("inner projection")
        .sort(vec![sort_key.sort(false, false)])
        .expect("sort")
        .project(vec![col("person.id")])
        .expect("outer projection")
        .build()
        .expect("build")
    }

    /// Regression test for the sort-key hoist carried by fork PR #191: a `Sort`
    /// between two `Projection`s is hoisted so the statement itself carries the
    /// ORDER BY. Unpatched, the hoist is gated on the sort key *being* one of the
    /// inner projection's outputs, so a key computed from one bails out and the
    /// ORDER BY is emitted inside a derived table.
    ///
    /// SQL does not require an enclosing query to preserve a derived table's
    /// ordering, so a buried ORDER BY lets the remote engine return the rows in any
    /// order — silently, with no error. The bare-column arm sorts the same shape by a
    /// plain column, which always worked, so a later pin cannot keep one arm and lose
    /// the other. Each arm also asserts the key it sorted by still reaches the
    /// rendered ORDER BY: hoisting replaces the inner projection's expressions, and
    /// the fix has to substitute references it drops rather than emit a different key.
    #[test]
    fn a_computed_sort_key_keeps_order_by_at_the_top_level() {
        for (key_kind, inner, sort_key, rendered_key, forbidden) in [
            (
                "bare-column",
                vec![col("person.id"), col("person.age")],
                col("person.age"),
                "age",
                None,
            ),
            (
                "computed",
                vec![col("person.id"), col("person.age")],
                col("person.age") + lit(1),
                "+ 1",
                None,
            ),
            // The alias arm: fork PR #191 fixed two things, and the two above only
            // reach the gate. Hoisting drops the inner projection's `doubled`, so the
            // key has to be substituted through to `(age * 2) + 1`; emitting a bare
            // `doubled` renders SQL the remote engine cannot bind.
            (
                "dropped-alias",
                vec![
                    col("person.id"),
                    (col("person.age") * lit(2)).alias("doubled"),
                ],
                col("doubled") + lit(1),
                "* 2",
                Some("doubled"),
            ),
        ] {
            let plan = sorted_between_projections_over(inner, sort_key);
            for (dialect_name, dialect) in federation_dialects() {
                let sql = unparse_with(dialect_name, dialect.as_ref(), &plan);
                let ordering_at = first_offset_of(&sql, "ORDER BY");
                assert_eq!(
                    paren_depth_at(&sql, ordering_at),
                    0,
                    "{dialect_name}/{key_kind}: ORDER BY landed inside a derived table, which the \
                     remote engine is free to ignore, so the rows can come back in any order: {sql}"
                );
                assert!(
                    sql[ordering_at..].contains(rendered_key),
                    "{dialect_name}/{key_kind}: the ORDER BY no longer sorts by the key the plan \
                     asked for, so the rows come back in a different order: {sql}"
                );
                if let Some(forbidden) = forbidden {
                    assert!(
                        !sql[ordering_at..].contains(forbidden),
                        "{dialect_name}/{key_kind}: the ORDER BY still names `{forbidden}`, an alias \
                         the hoist dropped, so the remote engine cannot bind the statement: {sql}"
                    );
                }
            }
        }
    }

    /// Regression test for the stacked-aggregate fix carried by fork PR #192: a
    /// `SELECT` expresses one grouping, so a second `Aggregate` underneath one
    /// already folded into the select list needs a scope of its own. Unpatched, that
    /// scope is skipped and the inner GROUP BY never reaches the emitted SQL.
    ///
    /// The optimizer builds exactly this shape for `count(DISTINCT c)` — an outer
    /// `count` over an inner grouping by `c` — and a federating consumer unparses the
    /// optimized plan. Losing the inner GROUP BY either fails to bind against the
    /// remote engine, because the inner alias is not a column of the base table, or
    /// binds where such a column happens to exist and counts every row instead of the
    /// distinct ones.
    #[test]
    fn a_stacked_aggregate_keeps_its_inner_group_by() {
        let plan = LogicalPlanBuilder::scan(
            "hits",
            table_source(vec![Field::new("user_id", DataType::Int32, false)]),
            None,
        )
        .expect("scan hits")
        .aggregate(
            vec![col("hits.user_id").alias("alias1")],
            Vec::<Expr>::new(),
        )
        .expect("inner aggregate")
        .aggregate(Vec::<Expr>::new(), vec![count(col("alias1"))])
        .expect("outer aggregate")
        .build()
        .expect("build");

        for (dialect_name, dialect) in federation_dialects() {
            let sql = unparse_with(dialect_name, dialect.as_ref(), &plan);
            assert!(
                sql.contains("GROUP BY"),
                "{dialect_name}: the inner grouping vanished, so this counts every row rather than \
                 the distinct ones, over an alias the base table does not have: {sql}"
            );
            let grouping_at = first_offset_of(&sql, "GROUP BY");
            assert!(
                paren_depth_at(&sql, grouping_at) >= 1,
                "{dialect_name}: the inner grouping has to be a scope of its own, since one SELECT \
                 expresses one grouping: {sql}"
            );
            assert!(
                sql[grouping_at..].contains("user_id"),
                "{dialect_name}: the surviving GROUP BY has to group by the column the inner \
                 aggregate grouped by: {sql}"
            );
            assert!(
                paren_depth_at(&sql, first_offset_of(&sql, "count(")) == 0,
                "{dialect_name}: the outer aggregate has to stay in the enclosing SELECT, over the \
                 grouped scope: {sql}"
            );
        }
    }

    /// The `Projection` over `Aggregate` shape a grouped dashboard card plans to:
    /// group by a truncated timestamp, then project a *wrapped* form of that same
    /// grouping expression. The projection reads the aggregate's own output columns,
    /// whose names come from the schema rather than being spelled here, so this shape
    /// survives a rename of how `DataFusion` names an unaliased group expression.
    fn projection_wrapping_a_grouping_expression() -> LogicalPlan {
        let grouped = LogicalPlanBuilder::scan(
            "advances",
            table_source(vec![Field::new(
                "funded_ts",
                DataType::Timestamp(TimeUnit::Nanosecond, None),
                true,
            )]),
            None,
        )
        .expect("scan advances")
        .aggregate(
            vec![date_trunc(lit("week"), col("advances.funded_ts"))],
            vec![count(lit(1u8))],
        )
        .expect("aggregate")
        .build()
        .expect("build aggregate");

        let mut outputs = grouped.schema().columns().into_iter();
        let group_output = outputs
            .next()
            .expect("the group expression's output column");
        let count_output = outputs.next().expect("the aggregate's output column");

        LogicalPlanBuilder::from(grouped)
            .project(vec![
                cast(
                    cast(Expr::Column(group_output), DataType::Date32),
                    DataType::Utf8,
                )
                .alias("week_start"),
                Expr::Column(count_output).alias("advances_funded"),
            ])
            .expect("projection over the aggregate")
            .build()
            .expect("build projection")
    }

    /// Regression test for the projection-over-aggregate fix: a `SELECT` list that
    /// *wraps* a grouping expression needs the `Aggregate` in a scope of its own for
    /// any dialect that resolves `GROUP BY` against whole select items only.
    ///
    /// `GoogleSQL` is such a dialect. Flattening the two nodes into one `SELECT`
    /// leaves the grouping expression bare in `GROUP BY` and wrapped in the select
    /// list, and `BigQuery` rejects the statement outright with "SELECT list
    /// expression references column `funded_ts` which is neither grouped nor
    /// aggregated" — the whole statement fails, not one row of it.
    ///
    /// The two cheaper renderings are both wrong rather than merely different:
    /// `GROUP BY <output alias>` and `GROUP BY <ordinal>` group by the *wrapped*
    /// value, so a wrapper that is not injective over the grouping expression merges
    /// groups and sums their aggregates — fewer rows than the plan asked for, with no
    /// error. Only a derived table reproduces the plan's grouping for every wrapper,
    /// which is why this guard asserts the scope and not just that the statement
    /// parses.
    #[test]
    fn a_projection_wrapping_a_grouping_expression_keeps_the_aggregate_scoped() {
        let plan = projection_wrapping_a_grouping_expression();

        for (dialect_name, dialect) in federation_dialects() {
            let sql = unparse_with(dialect_name, dialect.as_ref(), &plan);
            let grouping_at = first_offset_of(&sql, "GROUP BY");

            if dialect.group_by_matches_select_subexpressions() {
                // The dialect binds the wrapped select item against the grouping
                // expression it contains, so one SELECT is a faithful rendering.
                continue;
            }

            assert!(
                paren_depth_at(&sql, grouping_at) >= 1,
                "{dialect_name}: this dialect matches GROUP BY against whole select items, so the \
                 grouping has to be a scope of its own — flattened, the select list references \
                 columns the statement never grouped: {sql}"
            );
            // Asserted on the rendered grouping call rather than on the base column:
            // a dialect may sanitise the derived output's alias out of the schema
            // name, which spells the base column inside it.
            let outer_select = &sql[..first_offset_of(&sql, "FROM")];
            assert!(
                !outer_select.contains("TIMESTAMP_TRUNC") && !outer_select.contains("date_trunc("),
                "{dialect_name}: the outer select list still re-derives the grouping expression \
                 instead of reading the grouped scope's output, which is the reference this \
                 dialect cannot bind: {sql}"
            );
        }
    }

    /// The semi-join shape every bound guard below shares: a probe side, a build side
    /// rendered as a correlated `EXISTS`, and an output projection. Only the build side
    /// differs between them, so each guard can assert what its own bound changes rather
    /// than restating the whole rendering.
    fn semi_join_over_build(build: LogicalPlan) -> LogicalPlan {
        let probe = LogicalPlanBuilder::scan(
            "probe",
            table_source(vec![
                Field::new("c", DataType::Utf8, false),
                Field::new("d", DataType::Utf8, true),
            ]),
            None,
        )
        .expect("scan probe")
        .build()
        .expect("build probe");

        LogicalPlanBuilder::from(probe)
            .join_on(
                build,
                JoinType::LeftSemi,
                [col("probe.c").eq(col("build.c"))],
            )
            .expect("join")
            .project(vec![col("probe.d")])
            .expect("output projection")
            .build()
            .expect("build join")
    }

    /// A build side bounded by `fetch`, and the same one without it.
    fn semi_join_with_build_side_fetch(fetch: Option<usize>) -> LogicalPlan {
        semi_join_over_build(
            LogicalPlanBuilder::table_scan(
                datafusion::logical_expr::TableScanBuilder::new(
                    "build",
                    table_source(vec![Field::new("c", DataType::Utf8, false)]),
                )
                .with_fetch(fetch)
                .build()
                .expect("scan builds"),
            )
            .expect("scan build")
            .build()
            .expect("build build"),
        )
    }

    /// A build side bounded by a skip and nothing else, which is a `Limit` node with
    /// `fetch: None` — the shape a bound check that only looks for a row count misses.
    fn semi_join_with_build_side_offset(skip: usize) -> LogicalPlan {
        semi_join_over_build(
            LogicalPlanBuilder::scan(
                "build",
                table_source(vec![Field::new("c", DataType::Utf8, false)]),
                None,
            )
            .expect("scan build")
            .limit(skip, None)
            .expect("offset the build side")
            .build()
            .expect("build build"),
        )
    }

    /// Regression test for the bounded-`EXISTS` scoping carried by fork PR #201: a
    /// semi, anti or mark join unparses its build side as a correlated `EXISTS`, and
    /// unpatched, a row bound on that side is emitted beside the correlation
    /// predicate. SQL applies the bound after the `WHERE`, so it chooses among the
    /// rows the correlation has already matched instead of choosing which rows the
    /// correlation can see, and the subquery searches the whole relation.
    ///
    /// That is a wrong-rows defect rather than a too-many-rows one: a semi or mark
    /// join reports a match on a row the plan never read, and an anti join is the
    /// mirror image and drops a row it should have returned. The bound therefore has
    /// to be rendered in a derived table the correlation sits outside of.
    #[test]
    fn a_bounded_exists_build_side_is_scoped_outside_the_correlation() {
        let plan = semi_join_with_build_side_fetch(Some(5));

        for (dialect_name, dialect) in federation_dialects() {
            let sql = unparse_with(dialect_name, dialect.as_ref(), &plan);

            // The last mention of the probe relation is the correlation; the first is
            // the outer query's own FROM. Matching the bare name keeps this
            // independent of how each dialect quotes it.
            let bound = first_offset_of(&sql, "LIMIT");
            assert!(
                bound < last_offset_of(&sql, "probe"),
                "{dialect_name}: the bound is applied after the correlation, so it selects among \
                 the rows already matched and the subquery searches the whole relation: {sql}"
            );

            // Two levels below the EXISTS, not one: the bound sitting directly in the
            // EXISTS body is the defect above, and that is still deeper than the
            // EXISTS itself.
            let exists = paren_depth_at(&sql, first_offset_of(&sql, "EXISTS"));
            assert!(
                paren_depth_at(&sql, bound) >= exists + 2,
                "{dialect_name}: the bound has to sit in a derived table of its own inside the \
                 EXISTS body, not directly in that body beside the correlation: {sql}"
            );
        }
    }

    /// The companion to [`a_bounded_exists_build_side_is_scoped_outside_the_correlation`]:
    /// the scoping is gated on the build side actually carrying a bound, so an
    /// unbounded one keeps the plain correlated form and its pushdown. Without this,
    /// a change that scoped every build side would satisfy the guard above while
    /// costing every unbounded semi join its federation.
    #[test]
    fn an_unbounded_exists_build_side_is_left_unscoped() {
        let plan = semi_join_with_build_side_fetch(None);

        for (dialect_name, dialect) in federation_dialects() {
            let sql = unparse_with(dialect_name, dialect.as_ref(), &plan);
            assert!(
                !sql.contains("LIMIT"),
                "{dialect_name}: an unbounded build side must not acquire a bound: {sql}"
            );

            // Carrying no bound is not the invariant — scoping every build side would
            // satisfy that too, since a scope with nothing to bound emits no LIMIT
            // either. What has to hold is that the build relation is still named
            // directly in the EXISTS body's own FROM.
            let exists = paren_depth_at(&sql, first_offset_of(&sql, "EXISTS"));
            assert_eq!(
                paren_depth_at(&sql, first_offset_of(&sql, "build")),
                exists + 1,
                "{dialect_name}: an unbounded build side has to stay in the EXISTS body's own FROM, \
                 not move behind a derived table that costs the join its pushdown: {sql}"
            );
        }
    }

    /// An **offset-only** build side, which is the same wrong-rows defect as the bounded
    /// one and is reached by a different field: `fetch` is `None`, so a scoping decision
    /// that keys on a row count alone leaves it beside the correlation. The skip then
    /// applies after the `WHERE`, discarding rows the correlation matched instead of
    /// choosing which rows it could see — so a semi or mark join reports no match on a
    /// row that has one, and an anti join returns a row it should have dropped.
    ///
    /// It is a separate guard rather than another arm of the bounded one because the
    /// fixture cannot produce it: `scan_with_filters_fetch` only carries `fetch`, so a
    /// skip has to come from a `Limit` node above the scan.
    #[test]
    fn an_offset_only_exists_build_side_is_scoped_outside_the_correlation() {
        let plan = semi_join_with_build_side_offset(3);

        for (dialect_name, dialect) in federation_dialects() {
            let sql = unparse_with(dialect_name, dialect.as_ref(), &plan);

            let bound = first_offset_of(&sql, "OFFSET");
            assert!(
                bound < last_offset_of(&sql, "probe"),
                "{dialect_name}: the skip is applied after the correlation, so it discards rows the \
                 correlation matched rather than choosing which rows it can see: {sql}"
            );

            let exists = paren_depth_at(&sql, first_offset_of(&sql, "EXISTS"));
            assert!(
                paren_depth_at(&sql, bound) >= exists + 2,
                "{dialect_name}: the skip has to sit in a derived table of its own inside the EXISTS \
                 body, not directly in that body beside the correlation: {sql}"
            );
        }
    }

    /// The **grouped** outer aggregate, which is the shape the optimizer builds for
    /// `a, count(DISTINCT b) GROUP BY a`. Fork PR #192 fixed this alongside the ungrouped
    /// form, and it needs its own guard because it has a failure the ungrouped one cannot
    /// have: once the inner aggregate becomes a derived table, the outer `GROUP BY` and
    /// projection have to be requalified to that derived alias. Emitting them against the
    /// base relation names a table that is out of scope outside the derived table, and the
    /// statement fails to bind at the remote engine — while a guard that only checks the
    /// inner grouping survived still passes.
    #[test]
    fn a_grouped_stacked_aggregate_binds_its_outer_clauses_through_the_derived_scope() {
        let plan = LogicalPlanBuilder::scan(
            "hits",
            table_source(vec![
                Field::new("user_id", DataType::Int32, false),
                Field::new("region", DataType::Utf8, false),
            ]),
            None,
        )
        .expect("scan hits")
        .aggregate(
            vec![col("hits.region"), col("hits.user_id")],
            Vec::<Expr>::new(),
        )
        .expect("inner aggregate")
        .aggregate(vec![col("hits.region")], vec![count(col("hits.user_id"))])
        .expect("outer aggregate")
        .build()
        .expect("build");

        for (dialect_name, dialect) in federation_dialects() {
            let sql = unparse_with(dialect_name, dialect.as_ref(), &plan);

            // Two groupings, in two scopes: the inner one belongs to the derived table
            // and the outer one to the enclosing SELECT, because one SELECT expresses
            // one grouping.
            let inner_grouping = first_offset_of(&sql, "GROUP BY");
            let outer_grouping = last_offset_of(&sql, "GROUP BY");
            assert!(
                inner_grouping < outer_grouping,
                "{dialect_name}: only one grouping survived, so this is no longer the stacked shape \
                 and either the distinct-ness or the outer grouping has been lost: {sql}"
            );
            assert!(
                paren_depth_at(&sql, inner_grouping) >= 1,
                "{dialect_name}: the inner grouping has to be a scope of its own: {sql}"
            );
            assert_eq!(
                paren_depth_at(&sql, outer_grouping),
                0,
                "{dialect_name}: the outer grouping belongs to the enclosing SELECT, not inside the \
                 derived table: {sql}"
            );

            // The requalification. `hits` is reachable only inside the derived table, so
            // naming it in either outer clause is a statement the remote engine refuses.
            assert!(
                !sql[outer_grouping..].contains("hits"),
                "{dialect_name}: the outer GROUP BY names the base relation, which is out of scope \
                 outside the derived table, so the statement cannot bind: {sql}"
            );
            let select_list = &sql[..first_offset_of(&sql, "FROM")];
            assert!(
                !select_list.contains("hits"),
                "{dialect_name}: the outer projection names the base relation rather than the derived \
                 alias, so the statement cannot bind: {sql}"
            );
            assert!(
                select_list.contains("count("),
                "{dialect_name}: the outer aggregate has to stay in the enclosing SELECT, over the \
                 grouped scope: {sql}"
            );
            // Not satisfied by an outer `GROUP BY 1`: it has to group by the column the
            // query grouped by, reached through the derived alias.
            assert!(
                sql[outer_grouping..].contains("region"),
                "{dialect_name}: the outer grouping no longer groups by the column the query asked \
                 for: {sql}"
            );
        }
    }

    /// A relation with two integer columns, for the derived-projection guards below.
    fn two_column_source() -> Arc<dyn TableSource> {
        table_source(vec![
            Field::new("a", DataType::Int32, false),
            Field::new("b", DataType::Int32, false),
        ])
    }

    /// A reference to a `Projection` output by the logical name the projection's
    /// schema reports, which is what an enclosing scope holds when the projection
    /// never named the output itself.
    fn output_named(name: &str) -> Expr {
        Expr::Column(Column::new_unqualified(name))
    }

    /// A volatile scalar function, which is the one output the flattened-`SELECT`
    /// repair deliberately declines to inline.
    fn volatile_udf(name: &str) -> Arc<ScalarUDF> {
        Arc::new(create_udf(
            name,
            vec![],
            DataType::Float64,
            Volatility::Volatile,
            Arc::new(|_args: &[ColumnarValue]| {
                Ok(ColumnarValue::Scalar(ScalarValue::Float64(Some(0.5))))
            }),
        ))
    }

    /// Every enclosing shape that reaches a derived table through the projection
    /// whose outputs it exposes, paired with the relation the enclosing scope names
    /// the derived table by where it has one.
    ///
    /// These are the nodes the naming walk carries an output name out through. A
    /// `Sort` on its own is not among them: a `Sort` between two `Projection`s is
    /// hoisted to the statement's own ORDER BY, so no derived table is built —
    /// `a_computed_sort_key_keeps_order_by_at_the_top_level` is the guard on that.
    /// Bounding it is what forces the scope, which is why the sorted arm carries a
    /// limit. Each arm is a distinct class the walk handles, so a pin that keeps one
    /// arm and drops another fails here rather than in a federated query.
    fn derived_scope_shapes(
        inner: &Expr,
        output_name: &str,
    ) -> Vec<(&'static str, LogicalPlan, Option<&'static str>)> {
        let scanned = || LogicalPlanBuilder::scan("t", two_column_source(), None).expect("scan t");
        let projected = || {
            scanned()
                .project(vec![inner.clone()])
                .expect("inner projection")
        };
        let read_out = |builder: LogicalPlanBuilder| {
            builder
                .project(vec![output_named(output_name)])
                .expect("outer projection")
                .build()
                .expect("build")
        };

        vec![
            (
                "filtered",
                read_out(
                    projected()
                        .filter(output_named(output_name).gt(lit(0)))
                        .expect("filter on the projection output"),
                ),
                None,
            ),
            (
                "limited",
                read_out(projected().limit(0, Some(5)).expect("limit")),
                None,
            ),
            (
                // The inner ORDER BY sorts by the output, so this arm fails unless the
                // sorted node is rebuilt around the *named* projection: an ORDER BY
                // naming the unnamed output binds no better than the outer reference.
                "sorted",
                read_out(
                    projected()
                        .sort(vec![output_named(output_name).sort(true, false)])
                        .expect("sort by the projection output")
                        .limit(0, Some(3))
                        .expect("limit"),
                ),
                None,
            ),
            (
                "distinct",
                read_out(projected().distinct().expect("distinct")),
                None,
            ),
            (
                // A `DISTINCT ON` emits its own SELECT list, so its outputs are the ones
                // the enclosing scope binds — naming only the projection beneath it
                // misses them.
                "distinct-on",
                read_out(
                    scanned()
                        .distinct_on(vec![col("t.a")], vec![inner.clone()], None)
                        .expect("distinct on"),
                ),
                None,
            ),
            (
                // With its own ORDER BY, which is the shape that cannot be rebuilt by
                // round-tripping the node's reported expressions — those do not carry a
                // `DISTINCT ON`'s sort expressions.
                "distinct-on-sorted",
                read_out(
                    scanned()
                        .distinct_on(
                            vec![col("t.a")],
                            vec![inner.clone()],
                            Some(vec![col("t.a").sort(true, false)]),
                        )
                        .expect("distinct on, sorted"),
                ),
                None,
            ),
            (
                // Reached through a relation alias, so the enclosing reference is
                // qualified. The scan here carries no projection, which is the half of
                // the alias class the #206 naming walk repairs. A scan projection
                // pushed down under the alias is named by a column list on the alias
                // itself (fork PR #221), which
                // `a_projected_scan_under_an_alias_names_the_output_its_scope_references`
                // guards.
                "aliased",
                projected()
                    .alias("x")
                    .expect("alias")
                    .project(vec![Expr::Column(Column::new(Some("x"), output_name))])
                    .expect("outer projection")
                    .build()
                    .expect("build"),
                Some("x"),
            ),
        ]
    }

    /// The identifier the enclosing scope references — the outer `SELECT` list's
    /// single output, spelled and quoted the way this dialect spells it.
    ///
    /// Read out of the statement rather than written into the guard because a dialect
    /// may rewrite the identifier: `BigQuery` renders `t.a + t.b` as `t_46a + t_46b`.
    /// What has to hold is that the derived table exposes *whatever* name the
    /// enclosing scope ended up using, so the guard has to ask the statement which
    /// name that is.
    fn outer_reference(sql: &str) -> &str {
        let Some(list) = sql.strip_prefix("SELECT ") else {
            panic!("expected a statement starting with a SELECT list: {sql}");
        };
        let Some(end) = list.find(" FROM ") else {
            panic!("expected a FROM clause after the SELECT list: {sql}");
        };
        &list[..end]
    }

    /// Everything the enclosing `SELECT` list draws from — the derived table and the
    /// alias it is attached to.
    ///
    /// Wider than the derived `SELECT` list: fork PR #221 names the *relation's*
    /// columns on the alias it attaches (`) AS s ("t.a + t.b")`), which lands after
    /// the derived table closes. Searching for a specific column is what makes the
    /// wider region safe — a bare `AS` would also match the relation aliases.
    fn from_clause(sql: &str) -> &str {
        let Some(start) = sql.find(" FROM ") else {
            panic!("expected a FROM clause after the SELECT list: {sql}");
        };
        &sql[start..]
    }

    /// The alias the unparser gave a derived table itself (`) AS derived_limit`,
    /// spiceai/datafusion#269), when that alias is what qualifies `reference`.
    ///
    /// A shape with no relation alias of its own can still reach the enclosing
    /// scope through a derived table the unparser named, and then the enclosing
    /// reference is qualified by that name. The derived table still has to name
    /// the column half, so the guard strips the qualifier the statement chose.
    fn derived_alias_qualifying<'a>(sql: &'a str, reference: &str) -> Option<&'a str> {
        from_clause(sql)
            .match_indices(") AS ")
            .find_map(|(at, marker)| {
                let rest = &from_clause(sql)[at + marker.len()..];
                let alias = if let Some(quote @ ('"' | '`')) = rest.chars().next() {
                    let close = rest[1..].find(quote)?;
                    &rest[1..=close]
                } else {
                    let end = rest
                        .find(|c: char| !(c.is_ascii_alphanumeric() || c == '_'))
                        .unwrap_or(rest.len());
                    &rest[..end]
                };
                let qualifies = !alias.is_empty()
                    && [
                        format!("{alias}."),
                        format!("\"{alias}\"."),
                        format!("`{alias}`."),
                    ]
                    .iter()
                    .any(|prefix| reference.starts_with(prefix.as_str()));
                qualifies.then_some(alias)
            })
    }

    /// The column half of a reference the enclosing scope qualifies by `relation`.
    ///
    /// Spelled as the three ways a dialect writes the relation name rather than by
    /// splitting on the last `.`, because the identifier itself contains dots — and,
    /// for a literal output, quote characters of its own.
    fn column_of<'a>(reference: &'a str, relation: Option<&str>) -> &'a str {
        let Some(relation) = relation else {
            return reference;
        };
        for prefix in [
            format!("{relation}."),
            format!("\"{relation}\"."),
            format!("`{relation}`."),
        ] {
            if let Some(column) = reference.strip_prefix(prefix.as_str()) {
                return column;
            }
        }
        panic!("expected `{reference}` to be qualified by `{relation}`");
    }

    /// Regression test for #12751, fixed upstream by fork PR #206: a `Projection`
    /// whose output it never named becomes a derived table when the enclosing
    /// `SELECT` list is already taken, and the enclosing scope refers to that output
    /// by its *logical* name. Nothing named the derived table's columns, so the name
    /// the outer scope used matched nothing the derived table exposed — the engine
    /// named the column itself (`?column?` on `PostgreSQL`) and the emitted statement
    /// carried a reference no engine can bind:
    ///
    /// ```sql
    /// SELECT "t.a + t.b" FROM (SELECT (t.a + t.b) FROM t) WHERE ("t.a + t.b" > 0)
    /// --     ^^^^^^^^^^^ names nothing the derived table exposes
    /// ```
    ///
    /// A federated pushdown emits exactly this to the remote engine, so the failure
    /// is the whole query, not a fallback: an unbindable identifier is a hard error
    /// from the remote engine rather than a plan the runtime can run locally instead.
    ///
    /// The matrix is every output kind that reaches a derived table unnamed — a
    /// computed expression, a literal, a literal whose logical name carries each
    /// dialect's own quote character, and a volatile call — across every enclosing
    /// shape the naming walk handles (`derived_scope_shapes`) — every shape it can
    /// repair. A projected scan under a relation alias is named by a column list
    /// on the alias (fork PR #221), which the test below this one guards.
    /// The volatile output is
    /// the one the flattened-`SELECT` repair (#12599) cannot help: inlining a
    /// volatile expression evaluates it a second time in a clause that can observe a
    /// different value than the `SELECT` list did, so that repair declines it and
    /// leaves the reference unbindable. Naming the output binds the reference *and*
    /// keeps the single evaluation.
    #[test]
    fn a_derived_projection_names_the_output_its_scope_references() {
        let volatile =
            Expr::ScalarFunction(ScalarFunction::new_udf(volatile_udf("random"), vec![]));
        for (output_kind, inner, output_name) in [
            ("computed", col("t.a") + col("t.b"), "t.a + t.b"),
            ("literal", lit(1), "Int32(1)"),
            // A logical name carrying both quote characters this crate's dialects use,
            // so the alias has to be escaped rather than merely emitted.
            ("quoted-literal", lit("a\"b`c"), "Utf8(\"a\"b`c\")"),
            ("volatile", volatile, "random()"),
        ] {
            for (scope_kind, plan, relation) in derived_scope_shapes(&inner, output_name) {
                for (dialect_name, dialect) in federation_dialects() {
                    let arm = format!("{dialect_name}/{output_kind}/{scope_kind}");
                    if refused_where_the_engine_flattens_the_scope(
                        dialect_name,
                        dialect.as_ref(),
                        output_kind == "volatile",
                        scope_kind,
                        &plan,
                    ) {
                        continue;
                    }
                    let sql = unparse_with(dialect_name, dialect.as_ref(), &plan);

                    // The shape the issue is about only exists once the projection is a
                    // derived table. Without this the guard would pass on a statement
                    // that flattened into one SELECT and never had the problem.
                    let derived_at = first_offset_of(&sql, "FROM (SELECT ");

                    let reference = outer_reference(&sql);
                    assert_eq!(
                        paren_depth_at(&sql, first_offset_of(&sql, reference)),
                        0,
                        "{arm}: the enclosing scope's reference is not in the enclosing scope, so \
                         this guard is not looking at the shape it is for: {sql}"
                    );

                    // The invariant: the derived table has to expose the name the
                    // enclosing scope uses. `AS <column>` cannot be satisfied by the
                    // derived table's own alias — that names the relation, not a column,
                    // and it is a different identifier (`derived_projection`, `x`).
                    let relation = match relation {
                        Some(relation) => Some(relation),
                        None => derived_alias_qualifying(&sql, reference),
                    };
                    let column = column_of(reference, relation);
                    let binding = format!("AS {column}");
                    let Some(binding_at) = sql.find(&binding) else {
                        panic!(
                            "{arm}: the derived table does not name its output {column}, which is \
                             the identifier the enclosing scope references, so the remote engine \
                             cannot bind the statement: {sql}"
                        );
                    };
                    assert!(
                        binding_at > derived_at && paren_depth_at(&sql, binding_at) >= 1,
                        "{arm}: {column} is named outside the derived table, so it still does not \
                         name one of the derived table's columns: {sql}"
                    );
                }
            }
        }
    }

    /// How often `sql` calls the random function, which `BigQuery` and `MySQL`
    /// name `rand()`.
    fn random_calls(sql: &str) -> usize {
        sql.matches("random()").count() + sql.matches("rand()").count()
    }

    /// The single-evaluation half of the volatile arm above, asserted separately
    /// because it is a different failure: inlining the producing expression at the
    /// point of use would also make the statement bind, while answering the query
    /// with rows the `SELECT` list never saw.
    ///
    /// Naming the output is only a correct repair while the output is still
    /// evaluated once, so this pins the property the naming fix has to preserve
    /// rather than one it introduces: what it refuses is a repair that binds the
    /// reference by inlining the expression instead of naming it.
    #[test]
    fn a_derived_volatile_output_is_evaluated_once() {
        let volatile =
            Expr::ScalarFunction(ScalarFunction::new_udf(volatile_udf("random"), vec![]));
        for (scope_kind, plan, _) in derived_scope_shapes(&volatile, "random()") {
            for (dialect_name, dialect) in federation_dialects() {
                if refused_where_the_engine_flattens_the_scope(
                    dialect_name,
                    dialect.as_ref(),
                    true,
                    scope_kind,
                    &plan,
                ) {
                    continue;
                }
                let sql = unparse_with(dialect_name, dialect.as_ref(), &plan);
                // The call renders as `random()` or `rand()`; a reference to its output renders as
                // a quoted identifier, so counting the unquoted call counts evaluations.
                let quoted =
                    sql.matches("\"random()\"").count() + sql.matches("`random()`").count();
                // Saturating so a dialect that renders the call some other way reports 0
                // evaluations against the SQL rather than overflowing the subtraction.
                let evaluations = random_calls(&sql).saturating_sub(quoted);
                assert_eq!(
                    evaluations, 1,
                    "{dialect_name}/{scope_kind}: the volatile call is evaluated {evaluations} \
                     times, so the predicate can observe a different value than the SELECT list \
                     did and the query answers with rows the SELECT list never saw: {sql}"
                );
            }
        }
    }

    /// The identifier a `DISTINCT ON` groups by, taken from the emitted
    /// `DISTINCT ON (<key>)` rather than from the plan, so a guard reads the key the
    /// remote engine will resolve rather than the one the plan meant.
    fn distinct_on_key(sql: &str) -> &str {
        let open = first_offset_of(sql, "DISTINCT ON (") + "DISTINCT ON (".len();
        let Some(close) = sql[open..].find(')') else {
            panic!("expected the DISTINCT ON key list to close in: {sql}");
        };
        &sql[open..open + close]
    }

    /// An identifier with whatever quoting a dialect wrapped it in removed, so two
    /// spellings of the same name compare equal.
    fn unquoted(identifier: &str) -> &str {
        identifier
            .trim()
            .trim_matches('"')
            .trim_matches('`')
            .trim_matches(['[', ']'])
    }

    /// Every `AS <identifier>` binding emitted at `depth`, as the bare identifiers
    /// they bind. Depth is what separates the `DISTINCT ON`'s own select list from
    /// the derived table beneath it, which legitimately binds the same name.
    fn as_bindings_at_depth(sql: &str, depth: usize) -> Vec<&str> {
        sql.match_indices(" AS ")
            .filter(|(at, _)| paren_depth_at(sql, *at) == depth)
            .map(|(at, keyword)| {
                let rest = &sql[at + keyword.len()..];
                let end = rest
                    .find([',', ')'])
                    .unwrap_or(rest.len())
                    .min(rest.find(" FROM ").unwrap_or(rest.len()));
                unquoted(&rest[..end])
            })
            .collect()
    }

    /// The plan shape that lets a `DISTINCT ON` output alias capture the key: an
    /// input column whose name is also the logical name of the computed output, so
    /// naming that output rebinds the key to it.
    ///
    /// The enclosing projection is what makes the `DISTINCT ON` a derived table
    /// whose outputs another scope binds, which is the only shape the naming pass
    /// runs on at all.
    fn distinct_on_over_key_named_output(
        key: Expr,
        input_alias: &str,
        select_expr: Expr,
        output_reference: &str,
        relation_alias: Option<&str>,
    ) -> LogicalPlan {
        let scanned = LogicalPlanBuilder::scan(
            "t",
            table_source(vec![
                Field::new("a", DataType::Int32, false),
                Field::new("b", DataType::Int32, false),
                Field::new("c", DataType::Int32, false),
            ]),
            None,
        )
        .expect("scan")
        .project(vec![
            col("t.a").alias("a"),
            col("t.b").alias("b"),
            col("t.c").alias(input_alias),
        ])
        .expect("projection naming an input column after the computed output");
        let scanned = match relation_alias {
            Some(alias) => scanned.alias(alias).expect("relation alias"),
            None => scanned,
        };
        scanned
            .distinct_on(
                vec![key.clone()],
                vec![select_expr],
                Some(vec![key.sort(true, false)]),
            )
            .expect("distinct on")
            .limit(0, Some(5))
            .expect("limit")
            .project(vec![Expr::Column(Column::new_unqualified(
                output_reference,
            ))])
            .expect("enclosing projection")
            .build()
            .expect("build")
    }

    /// Naming a `DISTINCT ON`'s computed output must not change which key it groups
    /// by. `PostgreSQL` resolves a bare name in `DISTINCT ON` and `ORDER BY` against
    /// the output list before the input columns, so aliasing the output to the name
    /// the key already spells rebinds the key from the input column to the output —
    /// the same rows grouped by a different key, in valid SQL with an unchanged
    /// reported schema, which is the worst shape this can take.
    ///
    /// Only a Spice patch to the `spiceai/datafusion` fork declines that alias (fork
    /// PR #209). Its three arms are the three ways the key reaches the remote engine
    /// as a bare name: spelled exactly, spelled in another case (quoting does not say
    /// how an engine compares identifiers — `DuckDB` folds even quoted ones), and
    /// carried by an `OuterReferenceColumn`, which unparses through the same path as
    /// a column and so cannot be told apart from one.
    ///
    /// Leaving the output unnamed keeps the enclosing scope's reference unbound,
    /// which is #13444 — the pre-existing bug, not a new wrong answer. This guard is
    /// for the wrong answer.
    #[test]
    fn a_distinct_on_output_is_not_named_over_its_own_key() {
        for (arm, key, input_alias) in [
            (
                "bare",
                Expr::Column(Column::new_unqualified("a + b")),
                "a + b",
            ),
            (
                "case-folded",
                Expr::Column(Column::new_unqualified("A + B")),
                "A + B",
            ),
            (
                "correlated",
                Expr::OuterReferenceColumn(
                    Arc::new(Field::new("a + b", DataType::Int32, false)),
                    Column::new_unqualified("a + b"),
                ),
                "a + b",
            ),
        ] {
            let plan = distinct_on_over_key_named_output(
                key,
                input_alias,
                col("a") + col("b"),
                "a + b",
                None,
            );
            for (dialect_name, dialect) in federation_dialects() {
                let sql = unparse_with(dialect_name, dialect.as_ref(), &plan);
                let key = unquoted(distinct_on_key(&sql)).to_lowercase();
                let depth = paren_depth_at(&sql, first_offset_of(&sql, "DISTINCT ON ("));

                let captured = as_bindings_at_depth(&sql, depth)
                    .into_iter()
                    .find(|binding| binding.to_lowercase() == key);
                assert!(
                    captured.is_none(),
                    "{dialect_name}/{arm}: the DISTINCT ON output is named {}, which is the identifier its own key spells, so the remote engine groups by the output instead of by the input column: {sql}",
                    captured.unwrap_or_default()
                );
            }
        }
    }

    /// The assumption that keeps the refusal above narrow, and the reason it is not
    /// simply "never name a `DISTINCT ON` output": only a *bare* key can be captured.
    /// A qualified key resolves to the relation in both clauses whatever the output
    /// list holds, so naming still applies there — and has to, or the enclosing
    /// scope's reference goes unbound for a shape that was never at risk.
    #[test]
    fn a_distinct_on_output_is_named_over_a_qualified_key() {
        let plan = distinct_on_over_key_named_output(
            Expr::Column(Column::new(Some(TableReference::bare("d")), "a + b")),
            "a + b",
            col("d.a") + col("d.b"),
            "d.a + d.b",
            Some("d"),
        );
        for (dialect_name, dialect) in federation_dialects() {
            let sql = unparse_with(dialect_name, dialect.as_ref(), &plan);
            let key = unquoted(distinct_on_key(&sql)).to_lowercase();
            let depth = paren_depth_at(&sql, first_offset_of(&sql, "DISTINCT ON ("));

            // The `DISTINCT ON` emits one select item, so any binding at its own depth
            // is that item's alias. Asserted by presence rather than by spelling: a
            // dialect may sanitise the identifier it derives from the logical name —
            // `BigQuery` renders `d.a + d.b` as `d_46a + d_46b` — and which name it
            // picks is not what this guard is about.
            let bindings = as_bindings_at_depth(&sql, depth);
            assert!(
                !bindings.is_empty(),
                "{dialect_name}: the output of a DISTINCT ON with a qualified key is unnamed, so the enclosing scope's reference does not bind: {sql}"
            );
            assert!(
                !bindings.iter().any(|b| b.to_lowercase() == key),
                "{dialect_name}: the qualified key and the output alias are the same identifier, so naming the output captured the key: {sql}"
            );
        }
    }

    /// The fragment every refusal of a volatile-output scope carries, on a dialect
    /// whose engine flattens the derived table (fork PR #227).
    const VOLATILE_SCOPE_REFUSAL: &str =
        "projection output that cannot be repeated is not supported for this dialect";

    /// Whether this arm is one fork PR #227 refuses on `dialect`, asserting the
    /// refusal when it is.
    ///
    /// An engine that flattens a derived table into the query selecting from it
    /// evaluates a volatile output again for a predicate reading it, so the scope
    /// that repairs the filtered shape everywhere else returns rows the predicate
    /// excluded there — `SQLite` measured (492 of 990 returned rows below the bound
    /// on 3.51; 476 of 974 through `spiced`), `MySQL` documented (bugs.mysql.com/106198).
    /// Such a dialect answers `false` to `derived_table_evaluates_volatile_outputs_once`
    /// and the unparser refuses the arm rather than emit it, which costs the pushdown
    /// and never a row. Asked of the dialect rather than of its name, so a dialect
    /// that opts out later is covered without editing this list.
    fn refused_where_the_engine_flattens_the_scope(
        dialect_name: &str,
        dialect: &dyn Dialect,
        volatile: bool,
        scope_kind: &str,
        plan: &LogicalPlan,
    ) -> bool {
        if dialect.derived_table_evaluates_volatile_outputs_once()
            || !volatile
            || scope_kind != "filtered"
        {
            return false;
        }
        assert_volatile_scope_refused(dialect_name, dialect, plan);
        true
    }

    /// Asserts `dialect` refuses `plan` with the volatile-scope refusal of fork PR
    /// #227 — [`assert_captured_correlation_refused`] for the dialect-taking unparse
    /// path, matched on the whole phrase so a refusal for another reason cannot
    /// pass for it.
    fn assert_volatile_scope_refused(context: &str, dialect: &dyn Dialect, plan: &LogicalPlan) {
        let err = Unparser::new(dialect)
            .plan_to_sql(plan)
            .err()
            .unwrap_or_else(|| {
                panic!(
                    "{context}: a volatile output read through a derived table the engine does \
                     not fix must be refused"
                )
            });
        assert!(
            err.to_string().contains(VOLATILE_SCOPE_REFUSAL),
            "{context}: refused for another reason: {err}"
        );
    }

    /// The volatile call every scope below reads.
    fn random_call() -> Expr {
        Expr::ScalarFunction(ScalarFunction::new_udf(volatile_udf("random"), vec![]))
    }

    /// `Projection(t.a, random() AS r)` over `t`, left as a builder so each shape
    /// below stacks its own clause on it.
    fn volatile_projection() -> LogicalPlanBuilder {
        LogicalPlanBuilder::scan("t", two_column_source(), None)
            .expect("scan t")
            .project(vec![col("t.a"), random_call().alias("r")])
            .expect("project")
    }

    /// [`volatile_projection`] with `r > 0.5` applied directly on it — the shape
    /// `SELECT * FROM (SELECT a, random() AS r FROM t) WHERE r > 0.5` plans to,
    /// since the optimizer cannot push a filter through a volatile projection.
    fn filter_on_volatile_projection() -> LogicalPlan {
        volatile_projection()
            .filter(col("r").gt(lit(0.5)))
            .expect("filter")
            .build()
            .expect("build")
    }

    /// Regression test for #12751 and #13445, fixed by fork PR #227: a `Filter`
    /// directly over a `Projection` is folded into one `SELECT`, whose `WHERE` binds
    /// against the relations read rather than against the `SELECT` list. A
    /// predicate reading a volatile output therefore has nowhere to bind in that
    /// `SELECT`: the alias is not visible from `WHERE` (`PostgreSQL` and `MySQL`
    /// reject `WHERE (r > 0.5)`), and inlining `random()` draws a second value —
    /// which is exactly how the engines that do accept the alias resolve it
    /// (measured on `SQLite`: 517 of 990 returned rows had `r` below the bound).
    ///
    /// The repair moves the projection into a derived table and applies the
    /// predicate from the `SELECT` above it, by name, so the expression is
    /// evaluated once. This guard pins the two halves of that: the `WHERE` sits
    /// outside the derived table, and the volatile call is rendered exactly once.
    #[test]
    fn a_filter_on_a_volatile_projection_output_is_applied_above_the_projection() {
        let plan = filter_on_volatile_projection();
        for (dialect_name, dialect) in federation_dialects() {
            if refused_where_the_engine_flattens_the_scope(
                dialect_name,
                dialect.as_ref(),
                true,
                "filtered",
                &plan,
            ) {
                continue;
            }
            let sql = unparse_with(dialect_name, dialect.as_ref(), &plan);

            let derived_at = first_offset_of(&sql, "FROM (SELECT ");
            let where_at = last_offset_of(&sql, "WHERE ");
            assert!(
                where_at > derived_at && paren_depth_at(&sql, where_at) == 0,
                "{dialect_name}: the predicate has to be applied from the SELECT that reads the \
                 derived table, not inside it beside the SELECT list it cannot see: {sql}"
            );
            // The output is named `r`, so every such call in the SQL is an evaluation.
            let evaluations = random_calls(&sql);
            assert_eq!(
                evaluations, 1,
                "{dialect_name}: the volatile call is evaluated {evaluations} times, so the \
                 predicate can observe a value the SELECT list never showed: {sql}"
            );
        }
    }

    /// The other half of the same fold, fixed by the same fork PR: a predicate
    /// reading an *aliased* output the projection can repeat — `t.a + t.b AS s`,
    /// filtered as `s > 1` — used to be emitted as `WHERE (s > 1)`, which
    /// `PostgreSQL` rejects (`column "s" does not exist`). The expression is now
    /// inlined the way an unnamed output's always was, so the `WHERE` reads the
    /// relation's own columns.
    #[test]
    fn a_filter_on_an_aliased_projection_output_is_inlined() {
        let plan = LogicalPlanBuilder::scan("t", two_column_source(), None)
            .expect("scan t")
            .project(vec![(col("t.a") + col("t.b")).alias("s")])
            .expect("project")
            .filter(col("s").gt(lit(1)))
            .expect("filter")
            .build()
            .expect("build");
        for (dialect_name, dialect) in federation_dialects() {
            let sql = unparse_with(dialect_name, dialect.as_ref(), &plan);
            let where_clause = &sql[last_offset_of(&sql, "WHERE ")..];
            assert!(
                where_clause.contains(") > 1"),
                "{dialect_name}: the WHERE has to compare the inlined expression, not the \
                 SELECT-list alias no engine lets it see: {sql}"
            );
            for alias_reference in ["s > 1", "\"s\" > 1", "`s` > 1"] {
                assert!(
                    !where_clause.contains(alias_reference),
                    "{dialect_name}: the WHERE still reads the alias `s`, which binds to \
                     nothing there: {sql}"
                );
            }
        }
    }

    /// The `SQLite` side of the same fork PR, spelled out for every route to the
    /// scope: the filter that would build it, a filter already above a derived
    /// projection, and the alias pushdown that would otherwise decline into one.
    /// Each is refused rather than emitted, because `SQLite` flattens the derived
    /// table and evaluates the volatile call again.
    #[test]
    fn sqlite_refuses_every_route_to_a_volatile_output_scope() {
        let scoped_here = filter_on_volatile_projection();
        let already_derived = LogicalPlanBuilder::from(scoped_here.clone())
            .project(vec![col("t.a")])
            .expect("outer projection")
            .build()
            .expect("build");
        let aliased = LogicalPlanBuilder::from(scoped_here.clone())
            .alias("sq")
            .expect("alias")
            .build()
            .expect("build");
        // The shape Spice's federation path presents for
        // `SELECT * FROM (SELECT a, random() AS r FROM t) sq WHERE sq.r > 0.5`:
        // the filter above the alias, under the outer projection the path keeps.
        // Measured through `spiced` on the previous pin: 481 of 1009 rows returned
        // had `r <= 0.5` on `SQLite`.
        let above_the_alias = volatile_projection()
            .alias("sq")
            .expect("alias")
            .filter(col("sq.r").gt(lit(0.5)))
            .expect("filter")
            .project(vec![col("sq.a"), col("sq.r")])
            .expect("outer projection")
            .build()
            .expect("build");
        for (route, plan) in [
            ("the filter that would build the scope", scoped_here),
            (
                "a filter already above a derived projection",
                already_derived,
            ),
            ("the alias pushdown", aliased),
            (
                "a filter above the alias under a taken SELECT list",
                above_the_alias,
            ),
        ] {
            assert_volatile_scope_refused(&format!("sqlite, {route}"), &SqliteDialect {}, &plan);
        }
    }

    /// Asserts the `ORDER BY` is the enclosing query's, after the derived table that
    /// `derived` opens, where the derived table's output names bind.
    fn assert_order_by_reads_the_derived_table(arm: &str, sql: &str, derived: &str) {
        let derived_at = first_offset_of(sql, derived);
        let order_at = last_offset_of(sql, "ORDER BY ");
        assert!(
            order_at > derived_at && paren_depth_at(sql, order_at) == 0,
            "{arm}: the ORDER BY has to read the outputs from the SELECT above the derived \
             table, where their names bind: {sql}"
        );
    }

    /// [`volatile_projection`] sorted by `r + 1.0`, directly or through a `DISTINCT`.
    /// A key that is not the bare output name is what the unparser has to resolve
    /// against the `SELECT` list; each shape is one way it resolved it wrongly.
    fn volatile_sort_key_shapes() -> Vec<(&'static str, LogicalPlan)> {
        let key = || vec![(col("r") + lit(1.0)).sort(true, true)];
        let sorted = volatile_projection()
            .sort_with_limit(key(), Some(10))
            .expect("sort")
            .build()
            .expect("build");
        let distinct = volatile_projection()
            .distinct()
            .expect("distinct")
            .sort_with_limit(key(), Some(10))
            .expect("sort")
            .build()
            .expect("build");
        vec![("projection", sorted), ("distinct", distinct)]
    }

    /// Regression test for #14109, fixed by fork PR #247 for a sort directly over
    /// the projection and by fork PR #281 for one over a `DISTINCT`.
    /// `SELECT a, random() AS r FROM t ORDER BY r + 1.0 LIMIT 10` was pushed down
    /// as `ORDER BY (random() + 1.0)`, a second draw, so the rows came back ordered
    /// by a value the `SELECT` list never showed; through `SELECT DISTINCT` the key was not
    /// resolved at all, and `ORDER BY ("r" + 1.0)` made `PostgreSQL` refuse the
    /// whole query (`column "r" does not exist`).
    ///
    /// The repair reads the output by name from a `SELECT` above the one computing
    /// it, so the volatile call is evaluated once and the `ORDER BY` sits outside
    /// the derived table. A dialect whose engine flattens that table evaluates the
    /// call again for the key, so the scope is refused there instead.
    #[test]
    fn a_sort_key_reading_a_volatile_output_orders_by_the_value_the_select_list_shows() {
        for (shape, plan) in volatile_sort_key_shapes() {
            for (dialect_name, dialect) in federation_dialects() {
                let arm = format!("{dialect_name}/{shape}");
                if !dialect.derived_table_evaluates_volatile_outputs_once() {
                    assert_volatile_scope_refused(&arm, dialect.as_ref(), &plan);
                    continue;
                }
                let sql = unparse_with(dialect_name, dialect.as_ref(), &plan);
                // The output is named `r`, so every such call in the SQL is an evaluation.
                let evaluations = random_calls(&sql);
                assert_eq!(
                    evaluations, 1,
                    "{arm}: the volatile call is evaluated {evaluations} times, so the rows are \
                     ordered by a value the SELECT list never showed: {sql}"
                );
                assert_order_by_reads_the_derived_table(&arm, &sql, "FROM (SELECT ");
            }
        }
    }

    /// `PostgreSQL` keeps the first 63 bytes of an identifier and drops the rest
    /// without an error, so two outputs of a derived table whose names agree in
    /// those bytes become one column, and the `SELECT` that reads the table by
    /// name fails with `column reference "ooo…o" is ambiguous`. For `PostgreSQL`
    /// the unparser refuses both derived tables it reads by name, the scope a sort
    /// key over a volatile output builds and a projected `EXISTS` input, rather
    /// than send that SQL. Names that still differ once shortened are built as
    /// before, and so is every name for a dialect that compares names whole
    /// (spiceai/datafusion#282).
    #[test]
    fn outputs_postgresql_shortens_to_one_name_are_refused_in_a_derived_table() {
        fn sort_scope(one: &str, two: &str) -> LogicalPlan {
            LogicalPlanBuilder::scan("t", two_column_source(), None)
                .expect("scan t")
                .project(vec![
                    col("t.a").alias(one),
                    (col("t.a") + lit(1)).alias(two),
                    random_call().alias("r"),
                ])
                .expect("project")
                .sort(vec![(col("r") + lit(1.0)).sort(true, true)])
                .expect("sort")
                .build()
                .expect("build")
        }
        fn filter_scope(one: &str, two: &str) -> LogicalPlan {
            LogicalPlanBuilder::scan("t", two_column_source(), None)
                .expect("scan t")
                .project(vec![
                    col("t.a").alias(one),
                    (col("t.a") + lit(1)).alias(two),
                    random_call().alias("r"),
                ])
                .expect("project")
                .filter(col("r").gt(lit(0.5)))
                .expect("filter")
                .build()
                .expect("build")
        }
        // A projection that reads no output is a `SELECT` above the aggregate.
        fn aggregate_scope(one: &str, two: &str) -> LogicalPlan {
            LogicalPlanBuilder::scan("t", two_column_source(), None)
                .expect("scan t")
                .aggregate(
                    vec![col("t.a").alias(one)],
                    vec![count(col("t.a")).alias(two)],
                )
                .expect("aggregate")
                .project(vec![lit(1)])
                .expect("project")
                .build()
                .expect("build")
        }
        fn exists_input(one: &str, two: &str) -> LogicalPlan {
            let probe = LogicalPlanBuilder::scan("p", two_column_source(), Some(vec![0]))
                .expect("scan p")
                .build()
                .expect("build the probe");
            let build = LogicalPlanBuilder::scan("person", two_column_source(), Some(vec![0]))
                .expect("scan person")
                .project(vec![
                    col("person.a").alias(one),
                    (col("person.a") + lit(1)).alias(two),
                ])
                .expect("project")
                .alias("b")
                .expect("alias")
                .build()
                .expect("build the build side");
            LogicalPlanBuilder::from(probe)
                .join(
                    build,
                    JoinType::LeftSemi,
                    (
                        vec![Column::new(Some("p"), "a")],
                        vec![Column::new(Some("b"), one)],
                    ),
                    None,
                )
                .expect("semi join")
                .build()
                .expect("build")
        }

        // Past 63 ASCII bytes, and past a two-byte character that straddles byte
        // 63, which `PostgreSQL` drops whole, keeping 62.
        let ascii = "o".repeat(63);
        let straddling = "o".repeat(62);
        for (one, two) in [
            (format!("{ascii}_one"), format!("{ascii}_two")),
            (format!("{straddling}é_one"), format!("{straddling}è_two")),
        ] {
            for (shape, plan, refusal) in [
                (
                    "sort scope",
                    sort_scope(&one, &two),
                    format!(
                        "This feature is not implemented: Unparsing a sort key reading a \
                         projection output that cannot be repeated is not supported when two \
                         outputs the derived table exposes, {one} and {two}, become one name \
                         once the dialect shortens each to at most 63 bytes"
                    ),
                ),
                (
                    "filter scope",
                    filter_scope(&one, &two),
                    format!(
                        "This feature is not implemented: Unparsing a filter on a \
                         projection output that cannot be repeated is not supported when two outputs the derived table \
                         exposes, {one} and {two}, become one name once the dialect shortens \
                         each to at most 63 bytes"
                    ),
                ),
                (
                    "aggregate scope",
                    aggregate_scope(&one, &two),
                    format!(
                        "This feature is not implemented: Cannot scope aggregate \
                         projection when two outputs the derived table \
                         exposes, {one} and {two}, become one name once the dialect shortens \
                         each to at most 63 bytes"
                    ),
                ),
                (
                    "projected EXISTS input",
                    exists_input(&one, &two),
                    "This feature is not implemented: A projected EXISTS input requires unique \
                     output names"
                        .to_string(),
                ),
            ] {
                match Unparser::new(&PostgreSqlDialect {}).plan_to_sql(&plan) {
                    Ok(sql) => panic!(
                        "{shape}: PostgreSQL reads {one} and {two} as one name, so the derived \
                         table has to be refused rather than sent: {sql}"
                    ),
                    Err(error) => assert_eq!(
                        error.strip_backtrace(),
                        refusal,
                        "{shape}: refused for another reason"
                    ),
                }
                let sql = unparse_with("default", &DefaultDialect {}, &plan);
                assert!(
                    sql.contains(one.as_str()) && sql.contains(two.as_str()),
                    "{shape}: a dialect that compares names whole keeps both outputs: {sql}"
                );
            }
        }

        // Long names that differ within the first 63 bytes stay distinct once
        // `PostgreSQL` shortens them, so it is the shared prefix that is refused.
        let (one, two) = (format!("one_{ascii}"), format!("two_{ascii}"));
        for (shape, plan) in [
            ("sort scope", sort_scope(&one, &two)),
            ("filter scope", filter_scope(&one, &two)),
            ("aggregate scope", aggregate_scope(&one, &two)),
            ("projected EXISTS input", exists_input(&one, &two)),
        ] {
            let sql = unparse_with("postgres", &PostgreSqlDialect {}, &plan);
            assert!(
                sql.contains(one.as_str()) && sql.contains(two.as_str()),
                "{shape}: names PostgreSQL keeps apart are emitted: {sql}"
            );
        }
    }

    /// The same unresolved key over a `DISTINCT` whose outputs can be repeated.
    /// The `ORDER BY` of a `SELECT DISTINCT` may name only what its list shows, so
    /// inlining the output does not help there: `PostgreSQL` refuses
    /// `ORDER BY ((a + 1) + 1)` ("for SELECT DISTINCT, ORDER BY expressions must
    /// appear in select list"), and `ORDER BY ("b" + 1)` binds `b` to nothing. Every
    /// dialect reads the key from a `SELECT` above the `DISTINCT` one instead,
    /// including when a filter above the sort is lowered between it and the
    /// `DISTINCT` (spiceai/datafusion#281).
    #[test]
    fn a_computed_sort_key_over_distinct_is_ordered_above_it() {
        let sorted = || {
            LogicalPlanBuilder::scan("t", two_column_source(), None)
                .expect("scan t")
                .project(vec![col("t.a"), (col("t.a") + lit(1)).alias("b")])
                .expect("project")
                .distinct()
                .expect("distinct")
        };
        let key = || vec![(col("b") + lit(1)).sort(true, true)];
        let bounded = sorted()
            .sort_with_limit(key(), Some(3))
            .expect("sort")
            .build()
            .expect("build");
        let filtered = sorted()
            .sort(key())
            .expect("sort")
            .filter(col("b").gt(lit(0)).and(col("t.a").gt(lit(0))))
            .expect("filter")
            .build()
            .expect("build");
        for (shape, plan) in [("bounded", bounded), ("filtered", filtered)] {
            for (dialect_name, dialect) in federation_dialects() {
                let arm = format!("{dialect_name}/{shape}");
                let sql = unparse_with(dialect_name, dialect.as_ref(), &plan);
                assert_order_by_reads_the_derived_table(&arm, &sql, "FROM (SELECT DISTINCT ");
                let order_at = last_offset_of(&sql, "ORDER BY ");
                if shape == "filtered" {
                    // The filter is emitted above the derived table, which hides `t`.
                    let predicate = &sql[last_offset_of(&sql, "WHERE ")..order_at];
                    assert!(
                        !["t.a", "\"t\".", "`t`."]
                            .iter()
                            .any(|qualified| predicate.contains(qualified)),
                        "{arm}: the filter names `t`, which the derived table hides: {sql}"
                    );
                }
                let order_by = &sql[order_at..];
                assert!(
                    [
                        "ORDER BY (b + 1)",
                        "ORDER BY (\"b\" + 1)",
                        "ORDER BY (`b` + 1)"
                    ]
                    .iter()
                    .any(|key| order_by.starts_with(key)),
                    "{arm}: the key has to read the output `b` by name, not inline the \
                     expression it computes: {sql}"
                );
            }
        }
    }

    /// An unaliased aggregate output under the `DISTINCT` is a column the unparser
    /// renders as the call itself, so the derived table has to name it, or the
    /// `SELECT` above reads `sum(t.b)` from a table that exposes `sum` (spiceai/datafusion#281).
    #[test]
    fn a_scoped_distinct_names_its_aggregate_output() {
        use datafusion::functions_aggregate::expr_fn::sum;
        let plan = LogicalPlanBuilder::scan("t", two_column_source(), None)
            .expect("scan t")
            .aggregate(vec![col("t.a")], vec![sum(col("t.b"))])
            .expect("aggregate")
            .project(vec![col("t.a"), col("sum(t.b)")])
            .expect("project")
            .distinct()
            .expect("distinct")
            .sort_with_limit(vec![(col("t.a") + lit(1)).sort(true, true)], Some(3))
            .expect("sort")
            .build()
            .expect("build");
        for (dialect_name, dialect) in federation_dialects() {
            let sql = unparse_with(dialect_name, dialect.as_ref(), &plan);
            assert_order_by_reads_the_derived_table(dialect_name, &sql, "FROM (SELECT DISTINCT ");
            // The outer list reads the aggregate by the identifier the dialect
            // spells for it; the derived table has to bind exactly that one.
            let outer_list =
                &sql["SELECT ".len()..first_offset_of(&sql, " FROM (SELECT DISTINCT ")];
            let Some((_, reference)) = outer_list.split_once(", ") else {
                panic!("{dialect_name}: expected two outputs in the outer list: {sql}");
            };
            assert!(
                sql.contains(&format!("AS {reference} FROM ")),
                "{dialect_name}: the derived table leaves the aggregate output for the engine \
                 to name, so the SELECT above reads {reference}, which it does not expose: {sql}"
            );
        }
    }

    /// The sort over a scoped `DISTINCT` inside an unbounded `EXISTS` body orders
    /// nothing the `EXISTS` can observe, so it is left out, as a sort directly over
    /// the projection is (spiceai/datafusion#281). Under the `SELECT 1` the body
    /// takes, the sort is derived apart from the body and loses that context, and a
    /// dialect that cannot take the scope refused the whole statement.
    #[test]
    fn a_sort_over_a_scoped_distinct_is_left_out_of_an_unbounded_exists_body() {
        let body = LogicalPlanBuilder::scan("u", two_column_source(), None)
            .expect("scan u")
            .project(vec![col("u.a"), random_call().alias("r")])
            .expect("project")
            .distinct()
            .expect("distinct")
            .sort(vec![(col("r") + lit(1.0)).sort(true, true)])
            .expect("sort")
            .project(vec![lit(1)])
            .expect("exists projection")
            .build()
            .expect("build body");
        let plan = LogicalPlanBuilder::scan("t", two_column_source(), Some(vec![0]))
            .expect("scan t")
            .filter(exists(Arc::new(body)))
            .expect("filter")
            .build()
            .expect("build");
        for (dialect_name, dialect) in federation_dialects() {
            let sql = unparse_with(dialect_name, dialect.as_ref(), &plan);
            assert!(
                sql.contains("WHERE EXISTS (SELECT 1 FROM (SELECT DISTINCT "),
                "{dialect_name}: expected the body to read the DISTINCT as a derived table: {sql}"
            );
            assert!(
                !sql.contains("ORDER BY"),
                "{dialect_name}: the EXISTS body keeps a sort whose order nothing observes: {sql}"
            );
            assert_eq!(
                random_calls(&sql),
                1,
                "{dialect_name}: the volatile output has to be computed once: {sql}"
            );
        }
    }

    /// Regression test for the remaining half of #12751, fixed by fork PR #221
    /// (refs #13140): a scan projection pushed down under a relation alias is
    /// requalified onto the alias before the derived table is built, so the
    /// derived `SELECT` list cannot report the name the enclosing scope holds.
    /// The repair names the relation's columns on the alias it attaches:
    ///
    /// ```sql
    /// SELECT s."t.a + t.b" FROM (SELECT (s.a + s.b) FROM t AS s) AS s ("t.a + t.b")
    /// ```
    ///
    /// Asked of the whole `FROM` clause rather than of the derived `SELECT`
    /// list, because that is where the column list lands — after the derived
    /// table closes. A dialect that inlines instead (`BigQuery`) still has to
    /// expose the same identifier somewhere in that clause, or the outer
    /// reference cannot bind.
    #[test]
    fn a_projected_scan_under_an_alias_names_the_output_its_scope_references() {
        let plan = LogicalPlanBuilder::scan("t", two_column_source(), Some(vec![0, 1]))
            .expect("scan t with a pushed-down projection")
            .project(vec![col("t.a") + col("t.b")])
            .expect("inner projection")
            .alias("s")
            .expect("alias")
            .project(vec![Expr::Column(Column::new(Some("s"), "t.a + t.b"))])
            .expect("outer projection")
            .build()
            .expect("build");
        for (dialect_name, dialect) in federation_dialects() {
            let sql = unparse_with(dialect_name, dialect.as_ref(), &plan);
            assert!(
                sql.contains("FROM (SELECT "),
                "{dialect_name}: the projection flattened into one SELECT, so this guard is \
                 not looking at the derived-table shape it is for: {sql}"
            );

            // `column_of` panics unless the enclosing reference is qualified by `s`,
            // which is what makes the requalification the subject of this guard.
            let column = column_of(outer_reference(&sql), Some("s"));
            assert!(
                from_clause(&sql).contains(column),
                "{dialect_name}: the alias does not expose {column}, which is the identifier \
                 the enclosing scope references, so the remote engine cannot bind the \
                 statement: {sql}"
            );
        }
    }

    /// The identifier an `AS` at `at` introduces, read back out of the rendered SQL.
    ///
    /// Reading the name rather than matching one is what makes the guard below
    /// dialect-independent: `BigQuery` escapes a `.` in an output name to its
    /// character code, so the derived table it builds names the same output
    /// `t_46a + t_46b`. Asserting the logical spelling would fail on a dialect that
    /// did the right thing.
    fn alias_introduced_at(sql: &str, at: usize) -> Option<&str> {
        let rest = sql.get(at + " AS ".len()..)?;
        let close = match rest.chars().next()? {
            '"' => '"',
            '`' => '`',
            '[' => ']',
            _ => {
                let end = rest
                    .find(|c: char| !c.is_alphanumeric() && c != '_')
                    .unwrap_or(rest.len());
                return (end > 0).then(|| &rest[..end]);
            }
        };
        let end = rest[1..].find(close)? + 1;
        Some(&rest[1..end])
    }

    /// Regression test for the derived-output naming carried by fork PR #206: a
    /// projection that becomes a derived table has to name the outputs it does not
    /// name itself, because the enclosing scope refers to them by their logical name.
    ///
    /// Left unnamed, the engine names the column instead — `?column?` on
    /// `PostgreSQL` — while the statement around it still says `"t.a + t.b"`. The
    /// remote engine cannot bind that, so the pushdown fails outright
    /// ([#12751](https://github.com/spiceai/spiceai/issues/12751)).
    ///
    /// Both shapes that put a projection in a scope of its own are covered: a filter
    /// above it, and a row limit above it. Each carries the reference from the
    /// enclosing scope, which is what makes the missing name observable.
    #[test]
    fn a_derived_tables_unnamed_outputs_are_named() {
        let computed = "t.a + t.b";
        let shapes: Vec<(&str, LogicalPlan)> = vec![
            (
                "filter-above",
                derived_computed_projection()
                    .filter(col(computed).gt(lit(1)))
                    .expect("filter above the projection")
                    .project(vec![col(computed)])
                    .expect("outer projection")
                    .build()
                    .expect("build"),
            ),
            (
                "limit-above",
                derived_computed_projection()
                    .limit(0, Some(5))
                    .expect("limit above the projection")
                    .project(vec![col(computed)])
                    .expect("outer projection")
                    .build()
                    .expect("build"),
            ),
        ];

        for (shape, plan) in shapes {
            for (dialect_name, dialect) in federation_dialects() {
                let sql = unparse_with(dialect_name, dialect.as_ref(), &plan);
                let alias = sql
                    .match_indices(" AS ")
                    .find(|(at, _)| paren_depth_at(&sql, *at) >= 1)
                    .and_then(|(at, _)| alias_introduced_at(&sql, at));
                let Some(alias) = alias else {
                    panic!(
                        "{dialect_name}/{shape}: the derived table does not name its computed \
                         output, so the enclosing reference to it binds to a name the engine \
                         invented instead: {sql}"
                    );
                };
                assert!(
                    sql.match_indices(alias)
                        .any(|(at, _)| paren_depth_at(&sql, at) == 0),
                    "{dialect_name}/{shape}: the enclosing scope refers to something other than \
                     the name `{alias}` the derived table gives its output, so the statement \
                     cannot bind: {sql}"
                );
            }
        }
    }

    /// A projection of `a + b` over `t`, which `DataFusion` names `t.a + t.b` and SQL
    /// names nothing. The caller stacks whatever puts it in a scope of its own.
    fn derived_computed_projection() -> LogicalPlanBuilder {
        LogicalPlanBuilder::scan(
            "t",
            table_source(vec![
                Field::new("a", DataType::Int32, false),
                Field::new("b", DataType::Int32, false),
            ]),
            None,
        )
        .expect("scan t")
        .project(vec![col("t.a") + col("t.b")])
        .expect("computed projection")
    }

    /// Regression test for the empty-projection fallback: a `Projection` with no
    /// output expressions must not unparse to an empty `SELECT` list.
    ///
    /// The shape arises on its own — `count(*)` planned over a view or subquery whose
    /// columns are all pruned leaves `Projection: <empty>` over the scan. Rendered
    /// literally that is `SELECT FROM t`, which `DuckDB` and others reject outright
    /// with a parser error, so the federated query fails rather than returning
    /// anything. The fork emits `SELECT 1` for dialects that refuse an empty list.
    ///
    /// This is deliberately not swept over every dialect. The fallback is keyed on
    /// `Dialect::supports_empty_select_list`, and a dialect that declares it accepts
    /// an empty list is entitled to keep one — `PostgreSqlDialect` does, and renders
    /// `SELECT FROM "t"`. The two below are the ones that refuse it, so they are the
    /// ones the fallback has to reach.
    #[test]
    fn an_empty_projection_does_not_unparse_to_an_empty_select_list() {
        let plan = LogicalPlanBuilder::scan(
            "t",
            table_source(vec![Field::new("a", DataType::Int32, false)]),
            None,
        )
        .expect("scan t")
        .project(Vec::<Expr>::new())
        .expect("empty projection")
        .build()
        .expect("build");

        let refuse_an_empty_list: Vec<(&str, Arc<dyn Dialect>)> = vec![
            ("default", Arc::new(DefaultDialect {})),
            ("duckdb", Arc::new(DuckDBDialect::new())),
        ];
        for (dialect_name, dialect) in refuse_an_empty_list {
            let sql = unparse_with(dialect_name, dialect.as_ref(), &plan);
            let select_list = &sql[..first_offset_of(&sql, "FROM")];
            assert_ne!(
                select_list.trim(),
                "SELECT",
                "{dialect_name}: an empty select list is not a statement this engine will parse: {sql}"
            );
        }
    }

    /// A projection casting `ts` to a timestamp carrying `tz`, which is the shape
    /// that reaches the dialect's `AT TIME ZONE` rendering.
    fn timestamp_cast_to_zone(tz: &str) -> LogicalPlan {
        LogicalPlanBuilder::scan(
            "t",
            table_source(vec![Field::new(
                "ts",
                DataType::Timestamp(TimeUnit::Nanosecond, None),
                true,
            )]),
            None,
        )
        .expect("scan t")
        .project(vec![cast(
            col("t.ts"),
            DataType::Timestamp(TimeUnit::Nanosecond, Some(tz.into())),
        )])
        .expect("timestamp cast")
        .build()
        .expect("build")
    }

    /// Regression test for the two `AT TIME ZONE` fixes the fork carries: #160 makes
    /// the unparser emit the timezone at all, and #195 keeps `DuckDB` from receiving a
    /// fixed *zero* offset it cannot resolve.
    ///
    /// Before #160 the timezone was dropped from the SQL entirely, so the remote
    /// engine evaluated the expression in its own session timezone and returned a
    /// different instant — silently, for every federated query touching a
    /// `timestamptz`. #195 is the other direction: Arrow carries a fixed UTC offset
    /// rather than an IANA name (Iceberg maps every `timestamptz` column to
    /// `+00:00`), `DuckDB` resolves `AT TIME ZONE` through an ICU zone-name lookup,
    /// and the result was a permanent `Unknown TimeZone '+00:00'`
    /// ([#12528](https://github.com/spiceai/spiceai/issues/12528)).
    ///
    /// A *non-zero* offset is deliberately still emitted verbatim, and still rejected
    /// by `DuckDB`: there is no safe total mapping from an offset to a zone name, and
    /// a clear error beats a possibly-wrong instant. The named-zone arm holds
    /// `DuckDB` to the faithful rendering so a later fix cannot suppress the zone
    /// wholesale.
    ///
    /// The sweep covers the dialects whose timestamp type carries a zone at all.
    /// `MySqlDialect` renders the cast as `DATETIME`, which has no zone to carry, so
    /// dropping it there is the dialect being right rather than the patch being lost.
    #[test]
    fn a_timezone_survives_unparsing_except_where_the_engine_cannot_resolve_it() {
        let named = "America/New_York";
        let zone_aware: Vec<(&str, Arc<dyn Dialect>)> = vec![
            ("default", Arc::new(DefaultDialect {})),
            ("postgres", Arc::new(PostgreSqlDialect {})),
        ];
        for (dialect_name, dialect) in zone_aware {
            let sql = unparse_with(
                dialect_name,
                dialect.as_ref(),
                &timestamp_cast_to_zone(named),
            );
            assert!(
                sql.contains(named),
                "{dialect_name}: the timezone was dropped, so the remote engine evaluates this in \
                 its own session timezone and returns a different instant: {sql}"
            );
        }

        let duckdb = DuckDBDialect::new();
        let utc_offset = unparse_with("duckdb", &duckdb, &timestamp_cast_to_zone("+00:00"));
        assert!(
            !utc_offset.contains("AT TIME ZONE"),
            "duckdb: a fixed zero offset reaches DuckDB's ICU zone-name lookup, which knows only \
             named zones, and fails permanently with `Unknown TimeZone '+00:00'`: {utc_offset}"
        );
        let named_zone = unparse_with("duckdb", &duckdb, &timestamp_cast_to_zone(named));
        assert!(
            named_zone.contains("AT TIME ZONE") && named_zone.contains(named),
            "duckdb: a named zone is resolvable and has to keep the faithful rendering, or the \
             instant changes: {named_zone}"
        );
    }

    /// Regression test for the `BigQuery` type spelling carried by fork PR #147:
    /// `BigQuery` names the 64-bit float type `FLOAT64` and rejects `DOUBLE`.
    ///
    /// A cast is the common way this reaches the wire — a federated predicate
    /// comparing a column to a float literal unparses through it — and the failure is
    /// the whole query, not a wrong row.
    #[test]
    fn bigquery_names_the_float_type_the_way_bigquery_does() {
        let plan = LogicalPlanBuilder::scan(
            "t",
            table_source(vec![Field::new("n", DataType::Int64, false)]),
            None,
        )
        .expect("scan t")
        .project(vec![cast(col("t.n"), DataType::Float64)])
        .expect("float cast")
        .build()
        .expect("build");

        let sql = unparse_with("bigquery", &BigQueryDialect::new(), &plan);
        assert!(
            sql.contains("FLOAT64"),
            "bigquery: BigQuery has no `DOUBLE` type, so this statement is rejected: {sql}"
        );
        assert!(
            !sql.contains("DOUBLE"),
            "bigquery: BigQuery has no `DOUBLE` type, so this statement is rejected: {sql}"
        );
    }

    /// A scan of `t` carrying one nanosecond timestamp column, which the `BigQuery`
    /// guards below filter or project over. `tz` is the column's Arrow timezone.
    fn timestamp_scan(tz: Option<&str>) -> LogicalPlanBuilder {
        LogicalPlanBuilder::scan(
            "t",
            table_source(vec![Field::new(
                "ts",
                DataType::Timestamp(TimeUnit::Nanosecond, tz.map(Into::into)),
                true,
            )]),
            None,
        )
        .expect("scan t")
    }

    /// Regression test for the `BigQuery` timestamp literal format carried by fork PR
    /// #144: the offset is attached directly to the time, with no space between them.
    ///
    /// `BigQuery` rejects the spaced form outright — `invalid timestamp: '2016-08-06
    /// 20:05:00 +00:00'` — so a federated predicate comparing a timestamp column to a
    /// literal takes the whole query down. That half holds for any zone.
    ///
    /// The offset itself is load-bearing only away from UTC. `BigQuery` reads a
    /// zone-less literal as UTC, so losing `+00:00` changes no instant, while losing
    /// `-04:00` moves the literal by four hours and the predicate silently selects a
    /// different range of rows. Both arms are here: UTC is the case fork PR #144
    /// reported, and the named zone is the one where dropping the offset is a wrong
    /// answer rather than a formatting change.
    ///
    /// The assertion is deliberately independent of which dialect layer produces the
    /// format: a `BigQueryDialect` override and the `Dialect` trait default are both
    /// able to supply it, so the guard pins the rendering `BigQuery` receives and a
    /// re-cut that changes either layer still has to keep it.
    #[test]
    fn bigquery_attaches_a_timestamp_offset_to_the_time() {
        for (tz, instant, offset, losing_the_offset) in [
            (
                "UTC",
                "20:05:00",
                "+00:00",
                "BigQuery reads a zone-less literal as UTC, so this arm pins the \
                 rendering rather than the instant",
            ),
            (
                "America/New_York",
                "16:05:00",
                "-04:00",
                "BigQuery reads a zone-less literal as UTC, so the literal moves by four \
                 hours and the predicate selects a different range of rows",
            ),
        ] {
            let plan = timestamp_scan(Some(tz))
                .filter(col("t.ts").gt(lit(ScalarValue::TimestampNanosecond(
                    Some(1_470_513_900_000_000_000),
                    Some(tz.into()),
                ))))
                .expect("filter")
                .project(vec![col("t.ts")])
                .expect("project")
                .build()
                .expect("build");

            let sql = unparse_with("bigquery", &BigQueryDialect::new(), &plan);
            assert!(
                sql.contains(&format!("{instant}{offset}")),
                "bigquery ({tz}): the offset has to reach BigQuery attached to the time \
                 — {losing_the_offset}: {sql}"
            );
            assert!(
                !sql.contains(&format!("{instant} {offset}")),
                "bigquery ({tz}): a space before the offset is rejected as an invalid \
                 timestamp, so the whole federated query fails: {sql}"
            );
        }
    }

    /// Regression test for the two `BigQueryDialect` overrides carried by fork PR #146.
    ///
    /// `date_field_extract_style` defaults to `DatePart`, which renders
    /// `date_part('YEAR', …)`, and `BigQuery` answers `Function not found: date_part`.
    /// `interval_style` defaults to `PostgresVerbose`, which renders `INTERVAL '3 MONS'`,
    /// and `BigQuery` answers `Syntax error: Unexpected ")"`. Between them they took out
    /// TPC-H Q4, Q7, Q8, Q9 and Q20.
    ///
    /// Each half also renders its plan through `DefaultDialect`, which still carries both
    /// defaults. Those arms are what keep the `BigQuery` assertions honest: if a re-cut
    /// changes the defaults, these plan shapes stop reaching the overrides, and without
    /// the contrast the guard would keep passing while checking nothing.
    #[test]
    fn bigquery_extracts_date_fields_and_spells_intervals_the_standard_way() {
        let extract = timestamp_scan(None)
            .project(vec![date_part(lit("YEAR"), col("t.ts"))])
            .expect("date_part projection")
            .build()
            .expect("build");

        let sql = unparse_with("bigquery", &BigQueryDialect::new(), &extract);
        assert!(
            sql.contains("EXTRACT(YEAR FROM"),
            "bigquery: BigQuery has no `date_part` function, so this statement is \
             rejected: {sql}"
        );
        assert!(
            !sql.contains("date_part"),
            "bigquery: BigQuery has no `date_part` function, so this statement is \
             rejected: {sql}"
        );
        let default_extract = unparse_with("default", &DefaultDialect {}, &extract);
        assert!(
            default_extract.contains("date_part"),
            "the default dialect no longer renders `date_part`, so this plan no longer \
             reaches the extract-style override and the BigQuery arm above proves \
             nothing: {default_extract}"
        );

        let interval = timestamp_scan(None)
            .project(vec![
                col("t.ts")
                    + lit(ScalarValue::IntervalMonthDayNano(Some(
                        IntervalMonthDayNano::new(3, 0, 0),
                    ))),
            ])
            .expect("interval projection")
            .build()
            .expect("build");

        let sql = unparse_with("bigquery", &BigQueryDialect::new(), &interval);
        assert!(
            sql.contains("INTERVAL '3' MONTH"),
            "bigquery: BigQuery parses only SQL-standard intervals, so this statement is \
             rejected: {sql}"
        );
        assert!(
            !sql.contains("MONS"),
            "bigquery: `MONS` is PostgreSQL's verbose interval spelling, which BigQuery \
             does not parse: {sql}"
        );
        let default_interval = unparse_with("default", &DefaultDialect {}, &interval);
        assert!(
            default_interval.contains("MONS"),
            "the default dialect no longer renders a verbose interval, so this plan no \
             longer reaches the interval-style override and the BigQuery arm above proves \
             nothing: {default_interval}"
        );
    }

    /// Regression test for `supports_column_alias_in_table_alias` carried by fork PR
    /// #148: a derived table's column aliases are inlined into its own projection rather
    /// than listed on the table alias.
    ///
    /// `BigQuery` does not parse a column alias list on a table alias — `Expected ")" but
    /// got "("` — so the whole federated query fails. Inlining has to put the name
    /// somewhere, so the guard also holds the alias to the derived table's projection: an
    /// inlining that dropped the name would leave the outer query with no `key` to bind.
    ///
    /// The `PostgreSQL` arm renders the same plan *with* the alias list. That is the
    /// dialect being right, and it is also the proof that this plan shape still produces
    /// a column alias list at all — without it the `BigQuery` assertions would pass on a
    /// plan that never had one to inline.
    #[test]
    fn bigquery_inlines_a_derived_tables_column_aliases() {
        let plan = LogicalPlanBuilder::scan(
            "orders",
            table_source(vec![Field::new("o_orderkey", DataType::Int64, false)]),
            None,
        )
        .expect("scan orders")
        .project(vec![col("orders.o_orderkey")])
        .expect("inner projection")
        .project(vec![col("orders.o_orderkey").alias("key")])
        .expect("renaming projection")
        .alias("c")
        .expect("subquery alias")
        .project(vec![col("c.key")])
        .expect("outer projection")
        .build()
        .expect("build");

        let sql = unparse_with("bigquery", &BigQueryDialect::new(), &plan);
        assert!(
            sql.trim_end().ends_with("AS `c`"),
            "bigquery: BigQuery does not parse a column alias list on a table alias, so \
             this statement is rejected: {sql}"
        );
        assert!(
            sql.contains("AS `key`"),
            "bigquery: the column alias has to move into the derived table's projection, \
             or the outer query has no `key` column to bind: {sql}"
        );

        let postgres = unparse_with("postgres", &PostgreSqlDialect {}, &plan);
        assert!(
            postgres.contains(r#"("key")"#) || postgres.contains("(key)"),
            "this plan no longer unparses to a column alias list on any dialect, so there \
             is nothing for the BigQuery arms above to have inlined: {postgres}"
        );
    }

    /// Regression test for the `date_trunc` rewrite carried by fork PR #169: `BigQuery`
    /// spells it `TIMESTAMP_TRUNC(value, PART)` — the value first, and the part a bare
    /// keyword rather than a quoted string.
    ///
    /// The `DefaultDialect` arm holds the same plan to `date_trunc`, so a re-cut that
    /// changes the default cannot leave this guard passing without checking anything.
    #[test]
    fn bigquery_truncates_a_timestamp_the_way_bigquery_does() {
        for (granularity, part, consequence) in [
            (
                "month",
                "MONTH",
                "BigQuery has no `date_trunc` function, so the statement is rejected",
            ),
            (
                "week",
                "ISOWEEK",
                "DataFusion truncates a week to Monday and BigQuery's bare `WEEK` is \
                 Sunday-based, so any other part starts the week on the wrong day — one \
                 day out for a Monday-to-Saturday timestamp, six for a Sunday one — and \
                 returns wrong rows with no error",
            ),
        ] {
            let plan = timestamp_scan(Some("UTC"))
                .project(vec![date_trunc(lit(granularity), col("t.ts"))])
                .expect("date_trunc projection")
                .build()
                .expect("build");

            let sql = unparse_with("bigquery", &BigQueryDialect::new(), &plan);
            assert!(
                sql.contains(&format!("TIMESTAMP_TRUNC(`t`.`ts`, {part})")),
                "bigquery: `date_trunc('{granularity}', …)` has to reach BigQuery as \
                 `TIMESTAMP_TRUNC` with the value first and `{part}` as a bare keyword — \
                 {consequence}: {sql}"
            );
            assert!(
                !sql.contains("date_trunc"),
                "bigquery: BigQuery has no `date_trunc` function, so this statement is \
                 rejected: {sql}"
            );

            let default_sql = unparse_with("default", &DefaultDialect {}, &plan);
            assert!(
                default_sql.contains("date_trunc"),
                "the default dialect no longer renders `date_trunc`, so this plan no \
                 longer reaches the BigQuery rewrite and the arm above proves nothing: \
                 {default_sql}"
            );
        }
    }

    /// A federated batch that does not fit its declared schema must fail, not come
    /// back with a NULL where the value was.
    ///
    /// `SchemaCastScanExec` coerces every batch a remote returns to the schema the
    /// plan declared, through `datafusion_federation`'s `try_cast_to`. Arrow's
    /// default cast is the *safe* one: a value the target type cannot hold becomes
    /// NULL instead of an error. So a federated column read one width too narrow —
    /// a remote `BIGINT` the plan typed `INT`, which is what a schema inferred from
    /// one driver and used against another gives — returns NULLs where the remote
    /// returned numbers, on a query that reports success. The fork casts with
    /// `safe: false` instead (federation PR #67), which makes it a failed query.
    ///
    /// The overflow arm is the point: the whole value of the patch is that the case
    /// stops being silent. The in-range arm is the control, because a cast that
    /// refused everything would satisfy the first assertion by itself.
    #[test]
    fn a_federated_value_too_wide_for_its_declared_type_is_an_error_not_a_null() {
        use datafusion::arrow::array::{Int32Array, Int64Array, RecordBatch};
        use datafusion_federation::schema_cast::record_convert::try_cast_to;

        let remote = Arc::new(Schema::new(vec![Field::new("n", DataType::Int64, true)]));
        let declared = Arc::new(Schema::new(vec![Field::new("n", DataType::Int32, true)]));

        let overflowing = Int64Array::from(vec![i64::from(i32::MAX) + 1]);

        // The counterfactual, run here rather than asserted in prose: Arrow's
        // default cast is the one `try_cast_to` used before the patch, and it
        // answers this very value with a NULL and no error. Without this arm the
        // assertion below would also hold on a build where nothing could overflow.
        let safe = datafusion::arrow::compute::cast(&overflowing, &DataType::Int32)
            .expect("arrow's safe cast reports no error at all");
        assert_eq!(
            safe.null_count(),
            1,
            "the safe cast is the behaviour the patch replaces: it turns the overflow into a NULL"
        );

        let batch = RecordBatch::try_new(Arc::clone(&remote), vec![Arc::new(overflowing) as _])
            .expect("an Int64 batch matching its own schema");
        let error = try_cast_to(batch, Arc::clone(&declared)).expect_err(
            "one past i32::MAX has to fail the cast; the safe cast above hands it back as NULL, \
             so the query answers with a NULL where the remote sent a number and reports no error",
        );
        // Arrow's own message names neither the column nor the type the source sent.
        assert!(
            error
                .to_string()
                .contains("Unable to cast column 0 'n' from Int64 to Int32"),
            "{error}"
        );

        let in_range = RecordBatch::try_new(
            Arc::clone(&remote),
            vec![Arc::new(Int64Array::from(vec![7_i64]))],
        )
        .expect("an Int64 batch matching its own schema");
        let cast = try_cast_to(in_range, declared).expect("7 is representable as an i32");
        assert_eq!(
            cast.column(0)
                .as_any()
                .downcast_ref::<Int32Array>()
                .expect("the column was cast to Int32")
                .value(0),
            7,
            "a value the target type holds still has to come through it"
        );
    }

    /// A source that has no list type hands a list column back as JSON text, and
    /// the SQL-federated scan decodes it into the declared type. The fork gives the
    /// whole declared type to Arrow's JSON reader, so a list of structs is read. The
    /// cast it replaces rebuilt each list from scalar items only: a list of structs
    /// failed the query with "Unsupported list item type".
    #[test]
    fn a_federated_json_text_column_decodes_into_a_list_of_structs() {
        use datafusion::arrow::array::{
            Array, Int64Array, ListArray, RecordBatch, StringArray, StructArray,
        };
        use datafusion::arrow::datatypes::Fields;
        use datafusion_federation::schema_cast::record_convert::try_cast_to;

        let item = DataType::Struct(Fields::from(vec![
            Field::new("a", DataType::Int64, true),
            Field::new("b", DataType::Utf8, true),
        ]));
        let remote = Arc::new(Schema::new(vec![Field::new("l", DataType::Utf8, true)]));
        let declared = Arc::new(Schema::new(vec![Field::new(
            "l",
            DataType::List(Arc::new(Field::new_list_field(item, true))),
            true,
        )]));

        let text = StringArray::from(vec![
            Some(r#"[{"a": 1, "b": "x"}, {"a": 2, "b": null}]"#),
            None,
            Some("[]"),
        ]);
        let batch = RecordBatch::try_new(remote, vec![Arc::new(text) as _])
            .expect("a string batch matching its own schema");
        let cast = try_cast_to(batch, declared).expect("JSON text of a list of structs decodes");

        let lists = cast
            .column(0)
            .as_any()
            .downcast_ref::<ListArray>()
            .expect("the column was cast to a list");
        assert_eq!(lists.len(), 3, "one list per input row");
        assert!(lists.is_valid(0), "a JSON array is a list, not a NULL");
        assert!(lists.is_null(1), "a NULL string stays a NULL list");
        assert!(
            lists.is_valid(2),
            "an empty JSON array is a list, not a NULL"
        );
        assert_eq!(
            lists.value(2).len(),
            0,
            "an empty JSON array is an empty list"
        );

        let first = lists.value(0);
        let structs = first
            .as_any()
            .downcast_ref::<StructArray>()
            .expect("the list items are structs");
        let a = structs
            .column_by_name("a")
            .and_then(|c| c.as_any().downcast_ref::<Int64Array>())
            .expect("field `a` is an Int64 column");
        let b = structs
            .column_by_name("b")
            .and_then(|c| c.as_any().downcast_ref::<StringArray>())
            .expect("field `b` is a string column");
        assert_eq!(
            structs.null_count(),
            0,
            "both JSON objects are structs, not NULLs"
        );
        assert_eq!(a.null_count(), 0, "both structs have a number in field `a`");
        assert_eq!(a.values().as_ref(), &[1, 2], "field `a` of the two structs");
        assert!(b.is_valid(0), "field `b` of the first struct is a string");
        assert_eq!(b.value(0), "x", "field `b` of the first struct");
        assert!(b.is_null(1), "a JSON null field is a NULL");
    }

    /// A fixed-size list of two declares that every row holds two items. JSON text
    /// with one item in a row and three in the next has four items in all, and the
    /// cast the fork replaces put them back together as `[1, 2]` and `[3, 4]`: two
    /// rows of the right size holding values of the wrong rows, and no error.
    #[test]
    fn a_federated_fixed_size_list_of_another_length_is_an_error_not_regrouped() {
        use datafusion::arrow::array::{RecordBatch, StringArray};
        use datafusion_federation::schema_cast::record_convert::try_cast_to;

        let remote = Arc::new(Schema::new(vec![Field::new("l", DataType::Utf8, true)]));
        let declared = Arc::new(Schema::new(vec![Field::new(
            "l",
            DataType::FixedSizeList(Arc::new(Field::new_list_field(DataType::Int64, true)), 2),
            true,
        )]));

        let uneven = StringArray::from(vec![Some("[1]"), Some("[2, 3, 4]")]);
        let batch = RecordBatch::try_new(Arc::clone(&remote), vec![Arc::new(uneven) as _])
            .expect("a string batch matching its own schema");
        assert!(
            try_cast_to(batch, Arc::clone(&declared)).is_err(),
            "rows of one and three items are not rows of two, even though the items add up to four"
        );

        // The control: rows that do hold two items each still decode.
        let even = StringArray::from(vec![Some("[1, 2]"), Some("[3, 4]")]);
        let batch = RecordBatch::try_new(remote, vec![Arc::new(even) as _])
            .expect("a string batch matching its own schema");
        let cast = try_cast_to(batch, declared).expect("two rows of two items decode");
        assert_eq!(
            datafusion::arrow::util::pretty::pretty_format_batches(&[cast])
                .expect("the batch formats")
                .to_string(),
            "+--------+\n| l      |\n+--------+\n| [1, 2] |\n| [3, 4] |\n+--------+",
            "each row keeps its own two items"
        );
    }

    /// A `TableSource` the federation analyzer recognises as federated, so a plan
    /// built on it is one the analyzer will try to wrap.
    fn federated_table_source() -> Arc<dyn TableSource> {
        let schema: SchemaRef = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("val", DataType::Utf8, true),
        ]));
        Arc::new(DefaultTableSource::new(Arc::new(
            create_spice_federated_table_provider(
                owned_test_sql_table(),
                schema,
                TableReference::bare("t"),
                None,
            ),
        )))
    }

    /// Nothing under a DML plan may be federated.
    ///
    /// The analyzer federates the largest sub-tree that draws on one provider,
    /// and the input of a `DELETE` over a federated table is such a sub-tree. It
    /// must be left alone: the unparser has no `dml_to_sql`, so a federated node
    /// under a `Dml` cannot be rendered at all, and `DataFusion`'s physical
    /// planner dispatches `delete_from`/`update` by matching `LogicalPlan::Dml`,
    /// which it cannot do once the rows it owns have been replaced by an
    /// extension node. The fork returns a DML plan untouched (federation PR #73).
    ///
    /// The assertion is on the *input*, not on the root, because the root is a
    /// `Dml` either way — losing the patch federates what is under it rather than
    /// replacing it. And the input has to be a shape the analyzer really does
    /// federate, or the assertion holds for the wrong reason; the control
    /// establishes that, and a `Limit` is used rather than a filter because a
    /// filter is pushed into the scan before federation runs, collapsing the plan
    /// to a bare `TableScan` that the adaptor serves itself and the analyzer
    /// leaves alone.
    ///
    /// The fork gives a third reason for the patch — that a wrapped `Dml` is
    /// invisible to a write-permission validator that walks for it. That is the
    /// fork's rationale rather than something reproduced here:
    /// `validate_sql_query_operations` runs on the plan `create_logical_plan`
    /// returns, and analyzer rules have not run at that point.
    #[test]
    fn nothing_under_a_dml_plan_is_federated_by_the_analyzer() {
        let source = federated_table_source();
        let rows_to_delete = || {
            LogicalPlanBuilder::scan("t", Arc::clone(&source), None)
                .expect("scan the federated table")
                .limit(0, Some(3))
                .expect("limit the scan")
                .build()
                .expect("build the input plan")
        };

        let control = FederationAnalyzerRule::new()
            .analyze(rows_to_delete(), &ConfigOptions::default())
            .expect("the analyzer accepts a federated plan");
        assert!(
            contains_a_federated_node(&control),
            "the control: this shape is one the analyzer does federate, which is what gives \
             the assertion below teeth. Shape was:\n{}",
            control.display_indent()
        );

        let dml = LogicalPlan::Dml(DmlStatement::new(
            TableReference::bare("t"),
            Arc::clone(&source),
            WriteOp::Delete,
            Arc::new(rows_to_delete()),
        ));
        let analyzed = FederationAnalyzerRule::new()
            .analyze(dml, &ConfigOptions::default())
            .expect("the analyzer accepts a DML plan");

        let LogicalPlan::Dml(statement) = &analyzed else {
            panic!(
                "a Dml plan has to stay a Dml plan, got:\n{}",
                analyzed.display_indent()
            );
        };
        assert!(
            !contains_a_federated_node(statement.input.as_ref()),
            "a federated node under a Dml is a DELETE that can be neither rendered nor \
             dispatched. Shape was:\n{}",
            analyzed.display_indent()
        );
    }

    /// Whether any node of `plan` is an extension node, which is what federation
    /// wraps a sub-tree in.
    fn contains_a_federated_node(plan: &LogicalPlan) -> bool {
        let mut found = false;
        plan.apply(|node| {
            if matches!(node, LogicalPlan::Extension(_)) {
                found = true;
                return Ok(TreeNodeRecursion::Stop);
            }
            Ok(TreeNodeRecursion::Continue)
        })
        .expect("walking a logical plan cannot fail");
        found
    }

    /// A `Limit` over a scan of the federated table: the subquery both `EXISTS`
    /// guards below put inside their predicate.
    ///
    /// A `Limit` rather than a bare scan or a filter, for the reason the DML guard
    /// above gives: a bare scan is served by the `FederatedTableProviderAdaptor`
    /// itself and never wrapped, and a filter is pushed into the scan before
    /// federation runs, collapsing to the same thing.
    fn federated_subquery() -> Arc<LogicalPlan> {
        Arc::new(
            LogicalPlanBuilder::scan("t", federated_table_source(), None)
                .expect("scan the federated table")
                .limit(0, Some(1))
                .expect("limit the scan")
                .build()
                .expect("build the subquery"),
        )
    }

    /// A scan of a table that is *not* federated, filtered by `predicate`.
    ///
    /// The outer table is deliberately local. That way the statement cannot
    /// federate as one unit, so the only thing that can carry a federated node is
    /// the subquery itself, and the assertions cannot be satisfied by the outer
    /// plan being wrapped instead.
    fn statement_filtered_by(predicate: Expr) -> LogicalPlan {
        // A real provider, not a `LogicalTableSource`: the analyzer resolves every
        // scan through `source_as_provider`, which refuses anything else outright
        // ("TableSource was not DefaultTableSource").
        let local: Arc<dyn TableSource> =
            Arc::new(DefaultTableSource::new(Arc::new(EmptyTable::new(
                Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)])),
            ))));
        LogicalPlanBuilder::scan("local", local, None)
            .expect("scan the local table")
            .filter(predicate)
            .expect("filter on the subquery predicate")
            .build()
            .expect("build the statement")
    }

    /// An `EXISTS` subquery over a federated table has to be federated.
    ///
    /// `Expr::Exists` fell through the analyzer's expression walk, so the tables
    /// inside an `EXISTS` subquery were invisible to the provider verdict and the
    /// subquery was never federated. It then runs locally — one scan per table
    /// reference, every join and aggregate evaluated here — while the statement
    /// around it federates. Fork PR #74 handles the expression in both halves of
    /// the walk: counting the subquery's tables toward the verdict, and federating
    /// the subquery's own plan.
    #[test]
    fn an_exists_subquery_over_a_federated_table_is_federated() {
        let analyzed = FederationAnalyzerRule::new()
            .analyze(
                statement_filtered_by(exists(federated_subquery())),
                &ConfigOptions::default(),
            )
            .expect("the analyzer accepts a statement with an EXISTS subquery");

        assert!(
            !contains_a_federated_node(&analyzed),
            "the outer table is not federated, so nothing outside the subquery may be \
             wrapped — otherwise the assertion below could be met by the wrong node. \
             Shape was:\n{}",
            analyzed.display_indent()
        );
        assert_eq!(
            federated_exists_negation(&analyzed),
            Some(false),
            "the subquery's only table is federated, so the subquery has to be pushed to \
             that provider rather than run here a scan at a time. Shape was:\n{}",
            analyzed.display_indent()
        );
    }

    /// The same, for `NOT EXISTS`, which has to come back still negated.
    ///
    /// The patch does not wrap the existing expression — it rebuilds it, carrying
    /// `negated` across by hand. Reconstructing it with the flag reset federates
    /// exactly as well and returns the complement of the rows asked for, which the
    /// guard above cannot see: it builds only the non-negated shape, and a
    /// federated node is present either way. So this asserts the flag, not just
    /// the wrapping.
    #[test]
    fn a_not_exists_subquery_is_federated_and_stays_negated() {
        let analyzed = FederationAnalyzerRule::new()
            .analyze(
                statement_filtered_by(not_exists(federated_subquery())),
                &ConfigOptions::default(),
            )
            .expect("the analyzer accepts a statement with a NOT EXISTS subquery");

        assert!(
            !contains_a_federated_node(&analyzed),
            "the outer table is not federated, so nothing outside the subquery may be \
             wrapped. Shape was:\n{}",
            analyzed.display_indent()
        );
        assert_eq!(
            federated_exists_negation(&analyzed),
            Some(true),
            "a federated NOT EXISTS that comes back as EXISTS returns the complement of the \
             rows the statement asked for, and reports success doing it. Shape was:\n{}",
            analyzed.display_indent()
        );
    }

    /// A provider that reports which of its methods was reached, and nothing else.
    ///
    /// An error rather than a plan because the call arriving is the whole
    /// observation — building a real `ExecutionPlan` would add machinery the
    /// assertion does not read.
    #[derive(Debug)]
    struct RecordingDmlProvider {
        schema: SchemaRef,
    }

    #[async_trait]
    impl TableProvider for RecordingDmlProvider {
        fn schema(&self) -> SchemaRef {
            Arc::clone(&self.schema)
        }

        fn table_type(&self) -> TableType {
            TableType::Base
        }

        async fn scan(
            &self,
            _state: &dyn Session,
            _projection: Option<&[usize]>,
            _filters: &[Expr],
            _limit: Option<usize>,
        ) -> DataFusionResult<Arc<dyn ExecutionPlan>> {
            Err(DataFusionError::Internal(
                "scan reached the inner provider".to_string(),
            ))
        }

        async fn delete_from(
            &self,
            _state: &dyn Session,
            _filters: Vec<Expr>,
        ) -> DataFusionResult<Arc<dyn ExecutionPlan>> {
            Err(DataFusionError::Internal(
                "delete_from reached the inner provider".to_string(),
            ))
        }

        async fn update(
            &self,
            _state: &dyn Session,
            _assignments: Vec<(String, Expr)>,
            _filters: Vec<Expr>,
        ) -> DataFusionResult<Arc<dyn ExecutionPlan>> {
            Err(DataFusionError::Internal(
                "update reached the inner provider".to_string(),
            ))
        }
    }

    /// The adaptor has to forward `delete_from` and `update` to the provider it
    /// wraps.
    ///
    /// The fork PR that returns DML plans unwrapped carries these two delegations
    /// as well, and they are independent of it: a re-cut could keep the analyzer's
    /// early return and drop either method. `TableProvider` defaults both to
    /// reporting the operation unsupported, so losing one compiles — and the
    /// `DELETE` or `UPDATE` it stops is exactly the one the early return exists to
    /// keep working, which is why the guard above cannot stand in for this. The
    /// fork's own `delete_from_delegates_to_inner_provider` and
    /// `update_delegates_to_inner_provider` leave with the branch that gets
    /// re-cut.
    #[tokio::test]
    async fn the_adaptor_forwards_dml_to_the_provider_it_wraps() {
        let schema: SchemaRef = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("val", DataType::Utf8, true),
        ]));
        let executor = test_sql_table() as Arc<dyn SQLExecutor>;
        let source: Arc<dyn FederatedTableSource> = Arc::new(SQLTableSource::new_with_schema(
            Arc::new(SQLFederationProvider::new(executor)),
            RemoteTableRef::from(TableReference::bare("t")),
            Arc::clone(&schema),
        ));
        let adaptor = FederatedTableProviderAdaptor::new_with_provider(
            source,
            Arc::new(RecordingDmlProvider { schema }),
        );
        let state = SessionContext::new().state();

        let deleted = adaptor
            .delete_from(&state, vec![])
            .await
            .expect_err("the recording provider reports the call rather than planning it");
        assert!(
            deleted
                .to_string()
                .contains("delete_from reached the inner provider"),
            "the adaptor did not forward `delete_from`, so a DELETE against a federated \
             table is refused as unsupported: {deleted}"
        );

        let updated = adaptor
            .update(&state, vec![], vec![])
            .await
            .expect_err("the recording provider reports the call rather than planning it");
        assert!(
            updated
                .to_string()
                .contains("update reached the inner provider"),
            "the adaptor did not forward `update`, so an UPDATE against a federated table \
             is refused as unsupported: {updated}"
        );
    }

    /// The `negated` flag of the first `EXISTS` subquery in `plan` that came back
    /// federated, or `None` when no `EXISTS` subquery was federated at all.
    ///
    /// One accessor for both halves of the contract: that the subquery reached the
    /// provider, and that it still asks the question it was written to ask.
    fn federated_exists_negation(plan: &LogicalPlan) -> Option<bool> {
        let mut negated = None;
        plan.apply(|node| {
            for expr in node.expressions() {
                expr.apply(|e| {
                    if let Expr::Exists(exists) = e
                        && contains_a_federated_node(exists.subquery.subquery.as_ref())
                    {
                        negated = Some(exists.negated);
                        return Ok(TreeNodeRecursion::Stop);
                    }
                    Ok(TreeNodeRecursion::Continue)
                })
                .expect("walking an expression cannot fail");
            }
            Ok(TreeNodeRecursion::Continue)
        })
        .expect("walking a logical plan cannot fail");
        negated
    }

    /// `products AS p LEFT JOIN categories AS c`, where both relations expose a
    /// column called `name`, so a projection passing both through has two outputs no
    /// bare name tells apart.
    fn products_left_join_categories() -> LogicalPlanBuilder {
        let products = LogicalPlanBuilder::scan(
            "products",
            table_source(vec![
                Field::new("category_id", DataType::Int32, false),
                Field::new("name", DataType::Utf8, false),
                Field::new("price", DataType::Int32, false),
            ]),
            None,
        )
        .expect("scan products")
        .alias("p")
        .expect("alias products")
        .build()
        .expect("build products");
        let categories = LogicalPlanBuilder::scan(
            "categories",
            table_source(vec![
                Field::new("category_id", DataType::Int32, false),
                Field::new("name", DataType::Utf8, false),
            ]),
            None,
        )
        .expect("scan categories")
        .alias("c")
        .expect("alias categories")
        .build()
        .expect("build categories");
        LogicalPlanBuilder::from(products)
            .join(
                categories,
                JoinType::Left,
                (vec!["p.category_id"], vec!["c.category_id"]),
                None,
            )
            .expect("join products to categories")
    }

    /// Whether the outermost `SELECT` list of `sql` qualifies a column by
    /// `relation` while the outermost `FROM` does not bring `relation` into scope.
    ///
    /// Matched on nesting depth rather than on a rendered string, so it holds across
    /// the dialects' quoting: `p.`, `"p".` and `` `p`. `` are all the same
    /// reference, and `AS p`, `AS "p"` and `` AS `p` `` the same declaration.
    fn outer_select_reads_an_out_of_scope_relation(sql: &str, relation: &str) -> bool {
        let Some(from_at) = sql
            .match_indices(" FROM ")
            .map(|(at, _)| at)
            .find(|at| paren_depth_at(sql, *at) == 0)
        else {
            panic!("expected a top-level FROM in: {sql}");
        };
        let spellings = [
            relation.to_string(),
            format!("\"{relation}\""),
            format!("`{relation}`"),
        ];
        let select_list = &sql[..from_at];
        let referenced = spellings.iter().any(|spelling| {
            select_list
                .match_indices(&format!("{spelling}."))
                .any(|(at, _)| {
                    select_list[..at]
                        .chars()
                        .next_back()
                        .is_none_or(|before| !before.is_alphanumeric() && before != '_')
                })
        });
        let declared = spellings.iter().any(|spelling| {
            sql[from_at..]
                .match_indices(&format!("AS {spelling}"))
                .any(|(at, _)| paren_depth_at(sql, from_at + at) == 0)
        });
        referenced && !declared
    }

    /// Regression test for the `spiceai/datafusion` fork's Date32 literal fix
    /// (spiceai/datafusion#237, refs spiceai/spiceai#14491): the unparser spelled
    /// every date literal `CAST('…' AS DATE)`, which `SQLite` reads as the number
    /// `1994`, so a date range pushed to `SQLite` compared text against a number and
    /// matched no row. The literal's cast must use the dialect's date type, as a
    /// plain cast already did.
    #[test]
    fn a_date_range_unparsed_for_sqlite_keeps_the_rows_it_selects() {
        let date = |days: i32| lit(ScalarValue::Date32(Some(days)));
        // 1994-01-01 and 1995-01-01 as days since the Unix epoch.
        let (from, to) = (8766, 9131);
        let plan = LogicalPlanBuilder::scan(
            "events",
            table_source(vec![Field::new("d", DataType::Date32, false)]),
            None,
        )
        .expect("scan events")
        .filter(col("d").gt_eq(date(from)).and(col("d").lt(date(to))))
        .expect("filter")
        .build()
        .expect("build");

        let sql = unparse_with("sqlite", &SqliteDialect {}, &plan);
        assert!(
            !sql.contains("AS DATE"),
            "a date literal must not be cast to DATE for SQLite, which reads it as a number: {sql}"
        );

        {
            let conn = rusqlite::Connection::open_in_memory().expect("open SQLite");
            conn.execute_batch(
                "CREATE TABLE events (d TEXT NOT NULL); \
                 INSERT INTO events VALUES ('1993-12-31'), ('1994-01-01'), ('1994-06-30'), \
                 ('1994-12-31'), ('1995-01-01');",
            )
            .expect("create events");
            let count: i64 = conn
                .query_row(&format!("SELECT COUNT(*) FROM ({sql})"), [], |row| {
                    row.get(0)
                })
                .unwrap_or_else(|error| panic!("SQLite refused {sql}: {error}"));
            assert_eq!(
                count, 3,
                "SQLite must keep the three 1994 rows the filter selects: {sql}"
            );
        }
    }

    /// MySQL's bare `DATETIME` keeps no fractional seconds and rounds a literal with
    /// more than six, so a fractional-second filter must reach it as `DATETIME(6)`
    /// with the literal cut to six digits, or it compares a different instant.
    #[test]
    fn a_fractional_second_filter_unparsed_for_mysql_keeps_its_precision() {
        let at = |nanos: i64| lit(ScalarValue::TimestampNanosecond(Some(nanos), None));
        // 1994-06-15 12:30:00.5 and 12:30:00.123456789 as nanoseconds since the Unix epoch.
        let (half_second, nine_digits) = (771_683_400_500_000_000, 771_683_400_123_456_789);
        let plan = LogicalPlanBuilder::scan(
            "events",
            table_source(vec![Field::new(
                "ts",
                DataType::Timestamp(TimeUnit::Nanosecond, None),
                false,
            )]),
            None,
        )
        .expect("scan events")
        .filter(
            col("ts")
                .eq(at(half_second))
                .or(col("ts").eq(at(nine_digits))),
        )
        .expect("filter")
        .build()
        .expect("build");

        let sql = unparse_with("mysql", &MySqlDialect {}, &plan);
        for literal in [
            "CAST('1994-06-15 12:30:00.500' AS DATETIME(6))",
            "CAST('1994-06-15 12:30:00.123456' AS DATETIME(6))",
        ] {
            assert!(
                sql.contains(literal),
                "MySQL must compare at microsecond precision, or the filter selects the wrong \
                 rows: expected {literal} in {sql}"
            );
        }
    }

    /// Regression guard for #15538: postfix predicates must keep the value
    /// produced by their operand, including prefix NOT and another predicate.
    #[tokio::test]
    async fn is_predicate_unparsing_preserves_boolean_partitions() {
        let ctx = SessionContext::new();
        ctx.sql("CREATE TABLE flags AS VALUES (1, true), (2, false), (3, NULL::BOOLEAN)")
            .await
            .expect("create boolean values")
            .collect()
            .await
            .expect("populate boolean values");
        let flag = col("column2");
        for expr in [
            Expr::IsNull(Box::new(!flag.clone())),
            Expr::IsNotNull(Box::new(!flag.clone())),
            Expr::IsTrue(Box::new(!flag.clone())),
            Expr::IsNotTrue(Box::new(!flag.clone())),
            Expr::IsFalse(Box::new(!flag.clone())),
            Expr::IsNotFalse(Box::new(!flag.clone())),
            Expr::IsUnknown(Box::new(!flag.clone())),
            Expr::IsNotUnknown(Box::new(!flag.clone())),
            Expr::IsNull(Box::new(Expr::IsTrue(Box::new(flag.clone())))),
            !Expr::IsNull(Box::new(Expr::IsNotNull(Box::new(flag.clone())))),
            !Expr::IsNull(Box::new(Expr::IsNull(Box::new(flag)))),
        ] {
            let original = ctx
                .table("flags")
                .await
                .expect("read flags")
                .filter(expr.clone())
                .expect("filter original expression")
                .select_columns(&["column1"])
                .expect("select identifier")
                .sort(vec![col("column1").sort(true, false)])
                .expect("order original rows")
                .collect()
                .await
                .expect("evaluate original expression");
            let emitted = Unparser::new(&PostgreSqlDialect {})
                .expr_to_sql(&expr)
                .expect("unparse predicate");
            let sql = format!("SELECT column1 FROM flags WHERE {emitted} ORDER BY column1");
            let reparsed = ctx
                .sql(&sql)
                .await
                .unwrap_or_else(|error| panic!("reparse {sql}: {error}"))
                .collect()
                .await
                .unwrap_or_else(|error| panic!("execute {sql}: {error}"));
            assert_eq!(original, reparsed, "predicate changed meaning: {sql}");
        }
    }

    /// Regression test for #14941: `INTERSECT` and `EXCEPT` are planned as semi
    /// and anti joins whose keys match NULLs, because a set operation treats two
    /// NULLs as the same value. `=` is never true on NULL, so the federated
    /// statement must compare those keys with `IS NOT DISTINCT FROM` (`<=>` on
    /// MySQL), or the remote engine drops every row with a NULL in a compared
    /// column from an `INTERSECT` and keeps it in an `EXCEPT`.
    #[test]
    fn intersect_and_except_unparse_keys_that_match_nulls() {
        let scan = |name: &str| {
            LogicalPlanBuilder::scan(
                name,
                table_source(vec![Field::new("k", DataType::Utf8, true)]),
                None,
            )
            .and_then(|scan| scan.project(vec![col("k")]))
            .and_then(LogicalPlanBuilder::build)
            .unwrap_or_else(|error| panic!("scan {name}: {error}"))
        };
        // (dialect, identifier quote, how it spells a key comparison that matches NULLs)
        let dialects: [(&str, &dyn Dialect, char, &str); 3] = [
            ("duckdb", &DuckDBDialect::new(), '"', "IS NOT DISTINCT FROM"),
            (
                "postgres",
                &PostgreSqlDialect {},
                '"',
                "IS NOT DISTINCT FROM",
            ),
            ("mysql", &MySqlDialect {}, '`', "<=>"),
        ];
        for (operation, exists) in [("INTERSECT", "EXISTS"), ("EXCEPT", "NOT EXISTS")] {
            let plan = if operation == "INTERSECT" {
                LogicalPlanBuilder::intersect(scan("a"), scan("b"), false)
            } else {
                LogicalPlanBuilder::except(scan("a"), scan("b"), false)
            }
            .unwrap_or_else(|error| panic!("{operation}: {error}"));
            for (dialect_name, dialect, q, matches) in dialects {
                assert_eq!(
                    unparse_with(dialect_name, dialect, &plan),
                    format!(
                        "SELECT DISTINCT {q}a{q}.{q}k{q} FROM {q}a{q} WHERE {exists} \
                         (SELECT 1 FROM {q}b{q} WHERE ({q}a{q}.{q}k{q} {matches} {q}b{q}.{q}k{q}))"
                    ),
                    "{dialect_name}: {operation} must compare its keys so that NULLs match"
                );
            }
        }
    }

    /// Regression test for the unparser's `rescope_projection_over_projection`,
    /// carried by the `spiceai/datafusion` fork (upstream's
    /// apache/datafusion#22961): common subexpression elimination leaves a
    /// `Projection` directly over another `Projection`, and the unparser renders the
    /// inner one as an unaliased derived table. The outer one's references still name
    /// the relations the inner one reads — `p`, `c` — which that derived table hides,
    /// so without the fix the federated statement is
    /// `SELECT p."name" … FROM (SELECT … FROM products AS p LEFT JOIN …)`, and the
    /// remote engine refuses it (`DuckDB`: "Referenced table p not found").
    ///
    /// Three arms, because the fix makes three different decisions: outputs whose
    /// names are unique are read from the derived table by name; two same-named
    /// outputs (`p.name`, `c.name`), which no name in the derived table addresses,
    /// merge the two projections so the qualifiers are in scope again; and a merge
    /// that would repeat a volatile expression is refused rather than rendered.
    #[test]
    fn a_projection_over_a_derived_projection_reads_only_relations_in_scope() {
        let unique_outputs = products_left_join_categories()
            .project(vec![
                (col("p.price") + lit(1)).alias("__common_expr_1"),
                col("p.name"),
            ])
            .expect("inner projection")
            .project(vec![
                col("p.name").alias("product_name"),
                col("__common_expr_1"),
            ])
            .expect("outer projection")
            .build()
            .expect("build");
        let same_named_outputs = products_left_join_categories()
            .project(vec![
                (col("p.price") + lit(1)).alias("__common_expr_1"),
                col("p.name"),
                col("c.name"),
            ])
            .expect("inner projection")
            .project(vec![
                col("p.name").alias("product_name"),
                col("c.name").alias("category_name"),
                (col("__common_expr_1") * lit(2)).alias("doubled"),
                col("__common_expr_1"),
            ])
            .expect("outer projection")
            .build()
            .expect("build");

        for (shape, plan) in [
            ("unique outputs", &unique_outputs),
            ("same-named outputs", &same_named_outputs),
        ] {
            for (dialect_name, dialect) in federation_dialects() {
                let sql = unparse_with(dialect_name, dialect.as_ref(), plan);
                for relation in ["p", "c"] {
                    assert!(
                        !outer_select_reads_an_out_of_scope_relation(&sql, relation),
                        "{dialect_name}/{shape}: the outer SELECT qualifies a column by '{relation}', \
                         which the derived table below it hides, so the remote engine cannot bind \
                         the statement: {sql}"
                    );
                }
                for output in ["product_name", "__common_expr_1"] {
                    assert!(
                        sql[..first_offset_of(&sql, " FROM ")].contains(output),
                        "{dialect_name}/{shape}: the outer SELECT lost its `{output}` output: {sql}"
                    );
                }
            }
        }

        let over_a_volatile_output = products_left_join_categories()
            .project(vec![
                datafusion::functions::expr_fn::random().alias("r"),
                col("p.name"),
                col("c.name"),
            ])
            .expect("inner projection")
            .project(vec![
                col("p.name").alias("product_name"),
                col("c.name").alias("category_name"),
                col("r"),
            ])
            .expect("outer projection")
            .build()
            .expect("build");
        match federated_sql_result(&over_a_volatile_output) {
            Err(DataFusionError::NotImplemented(_)) => {}
            other => panic!(
                "merging the projections would evaluate `random()` once per reference rather \
                 than once per row, and no name addresses the same-named outputs, so the plan \
                 has to be refused as unsupported; got {other:?}"
            ),
        }
    }

    /// Regression test for `SchemaCastScanExec` forwarding its input's statistics
    /// through `DataFusion` 55's `StatisticsContext`, carried by the
    /// `spiceai/datafusion-federation` fork. 55 derives plan statistics through
    /// `ExecutionPlan::statistics_from_inputs` and its built-in nodes no longer
    /// implement the deprecated `partition_statistics`, so a cast node that still
    /// forwards the latter reports an unknown row count over a scan that knows its
    /// own, and join sizing and statistics-answered aggregates above a federated scan
    /// lose it.
    #[test]
    fn a_schema_cast_scan_reports_its_inputs_statistics() {
        use datafusion::arrow::array::{Int32Array, RecordBatch};
        use datafusion::common::stats::Precision;
        use datafusion::datasource::memory::MemorySourceConfig;
        use datafusion::physical_plan::{StatisticsArgs, StatisticsContext};
        use datafusion_federation::schema_cast::SchemaCastScanExec;

        let input_schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, false)]));
        let batch = RecordBatch::try_new(
            Arc::clone(&input_schema),
            vec![Arc::new(Int32Array::from(vec![1, 2, 3]))],
        )
        .expect("build the input batch");
        let input = MemorySourceConfig::try_new_exec(&[vec![batch]], input_schema, None)
            .expect("build the input scan");
        let input_rows = StatisticsContext::new()
            .compute(input.as_ref(), &StatisticsArgs::new())
            .expect("the input's statistics")
            .num_rows;
        assert_eq!(
            input_rows,
            Precision::Exact(3),
            "the input has to know its own row count, or this guard proves nothing"
        );

        let cast = SchemaCastScanExec::new(
            input,
            Arc::new(Schema::new(vec![Field::new("a", DataType::Int64, false)])),
        );
        let stats = StatisticsContext::new()
            .compute(&cast, &StatisticsArgs::new())
            .expect("the cast node's statistics");
        assert_eq!(
            stats.num_rows, input_rows,
            "casting changes column types, not row counts, so the cast node has to report \
             its input's row count"
        );
    }

    /// The federated scan of a `SqlTable` built through
    /// `create_spice_federated_table_provider`, refusing `json_get_str`, and the
    /// physical plan of each statement against it: which sorts and limits reach
    /// the remote SQL.
    mod scan_pushdown {
        use super::*;
        use datafusion::arrow::compute::SortOptions;
        use datafusion::catalog::MemorySchemaProvider;
        use datafusion::execution::session_state::SessionStateBuilder;
        use datafusion::physical_expr::{PhysicalSortExpr, expressions::Column as PhysicalColumn};
        use datafusion::physical_plan::sort_pushdown::SortOrderPushdownResult;
        use datafusion_federation::FederatedQueryPlanner;
        use datafusion_federation::schema_cast::SchemaCastScanExec;
        use datafusion_federation::sql::{VirtualExecutionPlan, federation_analyzer_rule};

        fn context() -> SessionContext {
            let state = SessionStateBuilder::new()
                .with_default_features()
                .with_analyzer_rule(Arc::new(federation_analyzer_rule()))
                .with_query_planner(Arc::new(FederatedQueryPlanner::new()))
                .build();
            let ctx = SessionContext::new_with_state(state);
            ctx.register_udf(stub_udf("json_get_str").as_ref().clone());
            ctx
        }

        /// Registers `name` as a `SqlTable` refusing `json_get_str`, with its
        /// scan's sort pushdown switch set to `sort_pushdown`.
        fn register_sql_table(ctx: &SessionContext, name: &str, sort_pushdown: bool) {
            let table = owned_test_sql_table().with_allow_physical_sort_pushdown(sort_pushdown);
            let schema = table.schema();
            let provider = create_spice_federated_table_provider(
                table,
                schema,
                TableReference::bare(name),
                Some(deny_support(&["json_get_str"])),
            );
            ctx.register_table(name, Arc::new(provider))
                .expect("register the federated table");
        }

        async fn physical_plan(ctx: &SessionContext, sql: &str) -> Arc<dyn ExecutionPlan> {
            ctx.sql(sql)
                .await
                .unwrap_or_else(|e| panic!("plan {sql}: {e}"))
                .create_physical_plan()
                .await
                .unwrap_or_else(|e| panic!("physical plan for {sql}: {e}"))
        }

        fn rendered(plan: &Arc<dyn ExecutionPlan>) -> String {
            datafusion::physical_plan::displayable(plan.as_ref())
                .indent(true)
                .to_string()
        }

        /// Regression test for the `datafusion-federation` and
        /// `datafusion-table-providers` fork patches that let a federated scan
        /// take a sort (`VirtualExecutionPlan::try_pushdown_sort`, forwarded by
        /// `SchemaCastScanExec`; `SqlTable::supports_sort_pushdown`).
        ///
        /// Once the source refuses the projection that calls a Spice-only
        /// function, the analyzer federates the scan beneath it and the `ORDER BY`
        /// sits above that scan. With the patches the sort reaches the source and
        /// `DataFusion` keeps no sort of its own; without any one of them it sorts
        /// every row locally. A table whose own scan has sort pushdown switched
        /// off (`ScyllaDB` accepts `ORDER BY` only in narrow cases) must keep the
        /// sort local here too, and so must a sort on the function's own result.
        #[tokio::test]
        async fn a_sort_above_a_refused_projection_reaches_the_source() {
            let ctx = context();
            register_sql_table(&ctx, "t", true);
            register_sql_table(&ctx, "s", false);

            let mut mismatches = vec![];
            for (sql, expected_remote, sorts_locally) in [
                (
                    "SELECT json_get_str(val) AS j, id FROM t ORDER BY id",
                    "SELECT t.id, t.val FROM t ORDER BY t.id ASC NULLS LAST",
                    false,
                ),
                (
                    "SELECT json_get_str(val) AS j, id FROM s ORDER BY id",
                    "SELECT s.id, s.val FROM s",
                    true,
                ),
                (
                    "SELECT json_get_str(val) AS j FROM t ORDER BY j",
                    "SELECT t.val FROM t",
                    true,
                ),
            ] {
                let plan = physical_plan(&ctx, sql).await;
                let rendered = rendered(&plan);
                let remote = all_pushed_sql(&plan);
                if remote != [expected_remote] {
                    mismatches.push(format!("{sql}\n  remote SQL: {remote:?}\n{rendered}"));
                }
                if rendered.contains("SortExec") != sorts_locally {
                    mismatches.push(format!(
                        "{sql}\n  expected a local SortExec: {sorts_locally}\n{rendered}"
                    ));
                }
            }
            assert!(mismatches.is_empty(), "{}", mismatches.join("\n"));
        }

        /// An executor that refuses `json_get_str` and says nothing about sorts. It
        /// answers `SELECT 1` over a table of three rows, and nothing else.
        struct SilentExecutor;

        #[async_trait]
        impl SQLExecutor for SilentExecutor {
            fn name(&self) -> &'static str {
                "silent"
            }

            fn compute_context(&self) -> Option<String> {
                Some("silent".to_string())
            }

            fn dialect(&self) -> Arc<dyn datafusion::sql::unparser::dialect::Dialect> {
                Arc::new(DefaultDialect {})
            }

            fn can_execute_plan(&self, plan: &LogicalPlan) -> bool {
                !crate::function_support::contains_unsupported_functions(
                    plan,
                    &deny_support(&["json_get_str"]),
                )
                .unwrap_or(true)
            }

            fn execute(
                &self,
                query: &str,
                schema: SchemaRef,
                _filters: &[Arc<dyn datafusion::physical_plan::PhysicalExpr>],
            ) -> DataFusionResult<datafusion::physical_plan::SendableRecordBatchStream>
            {
                use datafusion::arrow::array::{ArrayRef, Int64Array, RecordBatch};

                if !query.starts_with("SELECT 1 FROM") {
                    return Err(DataFusionError::NotImplemented("planning only".to_string()));
                }
                // As the DuckDB reader does, refuse a schema of another width.
                if schema.fields().len() != 1 {
                    let asked = schema.fields().len();
                    return Err(DataFusionError::Execution(format!(
                        "asked for {asked} columns"
                    )));
                }
                let ones: ArrayRef = Arc::new(Int64Array::from(vec![1; 3]));
                let batch = RecordBatch::try_from_iter([("1", ones)])?;
                let batches = futures::stream::iter([Ok(batch)]);
                Ok(Box::pin(
                    datafusion::physical_plan::stream::RecordBatchStreamAdapter::new(
                        schema, batches,
                    ),
                ))
            }

            async fn table_names(&self) -> DataFusionResult<Vec<String>> {
                Err(DataFusionError::NotImplemented("planning only".to_string()))
            }

            async fn get_table_schema(&self, _table_name: &str) -> DataFusionResult<SchemaRef> {
                Err(DataFusionError::NotImplemented("planning only".to_string()))
            }
        }

        /// Regression test for the `datafusion-federation` fork's default of
        /// `SQLExecutor::supports_sort_pushdown`. Accepting a sort declares the
        /// remote's order exact and removes `DataFusion`'s own sort, so an
        /// executor that has not said its engine orders rows as `DataFusion` would
        /// (Flight, Flight SQL and Spark Connect here) must keep the sort
        /// local. The statement is the one the `SqlTable` above sends sorted.
        #[tokio::test]
        async fn an_executor_that_does_not_opt_in_keeps_the_sort_local() {
            let ctx = context();
            register_silent(&ctx, RemoteTableRef::from(TableReference::bare("r")));

            let sql = "SELECT json_get_str(val) AS j, id FROM r ORDER BY id";
            let plan = physical_plan(&ctx, sql).await;
            let rendered = rendered(&plan);
            assert_eq!(
                all_pushed_sql(&plan),
                ["SELECT r.id, r.val FROM r"],
                "{rendered}"
            );
            assert!(
                rendered.contains("SortExec"),
                "the sort must stay local: {rendered}"
            );
        }

        /// Registers the dataset `r` over the table `source` of a `SilentExecutor`.
        fn register_silent(ctx: &SessionContext, source: RemoteTableRef) {
            let source = SQLTableSource::new_with_schema(
                Arc::new(SQLFederationProvider::new(Arc::new(SilentExecutor))),
                source,
                owned_test_sql_table().schema(),
            );
            let table = FederatedTableProviderAdaptor::new(Arc::new(source));
            ctx.register_table("r", Arc::new(table))
                .expect("register the federated table");
        }

        /// A scan that needs no column is sent as `SELECT 1` to an engine without an
        /// empty select list. That column is asked for, and only the rows are counted.
        #[tokio::test]
        async fn a_scan_that_needs_no_column_keeps_its_rows() {
            let ctx = context();
            register_silent(&ctx, RemoteTableRef::from(TableReference::bare("r")));
            let batches = ctx
                .sql("SELECT json_get_str('x') AS x FROM r")
                .await
                .expect("plan the query")
                .collect()
                .await
                .expect("the scan asks for the column its SQL returns");
            assert_eq!(
                rows_in_order(&batches),
                vec![vec![Some("x".to_string())]; 3]
            );
        }

        /// `EXPLAIN` shows the SQL that is sent. A name of four parts is written into
        /// the SQL text after the plan is unparsed, so the unparsed text is not it.
        #[tokio::test]
        async fn explain_shows_the_sql_that_is_sent() {
            let ctx = context();
            let source = RemoteTableRef::try_from("host.db.sales.orders").expect("a name");
            register_silent(&ctx, source);
            let plan = physical_plan(&ctx, "SELECT max(id) FROM r").await;
            let rendered = rendered(&plan);
            assert!(
                rendered.contains(
                    "rewritten_sql=SELECT max(host.db.sales.orders.id) FROM host.db.sales.orders"
                ),
                "{rendered}"
            );
        }

        /// Whether a rendered plan has the first of `nodes` and, below each, the next.
        fn nested(rendered: &str, nodes: &[&str]) -> bool {
            let indent = |line: &str| line.len() - line.trim_start().len();
            let mut lines = rendered.lines();
            let mut above = None;
            nodes.iter().all(|node| {
                above = lines
                    .by_ref()
                    .take_while(|line| above.is_none_or(|above| indent(line) > above))
                    .find(|line| line.contains(node))
                    .map(indent);
                above.is_some()
            })
        }

        /// What the source refuses runs locally over federated scans, and what the
        /// source or the unparser would get wrong is not sent: a correlated reference
        /// to a table outside the statement, an `ASOF JOIN`, a `MATERIALIZED` CTE and a
        /// table function over a relation. A local `DISTINCT ON` keeps its `ORDER BY`.
        #[tokio::test]
        async fn what_the_source_cannot_run_stays_local_over_federated_scans() {
            let ctx = context();
            register_shared_tables(&ctx);
            // Its executor does not itself refuse any of these plans.
            register_silent(&ctx, RemoteTableRef::from(TableReference::bare("r")));
            ctx.sql("SET datafusion.sql_parser.dialect = 'PostgreSQL'")
                .await
                .expect("a dialect with MATERIALIZED");
            let mut mismatches = vec![];
            // (statement, SQL the source receives, what the local plan runs, each below the last)
            for (sql, expected_remote, runs) in [
                (
                    "SELECT t.id FROM t JOIN u ON t.id = u.id WHERE json_get_str(t.val) = 'x' \
                  AND t.id + u.id = (SELECT min(v.id) FROM u v WHERE v.val = t.val)",
                    vec![
                        "SELECT t.id, t.val FROM t",
                        "SELECT u.id FROM u",
                        "SELECT v.id, v.val FROM u AS v",
                    ],
                    &["HashJoinExec"][..],
                ),
                (
                    "SELECT t.id FROM t JOIN u ON t.id = u.id WHERE json_get_str(t.val) = 'x' \
                  AND EXISTS (SELECT 1 FROM u v WHERE v.val = t.val)",
                    vec![
                        "SELECT t.id, t.val FROM t",
                        "SELECT v.val FROM u AS v",
                        "SELECT u.id FROM u",
                    ],
                    &["HashJoinExec"],
                ),
                (
                    "SELECT id FROM t WHERE json_get_str(val) = 'x' AND EXISTS (SELECT 1 FROM u v \
                  WHERE v.id IN (SELECT w.id FROM u w \
                  WHERE EXISTS (SELECT 1 FROM u x WHERE x.id = w.id AND x.val = v.val)))",
                    vec![
                        "SELECT t.id, t.val FROM t",
                        "SELECT 1 FROM u AS v WHERE v.id IN (SELECT w.id FROM u AS w WHERE EXISTS (SELECT 1 FROM u AS x WHERE ((x.id = w.id) AND (x.val = v.val))))",
                    ],
                    &["FilterExec"],
                ),
                // A table of the same name in another schema is not the one referred to.
                (
                    "SELECT id FROM public.t WHERE json_get_str(val) = 'x' AND EXISTS \
                  (SELECT 1 FROM other.t WHERE other.t.val = public.t.val)",
                    vec!["SELECT t.id, t.val FROM t", "SELECT u.val FROM u"],
                    &["HashJoinExec"],
                ),
                (
                    "SELECT a.id, b.id FROM r a ASOF JOIN r b MATCH_CONDITION (a.id > b.id)",
                    vec!["SELECT a.id FROM r AS a", "SELECT b.id FROM r AS b"],
                    &["AsOfJoinExec"],
                ),
                (
                    "WITH c AS MATERIALIZED (SELECT id FROM r) SELECT x.id FROM c x JOIN c y ON x.id = y.id",
                    vec!["SELECT c.id FROM (SELECT c.id FROM r AS c) AS c"],
                    &["MaterializedCteExec"],
                ),
                (
                    "SELECT DISTINCT ON (val) json_get_str(val) AS j, id FROM t ORDER BY val, id DESC",
                    vec!["SELECT t.id, t.val FROM t"],
                    &["first_value(j) ORDER BY [t.val ASC NULLS LAST, t.id DESC NULLS FIRST]"],
                ),
                (
                    "SELECT t.id, u.id FROM t ASOF JOIN u MATCH_CONDITION (t.id > u.id)",
                    vec![
                        "SELECT t.id FROM t ORDER BY t.id ASC NULLS FIRST",
                        "SELECT u.id FROM u ORDER BY u.id ASC NULLS FIRST",
                    ],
                    &["AsOfJoinExec"],
                ),
                (
                    "SELECT t.id FROM t ASOF JOIN u MATCH_CONDITION (t.id > u.id) \
                  WHERE EXISTS (SELECT 1 FROM t c WHERE c.id = u.id)",
                    vec![
                        "SELECT t.id FROM t ORDER BY t.id ASC NULLS FIRST",
                        "SELECT u.id FROM u ORDER BY u.id ASC NULLS FIRST",
                        "SELECT c.id, c.val FROM t AS c",
                    ],
                    &["join_type=LeftSemi", "AsOfJoinExec"],
                ),
                (
                    "WITH c AS MATERIALIZED (SELECT id FROM t WHERE id > CAST(1 AS INT)) \
                  SELECT x.id FROM c x JOIN c y ON x.id = y.id",
                    vec![
                        "SELECT c.id FROM (SELECT c.id FROM t AS c WHERE (c.id > CAST(1 AS INTEGER))) AS c",
                    ],
                    &["MaterializedCteExec"],
                ),
                (
                    "SELECT id, (WITH c AS MATERIALIZED (SELECT id FROM u) \
                  SELECT max(c.id) FROM c JOIN c d ON c.id = d.id) AS top FROM t",
                    vec![
                        "SELECT t.id FROM t",
                        "SELECT c.id FROM (SELECT c.id FROM u AS c) AS c",
                    ],
                    &["MaterializedCteExec"],
                ),
                (
                    "SELECT t.id, g.value FROM t CROSS JOIN LATERAL generate_series(3, CAST(t.id AS BIGINT)) AS g",
                    vec!["SELECT t.id, t.val FROM t"],
                    &["TableFunctionExec"],
                ),
            ] {
                let plan = ctx.sql(sql).await.expect(sql).create_physical_plan().await;
                let plan = match plan {
                    Ok(plan) => plan,
                    Err(e) => {
                        mismatches.push(format!("{sql}\n  {e}"));
                        continue;
                    }
                };
                let rendered = rendered(&plan);
                // In plan order, which tells the left input of an ASOF JOIN from the right.
                let remote = all_pushed_sql(&plan);
                if remote != expected_remote || !nested(&rendered, runs) {
                    mismatches.push(format!("{sql}\n  remote SQL: {remote:?}\n{rendered}"));
                }
            }
            assert!(mismatches.is_empty(), "{}", mismatches.join("\n"));
        }

        /// The unparser writes a relation of no rows as a `SELECT` without a `FROM`, which
        /// returns a row or does not parse, so a plan that holds such a relation is not sent.
        #[tokio::test]
        async fn a_relation_of_no_rows_is_not_sent() {
            use datafusion::logical_expr::EmptyRelation;
            use datafusion::optimizer::AnalyzerRule;

            let ctx = context();
            register_silent(&ctx, RemoteTableRef::from(TableReference::bare("r")));
            let scan = ctx.table("r").await.expect("the table");
            let none = LogicalPlan::EmptyRelation(EmptyRelation {
                produce_one_row: false,
                schema: Arc::new(scan.schema().clone()),
            });
            let plan = LogicalPlanBuilder::from(scan.into_unoptimized_plan())
                .union(none)
                .expect("a union")
                .build()
                .expect("a plan");
            // The relation reaches the federation rule, which leaves it outside what it sends.
            // `exists` does not look into a federated node.
            let federated = federation_analyzer_rule()
                .analyze(plan.clone(), ctx.state().config_options())
                .expect("federate the plan");
            let is_none = |node: &LogicalPlan| {
                Ok(matches!(node, LogicalPlan::EmptyRelation(none) if !none.produce_one_row))
            };
            assert!(
                federated.exists(is_none).expect("walk the plan"),
                "{federated}"
            );
            let plan = ctx.execute_logical_plan(plan).await.expect("a dataframe");
            let plan = plan.create_physical_plan().await.expect("a physical plan");
            assert_eq!(
                all_pushed_sql(&plan),
                ["SELECT r.id, r.val FROM r"],
                "{}",
                rendered(&plan)
            );
        }

        fn sort_on(name: &str, index: usize) -> Vec<PhysicalSortExpr> {
            vec![PhysicalSortExpr::new(
                Arc::new(PhysicalColumn::new(name, index)),
                SortOptions::default(),
            )]
        }

        /// Whether `cast` takes a sort on `order` as `Exact`; it must never
        /// answer `Inexact`.
        fn takes(cast: &SchemaCastScanExec, order: &[PhysicalSortExpr]) -> bool {
            match cast.try_pushdown_sort(order).expect("try_pushdown_sort") {
                SortOrderPushdownResult::Exact { inner } => {
                    assert_eq!(
                        inner.properties().output_ordering().map(|o| o.to_vec()),
                        Some(order.to_vec()),
                        "an Exact answer must declare the ordering"
                    );
                    true
                }
                SortOrderPushdownResult::Inexact { .. } => {
                    panic!("expected Exact or Unsupported")
                }
                SortOrderPushdownResult::Unsupported => false,
            }
        }

        /// Regression test for the `datafusion-federation` fork's
        /// `SchemaCastScanExec::try_pushdown_sort`: it passes a sort to the scan
        /// beneath only on columns the cast leaves at their type. A cast can
        /// change how a column's values order, and a sort accepted on the
        /// remote's type would be declared as the order of the cast values,
        /// returning rows out of the requested order.
        #[test]
        fn a_schema_cast_passes_a_sort_only_on_columns_it_keeps_at_their_type() {
            let table = Arc::new(owned_test_sql_table());
            let plan = LogicalPlanBuilder::scan(
                "t",
                datafusion::datasource::provider_as_source(
                    Arc::clone(&table) as Arc<dyn TableProvider>
                ),
                None,
            )
            .expect("scan")
            .build()
            .expect("plan");
            let scan = || -> Arc<dyn ExecutionPlan> {
                Arc::new(VirtualExecutionPlan::new(
                    plan.clone(),
                    Arc::clone(&table) as Arc<dyn SQLExecutor>,
                    datafusion::common::Statistics::new_unknown(&table.schema()),
                    None,
                ))
            };

            let same = SchemaCastScanExec::new(scan(), table.schema());
            assert!(
                takes(&same, &sort_on("id", 0)),
                "a kept column passes the sort through"
            );

            let id_widened = SchemaCastScanExec::new(
                scan(),
                Arc::new(Schema::new(vec![
                    Field::new("id", DataType::Int64, false),
                    Field::new("val", DataType::Utf8, true),
                ])),
            );
            assert!(
                !takes(&id_widened, &sort_on("id", 0)),
                "a recast column must not take the sort"
            );
            assert!(
                takes(&id_widened, &sort_on("val", 1)),
                "a column the cast keeps still does"
            );
        }

        /// Registers `t` and `u`, `SqlTable`s on one remote that refuse
        /// `json_get_str`, so a join between them federates as one statement.
        fn register_shared_tables(ctx: &SessionContext) {
            let pool: Arc<dyn DbConnectionPool<(), &'static dyn ToString> + Send + Sync> =
                Arc::new(SharedContextPool {});
            let other = Arc::new(MemorySchemaProvider::new());
            ctx.catalog("datafusion")
                .expect("the default catalog")
                .register_schema("other", other)
                .expect("register a second schema");
            // `other.t` is the source's table `u`.
            for (name, remote) in [("t", "t"), ("u", "u"), ("other.t", "u")] {
                let table = shared_context_sql_table(&pool, remote);
                let schema = table.schema();
                let provider = create_spice_federated_table_provider(
                    table,
                    schema,
                    TableReference::bare(remote),
                    Some(deny_support(&["json_get_str"])),
                );
                ctx.register_table(name, Arc::new(provider))
                    .expect("register the federated table");
            }
        }

        /// Regression test for the fork patches that carry a limit into a
        /// federated scan: `datafusion-federation`'s `VirtualExecutionPlan::with_fetch`,
        /// passed through by `SchemaCastScanExec`, and `datafusion`'s
        /// `RepartitionExec::with_fetch`.
        ///
        /// Once the source refuses the projection that calls a Spice-only
        /// function, the analyzer federates the scan or join beneath it, and a
        /// `LIMIT` or `ORDER BY … LIMIT` sits above the refused projection.
        /// `DataFusion` hands the limit down through the projection and, for a
        /// sort, through the round-robin repartition it puts above a
        /// single-partition scan; the federated scan takes it into its SQL.
        /// Without the patches the remote is asked for every row, sorted.
        #[tokio::test]
        async fn a_limit_above_a_refused_projection_reaches_the_source() {
            let ctx = context();
            register_shared_tables(&ctx);
            let mut mismatches = vec![];
            // (statement, SQL the source receives, a node the local plan must
            // keep, a node it must not)
            for (sql, expected_remote, keeps, drops) in [
                (
                    "SELECT json_get_str(val) FROM t LIMIT 3",
                    "SELECT t.val FROM t LIMIT 3",
                    None,
                    Some("LimitExec"),
                ),
                (
                    "SELECT json_get_str(val) FROM t ORDER BY id LIMIT 3",
                    "SELECT t.id, t.val FROM t ORDER BY t.id ASC NULLS LAST LIMIT 3",
                    None,
                    Some("SortExec"),
                ),
                // The source returns the rows the offset skips as well, and the
                // offset is applied here.
                (
                    "SELECT json_get_str(val) FROM t ORDER BY id DESC LIMIT 3 OFFSET 2",
                    "SELECT t.id, t.val FROM t ORDER BY t.id DESC NULLS FIRST LIMIT 5",
                    Some("GlobalLimitExec: skip=2, fetch=3"),
                    Some("SortExec"),
                ),
                // The function above a join: the join federates, and so does the
                // limit, over the join's own select list.
                (
                    "SELECT json_get_str(t.val) FROM t JOIN u ON t.id = u.id LIMIT 3",
                    "SELECT t.id, t.val, u.id FROM t INNER JOIN u ON (t.id = u.id) LIMIT 3",
                    None,
                    Some("LimitExec"),
                ),
                (
                    "SELECT json_get_str(t.val), t.id, u.id FROM t JOIN u ON t.id = u.id LIMIT 3",
                    "SELECT t.id, t.val, u.id FROM t INNER JOIN u ON (t.id = u.id) LIMIT 3",
                    None,
                    Some("LimitExec"),
                ),
            ] {
                let plan = physical_plan(&ctx, sql).await;
                let rendered = rendered(&plan);
                let remote = all_pushed_sql(&plan);
                if remote != [expected_remote] {
                    mismatches.push(format!("{sql}\n  remote SQL: {remote:?}\n{rendered}"));
                }
                if keeps.is_some_and(|node| !rendered.contains(node)) {
                    mismatches.push(format!("{sql}\n  must keep {keeps:?}\n{rendered}"));
                }
                if drops.is_some_and(|node| rendered.contains(node)) {
                    mismatches.push(format!("{sql}\n  must not keep {drops:?}\n{rendered}"));
                }
            }
            assert!(mismatches.is_empty(), "{}", mismatches.join("\n"));
        }

        /// The limit stays above what it cannot cross, and out of the SQL when
        /// the remote could not take it as a `LIMIT`.
        #[tokio::test]
        async fn a_limit_stays_where_the_source_cannot_take_it() {
            let ctx = context();
            register_shared_tables(&ctx);
            let mut mismatches = vec![];
            for (sql, expected_remote) in [
                // A limit taken before the filter would keep rows the filter drops.
                (
                    "SELECT id FROM t WHERE json_get_str(val) = 'x' LIMIT 3",
                    "SELECT t.id, t.val FROM t",
                ),
                // The source cannot order by a value only Spice computes.
                (
                    "SELECT json_get_str(val) AS j FROM t ORDER BY j LIMIT 3",
                    "SELECT t.val FROM t",
                ),
                // Offset plus count is past the signed 64-bit `LIMIT` a source
                // takes (`PostgreSQL`: "bigint out of range"); each alone is not.
                (
                    "SELECT json_get_str(val) FROM t ORDER BY id \
                     LIMIT 9223372036854775807 OFFSET 9223372036854775807",
                    "SELECT t.id, t.val FROM t ORDER BY t.id ASC NULLS LAST",
                ),
            ] {
                let plan = physical_plan(&ctx, sql).await;
                let rendered = rendered(&plan);
                let remote = all_pushed_sql(&plan);
                if remote != [expected_remote] {
                    mismatches.push(format!("{sql}\n  remote SQL: {remote:?}\n{rendered}"));
                }
            }
            assert!(mismatches.is_empty(), "{}", mismatches.join("\n"));
        }
    }

    /// Scans and statements over datasets whose table has another name, or a
    /// longer one, at the source. `SQLite` holds the tables under both names, so
    /// it answers what the statement means and what the SQL sent for it returns.
    mod source_table_names {
        use super::*;
        use datafusion::execution::session_state::SessionStateBuilder;
        use datafusion::physical_plan::displayable;
        use datafusion_federation::FederatedQueryPlanner;
        use datafusion_federation::sql::{
            LogicalOptimizer, MultiPartTableReference, RemoteTable, SQLTable,
            federation_analyzer_rule,
        };
        use rusqlite::{config::DbConfig, types::Value};

        /// The rows of the dataset `t`, which the source calls something else.
        const T_ROWS: &str = "(1, 'a'), (2, 'b'), (3, 'c'), (4, NULL)";
        /// The rows of the dataset `u`.
        const U_ROWS: &str = "(1, 'b'), (2, 'b'), (3, 'd'), (5, 'a')";

        /// A statement's column names and its rows, sorted.
        type Answer = (Vec<String>, Vec<String>);

        /// Creates each `(table, rows)` in `SQLite` and runs `sql` over them.
        fn sqlite(tables: &[(&str, &str)], sql: &str) -> Result<Answer, String> {
            let conn = rusqlite::Connection::open_in_memory().expect("open SQLite");
            // An unknown name in double quotes is an error, not a string.
            conn.set_db_config(DbConfig::SQLITE_DBCONFIG_DQS_DML, false)
                .expect("refuse double-quoted strings");
            for (name, rows) in tables {
                if let Some((schema, _)) = name.split_once('.') {
                    conn.execute(&format!("ATTACH DATABASE ':memory:' AS {schema}"), [])
                        .expect("attach a schema");
                }
                conn.execute_batch(&format!(
                    "CREATE TABLE {name} (id INTEGER, val TEXT); INSERT INTO {name} VALUES {rows}"
                ))
                .expect("create a table");
            }
            let refused = |error: rusqlite::Error| format!("SQLite refused it: {error}");
            let mut statement = conn.prepare(sql).map_err(refused)?;
            let names: Vec<String> = statement
                .column_names()
                .into_iter()
                .map(str::to_string)
                .collect();
            let mut rows = statement
                .query_map([], |row| {
                    (0..names.len())
                        .map(|index| row.get::<_, Value>(index))
                        .collect::<Result<Vec<_>, _>>()
                        .map(|row| format!("{row:?}"))
                })
                .map_err(refused)?
                .collect::<Result<Vec<_>, _>>()
                .map_err(refused)?;
            // Only a statement that keeps the first rows of a sort says how its rows are ordered.
            if !sql.contains(" LIMIT ") {
                rows.sort();
            }
            Ok((names, rows))
        }

        /// A session where `t` and `u` are datasets over the tables `t_source`
        /// and `u_source` of one source.
        fn context(t_source: &str, u_source: &str) -> SessionContext {
            let state = SessionStateBuilder::new()
                .with_default_features()
                .with_analyzer_rule(Arc::new(federation_analyzer_rule()))
                .with_query_planner(Arc::new(FederatedQueryPlanner::new()))
                .build();
            let ctx = SessionContext::new_with_state(state);
            let pool: Arc<dyn DbConnectionPool<(), &'static dyn ToString> + Send + Sync> =
                Arc::new(SharedContextPool {});
            for (name, source) in [("t", t_source), ("u", u_source)] {
                let table = shared_context_sql_table(&pool, name);
                let schema = table.schema();
                let provider = create_spice_federated_table_provider(
                    table,
                    schema,
                    TableReference::bare(source),
                    None,
                );
                ctx.register_table(name, Arc::new(provider))
                    .expect("register the federated table");
            }
            ctx
        }

        /// The one statement `sql` sends to the source.
        async fn sent(ctx: &SessionContext, sql: &str) -> Result<String, String> {
            let plan = ctx.sql(sql).await.map_err(|e| e.to_string())?;
            let plan = plan
                .create_physical_plan()
                .await
                .map_err(|e| e.to_string())?;
            match all_pushed_sql(&plan).as_slice() {
                [sent] => Ok(sent.clone()),
                sent => Err(format!(
                    "it did not reach the source as one statement: {sent:?}"
                )),
            }
        }

        /// Sends each of `statements` over the datasets `t` and `u` to a source
        /// that calls their tables `t_source` and `u_source`, and demands the
        /// answer the statement has over tables named `t` and `u`. `answer` picks
        /// what to compare.
        async fn assert_source_answers<T: PartialEq + std::fmt::Debug>(
            (t_source, u_source): (&str, &str),
            statements: &[&str],
            answer: impl Fn(Answer) -> T,
        ) {
            let ctx = context(t_source, u_source);
            let mut mismatches = vec![];
            for sql in statements {
                let expected = sqlite(&[("t", T_ROWS), ("u", U_ROWS)], sql)
                    .map_or_else(|e| panic!("{sql}: {e}"), &answer);
                let sent = match sent(&ctx, sql).await {
                    Ok(sent) => sent,
                    Err(e) => {
                        mismatches.push(format!("{sql}\n  {e}"));
                        continue;
                    }
                };
                let actual = sqlite(&[(t_source, T_ROWS), (u_source, U_ROWS)], &sent).map(&answer);
                if actual.as_ref() != Ok(&expected) {
                    mismatches.push(format!(
                        "{sql}\n  sent:     {sent}\n  answered: {actual:?}\n  expected: {expected:?}"
                    ));
                }
            }
            assert!(mismatches.is_empty(), "{}", mismatches.join("\n"));
        }

        /// A correlated reference moves to the source's name with its table, and
        /// stays bound to the query block it names. The source calls each
        /// dataset by the other's name, so a reference left behind binds to the
        /// subquery's own table and the source answers other rows without an
        /// error.
        #[tokio::test]
        async fn a_correlated_reference_moves_to_the_source_name_with_its_table() {
            assert_source_answers(
                ("u", "t"),
                &[
                    "SELECT id FROM t WHERE EXISTS (SELECT 1 FROM u WHERE u.val = t.val)",
                    "SELECT id FROM t WHERE NOT EXISTS (SELECT 1 FROM u WHERE u.val = t.val)",
                    "SELECT id FROM t WHERE id = (SELECT max(u.id) FROM u WHERE u.val = t.val)",
                    "SELECT id FROM t WHERE id IN (SELECT u.id FROM u WHERE u.val = t.val)",
                ],
                |(_, rows)| rows,
            )
            .await;
        }

        /// A correlated reference to a computed output of a derived table keeps
        /// that output's name: only the derived table's own scan is renamed.
        #[tokio::test]
        async fn a_correlated_reference_to_a_computed_output_keeps_its_name() {
            assert_source_answers(("t_source", "u_source"), &[
                "SELECT t.n FROM (SELECT id + 1 AS n FROM t) t WHERE EXISTS (SELECT 1 FROM u WHERE u.id = t.n)",
            ], |(_, rows)| rows).await;
        }

        /// Renaming a table to the source's name keeps every output name and
        /// alias, also one that spells the dataset's name, and a computed column
        /// still resolves in the query around it.
        #[tokio::test]
        async fn output_names_and_aliases_survive_the_source_name() {
            assert_source_answers(("t_source", "u_source"), &[
                r#"SELECT id AS "t.id" FROM t"#,
                r#"SELECT id + 1 AS "t.id" FROM t"#,
                r#"SELECT val AS "t" FROM t"#,
                r#"SELECT sum(id) AS "sum(t.id)" FROM t"#,
                r#"SELECT "t.id" FROM (SELECT id + 1 AS "t.id" FROM t) AS d"#,
                // These sorts name an output, with no table before the name.
                r#"SELECT id + 1 AS "t.id" FROM t ORDER BY "t.id" DESC LIMIT 2"#,
                r#"SELECT val, sum(id) AS "sum(t.id)" FROM t GROUP BY val ORDER BY "sum(t.id)" DESC LIMIT 1"#,
            ], |answer| answer).await;
        }

        /// Every clause that names a column follows its table to the source's name:
        /// join keys, filters, groups, aggregates, windows, sorts and set operations.
        #[tokio::test]
        async fn every_clause_moves_to_the_source_name_with_its_table() {
            assert_source_answers(("t_source", "u_source"), &[
                "SELECT t.id, u.val FROM t JOIN u ON t.id = u.id AND t.val < u.val",
                "SELECT a.id, b.val FROM t AS a JOIN u AS b ON a.id = b.id WHERE a.val <> 'b'",
                "SELECT u.val, count(t.id) AS n FROM t JOIN u ON t.id = u.id GROUP BY u.val HAVING count(t.id) > 1",
                "SELECT t.id FROM t LEFT JOIN u ON t.val = u.val WHERE u.id IS NULL",
                "SELECT t.id, row_number() OVER (ORDER BY t.id DESC) AS n FROM t",
                "SELECT t.id FROM t ORDER BY t.id DESC LIMIT 2",
                "SELECT max(t.id) FROM t",
                "SELECT t.val FROM t UNION ALL SELECT u.val FROM u",
            ], |(_, rows)| rows).await;
        }

        /// `WHERE FALSE` keeps no row. The unparser writes a relation of no rows as a
        /// `SELECT` without a `FROM`, which returns one, so it stays a filter.
        #[tokio::test]
        async fn where_false_returns_no_row() {
            assert_source_answers(("t_source", "u_source"), &[
                "SELECT id FROM t UNION ALL SELECT 99 AS id FROM t WHERE FALSE",
                "SELECT id FROM t WHERE EXISTS (SELECT 1 FROM u WHERE FALSE)",
                "SELECT id FROM t WHERE val NOT IN (SELECT val FROM u WHERE FALSE)",
                "SELECT t.id, b.id AS b_id FROM t LEFT JOIN (SELECT id FROM u WHERE FALSE) b ON t.id = b.id",
                "SELECT id FROM t WHERE id > 1 AND FALSE",
            ], |(_, rows)| rows).await;
        }

        /// A statement whose only tables are inside a subquery reaches the source
        /// whole, not as one scan for each row of the relation around it.
        #[tokio::test]
        async fn tables_only_inside_a_subquery_are_sent_with_the_statement() {
            assert_source_answers(
                ("t_source", "u_source"),
                &[
                    "WITH keys AS (SELECT 1 AS k UNION ALL SELECT 2 AS k) \
                 SELECT keys.k, (SELECT count(*) FROM u WHERE u.id > keys.k) AS n FROM keys",
                    "SELECT 1 AS one WHERE EXISTS (SELECT 1 FROM t WHERE t.id > 1)",
                ],
                |(_, rows)| rows,
            )
            .await;
        }

        /// A filter over a derived table applies to that table's output, above its
        /// aggregate, limit or computed column, and names it by its alias.
        #[tokio::test]
        async fn a_filter_over_a_derived_table_stays_above_it() {
            assert_source_answers(("t_source", "u_source"), &[
                "SELECT s.val FROM (SELECT val, count(*) AS n FROM u GROUP BY val) AS s WHERE s.n > 1",
                "SELECT s.id FROM (SELECT id, val FROM t ORDER BY id LIMIT 2) AS s WHERE s.id > 1",
                "SELECT s.n FROM (SELECT id + 1 AS n, val FROM t) AS s WHERE s.n > 2",
                "SELECT s.id FROM (SELECT id, val FROM t) AS s JOIN u ON s.id = u.id WHERE s.val = 'b'",
                "SELECT x.id FROM (SELECT s.id, s.val FROM (SELECT id, val FROM t) AS s WHERE s.id > 1) AS x WHERE x.val = 'c'",
            ], |(_, rows)| rows).await;
        }

        /// A `SqlTable` answers for its engine that an `ASOF JOIN`, a `MATERIALIZED` CTE
        /// and `AT TIME ZONE` are not to be sent, whatever federation makes of them.
        #[tokio::test]
        async fn a_sql_table_refuses_what_only_datafusion_runs() {
            let ctx = context("t_source", "u_source");
            ctx.sql("SET datafusion.sql_parser.dialect = 'PostgreSQL'")
                .await
                .expect("a dialect with MATERIALIZED");
            let mut mismatches = vec![];
            for (sql, sends) in [
                ("SELECT t.id FROM t JOIN u ON t.id > u.id", true),
                (
                    "SELECT t.id FROM t ASOF JOIN u MATCH_CONDITION (t.id > u.id)",
                    false,
                ),
                (
                    "WITH c AS MATERIALIZED (SELECT id FROM t) SELECT id FROM c",
                    false,
                ),
                (
                    "SELECT id FROM t WHERE now() AT TIME ZONE 'Asia/Seoul' > TIMESTAMP '2026-12-05'",
                    false,
                ),
            ] {
                let plan = ctx.sql(sql).await.expect(sql).into_unoptimized_plan();
                if test_executor().can_execute_plan(&plan) != sends {
                    mismatches.push(sql);
                }
            }
            assert_eq!(mismatches, Vec::<&str>::new());
        }

        /// A scan names its table with every part of the name it was given.
        /// `SQLite` holds a table of the same name in its default schema, which
        /// a scan that drops the schema reads instead.
        #[tokio::test]
        async fn a_scan_names_its_table_with_every_part() {
            #[expect(
                clippy::disallowed_methods,
                reason = "test fixture over a mock pool: the scans name no function"
            )]
            fn scan_table(reference: TableReference) -> FederatedTableProviderAdaptor {
                let pool: Arc<dyn DbConnectionPool<(), &'static dyn ToString> + Send + Sync> =
                    Arc::new(MockPool {});
                let table = SqlTable::new_with_schema(
                    "test",
                    &pool,
                    owned_test_sql_table().schema(),
                    reference.clone(),
                    None,
                )
                .with_dialect(Arc::new(PostgreSqlDialect {}));
                let schema = table.schema();
                create_spice_federated_table_provider(table, schema, reference, None)
            }

            let state = SessionContext::new().state();
            let mut sent = vec![];
            for reference in [
                TableReference::bare("t"),
                TableReference::partial("sales", "t"),
                TableReference::full("db", "sales", "t"),
            ] {
                let plan = scan_table(reference)
                    .scan(&state, None, &[], None)
                    .await
                    .expect("plan the scan");
                sent.push(pushed_sql(&plan));
            }
            assert_eq!(
                sent,
                [
                    r#"SELECT "id", "val" FROM "t""#,
                    r#"SELECT "id", "val" FROM "sales"."t""#,
                    r#"SELECT "id", "val" FROM "db"."sales"."t""#,
                ]
            );

            let tables = [("t", "(9, 'other schema')"), ("sales.t", T_ROWS)];
            assert_eq!(
                sqlite(&tables, &sent[1]),
                sqlite(&[("t", T_ROWS)], "SELECT id, val FROM t"),
                "the scan has to read the table in the schema it names"
            );
        }

        /// A scan can be handed a filter the source refused: the accelerated
        /// fallback and an `INSERT ... SELECT` pass filters no pushdown check
        /// saw. The scan keeps that filter out of the SQL, where the source would
        /// fail on it or read it differently, and applies it, the projection and
        /// the limit above the rows the source returns.
        #[tokio::test]
        async fn a_scan_applies_a_filter_the_source_refused_above_its_sql() {
            let table = owned_test_sql_table();
            let schema = table.schema();
            let provider = create_spice_federated_table_provider(
                table,
                schema,
                TableReference::bare("t"),
                Some(deny_support(&["json_get_str"])),
            );
            let refused = Expr::ScalarFunction(ScalarFunction::new_udf(
                stub_udf("json_get_str"),
                vec![col("val")],
            ))
            .eq(lit("x"));
            let accepted = col("id").gt(lit(1_i32));
            let state = SessionContext::new().state();

            let plan = provider
                .scan(&state, Some(&[0]), &[refused, accepted.clone()], Some(5))
                .await
                .expect("plan the scan with a refused filter");
            let rendered = displayable(plan.as_ref()).indent(true).to_string();
            let nodes: Vec<&str> = rendered.lines().map(str::trim).collect();
            assert_eq!(
                nodes,
                [
                    "GlobalLimitExec: skip=0, fetch=5",
                    "CoalescePartitionsExec",
                    "ProjectionExec: expr=[id@0 as id]",
                    "FilterExec: json_get_str(val@1) = x",
                    "SqlExec sql=SELECT id, val FROM t WHERE (id > 1)",
                ]
            );

            // With nothing refused, the whole scan is the source's.
            let plan = provider
                .scan(&state, Some(&[0]), &[accepted], Some(5))
                .await
                .expect("plan the scan with an accepted filter");
            assert_eq!(
                displayable(plan.as_ref()).indent(true).to_string().trim(),
                "SqlExec sql=SELECT id FROM t WHERE (id > 1) LIMIT 5"
            );
        }

        /// Runs the statements it is sent on a source that is a `DataFusion` session.
        struct SessionSource(SessionContext);

        #[async_trait]
        impl SQLExecutor for SessionSource {
            fn name(&self) -> &'static str {
                "session"
            }

            fn compute_context(&self) -> Option<String> {
                Some("session".to_string())
            }

            fn dialect(&self) -> Arc<dyn Dialect> {
                Arc::new(DefaultDialect {})
            }

            fn execute(
                &self,
                query: &str,
                schema: SchemaRef,
                _filters: &[Arc<dyn datafusion::physical_plan::PhysicalExpr>],
            ) -> DataFusionResult<datafusion::physical_plan::SendableRecordBatchStream>
            {
                use futures::TryStreamExt;

                let (source, query) = (self.0.clone(), query.to_string());
                let rows = async move { source.sql(&query).await?.execute_stream().await };
                Ok(Box::pin(
                    datafusion::physical_plan::stream::RecordBatchStreamAdapter::new(
                        schema,
                        futures::stream::once(rows).try_flatten(),
                    ),
                ))
            }

            async fn table_names(&self) -> DataFusionResult<Vec<String>> {
                Err(DataFusionError::NotImplemented("queries only".to_string()))
            }

            async fn get_table_schema(&self, _table_name: &str) -> DataFusionResult<SchemaRef> {
                Err(DataFusionError::NotImplemented("queries only".to_string()))
            }
        }

        /// A table that keeps the plan its own optimizer receives, which is the plan the
        /// statement for the source is written from.
        #[derive(Debug)]
        struct WatchedTable {
            table: RemoteTable,
            received: Arc<parking_lot::Mutex<Option<LogicalPlan>>>,
        }

        impl SQLTable for WatchedTable {
            fn as_any(&self) -> &dyn Any {
                self
            }

            fn table_reference(&self) -> MultiPartTableReference {
                SQLTable::table_reference(&self.table)
            }

            fn schema(&self) -> SchemaRef {
                SQLTable::schema(&self.table)
            }

            fn logical_optimizer(&self) -> Option<LogicalOptimizer> {
                let received = Arc::clone(&self.received);
                Some(Box::new(move |plan| {
                    *received.lock() = Some(plan.clone());
                    Ok(plan)
                }))
            }
        }

        /// An `UNNEST` over a dataset the source calls something else moves to the source's
        /// name in every column it names, and the columns beside it keep their metadata.
        #[tokio::test]
        async fn an_unnest_moves_to_the_source_name_and_keeps_metadata() {
            use datafusion::common::metadata::FieldMetadata;
            use datafusion::prelude::ident;
            use std::collections::HashMap;

            let source = SessionContext::new();
            source
                .sql(
                    r#"CREATE TABLE t_source AS SELECT column1 AS "Id", column2 AS "Tags"
                       FROM (VALUES (1, ['a', 'b']), (2, ['c']))"#,
                )
                .await
                .expect("create the source's table");
            let schema = source
                .table_provider("t_source")
                .await
                .expect("the source's table")
                .schema();
            let received = Arc::new(parking_lot::Mutex::new(None));
            let table = WatchedTable {
                table: RemoteTable::new(TableReference::bare("t_source").into(), schema),
                received: Arc::clone(&received),
            };
            let provider = Arc::new(SQLFederationProvider::new(Arc::new(SessionSource(source))));
            let ctx = context("t_source", "u_source");
            ctx.deregister_table("t").expect("replace the dataset `t`");
            ctx.register_table(
                "t",
                Arc::new(FederatedTableProviderAdaptor::new(Arc::new(
                    SQLTableSource::new_with_table(provider, Arc::new(table)),
                ))),
            )
            .expect("register the federated table");

            let sql = r#"SELECT "Id", unnest("Tags") AS "Tag" FROM t"#;
            assert_eq!(
                sent(&ctx, sql).await.as_deref(),
                Ok(r#"SELECT t_source."Id", UNNEST(t_source."Tags") AS "Tag" FROM t_source"#)
            );
            let answer = rows_read_back(&ctx, sql).await.expect("run the query");
            let expected = [("1", "a"), ("1", "b"), ("2", "c")]
                .map(|(id, tag)| vec![Some(id.to_string()), Some(tag.to_string())]);
            assert_eq!(answer, expected);
            let unnest = unnest_of(received.lock().take());
            assert_eq!(
                unnest.exec_columns,
                [Column::from_name("__unnest_placeholder(t_source.Tags)")]
            );
            assert_eq!(
                unnest.schema.field_names(),
                ["t_source.Id", "__unnest_placeholder(t_source.Tags,depth=1)"]
            );

            // SQL cannot give a column metadata, so this plan is built.
            let metadata = HashMap::from([("unit".to_string(), "count".to_string())]);
            let plan = ctx
                .table("t")
                .await
                .expect("read the dataset")
                .into_unoptimized_plan();
            let plan = LogicalPlanBuilder::from(plan)
                .project(vec![
                    ident("Id")
                        .alias_with_metadata("Id", Some(FieldMetadata::from(metadata.clone()))),
                    ident("Tags").alias("__unnest_placeholder(t.Tags)"),
                ])
                .expect("project the id with its metadata and the list under its placeholder name")
                .unnest_column(Column::from_name("__unnest_placeholder(t.Tags)"))
                .expect("unnest the list column")
                .project(vec![
                    ident("Id"),
                    ident("__unnest_placeholder(t.Tags)").alias("Tag"),
                ])
                .expect("project the unnested column under its alias")
                .build()
                .expect("build the plan over the dataset");
            let frame = ctx
                .execute_logical_plan(plan)
                .await
                .expect("plan the query on the source");
            assert_eq!(
                rows_of(&frame.collect().await.expect("run the plan")),
                expected
            );
            let unnest = unnest_of(received.lock().take());
            assert_eq!(unnest.schema.field(0).metadata(), &metadata);
        }

        /// The one `UNNEST` of the plan a source's optimizer received.
        fn unnest_of(plan: Option<LogicalPlan>) -> datafusion::logical_expr::Unnest {
            let plan = plan.expect("the statement was written from a plan");
            let mut unnests = vec![];
            plan.apply(|node| {
                if let LogicalPlan::Unnest(unnest) = node {
                    unnests.push(unnest.clone());
                }
                Ok(TreeNodeRecursion::Continue)
            })
            .expect("walk the plan");
            assert_eq!(unnests.len(), 1, "{}", plan.display_indent());
            unnests.remove(0)
        }
    }

    /// A scan takes a filter only when it can write it as SQL that names its own table:
    /// not one with a subquery or a reference to an outer query, whose tables the
    /// scan does not have, and not one with a value the dialect has no SQL for.
    #[test]
    fn a_scan_refuses_a_filter_it_cannot_write() {
        use datafusion::logical_expr::{TableProviderFilterPushDown, in_subquery, out_ref_col};

        let table = owned_test_sql_table();
        let subquery = Arc::new(
            scan_named("other", vec![Field::new("id", DataType::Int32, false)])
                .build()
                .expect("build the subquery"),
        );
        let refused = [
            in_subquery(col("id"), Arc::clone(&subquery)),
            exists(subquery),
            col("id").eq(out_ref_col(DataType::Int32, "other.id")),
            col("id").eq(lit(ScalarValue::DurationSecond(Some(1)))),
        ];
        let taken = [col("id").eq(lit(1_i32)), col("val").is_not_null()];
        let verdict = |filter: &Expr| {
            TableProvider::supports_filters_pushdown(&table, &[filter]).expect("pushdown verdict")
        };
        let mismatches: Vec<String> = refused
            .iter()
            .map(|filter| (filter, TableProviderFilterPushDown::Unsupported))
            .chain(
                taken
                    .iter()
                    .map(|filter| (filter, TableProviderFilterPushDown::Exact)),
            )
            .filter(|(filter, expected)| verdict(filter) != [expected.clone()])
            .map(|(filter, expected)| format!("{filter} is not {expected:?}"))
            .collect();
        assert!(mismatches.is_empty(), "{}", mismatches.join("\n"));
    }

    /// `PostgreSQL` has no timestamp type that names a zone, and reads text with an
    /// offset as a local time beside a column without one. A scan sends the instant
    /// `DataFusion` reads, midnight of 5 December in Seoul being 15:00 UTC of the 4th,
    /// or keeps the filter local. An engine without such a rule gets no `AT TIME ZONE`.
    #[test]
    fn a_zoned_time_is_sent_as_its_instant_or_stays_local() {
        use datafusion::functions::datetime::timezone;
        use datafusion::logical_expr::TableProviderFilterPushDown;
        use datafusion_table_providers::sql::sql_provider_datafusion::expr::Engine;
        use datafusion_table_providers::util::zoned_timestamps::ZonedTimestamps;

        let timestamp =
            |zone: Option<&str>| DataType::Timestamp(TimeUnit::Nanosecond, zone.map(Arc::from));
        #[expect(
            clippy::disallowed_methods,
            reason = "test fixture over a mock pool: the filters name no Spice function"
        )]
        let table = |engine: Option<Engine>, dialect: Arc<dyn Dialect + Send + Sync>| {
            let pool: Arc<dyn DbConnectionPool<(), &'static dyn ToString> + Send + Sync> =
                Arc::new(MockPool {});
            let schema = Arc::new(Schema::new(vec![
                Field::new("ts", timestamp(Some("UTC")), true),
                Field::new("nts", timestamp(None), true),
            ]));
            SqlTable::new_with_schema("test", &pool, schema, TableReference::bare("t"), engine)
                .with_dialect(dialect)
        };
        let postgres = table(Some(Engine::Postgres), Arc::new(PostgreSqlDialect {}))
            .with_zoned_timestamps(Some(ZonedTimestamps::postgres()));
        // A server that is not known to be PostgreSQL.
        let unknown = table(Some(Engine::Postgres), Arc::new(PostgreSqlDialect {}));
        let sqlite = table(Some(Engine::SQLite), Arc::new(SqliteDialect {}));

        let in_seoul = cast(col("ts"), timestamp(Some("Asia/Seoul"))).gt_eq(lit("2026-12-05"));
        let with_offset = col("nts").lt(lit("2026-12-05T00:00:00+09:00"));
        // PostgreSQL would round the half microsecond.
        let finer = col("nts").lt(lit("2026-12-05T00:00:00.0000005+09:00"));
        let local_time = Expr::ScalarFunction(ScalarFunction::new_udf(
            timezone(),
            vec![lit("Asia/Seoul"), col("ts")],
        ))
        .eq(lit(ScalarValue::TimestampNanosecond(Some(0), None)));
        let mut mismatches = vec![];
        for (engine, table, filter, expected) in [
            (
                "postgres",
                &postgres,
                &in_seoul,
                Some(r#""ts" >= CAST('2026-12-04T15:00:00+00:00' AS TIMESTAMP WITH TIME ZONE)"#),
            ),
            ("unknown", &unknown, &in_seoul, None),
            (
                "postgres",
                &postgres,
                &with_offset,
                Some(r#""nts" < '2026-12-04 15:00:00'"#),
            ),
            ("postgres", &postgres, &finer, None),
            ("sqlite", &sqlite, &local_time, None),
        ] {
            let verdict = TableProvider::supports_filters_pushdown(table, &[filter])
                .expect("pushdown verdict");
            let sent = table
                .scan_to_sql(None, std::slice::from_ref(filter), None)
                .map_err(|error| error.to_string());
            let as_expected = if let Some(sql) = expected {
                let sql = format!(r#"SELECT "ts", "nts" FROM "t" WHERE ({sql})"#);
                verdict == [TableProviderFilterPushDown::Exact] && sent == Ok(sql)
            } else {
                let refusal = format!("The source cannot evaluate the filter {filter}");
                verdict == [TableProviderFilterPushDown::Unsupported]
                    && sent.as_ref().is_err_and(|error| error.contains(&refusal))
            };
            if !as_expected {
                mismatches.push(format!("{engine}: {filter}: {verdict:?}, sent {sent:?}"));
            }
        }
        assert!(mismatches.is_empty(), "{}", mismatches.join("\n"));
    }

    /// A date literal names the same day in either Arrow type: `Date32` counts days
    /// and `Date64` milliseconds, and a day before 1901-12-13 or after 2038-01-19
    /// does not fit in 32 bits of seconds.
    #[test]
    fn a_date_literal_names_its_day_in_either_date_type() {
        use datafusion_table_providers::sql::sql_provider_datafusion::expr::{
            Engine, to_sql_with_engine,
        };

        let conn = rusqlite::Connection::open_in_memory().expect("open SQLite");
        let mut mismatches = vec![];
        for day in ["1850-03-10", "1969-12-31", "1970-01-02", "2100-06-15"] {
            let days: i32 = conn
                .query_row(
                    "SELECT CAST(julianday(?1) - julianday('1970-01-01') AS INTEGER)",
                    [day],
                    |row| row.get(0),
                )
                .expect("SQLite counts the days");
            for value in [
                ScalarValue::Date32(Some(days)),
                ScalarValue::Date64(Some(i64::from(days) * 86_400_000)),
            ] {
                let literal = to_sql_with_engine(&lit(value.clone()), Some(Engine::SQLite))
                    .expect("render the date literal");
                let named: Option<String> = conn
                    .query_row(&format!("SELECT {literal}"), [], |row| row.get(0))
                    .expect("SQLite reads the date literal");
                if named.as_deref() != Some(day) {
                    mismatches.push(format!("{day}: {value:?} as {literal} names {named:?}"));
                }
            }
        }
        assert!(mismatches.is_empty(), "{}", mismatches.join("\n"));
    }

    /// MySQL's bare `DATETIME` keeps no fractional seconds, so a timestamp
    /// pushed down as `CAST('… .5' AS DATETIME)` compares against the whole
    /// second and a filter on a fractional-second value selects the wrong rows
    /// (#14929). The cast names the precision of the literal's unit, at most the
    /// six digits MySQL holds, and longer literals are cut to six, not rounded.
    #[test]
    fn a_mysql_timestamp_literal_keeps_its_fractional_seconds() {
        let unparser = Unparser::new(&MySqlDialect {});
        let render = |value: ScalarValue| {
            unparser
                .expr_to_sql(&lit(value))
                .expect("unparse timestamp literal")
                .to_string()
        };
        // 1994-06-15 12:30:00 UTC plus a fraction, in each unit.
        assert_eq!(
            render(ScalarValue::TimestampNanosecond(
                Some(771_683_400_500_000_000),
                None
            )),
            "CAST('1994-06-15 12:30:00.500' AS DATETIME(6))"
        );
        assert_eq!(
            render(ScalarValue::TimestampNanosecond(
                Some(771_683_400_123_456_789),
                None
            )),
            "CAST('1994-06-15 12:30:00.123456' AS DATETIME(6))"
        );
        assert_eq!(
            render(ScalarValue::TimestampMillisecond(
                Some(771_683_400_500),
                None
            )),
            "CAST('1994-06-15 12:30:00.500' AS DATETIME(3))"
        );
        assert_eq!(
            render(ScalarValue::TimestampSecond(Some(771_683_400), None)),
            "CAST('1994-06-15 12:30:00' AS DATETIME)"
        );
    }

    /// Creates the same tables in `SQLite`, with these rows, and in `DataFusion`, empty.
    async fn sqlite_and_datafusion(
        setup: &[(&str, &str)],
    ) -> (rusqlite::Connection, SessionContext) {
        let sqlite = rusqlite::Connection::open_in_memory().expect("open SQLite");
        let ctx = SessionContext::new();
        for (table, rows) in setup {
            sqlite
                .execute_batch(&format!("CREATE {table}; {rows};"))
                .unwrap_or_else(|error| panic!("SQLite refused {table}: {error}"));
            ctx.sql(&format!("CREATE {table}"))
                .await
                .unwrap_or_else(|error| panic!("DataFusion refused {table}: {error}"));
        }
        (sqlite, ctx)
    }

    /// The rows `SQLite` returns for `sql`, sorted.
    fn sqlite_answer(sqlite: &rusqlite::Connection, sql: &str) -> Vec<String> {
        let mut rows = ordered_sqlite_answer(sqlite, sql);
        rows.sort_unstable();
        rows
    }

    /// The rows `SQLite` returns for `sql`, in the order it returns them.
    fn ordered_sqlite_answer(sqlite: &rusqlite::Connection, sql: &str) -> Vec<String> {
        let mut statement = sqlite
            .prepare(sql)
            .unwrap_or_else(|error| panic!("SQLite refused {sql}: {error}"));
        let columns = statement.column_count();
        statement
            .query_map([], |row| {
                (0..columns)
                    .map(|column| Ok(format!("{:?}", row.get_ref(column)?)))
                    .collect::<rusqlite::Result<Vec<_>>>()
            })
            .and_then(Iterator::collect::<rusqlite::Result<Vec<_>>>)
            .unwrap_or_else(|error| panic!("SQLite failed on {sql}: {error}"))
            .into_iter()
            .map(|row| row.join(","))
            .collect()
    }

    /// spiceai/datafusion#357. The optimizer plans `NOT IN` over nullable values as a
    /// null-aware join, and its SQL dropped that flag, so the remote engine returned rows
    /// that a NULL excludes. `SQLite` answers the query as it was written and as it is sent.
    #[tokio::test]
    async fn a_federated_not_in_keeps_the_null_rules() {
        let (sqlite, ctx) = sqlite_and_datafusion(&[
            (
                "TABLE o (k INT, v INT)",
                "INSERT INTO o VALUES (1, 10), (2, 20), (3, 40), (4, NULL), (NULL, 20)",
            ),
            (
                "TABLE i (k INT, v INT)",
                "INSERT INTO i VALUES (1, NULL), (1, 11), (2, 30), (3, 40), (NULL, 20)",
            ),
            (
                "TABLE n (k INT, v INT)",
                "INSERT INTO n VALUES (1, 10), (2, 30)",
            ),
        ])
        .await;
        for (predicate, rows) in [
            ("o.v NOT IN (SELECT i.v FROM i)", 0),
            ("o.v NOT IN (SELECT n.v FROM n)", 3),
            ("o.v NOT IN (SELECT i.v FROM i WHERE i.k = o.k)", 3),
            ("o.v NOT IN (SELECT i.v FROM i WHERE i.k < o.k)", 2),
            ("(o.k, o.v) NOT IN (SELECT i.k, i.v FROM i)", 0),
            (
                "o.k = 1 OR o.v NOT IN (SELECT i.v FROM i WHERE i.k = o.k)",
                4,
            ),
        ] {
            let query = format!("SELECT o.k, o.v FROM o WHERE {predicate}");
            let plan = ctx
                .sql(&query)
                .await
                .and_then(datafusion::dataframe::DataFrame::into_optimized_plan)
                .unwrap_or_else(|error| panic!("plan {query}: {error}"));
            assert!(
                plan.to_string().contains("null_aware"),
                "the plan must have a null-aware join:\n{plan}"
            );
            let expected = sqlite_answer(&sqlite, &query);
            assert_eq!(expected.len(), rows, "{query}");
            let sent = unparse_with("sqlite", &SqliteDialect {}, &plan);
            assert_eq!(sqlite_answer(&sqlite, &sent), expected, "{query}\n{sent}");
        }
    }

    /// spiceai/datafusion#357. An operand lost its parentheses when it binds weaker than the
    /// operator beside it: `(NOT a) IN (b, c)` was sent as `NOT a IN (b, c)`, and `-(-x)` as the
    /// start of a comment. `SQLite` answers each expression as written and as it is sent.
    #[tokio::test]
    async fn a_federated_expression_keeps_the_parentheses_of_its_operands() {
        let truth = ["0", "1", "NULL"];
        let mut rows = Vec::new();
        for a in truth {
            for b in truth {
                for c in truth {
                    rows.push(format!(
                        "({}, {a}, {b}, {c}, {})",
                        rows.len(),
                        rows.len() * 7
                    ));
                }
            }
        }
        let (sqlite, ctx) = sqlite_and_datafusion(&[(
            "TABLE t (id INT, a BOOLEAN, b BOOLEAN, c BOOLEAN, x INT)",
            &format!("INSERT INTO t VALUES {}", rows.join(", ")),
        )])
        .await;
        for expression in [
            "(NOT a) IN (b)",
            "(NOT a) IN (b, c)",
            "(a = b) IN (c)",
            "(a OR b) IN (c)",
            "(NOT a) BETWEEN b AND c",
            "(NOT a) = b",
            "(a = b) = (NOT c)",
            "(a IS NULL) = (b < c)",
            "NOT ((a AND b) OR c)",
            "(a OR b) AND c",
            "(NOT a) IN (SELECT b FROM t AS s WHERE s.id IN (0, 4))",
            "x - (id - 3) > 20",
            "x - (id + 3) > 20",
            "-(-x) > 20",
            "x * (id - 3) > 20",
        ] {
            let query = format!("SELECT id FROM t WHERE {expression}");
            let plan = ctx
                .sql(&query)
                .await
                .unwrap_or_else(|error| panic!("plan {query}: {error}"))
                .into_unoptimized_plan();
            let expected = sqlite_answer(&sqlite, &query);
            assert!(!expected.is_empty(), "{query} must select rows");
            let sent = unparse_with("sqlite", &SqliteDialect {}, &plan);
            assert_eq!(sqlite_answer(&sqlite, &sent), expected, "{query}\n{sent}");
        }
    }

    /// spiceai/datafusion#357. `PostgreSQL` has no `array_has`. Its `array_positions` lists where
    /// an element is, and also finds a NULL, for which `array_has` is NULL.
    #[tokio::test]
    async fn array_has_is_written_with_a_function_that_postgres_has() {
        let ctx = SessionContext::new();
        ctx.sql("CREATE TABLE t (items BIGINT[], x BIGINT)")
            .await
            .expect("create the table");
        let plan = ctx
            .sql("SELECT x FROM t WHERE array_has(items, x)")
            .await
            .expect("the query plans")
            .into_unoptimized_plan();
        let sent = unparse_with("postgres", &PostgreSqlDialect {}, &plan);
        assert!(
            sent.contains(
                r#"CASE WHEN "t"."x" IS NOT NULL THEN cardinality(array_positions("t"."items", "t"."x")) > 0 END"#
            ),
            "{sent}"
        );
        assert!(!sent.contains("array_has"), "{sent}");
    }

    /// spiceai/datafusion#357. For a dialect that writes the arguments of a function through the
    /// public API, as Spice's do, the search for the reason that an expression has no SQL started
    /// again at each nested function, so planning time doubled with each level.
    #[tokio::test]
    async fn an_expression_without_sql_is_searched_once_for_the_reason() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        use datafusion::sql::sqlparser::ast;

        #[derive(Default)]
        struct Counting(AtomicUsize);

        impl Dialect for Counting {
            fn identifier_quote_style(&self, _: &str) -> Option<char> {
                Some('"')
            }

            fn scalar_function_to_sql_overrides(
                &self,
                unparser: &Unparser,
                name: &str,
                args: &[Expr],
            ) -> DataFusionResult<Option<ast::Expr>> {
                if name != "array_has" {
                    return Ok(None);
                }
                self.0.fetch_add(1, Ordering::Relaxed);
                let args = args.iter().map(|arg| unparser.expr_to_sql(arg));
                Ok(Some(ast::Expr::Tuple(
                    args.collect::<DataFusionResult<_>>()?,
                )))
            }
        }

        const DEPTH: usize = 14;
        let ctx = SessionContext::new();
        ctx.sql("CREATE TABLE t (flags BOOLEAN[], s VARCHAR)")
            .await
            .expect("create the table");
        let nested = format!(
            "{}CAST(s AS BYTEA) = CAST('a' AS BYTEA){}",
            "array_has(flags, ".repeat(DEPTH),
            ")".repeat(DEPTH)
        );
        let plan = ctx
            .sql(&format!("SELECT {nested} AS r FROM t"))
            .await
            .expect("the query plans")
            .into_unoptimized_plan();
        let counting = Counting::default();
        Unparser::new(&counting)
            .plan_to_sql(&plan)
            .expect_err("a cast to binary has no SQL");
        // One for the error, and one for each pair of functions.
        let renders = counting.0.load(Ordering::Relaxed);
        assert!(
            renders <= DEPTH + DEPTH * (DEPTH + 1) / 2,
            "{renders} renders for {DEPTH} nested functions"
        );
    }

    /// spiceai/datafusion#250. A mark that a projection over a join passes up is read in the
    /// enclosing query. The mark join was dropped, so nothing defined the mark there.
    #[test]
    fn a_mark_read_through_a_projection_over_a_join_is_refused() {
        let scan = |name: &str| {
            LogicalPlanBuilder::scan(
                name,
                table_source(vec![Field::new("id", DataType::Int32, true)]),
                None,
            )
            .unwrap_or_else(|error| panic!("scan {name}: {error}"))
        };
        let join = |left: LogicalPlanBuilder, right: LogicalPlan, kind, on: (&str, &str)| {
            left.join(right, kind, (vec![on.0], vec![on.1]), None)
                .expect("join")
        };
        let build = |plan: LogicalPlanBuilder| plan.build().expect("build");
        let marked = |columns: Vec<Expr>| {
            let marked = join(
                scan("b"),
                build(scan("c")),
                JoinType::LeftMark,
                ("b.id", "c.id"),
            );
            build(marked.project(columns).expect("project"))
        };

        let passed_up = join(
            scan("a"),
            marked(vec![col("b.id"), col("c.mark")]),
            JoinType::Left,
            ("a.id", "b.id"),
        );
        let plan = build(
            passed_up
                .filter(!col("c.mark"))
                .and_then(|plan| plan.project(vec![col("a.id")]))
                .expect("read the mark"),
        );
        let error = Unparser::new(&DuckDBDialect::new())
            .plan_to_sql(&plan)
            .expect_err("nothing would define the mark");
        assert!(error.to_string().contains("mark join"), "{error}");

        let left_behind = join(
            scan("a"),
            marked(vec![col("b.id")]),
            JoinType::Left,
            ("a.id", "b.id"),
        );
        let plan = build(
            left_behind
                .project(vec![col("a.id"), col("b.id")])
                .expect("project"),
        );
        let sql = unparse_with("duckdb", &DuckDBDialect::new(), &plan);
        assert!(!sql.contains("mark"), "{sql}");
    }

    /// spiceai/datafusion#357. A decoded Substrait plan of `ROLLUP` reads the grouping id
    /// through a projection, which the resolution of `grouping()` dropped, and a decoded
    /// `NOT IN` lost its NULL rules. The rows are those of the queries in `SQLite`, whose
    /// `UNION ALL` form stands in for the `ROLLUP` it does not have.
    #[tokio::test]
    async fn a_plan_sent_as_substrait_returns_the_same_rows() {
        use datafusion_substrait::logical_plan::{
            consumer::from_substrait_plan, producer::to_substrait_plan,
        };

        let ctx = SessionContext::new();
        for table in [
            "CREATE TABLE g(k INT, v INT) AS VALUES (1, 10), (1, 20), (2, 30)",
            "CREATE TABLE o(k INT, v INT) AS VALUES (1, 10), (2, 20), (3, 40), (4, NULL), (NULL, 20)",
            "CREATE TABLE i(k INT, v INT) AS VALUES (1, NULL), (1, 11), (2, 30), (3, 40), (NULL, 20)",
        ] {
            ctx.sql(table)
                .await
                .expect("the table plans")
                .collect()
                .await
                .expect("the table is created");
        }
        for (sql, optimized, expected) in [
            (
                "SELECT k, sum(v), grouping(k) FROM g GROUP BY ROLLUP (k)",
                false,
                vec!["1,30,0", "2,30,0", "NULL,60,1"],
            ),
            (
                "SELECT k, v FROM o WHERE v NOT IN (SELECT i.v FROM i WHERE i.k = o.k)",
                true,
                vec!["2,20", "4,NULL", "NULL,20"],
            ),
            (
                "SELECT k, v FROM o WHERE v NOT IN (SELECT i.v FROM i)",
                true,
                vec![],
            ),
            // The NULL is only on the left.
            (
                "SELECT k, v FROM o WHERE v NOT IN (SELECT i.v FROM i WHERE i.v IS NOT NULL)",
                true,
                vec!["1,10"],
            ),
        ] {
            let query = ctx.sql(sql).await.expect("the query plans");
            let plan = if optimized {
                let plan = query.into_optimized_plan().expect("the query optimizes");
                assert!(plan.to_string().contains("null_aware"), "{sql}:\n{plan}");
                plan
            } else {
                query.into_unoptimized_plan()
            };
            let sent = to_substrait_plan(&plan, &ctx.state())
                .unwrap_or_else(|error| panic!("encode {sql}: {error}"));
            let decoded = from_substrait_plan(&ctx.state(), &sent)
                .await
                .unwrap_or_else(|error| panic!("decode {sql}: {error}"));
            let batches = datafusion::dataframe::DataFrame::new(ctx.state(), decoded)
                .collect()
                .await
                .unwrap_or_else(|error| panic!("run the decoded {sql}: {error}"));
            let mut rows: Vec<String> = rows_of(&batches)
                .into_iter()
                .map(|row| {
                    let values = row.into_iter().map(|value| value.unwrap_or("NULL".into()));
                    values.collect::<Vec<String>>().join(",")
                })
                .collect();
            rows.sort_unstable();
            assert_eq!(rows, expected, "{sql}");
        }

        // Substrait has no join whose mark can be NULL, so a selected `NOT IN` is refused.
        let sql = "SELECT k, v NOT IN (SELECT i.v FROM i) FROM o";
        let query = ctx.sql(sql).await.expect("the query plans");
        let plan = query.into_optimized_plan().expect("the query optimizes");
        let error = to_substrait_plan(&plan, &ctx.state())
            .expect_err("the NULL of the mark would be lost")
            .to_string();
        assert!(
            error.contains("whose NULL result can be observed"),
            "{error}"
        );
    }

    /// The plan of `sql` before the optimizer rewrites it.
    async fn written_plan(ctx: &SessionContext, sql: &str) -> LogicalPlan {
        ctx.sql(sql)
            .await
            .unwrap_or_else(|error| panic!("plan {sql}: {error}"))
            .into_unoptimized_plan()
    }

    /// spiceai/datafusion#246. The qualifier of an `UNNEST` alias was removed as one that the
    /// `FROM` does not bind, which leaves `SELECT v, v`, and the qualifier of a struct field
    /// path was kept when a derived table hides it.
    #[tokio::test]
    async fn a_qualifier_that_an_unnest_alias_binds_is_kept() {
        use datafusion::sql::unparser::dialect::SnowflakeDialect;

        let ctx = SessionContext::new();
        let plan = written_plan(
            &ctx,
            "SELECT a.v, b.v FROM UNNEST([1, 2]) AS a(v) CROSS JOIN UNNEST([3, 4]) AS b(v)",
        )
        .await;
        let table_factor = CustomDialectBuilder::new()
            .with_unnest_as_table_factor(true)
            .build();
        assert_eq!(
            unparse_with("table factor", &table_factor, &plan),
            "SELECT a.v, b.v FROM UNNEST([1, 2]) AS a (v) CROSS JOIN UNNEST([3, 4]) AS b (v)"
        );
        assert_eq!(
            unparse_with("snowflake", &SnowflakeDialect::new(), &plan),
            r#"SELECT "a"."VALUE", "b"."VALUE" FROM LATERAL FLATTEN(INPUT => [1, 2]) AS "a" CROSS JOIN LATERAL FLATTEN(INPUT => [3, 4]) AS "b""#
        );
    }

    /// spiceai/datafusion#246. The path of a struct field lost the column it starts at, or kept
    /// the qualifier of a table that only the derived table below reads.
    #[test]
    fn a_struct_field_path_keeps_its_column() {
        let product = Field::new("product", DataType::Utf8, true);
        let metadata = Field::new("metadata", DataType::Struct(vec![product].into()), true);
        let scan = || {
            LogicalPlanBuilder::scan("test", table_source(vec![metadata.clone()]), None)
                .expect("scan test")
        };
        let product =
            || datafusion::functions::core::expr_fn::get_field(col("metadata"), "product");
        let direct = scan().project(vec![product()]);
        let derived = scan()
            .project(vec![col("metadata")])
            .expect("inner projection")
            .project(vec![product()]);
        for (plan, expected) in [
            (direct, r#"SELECT test."metadata".product FROM test"#),
            (
                derived,
                r#"SELECT "metadata".product AS "test.metadata[product]" FROM (SELECT test."metadata" FROM test) AS test"#,
            ),
        ] {
            let plan = plan.expect("projection").build().expect("build");
            assert_eq!(unparse_with("default", &DefaultDialect {}, &plan), expected);
        }
    }

    /// A subquery in a join predicate was sent inside `ON`, which `BigQuery` and other engines
    /// refuse. An inner join selects the same rows with it in `WHERE`, and a left join with it
    /// on its right input. `SQLite` answers each query as written and as it is sent.
    #[tokio::test]
    async fn a_subquery_in_a_join_predicate_is_sent_outside_on() {
        use datafusion::logical_expr::in_subquery;

        let (sqlite, ctx) = sqlite_and_datafusion(&[
            (
                "TABLE l (id INT, s TEXT)",
                "INSERT INTO l VALUES (1, 'a'), (2, 'b'), (3, 'c')",
            ),
            (
                "TABLE r (id INT, s TEXT)",
                "INSERT INTO r VALUES (1, 'a'), (2, 'z'), (3, 'b')",
            ),
        ])
        .await;
        let inner = "SELECT l.id, r.s FROM l JOIN r ON l.id = r.id AND r.s IN (SELECT l.s FROM l)";
        let left = inner.replace(" JOIN ", " LEFT JOIN ");
        // The shape a pushed-down filter leaves: the subquery is already below the join.
        let found = written_plan(&ctx, "SELECT l.s FROM l").await;
        let fields = vec![
            Field::new("id", DataType::Int32, true),
            Field::new("s", DataType::Utf8, true),
        ];
        let scan = |name| {
            LogicalPlanBuilder::scan(name, table_source(fields.clone()), None).expect("scan")
        };
        let kept = scan("r")
            .filter(in_subquery(col("r.s"), Arc::new(found)))
            .and_then(LogicalPlanBuilder::build)
            .expect("filter the right input");
        let pushed = scan("l")
            .join(kept, JoinType::Left, (vec!["l.id"], vec!["r.id"]), None)
            .and_then(|join| join.project(vec![col("l.id"), col("r.s")]))
            .and_then(LogicalPlanBuilder::build)
            .expect("join the inputs");
        for (query, plan, rows) in [
            (inner, written_plan(&ctx, inner).await, 2),
            (left.as_str(), written_plan(&ctx, &left).await, 3),
            (left.as_str(), pushed, 3),
        ] {
            let expected = sqlite_answer(&sqlite, query);
            assert_eq!(expected.len(), rows, "{query}");
            let sent = unparse_with("bigquery", &BigQueryDialect::new(), &plan);
            let after_on = &sent[first_offset_of(&sent, " ON ")..];
            let on = after_on.split(" WHERE ").next().unwrap_or_default();
            assert!(!on.contains("SELECT"), "{query}\n{sent}");
            assert_eq!(sqlite_answer(&sqlite, &sent), expected, "{query}\n{sent}");
        }
    }

    /// A sort above an aggregate that `BigQuery` reads from a derived table was written with the
    /// grouping expression, which names a table that only the derived table reads.
    #[tokio::test]
    async fn a_sort_over_a_scoped_aggregate_reads_its_output() {
        let (sqlite, ctx) = sqlite_and_datafusion(&[(
            "TABLE t (k INT, v INT)",
            "INSERT INTO t VALUES (3, 1), (3, 2), (1, 4), (2, 8)",
        )])
        .await;
        let query = "SELECT (k + 1) * -2 AS d, max(v) AS top FROM t GROUP BY k + 1 ORDER BY k + 1";
        let plan = written_plan(&ctx, query).await;
        let sent = unparse_with("bigquery", &BigQueryDialect::new(), &plan);
        let order_by = &sent[last_offset_of(&sent, " ORDER BY ")..];
        assert!(!order_by.contains("`t`."), "{sent}");
        assert!(sent.contains("FROM (SELECT"), "{sent}");
        let expected = ordered_sqlite_answer(&sqlite, query);
        assert_eq!(expected.len(), 3, "{query}");
        assert_eq!(ordered_sqlite_answer(&sqlite, &sent), expected, "{sent}");
    }

    /// spiceai/datafusion#357. A NULL list, struct or map is written as `NULL`. In an `UNNEST` a
    /// NULL list is written as `[]`: both have no rows.
    #[test]
    fn a_null_list_is_written_as_null() {
        use datafusion::logical_expr::expr::Unnest;

        let item = Arc::new(Field::new("item", DataType::Int64, true));
        let key = Field::new("key", DataType::Utf8, false);
        let entries =
            DataType::Struct(vec![key, Field::new("value", DataType::Int64, true)].into());
        for data_type in [
            DataType::List(Arc::clone(&item)),
            DataType::LargeList(Arc::clone(&item)),
            DataType::FixedSizeList(Arc::clone(&item), 2),
            DataType::ListView(Arc::clone(&item)),
            DataType::LargeListView(Arc::clone(&item)),
            DataType::Struct(vec![item].into()),
            DataType::Map(Arc::new(Field::new("entries", entries, false)), false),
        ] {
            let null = ScalarValue::try_from(&data_type).expect("a NULL of the type");
            let sql = Unparser::new(&PostgreSqlDialect {})
                .expr_to_sql(&lit(null))
                .unwrap_or_else(|error| panic!("{data_type}: {error}"));
            assert_eq!(sql.to_string(), "NULL", "{data_type}");
            if data_type.is_list() {
                let null = lit(ScalarValue::try_from(&data_type).expect("a NULL of the type"));
                let sql = Unparser::new(&BigQueryDialect::new())
                    .expr_to_sql(&Expr::Unnest(Unnest::new(null)))
                    .unwrap_or_else(|error| panic!("{data_type}: {error}"));
                assert_eq!(sql.to_string(), "UNNEST([])", "{data_type}");
            }
        }
    }

    /// spiceai/datafusion#128. A column kept the name of a table that no `FROM` beside it holds.
    /// A scan with a limit, a filter and an alias is a derived table, named by the alias only.
    #[test]
    fn a_column_of_a_limited_scan_names_no_table_out_of_scope() {
        use datafusion::logical_expr::TableScanBuilder;

        let fields = ["id", "amount"].map(|name| Field::new(name, DataType::Int32, false));
        let plan = TableScanBuilder::new("orders", table_source(fields.to_vec()))
            .with_projection(Some(vec![0, 1]))
            .with_filters(vec![col("orders.id").gt(lit(1))])
            .with_fetch(Some(1))
            .build()
            .and_then(LogicalPlanBuilder::table_scan)
            .and_then(|scan| scan.project(vec![col("orders.id")]))
            .and_then(|project| project.alias("o"))
            .and_then(LogicalPlanBuilder::build)
            .expect("build the plan");
        let sent = unparse_with("default", &DefaultDialect {}, &plan);
        let sqlite = rusqlite::Connection::open_in_memory().expect("open SQLite");
        sqlite
            .execute_batch(
                "CREATE TABLE orders (id INT, amount INT); INSERT INTO orders VALUES (1, 5), (2, 5)",
            )
            .expect("create the table");
        assert_eq!(sqlite_answer(&sqlite, &sent), ["Integer(2)"], "{sent}");
    }

    /// spiceai/datafusion#149. A filter that a scan under an alias applies only in part was
    /// written with the name of the table, which its alias hides.
    #[test]
    fn a_filter_kept_above_an_aliased_scan_names_the_alias() {
        use datafusion::logical_expr::TableScanBuilder;

        let orders = |filters| {
            let fields = ["id", "amount"].map(|name| Field::new(name, DataType::Int32, false));
            TableScanBuilder::new("orders", table_source(fields.to_vec()))
                .with_filters(filters)
                .build()
                .and_then(LogicalPlanBuilder::table_scan)
                .expect("scan orders")
        };
        let kept = orders(vec![col("orders.id").gt(lit(1))])
            .filter(col("orders.amount").lt(lit(9)))
            .and_then(|filter| filter.alias("o"))
            .expect("filter orders");
        let joined = orders(vec![])
            .alias("other")
            .and_then(LogicalPlanBuilder::build)
            .and_then(|other| {
                let on = (vec!["o.id"], vec!["other.id"]);
                kept.clone().join(other, JoinType::Inner, on, None)
            });
        let sqlite = rusqlite::Connection::open_in_memory().expect("open SQLite");
        sqlite
            .execute_batch(
                "CREATE TABLE orders (id INT, amount INT); \
                 INSERT INTO orders VALUES (1, 5), (2, 5), (3, 9)",
            )
            .expect("create the table");
        for plan in [kept, joined.expect("join orders")] {
            let plan = plan
                .project(vec![col("o.id")])
                .and_then(LogicalPlanBuilder::build)
                .expect("build the plan");
            let sent = unparse_with("default", &DefaultDialect {}, &plan);
            assert_eq!(sqlite_answer(&sqlite, &sent), ["Integer(2)"], "{sent}");
        }
    }

    /// spiceai/datafusion#177, #181 and #184. `PostgreSQL` resolves an output alias in
    /// `ORDER BY` only when it is the whole sort key. Inside a larger expression the alias
    /// stood unchanged, and as the whole key it was replaced by its expression.
    #[tokio::test]
    async fn an_output_alias_is_kept_only_as_a_whole_sort_key() {
        let ctx = SessionContext::new();
        ctx.sql("CREATE TABLE sales (class TEXT, price INT)")
            .await
            .expect("create the table");
        let ratio = r#"((sum("sales"."price") * 100) / sum(sum("sales"."price")) OVER"#;
        for (list, key, whole, inlined) in [
            ("class, price % 2 AS parity", "parity", true, None),
            (
                "class, price % 2 AS parity",
                "CASE WHEN parity = 0 THEN class END",
                false,
                Some(r#"("sales"."price" % 2)"#),
            ),
            (
                "class, sum(price) * 100 / sum(sum(price)) OVER (PARTITION BY class) AS ratio",
                "ratio",
                true,
                None,
            ),
            (
                "class, sum(price) * 100 / sum(sum(price)) OVER (PARTITION BY class) AS ratio",
                "CASE WHEN ratio = 0 THEN class END",
                false,
                Some(ratio),
            ),
        ] {
            let group = if list.contains("sum") {
                "GROUP BY class"
            } else {
                ""
            };
            let query = format!("SELECT {list} FROM sales {group} ORDER BY {key}");
            let plan = written_plan(&ctx, &query).await;
            let sent = unparse_with("postgres", &PostgreSqlDialect {}, &plan);
            let order_by = &sent[last_offset_of(&sent, " ORDER BY ")..];
            if whole {
                assert_eq!(
                    order_by,
                    format!(r#" ORDER BY "{key}" ASC NULLS LAST"#),
                    "{sent}"
                );
            }
            if let Some(inlined) = inlined {
                assert!(
                    sent.contains(&format!("ORDER BY CASE WHEN ({inlined}")),
                    "{sent}"
                );
                assert!(
                    !order_by.contains("ratio") && !order_by.contains("parity"),
                    "{sent}"
                );
            }
        }
    }

    /// spiceai/datafusion#181. The joins and the `WHERE` of an `EXISTS` build side were written
    /// on the outer query, so a chain of `INTERSECT` or `EXCEPT` over joins named tables that
    /// are not in scope. `SQLite` answers each query as written and as it is sent.
    #[tokio::test]
    async fn an_intersect_of_joins_keeps_each_join_in_its_own_subquery() {
        let (sqlite, ctx) = sqlite_and_datafusion(&[
            (
                "TABLE p (id INT, name TEXT)",
                "INSERT INTO p VALUES (1, 'a'), (2, 'b'), (3, 'c'), (4, NULL)",
            ),
            (
                "TABLE o (pid INT, item INT)",
                "INSERT INTO o VALUES (1, 10), (1, 20), (2, 20), (3, 30), (4, 20)",
            ),
        ])
        .await;
        let branch = |filter: &str| {
            format!("SELECT DISTINCT p.name, o.item FROM p JOIN o ON p.id = o.pid WHERE {filter}")
        };
        let [all, large, first] = ["o.item > 0", "o.item > 10", "p.id < 3"].map(branch);
        for (query, rows) in [
            (format!("{all} INTERSECT {large} INTERSECT {first}"), 2),
            (format!("{all} EXCEPT {first} EXCEPT {all}"), 0),
            (format!("{all} EXCEPT {first}"), 2),
        ] {
            let plan = written_plan(&ctx, &query).await;
            let expected = sqlite_answer(&sqlite, &query);
            assert_eq!(expected.len(), rows, "{query}");
            let sent = unparse_with("sqlite", &SqliteDialect {}, &plan);
            assert_eq!(sqlite_answer(&sqlite, &sent), expected, "{query}\n{sent}");
        }
    }

    /// spiceai/datafusion#200. A filter on an output without a name was written with the name
    /// that `DataFusion` gives it, `"t.a + t.b"`, which is no column of the source.
    #[tokio::test]
    async fn a_filter_on_an_output_without_a_name_is_written_as_its_expression() {
        let (sqlite, ctx) = sqlite_and_datafusion(&[(
            "TABLE t (a INT, b INT)",
            "INSERT INTO t VALUES (1, 1), (0, 1), (2, 3)",
        )])
        .await;
        let plan = written_plan(&ctx, "SELECT a + b FROM t").await;
        let plan = LogicalPlanBuilder::from(plan)
            .filter(Expr::Column(Column::from_name("t.a + t.b")).gt(lit(1)))
            .and_then(LogicalPlanBuilder::build)
            .expect("filter the output");
        let sent = unparse_with("sqlite", &SqliteDialect {}, &plan);
        let expected = sqlite_answer(&sqlite, "SELECT a + b FROM t WHERE a + b > 1");
        assert_eq!(expected.len(), 2);
        assert_eq!(sqlite_answer(&sqlite, &sent), expected, "{sent}");
    }

    /// spiceai/datafusion#357. An `EXISTS` has no place for the `DISTINCT ON` of its body, so
    /// the SQL for another `DataFusion` answered without it. A body whose every output is a key
    /// has the same rows without it, and is sent.
    #[tokio::test]
    async fn a_distinct_on_that_the_sql_would_lose_is_refused() {
        let ctx = SessionContext::new();
        ctx.sql("CREATE TABLE t (id BIGINT, x BIGINT, a BIGINT[])")
            .await
            .expect("create the table");
        for (keys, refused) in [("x > 0", true), ("id", false)] {
            let query = format!(
                "SELECT id FROM t WHERE x = ANY(a) \
                 INTERSECT SELECT DISTINCT ON ({keys}) id FROM t u"
            );
            let plan = written_plan(&ctx, &query).await;
            match Unparser::new(&DefaultDialect {}).plan_to_sql(&plan) {
                Err(error) => {
                    assert!(refused, "{query}: {error}");
                    assert!(error.to_string().contains("lose a DISTINCT ON"), "{error}");
                }
                Ok(sent) => {
                    assert!(!refused, "{query}\n{sent}");
                    assert_eq!(
                        sent.to_string(),
                        "SELECT DISTINCT t.id FROM t WHERE t.x = ANY(t.a) \
                         AND EXISTS (SELECT 1 FROM t AS u WHERE (t.id IS NOT DISTINCT FROM u.id))"
                    );
                }
            }
        }
    }
}
