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

//! The federation analyzer rule Spice registers, and the guards for the
//! `DataFusion` fork patch that keeps it from misplacing a correlated subquery.
//!
//! The federation analyzer pushes filters down *before* the optimizer
//! decorrelates subqueries. A correlated subquery predicate moved below the
//! node that defines the column it correlates on no longer binds, and once the
//! sides of a join federate separately, decorrelation fails with errors such as
//! `Schema error: No field named n1.n_regionkey`. The fork's `PushDownFilter`
//! keeps every predicate that holds a correlated subquery where it is
//! (spiceai/datafusion#328); the tests below fail if that patch is lost.

use datafusion_federation::FederationAnalyzerRule;

/// The federation analyzer rule Spice registers.
#[must_use]
pub fn federation_analyzer_rule() -> FederationAnalyzerRule {
    datafusion_federation::sql::federation_analyzer_rule()
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use datafusion::{
        arrow::datatypes::{DataType, Field, Schema, SchemaRef},
        common::{Result, tree_node::TreeNodeRecursion},
        execution::SessionStateBuilder,
        logical_expr::{LogicalPlan, TableSource},
        optimizer::{Analyzer, AnalyzerRule},
        prelude::SessionContext,
    };
    use datafusion_federation::{
        FederatedTableProviderAdaptor, FederatedTableSource, FederationAnalyzerForLogicalPlan,
        FederationProvider,
    };

    use crate::analyzer_rule::AnalyzerRulesBuilder;

    /// A provider that is recognised as federated. One that `accepts` claims
    /// every plan (its analyzer has no rules, so nothing is rewritten and the
    /// plan stays inspectable); one that does not refuses every plan, as a source does over a
    /// function it cannot run, and the analyzer falls back to its children.
    #[derive(Debug)]
    struct StubProvider {
        compute_context: &'static str,
        accepts: bool,
    }

    impl FederationProvider for StubProvider {
        fn name(&self) -> &'static str {
            "stub"
        }

        fn compute_context(&self) -> Option<String> {
            Some(self.compute_context.to_string())
        }

        fn analyzer(&self, _plan: &LogicalPlan) -> Option<FederationAnalyzerForLogicalPlan> {
            Some(if self.accepts {
                FederationAnalyzerForLogicalPlan::With(Arc::new(Analyzer::with_rules(vec![])))
            } else {
                FederationAnalyzerForLogicalPlan::Unable
            })
        }
    }

    #[derive(Debug)]
    struct StubSource {
        provider: Arc<dyn FederationProvider>,
        schema: SchemaRef,
    }

    impl TableSource for StubSource {
        fn schema(&self) -> SchemaRef {
            Arc::clone(&self.schema)
        }
    }

    impl FederatedTableSource for StubSource {
        fn federation_provider(&self) -> Arc<dyn FederationProvider> {
            Arc::clone(&self.provider)
        }
    }

    const Q17: &str = "SELECT sum(l_extendedprice) / 7.0 AS avg_yearly \
        FROM lineitem, part \
        WHERE p_partkey = l_partkey AND p_brand = 'Brand#23' \
        AND l_quantity < (SELECT 0.2 * avg(l_quantity) FROM lineitem WHERE l_partkey = p_partkey)";

    /// The rules each guard runs: the federation's own, so a guard fails when
    /// the fork patch is lost, and the full set Spice registers.
    fn rule_sets() -> [(Vec<Arc<dyn AnalyzerRule + Send + Sync>>, &'static str); 2] {
        [
            (
                vec![Arc::new(
                    datafusion_federation::sql::federation_analyzer_rule(),
                )],
                "the federation's own rule",
            ),
            (
                AnalyzerRulesBuilder::new().build(),
                "Spice's analyzer rules",
            ),
        ]
    }

    fn federated_table(
        ctx: &SessionContext,
        name: &str,
        compute_context: &'static str,
        accepts: bool,
        fields: Vec<Field>,
    ) {
        let source = Arc::new(StubSource {
            provider: Arc::new(StubProvider {
                compute_context,
                accepts,
            }),
            schema: Arc::new(Schema::new(fields)),
        });
        ctx.register_table(name, Arc::new(FederatedTableProviderAdaptor::new(source)))
            .expect("register the federated table");
    }

    fn session(rules: Vec<Arc<dyn AnalyzerRule + Send + Sync>>) -> SessionContext {
        let state = SessionStateBuilder::new()
            .with_default_features()
            .with_analyzer_rules(rules)
            .build();
        SessionContext::new_with_state(state)
    }

    /// `lineitem` and `part` from the given sources, refused by both, so the
    /// analyzer federates each side of their join separately.
    fn lineitem_part_context(
        rules: Vec<Arc<dyn AnalyzerRule + Send + Sync>>,
        lineitem_source: &'static str,
        part_source: &'static str,
    ) -> SessionContext {
        let ctx = session(rules);
        federated_table(
            &ctx,
            "lineitem",
            lineitem_source,
            false,
            vec![
                Field::new("l_partkey", DataType::Int64, false),
                Field::new("l_quantity", DataType::Float64, false),
                Field::new("l_extendedprice", DataType::Float64, false),
            ],
        );
        federated_table(
            &ctx,
            "part",
            part_source,
            false,
            vec![
                Field::new("p_partkey", DataType::Int64, false),
                Field::new("p_brand", DataType::Utf8, false),
            ],
        );
        ctx
    }

    /// `region` and `nation`, each from its own source, so the analyzer
    /// federates the two sides of a join separately.
    fn region_nation_context(rules: Vec<Arc<dyn AnalyzerRule + Send + Sync>>) -> SessionContext {
        let ctx = session(rules);
        federated_table(
            &ctx,
            "region",
            "region_source",
            false,
            vec![
                Field::new("r_regionkey", DataType::Int64, false),
                Field::new("r_name", DataType::Utf8, false),
            ],
        );
        federated_table(
            &ctx,
            "nation",
            "nation_source",
            false,
            vec![
                Field::new("n_nationkey", DataType::Int64, false),
                Field::new("n_regionkey", DataType::Int64, false),
            ],
        );
        ctx
    }

    /// The analyzed plan of `sql`, and the optimized plan or the error that
    /// optimizing it returns.
    async fn plans_of(ctx: &SessionContext, sql: &str) -> (String, Result<LogicalPlan>) {
        let plan = ctx
            .state()
            .create_logical_plan(sql)
            .await
            .expect("plan the query");
        let analyzed = ctx
            .state()
            .analyzer()
            .execute_and_check(plan, ctx.state().config_options(), |_, _| {})
            .expect("analyze the query")
            .display_indent()
            .to_string();
        let optimized = ctx
            .sql(sql)
            .await
            .expect("plan the query")
            .into_optimized_plan();
        (analyzed, optimized)
    }

    /// The first join in `plan` whose condition names a column neither of its
    /// inputs provides.
    fn unbound_join_column(plan: &LogicalPlan) -> Option<String> {
        let mut unbound = None;
        plan.apply_with_subqueries(|node| {
            if let LogicalPlan::Join(join) = node
                && let Some(filter) = &join.filter
            {
                for column in filter.column_refs() {
                    if !join.left.schema().has_column(column)
                        && !join.right.schema().has_column(column)
                    {
                        unbound = Some(column.flat_name());
                        return Ok(TreeNodeRecursion::Stop);
                    }
                }
            }
            Ok(TreeNodeRecursion::Continue)
        })
        .expect("walk the plan");
        unbound
    }

    /// Q17 whose sides the analyzer federates separately. Without the fork
    /// patch the predicate lands on the `lineitem` side and decorrelation
    /// leaves a join that reads `part.p_partkey` without `part` beneath it.
    async fn assert_split_join_binds(lineitem_source: &'static str, part_source: &'static str) {
        for (rules, name) in rule_sets() {
            let ctx = lineitem_part_context(rules, lineitem_source, part_source);
            let (analyzed, optimized) = plans_of(&ctx, Q17).await;
            let plan = optimized.unwrap_or_else(|e| {
                panic!("{name}: optimize the query: {e}\nanalyzed plan:\n{analyzed}")
            });
            assert_eq!(
                unbound_join_column(&plan),
                None,
                "{name}: a correlated predicate over a split join has to stay where it binds:\n{}",
                plan.display_indent()
            );
            assert!(
                analyzed.contains("Filter: part.p_brand = Utf8(\"Brand#23\")"),
                "{name}: the conjuncts that belong to one side still have to be pushed to it:\n{analyzed}"
            );
        }
    }

    /// Regression test for #8220: TPC-H Q17 over two tables from different
    /// sources decorrelated into a join that reads `part.p_partkey` without
    /// `part` beneath it, which `spiced` reports as
    /// `No field named part.p_partkey`.
    #[tokio::test]
    async fn a_correlated_predicate_over_two_sources_still_binds() {
        assert_split_join_binds("lineitem_source", "part_source").await;
    }

    /// One source that refuses the whole plan is federated side by side, which
    /// is the two-source case again: `SQLite` over a Spice-only function sent
    /// `lineitem` alone with a predicate on `part_sqlite.p_partkey`.
    #[tokio::test]
    async fn a_correlated_predicate_over_a_refused_single_source_still_binds() {
        assert_split_join_binds("one_source", "one_source").await;
    }

    /// `sql` over `region` and `nation` has to optimize into a plan whose joins
    /// bind, and every `EXISTS` has to stay above `parent`, the node that
    /// defines the column the subquery correlates on.
    async fn assert_exists_stays_above(sql: &str, parent: &str) {
        for (rules, name) in rule_sets() {
            let ctx = region_nation_context(rules);
            let (analyzed, optimized) = plans_of(&ctx, sql).await;
            let plan = optimized.unwrap_or_else(|e| {
                panic!("{name}: optimize the query: {e}\nanalyzed plan:\n{analyzed}")
            });
            assert_eq!(
                unbound_join_column(&plan),
                None,
                "{name}: the decorrelated join has to bind:\n{}",
                plan.display_indent()
            );
            assert_exists_above(name, &analyzed, parent);
        }
    }

    /// Every `EXISTS` in `analyzed` sits above its first line that starts with
    /// `parent`. A subquery's plan is printed under the filter that holds it,
    /// so an `EXISTS` printed after `parent` is one that was pushed below it.
    fn assert_exists_above(name: &str, analyzed: &str, parent: &str) {
        let lines: Vec<&str> = analyzed.lines().map(str::trim_start).collect();
        let parent_at = lines
            .iter()
            .position(|line| line.starts_with(parent))
            .unwrap_or_else(|| panic!("{name}: no `{parent}` in the plan:\n{analyzed}"));
        let last_exists = lines.iter().rposition(|line| line.contains("EXISTS"));
        assert!(
            matches!(last_exists, Some(at) if at < parent_at),
            "{name}: every EXISTS has to stay above `{parent}`:\n{analyzed}"
        );
    }

    /// A correlated `EXISTS` that reads only the join's right side looks as
    /// if it reads no column at all; without the fork patch it was pushed into
    /// `region`, and a sidecar failed with
    /// `Schema error: No field named n1.n_regionkey`.
    #[tokio::test]
    async fn a_correlated_exists_on_the_right_input_stays_above_a_split_join() {
        assert_exists_stays_above(
            "SELECT count(*) AS n FROM region JOIN nation n1 ON r_regionkey = n1.n_regionkey \
             WHERE EXISTS (SELECT 1 FROM nation n2 WHERE n2.n_regionkey = n1.n_regionkey)",
            "Inner Join:",
        )
        .await;
    }

    #[tokio::test]
    async fn a_correlated_exists_on_an_aliased_input_stays_above_a_split_join() {
        assert_exists_stays_above(
            "SELECT count(*) AS n FROM region \
             JOIN (SELECT n_nationkey AS nk, n_regionkey AS rk FROM nation) x ON r_regionkey = x.rk \
             WHERE EXISTS (SELECT 1 FROM nation n2 WHERE n2.n_nationkey = x.nk)",
            "Inner Join:",
        )
        .await;
    }

    /// The `OR` reads `r_regionkey`, so without the fork patch the whole
    /// disjunction moved into `region`, out of reach of `n1`.
    #[tokio::test]
    async fn a_correlated_exists_in_an_or_stays_above_a_split_join() {
        assert_exists_stays_above(
            "SELECT count(*) AS n FROM region JOIN nation n1 ON r_regionkey = n1.n_regionkey \
             WHERE EXISTS (SELECT 1 FROM nation n2 WHERE n2.n_regionkey = n1.n_regionkey) \
             OR r_regionkey = 0",
            "Inner Join:",
        )
        .await;
    }

    /// Only the inner subquery reads `n1`, so the outer one records no outer
    /// reference of its own. `DataFusion` does not decorrelate a reference two
    /// levels up into a join that binds, wherever the `EXISTS` sits, so this
    /// checks only that it stays above the join.
    #[tokio::test]
    async fn a_nested_correlated_exists_stays_above_a_split_join() {
        let sql = "SELECT count(*) AS n FROM region JOIN nation n1 ON r_regionkey = n1.n_regionkey \
             WHERE EXISTS (SELECT 1 FROM region r2 \
             WHERE EXISTS (SELECT 1 FROM nation n2 WHERE n2.n_regionkey = n1.n_regionkey))";
        for (rules, name) in rule_sets() {
            let ctx = region_nation_context(rules);
            let (analyzed, _) = plans_of(&ctx, sql).await;
            assert_exists_above(name, &analyzed, "Inner Join:");
        }
    }

    /// `nk` exists only above the projection that names it. The federation's
    /// pushdown moves a filter below a projection, so without the fork patch
    /// the `EXISTS` lands on `nation`, where `outer_ref(nk)` does not resolve,
    /// and the query fails to optimize. Any federated table hits this, not
    /// only a join.
    #[tokio::test]
    async fn a_correlated_exists_stays_above_the_projection_that_names_its_column() {
        assert_exists_stays_above(
            "SELECT count(*) AS n FROM (SELECT n_nationkey AS nk FROM nation) \
             WHERE EXISTS (SELECT 1 FROM region r WHERE r.r_regionkey = nk)",
            "Projection: nation.n_nationkey AS nk",
        )
        .await;
    }
}
