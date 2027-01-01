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

//! Materialize multi-reference CTEs once on the Cayenne query path.
//!
//! `DataFusion` inlines `WITH` bodies, so a CTE used twice is planned and
//! executed twice. This rule finds `SubqueryAlias` copies that share a name
//! and an equivalent body, scan a Cayenne-accelerated table, and would stay
//! materialized under `DuckDB`'s `CTEInlining` optimizer
//! (`src/optimizer/cte_inlining.cpp`):
//!
//! * One reference is always inlined.
//! * A volatile function keeps the CTE materialized.
//! * A body that ends in aggregate, distinct, or window (peeling
//!   single-child operators) stays materialized.
//! * A cheap body (`EmptyRelation`, `Values`, or an already-materialized
//!   `CteScan`) is inlined even with multiple references.
//! * Otherwise a CTE with more than two base-table scans and
//!   `scans * references > 10` stays materialized.
//! * A consumer `LIMIT` / `Sort` with `fetch` (`DuckDB` `TOP_N`) inlines a
//!   CTE that did not hit the rules above, so the limit can abort work.
//! * Any other multi-reference CTE is materialized (`DuckDB`'s default).
//!
//! `DataFusion` has already inlined nested `WITH`, so an inner CTE such as
//! TPC-DS Q2 `wscs` appears once per outer copy. `DuckDB` never sees that:
//! each `WITH` is its own `LogicalMaterializedCTE` and a single-reference
//! inner body is inlined into the outer producer. When several candidates
//! would stay materialized, this rule therefore rewrites the largest body
//! first; the next optimizer pass then sees the inner CTE as a single
//! reference and leaves it inlined.
//!
//! Consumer filters are OR-ed onto the producer the way `DuckDB`'s
//! `CTEFilterPusher` does: only predicates that would sit directly on a CTE
//! scan after filter pushdown (every column comes from that copy). A
//! filter on the output of a join of several copies (TPC-DS Q47 / Q57
//! `v2.d_year = 2001` above a lag/lead self-join) is not local — those
//! copies still need neighbor years. Neither is a filter on the side of an
//! outer join that can be NULL, or above an aggregate or a limit. A copy that
//! needs the full result (TPC-H Q15 `max()`) skips the wrap. Recursive CTEs
//! already have `RecursiveQuery` / `WorkTableExec` and are left alone.
//!
//! The rewrite is:
//!
//! ```text
//! MaterializedCte: name=expensive
//!   <CTE body>                          -- computed once
//!   Join / rest of query
//!     CteScan: name=expensive           -- reads the buffer
//!     CteScan: name=expensive
//! ```
//!
//! The buffer is charged to the query memory pool. The first operator to run
//! (`MaterializedCteExec` or a `CteScanExec`) computes the CTE; later scans
//! reuse that buffer. `DataFusion`'s `ScalarSubqueryExec` evaluates subquery
//! children before its input, so a scan may run before the producer parent.

use std::cmp::Ordering;
use std::collections::HashMap;
use std::fmt;
use std::hash::{Hash, Hasher};
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use async_trait::async_trait;
use datafusion::arrow::array::RecordBatch;
use datafusion::arrow::datatypes::{DataType, SchemaRef, TimeUnit};
use datafusion::catalog::{Session, TableProvider};
use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion::common::{
    Column, DFSchema, DFSchemaRef, JoinType, Result, ScalarValue, exec_err, internal_err, plan_err,
};
use datafusion::datasource::DefaultTableSource;
use datafusion::error::Result as DFResult;
use datafusion::execution::TaskContext;
use datafusion::execution::memory_pool::{MemoryConsumer, MemoryReservation};
use datafusion::logical_expr::expr::ScalarFunction;
use datafusion::logical_expr::{
    BinaryExpr, Distinct, ExprSchemable, Extension, Filter, LogicalPlan, Operator, TableSource,
    UserDefinedLogicalNode, UserDefinedLogicalNodeCore, Volatility, binary_expr, lit, try_cast,
    when,
};
use datafusion::optimizer::simplify_expressions::{ExprSimplifier, SimplifyContext};
use datafusion::optimizer::{OptimizerConfig, OptimizerRule};
use datafusion::physical_expr::{EquivalenceProperties, Partitioning};
use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, ExecutionPlanProperties, PlanProperties,
    RecordBatchStream, SendableRecordBatchStream,
};
use datafusion::physical_planner::{ExtensionPlanner, PhysicalPlanner};
use datafusion::prelude::Expr;
use datafusion_expr::utils::{conjunction, disjunction, split_conjunction_owned};
use futures::future::BoxFuture;
use futures::{Stream, StreamExt};
use parking_lot::RwLock;
use tokio::sync::OnceCell;

use crate::logical_optimizer::PROPAGATED_FILTER_ALIAS_PREFIX;
use crate::provider::CayenneTableProvider;

type TableProviderPredicate = Arc<dyn Fn(&dyn TableProvider) -> bool + Send + Sync>;
type TableSourcePredicate = Arc<dyn Fn(&dyn TableSource) -> bool + Send + Sync>;

/// Explain / node name for the producer/consumer wrapper.
pub const MATERIALIZED_CTE_NODE_NAME: &str = "MaterializedCte";
/// Explain / node name for a scan of a materialized CTE buffer.
pub const CTE_SCAN_NODE_NAME: &str = "CteScan";

const RULE_NAME: &str = "cayenne_cte_materialization";

/// Logical optimizer that materializes multi-reference CTEs on the Cayenne path.
pub struct CayenneCteMaterialization {
    is_cayenne_table_source: TableSourcePredicate,
}

impl Default for CayenneCteMaterialization {
    fn default() -> Self {
        Self::new()
    }
}

impl CayenneCteMaterialization {
    /// Create a rule that recognizes direct [`CayenneTableProvider`] scans.
    #[must_use]
    pub fn new() -> Self {
        Self::new_with_table_provider_predicate(<dyn TableProvider>::is::<CayenneTableProvider>)
    }

    /// Create a rule with a caller-provided table-provider predicate.
    ///
    /// Runtime registration uses this to recognize `AcceleratedTable`s whose
    /// inner accelerator is Cayenne.
    #[must_use]
    pub fn new_with_table_provider_predicate(
        is_cayenne_table_provider: impl Fn(&dyn TableProvider) -> bool + Send + Sync + 'static,
    ) -> Self {
        let is_cayenne_table_provider: TableProviderPredicate = Arc::new(is_cayenne_table_provider);
        Self::new_with_table_source_predicate(move |source| {
            source
                .downcast_ref::<DefaultTableSource>()
                .is_some_and(|source| is_cayenne_table_provider(source.table_provider.as_ref()))
        })
    }

    /// Create a rule with a caller-provided table-source predicate.
    #[must_use]
    pub fn new_with_table_source_predicate(
        is_cayenne_table_source: impl Fn(&dyn TableSource) -> bool + Send + Sync + 'static,
    ) -> Self {
        Self {
            is_cayenne_table_source: Arc::new(is_cayenne_table_source),
        }
    }
}

impl fmt::Debug for CayenneCteMaterialization {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CayenneCteMaterialization").finish()
    }
}

impl OptimizerRule for CayenneCteMaterialization {
    fn name(&self) -> &'static str {
        RULE_NAME
    }

    #[expect(
        clippy::only_used_in_recursion,
        reason = "OptimizerConfig is forwarded to the input of Analyze"
    )]
    fn rewrite(
        &self,
        plan: LogicalPlan,
        config: &dyn OptimizerConfig,
    ) -> Result<Transformed<LogicalPlan>> {
        // `DataFusion` plans `Analyze` only as the root of the plan.
        if matches!(plan, LogicalPlan::Analyze(_)) {
            return plan.map_children(|input| self.rewrite(input, config));
        }

        let Some(candidate) = self.find_candidate(&plan)? else {
            return Ok(Transformed::no(plan));
        };

        tracing::debug!(
            cte = candidate.name.as_str(),
            "Materializing CTE once for reuse on the Cayenne query path"
        );
        materialize_candidate(plan, candidate).map(Transformed::yes)
    }
}

struct CteCandidate {
    name: String,
    body: LogicalPlan,
    schema: DFSchemaRef,
    /// Extra plan nodes that would re-execute if this CTE stayed inlined:
    /// `(references - 1) * body_node_count`.
    work_saved: usize,
    copy_count: usize,
}

impl CayenneCteMaterialization {
    fn find_candidate(&self, plan: &LogicalPlan) -> Result<Option<CteCandidate>> {
        let mut by_name: HashMap<String, Vec<(LogicalPlan, DFSchemaRef)>> = HashMap::new();

        // Walk `IN` / scalar / `EXISTS` subqueries too. `plan.apply` only
        // follows `inputs()`, so `FROM cte WHERE x = (SELECT max(x) FROM cte)`
        // (TPC-H Q15) would otherwise look like a single reference.
        plan.apply_with_subqueries(|node| {
            if matches!(node, LogicalPlan::RecursiveQuery(_)) {
                return Ok(TreeNodeRecursion::Jump);
            }
            if let LogicalPlan::SubqueryAlias(alias) = node {
                let name = alias.alias.table();
                if should_skip_alias(name) {
                    return Ok(TreeNodeRecursion::Continue);
                }
                by_name
                    .entry(name.to_string())
                    .or_default()
                    .push((alias.input.as_ref().clone(), Arc::clone(&alias.schema)));
            }
            Ok(TreeNodeRecursion::Continue)
        })?;

        let mut candidates = Vec::new();
        for (name, copies) in by_name {
            if copies.len() < 2 {
                continue;
            }
            let Some((body, schema)) = copies.first() else {
                continue;
            };
            if copies.iter().any(|(other, _)| other != body) {
                continue;
            }
            if contains_recursive(body)? || contains_cte_scan(body)? {
                continue;
            }
            if !self.contains_cayenne(body)? {
                continue;
            }
            if !should_materialize(body, copies.len(), contains_limit(plan)) {
                continue;
            }
            candidates.push(CteCandidate {
                name,
                body: body.clone(),
                schema: Arc::clone(schema),
                work_saved: work_saved(copies.len(), body),
                copy_count: copies.len(),
            });
        }

        // DataFusion has already inlined nested WITH, so an inner CTE appears
        // once per outer copy. `DuckDB` treats each WITH as its own node and
        // inlines a single-reference inner body into the outer producer
        // (TPC-DS Q2 `wscs` inside `wswscs`). Rewriting the largest body
        // first restores that: the next pass sees the inner CTE once.
        let mut chosen: Option<CteCandidate> = None;
        for candidate in candidates {
            let take = match &chosen {
                None => true,
                Some(current) if candidate.work_saved > current.work_saved => true,
                Some(_) => false,
            };
            if take {
                chosen = Some(candidate);
            }
        }
        Ok(chosen)
    }

    fn contains_cayenne(&self, plan: &LogicalPlan) -> Result<bool> {
        plan.exists(|node| {
            Ok(if let LogicalPlan::TableScan(scan) = node {
                (self.is_cayenne_table_source)(scan.source.as_ref())
            } else {
                false
            })
        })
    }
}

fn should_skip_alias(name: &str) -> bool {
    name.starts_with("__") || name.starts_with(PROPAGATED_FILTER_ALIAS_PREFIX)
}

/// `DuckDB` `CTEInlining::TryInlining` for a CTE with `ref_count > 1` and no
/// explicit `AS [NOT] MATERIALIZED` hint: `true` means keep it materialized.
fn should_materialize(body: &LogicalPlan, copy_count: usize, consumer_has_limit: bool) -> bool {
    if copy_count < 2 {
        return false;
    }
    if contains_volatile(body) {
        return true;
    }
    if ends_in_aggregate_or_distinct(body) {
        return true;
    }
    let cheap = is_cheap_to_inline(body);
    let scans = count_base_table_scans(body);
    if !cheap && scans > 2 && scans.saturating_mul(copy_count) > 10 {
        return true;
    }
    if cheap || consumer_has_limit {
        return false;
    }
    true
}

/// `DuckDB` `EndsInAggregateOrDistinct`: aggregate, distinct, or window,
/// peeling single-child operators.
fn ends_in_aggregate_or_distinct(plan: &LogicalPlan) -> bool {
    match plan {
        LogicalPlan::Aggregate(_) | LogicalPlan::Distinct(_) | LogicalPlan::Window(_) => true,
        other if other.inputs().len() == 1 => ends_in_aggregate_or_distinct(other.inputs()[0]),
        _ => false,
    }
}

/// `DuckDB` `is_cheap_to_inline` / `EndsInDummyScan`: empty result, `Values`,
/// or a scan of an already-materialized CTE.
fn is_cheap_to_inline(plan: &LogicalPlan) -> bool {
    match plan {
        LogicalPlan::EmptyRelation(_) | LogicalPlan::Values(_) => true,
        LogicalPlan::Extension(extension)
            if extension
                .node
                .as_any()
                .downcast_ref::<CteScanNode>()
                .is_some() =>
        {
            true
        }
        other if other.inputs().len() == 1 => is_cheap_to_inline(other.inputs()[0]),
        _ => false,
    }
}

/// `DuckDB` `ContainsLimit`: `LIMIT` or `TOP_N` on a single-child chain from
/// the consumer root (not buried under a join).
fn contains_limit(plan: &LogicalPlan) -> bool {
    match plan {
        LogicalPlan::Limit(_) => true,
        LogicalPlan::Sort(sort) if sort.fetch.is_some() => true,
        other if other.inputs().len() == 1 => contains_limit(other.inputs()[0]),
        _ => false,
    }
}

fn count_base_table_scans(plan: &LogicalPlan) -> usize {
    let mut count = 0;
    let _ = plan.apply(|node| {
        if matches!(node, LogicalPlan::TableScan(_)) {
            count += 1;
        }
        Ok(TreeNodeRecursion::Continue)
    });
    count
}

fn contains_volatile(plan: &LogicalPlan) -> bool {
    let mut found = false;
    let _ = plan.apply_with_subqueries(|node| {
        for expr in node.expressions() {
            let _ = expr.apply(|e| {
                if let Expr::ScalarFunction(func) = e
                    && func.func.signature().volatility == Volatility::Volatile
                {
                    found = true;
                }
                Ok(TreeNodeRecursion::Continue)
            });
        }
        Ok(TreeNodeRecursion::Continue)
    });
    found
}

fn contains_recursive(plan: &LogicalPlan) -> Result<bool> {
    plan.exists(|node| Ok(matches!(node, LogicalPlan::RecursiveQuery(_))))
}

fn contains_cte_scan(plan: &LogicalPlan) -> Result<bool> {
    plan.exists(|node| {
        Ok(if let LogicalPlan::Extension(extension) = node {
            extension
                .node
                .as_any()
                .downcast_ref::<CteScanNode>()
                .is_some()
        } else {
            false
        })
    })
}

fn plan_node_count(plan: &LogicalPlan) -> usize {
    let mut count = 0;
    let _ = plan.apply(|_node| {
        count += 1;
        Ok(TreeNodeRecursion::Continue)
    });
    count
}

fn work_saved(copy_count: usize, body: &LogicalPlan) -> usize {
    copy_count
        .saturating_sub(1)
        .saturating_mul(plan_node_count(body))
}

fn materialize_candidate(plan: LogicalPlan, candidate: CteCandidate) -> Result<LogicalPlan> {
    let producer =
        absorb_consumer_filters(&plan, &candidate).unwrap_or_else(|| candidate.body.clone());
    let slot = Arc::new(MaterializedCteSlot::new(candidate.name.clone()));
    let scan_node = CteScanNode {
        name: candidate.name.clone(),
        schema: Arc::clone(&candidate.schema),
        slot: Arc::clone(&slot),
    };
    let scan_plan = LogicalPlan::Extension(Extension {
        node: Arc::new(scan_node),
    });

    let consumer = plan
        .transform_up_with_subqueries(|node| {
            let LogicalPlan::SubqueryAlias(alias) = &node else {
                return Ok(Transformed::no(node));
            };
            if alias.alias.table() != candidate.name {
                return Ok(Transformed::no(node));
            }
            if alias.input.as_ref() != &candidate.body {
                return Ok(Transformed::no(node));
            }
            Ok(Transformed::yes(scan_plan.clone()))
        })?
        .data;

    let materialized = MaterializedCteNode {
        name: candidate.name,
        producer,
        consumer,
        slot,
    };
    Ok(LogicalPlan::Extension(Extension {
        node: Arc::new(materialized),
    }))
}

/// Wrap the CTE body in `Filter(OR of per-copy predicates)` — `DuckDB`
/// `CTEFilterPusher`. That pass runs *after* filter pushdown and only
/// collects a `Filter` that sits directly on a CTE ref. This rule runs
/// before pushdown, so `cs1.syear = 2001` / `cs2.syear = 2002` still sit on
/// a parent `Filter`; a conjunct reaches a copy only when each of its columns
/// comes from that copy. A copy that needs the full CTE (TPC-H Q15 `max()`,
/// TPC-DS Q47 lag/lead) skips the wrap.
fn absorb_consumer_filters(plan: &LogicalPlan, candidate: &CteCandidate) -> Option<LogicalPlan> {
    let mut copy_filters = Vec::new();
    collect_copy_filters(
        plan,
        &candidate.name,
        &candidate.body,
        &[],
        &mut copy_filters,
    );
    // `find_candidate` does not count the copies in a recursive query, but
    // they read the buffer too. OR-ing the filters of the others can drop
    // rows they need.
    if copy_filters.len() != candidate.copy_count
        || copy_filters.is_empty()
        || copy_filters.iter().any(Option::is_none)
    {
        return None;
    }

    let predicate = disjunction(copy_filters.into_iter().flatten())?;
    Filter::try_new(predicate, Arc::new(candidate.body.clone()))
        .ok()
        .map(LogicalPlan::Filter)
}

/// Push, for each copy of the CTE below `plan`, the conjuncts of `inherited`
/// that hold for its rows, in the columns of `body`. `inherited` is in the
/// columns of `plan`.
fn collect_copy_filters(
    plan: &LogicalPlan,
    cte_name: &str,
    body: &LogicalPlan,
    inherited: &[Expr],
    out: &mut Vec<Option<Expr>>,
) {
    match plan {
        LogicalPlan::Filter(filter) => {
            // The lower filter first: it can guard a cast in the upper one.
            let mut conjuncts = movable_conjuncts(&filter.predicate);
            conjuncts.extend_from_slice(inherited);
            collect_copy_filters(&filter.input, cte_name, body, &conjuncts, out);
        }
        LogicalPlan::Join(join) => {
            // An outer or anti join keeps rows without a match, so a conjunct
            // can go only to a side where it cannot add such rows.
            let above = match join.join_type {
                JoinType::Inner => (true, true),
                JoinType::Left | JoinType::LeftSemi | JoinType::LeftAnti | JoinType::LeftMark => {
                    (true, false)
                }
                JoinType::Right
                | JoinType::RightSemi
                | JoinType::RightAnti
                | JoinType::RightMark => (false, true),
                JoinType::Full => (false, false),
            };
            let on = join.join_type.on_lr_is_preserved();
            let on_conjuncts = join.filter.as_ref().map(movable_conjuncts);
            for (input, take_above, take_on) in
                [(&join.left, above.0, on.0), (&join.right, above.1, on.1)]
            {
                let mut conjuncts = Vec::new();
                if take_on {
                    conjuncts.extend(on_conjuncts.iter().flatten().cloned());
                }
                if take_above {
                    conjuncts.extend_from_slice(inherited);
                }
                let conjuncts = in_columns_of_input(&conjuncts, |column| {
                    position(input.schema(), column).map(|_| Expr::Column(column.clone()))
                });
                collect_copy_filters(input, cte_name, body, &conjuncts, out);
            }
        }
        LogicalPlan::SubqueryAlias(alias) => {
            let conjuncts = in_columns_of_input(inherited, |column| {
                let index = position(&alias.schema, column)?;
                Some(Expr::from(alias.input.schema().qualified_field(index)))
            });
            if alias.alias.table() == cte_name && alias.input.as_ref() == body {
                // In the CTE the guard of a filter can be missing or run later.
                let filter = conjunction(conjuncts);
                out.push(filter.map(|filter| keep_failing_rows(filter, body.schema())));
                return;
            }
            collect_copy_filters(&alias.input, cte_name, body, &conjuncts, out);
        }
        LogicalPlan::Projection(projection) => {
            let conjuncts = in_columns_of_input(inherited, |column| {
                let index = position(&projection.schema, column)?;
                // A computed column would be computed again for the filter.
                let expr = projection.expr.get(index)?.clone().unalias();
                matches!(expr, Expr::Column(_) | Expr::Literal(..)).then_some(expr)
            });
            collect_copy_filters(&projection.input, cte_name, body, &conjuncts, out);
        }
        // A filter on a group key drops whole groups.
        LogicalPlan::Aggregate(aggregate)
            if !matches!(aggregate.group_expr.as_slice(), [Expr::GroupingSet(_)]) =>
        {
            let conjuncts = in_columns_of_input(inherited, |column| {
                let index = position(&aggregate.schema, column)?;
                let key = aggregate.group_expr.get(index)?.clone().unalias();
                matches!(key, Expr::Column(_)).then_some(key)
            });
            collect_copy_filters(&aggregate.input, cte_name, body, &conjuncts, out);
        }
        LogicalPlan::Distinct(Distinct::All(input)) => {
            collect_copy_filters(input, cte_name, body, inherited, out);
        }
        LogicalPlan::Sort(sort) if sort.fetch.is_none() => {
            collect_copy_filters(&sort.input, cte_name, body, inherited, out);
        }
        // A filter above a window or a limit is not a filter on the rows
        // below it.
        other => {
            for input in other.inputs() {
                collect_copy_filters(input, cte_name, body, &[], out);
            }
        }
    }

    let _ = plan.apply_subqueries(|subquery| {
        collect_copy_filters(subquery, cte_name, body, &[], out);
        Ok(TreeNodeRecursion::Continue)
    });
}

/// The index of exactly this column. `DFSchema::maybe_index_of_column` also
/// takes a column of `hr.staff` for one of the alias `staff`.
fn position(schema: &DFSchema, column: &Column) -> Option<usize> {
    schema.iter().position(|(qualifier, field)| {
        qualifier == column.relation.as_ref() && field.name() == &column.name
    })
}

/// The conjuncts that give the same answer wherever their columns exist.
fn movable_conjuncts(predicate: &Expr) -> Vec<Expr> {
    split_conjunction_owned(predicate.clone())
        .into_iter()
        .filter(|expr| {
            !expr_contains_subquery(expr) && !expr.contains_outer() && !expr.is_volatile()
        })
        .collect()
}

/// The filter in a form that cannot fail. It also keeps the rows on which the
/// original fails: the original runs above the CTE, and fails there unless
/// another filter drops them. So the CTE gets no other rows than from the
/// original, except where that one fails. A filter for which this is not
/// certain stays as it is.
fn keep_failing_rows(filter: Expr, schema: &DFSchemaRef) -> Expr {
    // An operation that the optimizer removes does not fail.
    let context = SimplifyContext::builder()
        .with_schema(Arc::clone(schema))
        .build();
    let tried = ExprSimplifier::new(context)
        .simplify(filter.clone())
        .and_then(|simplified| or_failure(simplified, schema));
    match tried {
        Ok(tried) if tried.transformed => tried.data,
        _ => filter,
    }
}

fn or_failure(filter: Expr, schema: &DFSchema) -> Result<Transformed<Expr>> {
    match filter {
        Expr::BinaryExpr(BinaryExpr {
            left,
            op: op @ (Operator::And | Operator::Or),
            right,
        }) => {
            let (left, right) = (or_failure(*left, schema)?, or_failure(*right, schema)?);
            Ok(Transformed::new_transformed(
                binary_expr(left.data, op, right.data),
                left.transformed || right.transformed,
            ))
        }
        filter if !reads_every_operand(&filter)? => Ok(Transformed::no(filter)),
        filter => {
            let mut failures = Vec::new();
            let tried = filter.transform_up(|node| {
                Ok(match null_on_failure(&node, schema)? {
                    Some((tried, fails)) => {
                        failures.push(fails);
                        Transformed::yes(tried)
                    }
                    None => Transformed::no(node),
                })
            })?;
            Ok(tried.update_data(|tried| failures.into_iter().fold(tried, Expr::or)))
        }
    }
}

/// Whether this is a comparison that evaluates its operands for every row, and
/// is NULL if one of them is.
fn reads_every_operand(filter: &Expr) -> Result<bool> {
    let compares = match filter {
        Expr::Not(filter) => return reads_every_operand(filter),
        Expr::BinaryExpr(binary) => matches!(
            binary.op,
            Operator::Eq
                | Operator::NotEq
                | Operator::Lt
                | Operator::LtEq
                | Operator::Gt
                | Operator::GtEq
        ),
        Expr::InList(in_list) => !in_list.list.iter().any(Expr::any_column_refs),
        _ => false,
    };
    Ok(compares
        && !filter.exists(|node| {
            Ok(node.short_circuits() || matches!(node, Expr::HigherOrderFunction(_)))
        })?)
}

/// For an operation that can fail for one row and not for another: the same
/// with NULL for such a row, and the condition on which it fails.
fn null_on_failure(expr: &Expr, schema: &DFSchema) -> Result<Option<(Expr, Expr)>> {
    let with_try_cast = |from: &Expr, to: DataType| {
        let tried = try_cast(from.clone(), to);
        let fails = from.clone().is_not_null().and(tried.clone().is_null());
        (tried, fails)
    };
    let null_if = |fails: &Expr, operand: &Expr| {
        let null = ScalarValue::try_new_null(&operand.get_type(schema)?)?;
        when(fails.clone(), lit(null)).otherwise(operand.clone())
    };
    match expr {
        Expr::Cast(cast) if cast.expr.any_column_refs() => {
            let to = expr.get_type(schema)?;
            let fits = to.is_nested() || always_fits(&cast.expr.get_type(schema)?, &to);
            Ok((!fits).then(|| with_try_cast(&cast.expr, to)))
        }
        Expr::BinaryExpr(BinaryExpr {
            left,
            op: op @ (Operator::Divide | Operator::Modulo),
            right,
        }) if right.any_column_refs() => {
            let divisor = right.get_type(schema)?;
            if !divisor.is_integer() && !divisor.is_decimal() {
                return Ok(None);
            }
            let is_zero = right
                .as_ref()
                .clone()
                .eq(lit(ScalarValue::new_zero(&divisor)?));
            let tried = binary_expr(left.as_ref().clone(), *op, null_if(&is_zero, right)?);
            let fails = if left.any_column_refs() {
                left.as_ref().clone().is_not_null().and(is_zero)
            } else {
                is_zero
            };
            Ok(Some((tried, fails)))
        }
        Expr::ScalarFunction(function) => {
            let [text] = function.args.as_slice() else {
                return Ok(None);
            };
            let parsed = match function.name() {
                "to_date" => DataType::Date32,
                name if name == "to_unixtime" || name.starts_with("to_timestamp") => {
                    DataType::Timestamp(TimeUnit::Nanosecond, None)
                }
                _ => return Ok(None),
            };
            if !text.any_column_refs() || !text.get_type(schema)?.is_string() {
                return Ok(None);
            }
            let (_, fails) = with_try_cast(text, parsed);
            let args = vec![null_if(&fails, text)?];
            let tried = ScalarFunction::new_udf(Arc::clone(&function.func), args);
            Ok(Some((Expr::ScalarFunction(tried), fails)))
        }
        _ => Ok(None),
    }
}

/// Whether a cast to `to` works for every value of `from`. Dates and times
/// count as always in range.
fn always_fits(from: &DataType, to: &DataType) -> bool {
    if from == to {
        return true;
    }
    let to_binary = matches!(
        to,
        DataType::Binary | DataType::LargeBinary | DataType::BinaryView
    );
    if from.is_string() {
        return to.is_string() || to_binary;
    }
    if to.is_string() {
        return !from.is_binary();
    }
    if to.is_integer() {
        let (from_width, to_width) = (from.primitive_width(), to.primitive_width());
        return match (from.is_signed_integer(), to.is_signed_integer()) {
            (true, true) => from_width <= to_width,
            (true, false) => false,
            (false, true) if from.is_unsigned_integer() => from_width < to_width,
            (false, false) if from.is_unsigned_integer() => from_width <= to_width,
            (false, _) => matches!(from, DataType::Boolean),
        };
    }
    if to.is_decimal() {
        return match (decimal_digits(from), decimal_digits(to)) {
            // Rounding to fewer places can add a digit.
            (Some((from, from_scale)), Some((to, to_scale))) => {
                from < to || (from == to && from_scale <= to_scale)
            }
            _ => false,
        };
    }
    true
}

/// The most digits before the decimal point, and the digits after it.
fn decimal_digits(data_type: &DataType) -> Option<(i16, i16)> {
    Some(match data_type {
        DataType::Int8 | DataType::UInt8 => (3, 0),
        DataType::Int16 | DataType::UInt16 => (5, 0),
        DataType::Int32 | DataType::UInt32 => (10, 0),
        DataType::Int64 => (19, 0),
        DataType::UInt64 => (20, 0),
        DataType::Decimal32(precision, scale)
        | DataType::Decimal64(precision, scale)
        | DataType::Decimal128(precision, scale)
        | DataType::Decimal256(precision, scale) => {
            let scale = i16::from(*scale);
            (i16::from(*precision) - scale, scale)
        }
        _ => return None,
    })
}

/// `conjuncts` in the columns of an input, without those that name a column
/// `to_input` does not find there.
fn in_columns_of_input(
    conjuncts: &[Expr],
    to_input: impl Fn(&Column) -> Option<Expr>,
) -> Vec<Expr> {
    conjuncts
        .iter()
        .filter_map(|expr| {
            let mut found = true;
            let mapped = expr.clone().transform(|node| {
                let Expr::Column(column) = &node else {
                    return Ok(Transformed::no(node));
                };
                let Some(expr) = to_input(column) else {
                    found = false;
                    return Ok(Transformed::no(node));
                };
                Ok(Transformed::yes(expr))
            });
            mapped.ok().filter(|_| found).map(|mapped| mapped.data)
        })
        .collect()
}

fn expr_contains_subquery(expr: &Expr) -> bool {
    expr.exists(|node| {
        Ok(matches!(
            node,
            Expr::ScalarSubquery(_)
                | Expr::InSubquery(_)
                | Expr::Exists(_)
                | Expr::SetComparison(_)
        ))
    })
    .unwrap_or(true)
}

/// Shared buffer filled on first execution of a [`MaterializedCteExec`].
#[derive(Debug)]
struct MaterializedCteSlot {
    name: String,
    producer: RwLock<Option<Arc<dyn ExecutionPlan>>>,
    cell: OnceCell<Arc<MaterializedCteData>>,
}

impl MaterializedCteSlot {
    fn new(name: String) -> Self {
        Self {
            name,
            producer: RwLock::new(None),
            cell: OnceCell::new(),
        }
    }

    fn set_producer(&self, producer: Arc<dyn ExecutionPlan>) {
        *self.producer.write() = Some(producer);
    }
}

struct MaterializedCteData {
    batches: Vec<RecordBatch>,
    schema: SchemaRef,
    /// Held so the query memory pool accounts the buffered CTE for the
    /// lifetime of the physical plan instance.
    _reservation: MemoryReservation,
}

impl fmt::Debug for MaterializedCteData {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("MaterializedCteData")
            .field("batches", &self.batches.len())
            .field("schema", &self.schema)
            .finish_non_exhaustive()
    }
}

/// Producer/consumer wrapper: input 0 is the CTE body, input 1 is the query
/// that reads it via [`CteScanNode`].
#[derive(Debug)]
struct MaterializedCteNode {
    name: String,
    producer: LogicalPlan,
    consumer: LogicalPlan,
    slot: Arc<MaterializedCteSlot>,
}

impl Hash for MaterializedCteNode {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.name.hash(state);
        self.producer.hash(state);
        self.consumer.hash(state);
    }
}

impl PartialEq for MaterializedCteNode {
    fn eq(&self, other: &Self) -> bool {
        self.name == other.name
            && self.producer == other.producer
            && self.consumer == other.consumer
    }
}

impl Eq for MaterializedCteNode {}

impl PartialOrd for MaterializedCteNode {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        self.name.partial_cmp(&other.name)
    }
}

impl UserDefinedLogicalNodeCore for MaterializedCteNode {
    fn name(&self) -> &'static str {
        MATERIALIZED_CTE_NODE_NAME
    }

    fn inputs(&self) -> Vec<&LogicalPlan> {
        vec![&self.producer, &self.consumer]
    }

    fn schema(&self) -> &DFSchemaRef {
        self.consumer.schema()
    }

    fn expressions(&self) -> Vec<Expr> {
        vec![]
    }

    fn fmt_for_explain(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{MATERIALIZED_CTE_NODE_NAME}: name={}", self.name)
    }

    fn with_exprs_and_inputs(&self, exprs: Vec<Expr>, inputs: Vec<LogicalPlan>) -> Result<Self> {
        if !exprs.is_empty() {
            return plan_err!("{MATERIALIZED_CTE_NODE_NAME} does not take expressions");
        }
        let mut inputs = inputs.into_iter();
        let Some(producer) = inputs.next() else {
            return plan_err!("{MATERIALIZED_CTE_NODE_NAME} requires a producer and a consumer");
        };
        let Some(consumer) = inputs.next() else {
            return plan_err!("{MATERIALIZED_CTE_NODE_NAME} requires a producer and a consumer");
        };
        if inputs.next().is_some() {
            return plan_err!("{MATERIALIZED_CTE_NODE_NAME} requires exactly two inputs");
        }
        Ok(Self {
            name: self.name.clone(),
            producer,
            consumer,
            slot: Arc::clone(&self.slot),
        })
    }
}

/// Leaf that reads a buffer produced by the enclosing [`MaterializedCteNode`].
#[derive(Debug)]
struct CteScanNode {
    name: String,
    schema: DFSchemaRef,
    slot: Arc<MaterializedCteSlot>,
}

impl Hash for CteScanNode {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.name.hash(state);
        self.schema.hash(state);
    }
}

impl PartialEq for CteScanNode {
    fn eq(&self, other: &Self) -> bool {
        self.name == other.name && self.schema == other.schema
    }
}

impl Eq for CteScanNode {}

impl PartialOrd for CteScanNode {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        self.name.partial_cmp(&other.name)
    }
}

impl UserDefinedLogicalNodeCore for CteScanNode {
    fn name(&self) -> &'static str {
        CTE_SCAN_NODE_NAME
    }

    fn inputs(&self) -> Vec<&LogicalPlan> {
        vec![]
    }

    fn schema(&self) -> &DFSchemaRef {
        &self.schema
    }

    fn expressions(&self) -> Vec<Expr> {
        vec![]
    }

    fn fmt_for_explain(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{CTE_SCAN_NODE_NAME}: name={}", self.name)
    }

    fn with_exprs_and_inputs(&self, exprs: Vec<Expr>, inputs: Vec<LogicalPlan>) -> Result<Self> {
        if !exprs.is_empty() || !inputs.is_empty() {
            return plan_err!("{CTE_SCAN_NODE_NAME} is a leaf and takes no expressions or inputs");
        }
        Ok(Self {
            name: self.name.clone(),
            schema: Arc::clone(&self.schema),
            slot: Arc::clone(&self.slot),
        })
    }
}

/// Plans [`MaterializedCteNode`] / [`CteScanNode`] into physical operators.
#[derive(Debug, Default)]
pub struct CayenneCteMaterializationPlanner;

#[async_trait]
impl ExtensionPlanner for CayenneCteMaterializationPlanner {
    async fn plan_extension(
        &self,
        _planner: &dyn PhysicalPlanner,
        node: &dyn UserDefinedLogicalNode,
        _logical_inputs: &[&LogicalPlan],
        physical_inputs: &[Arc<dyn ExecutionPlan>],
        _session_state: &dyn Session,
        _planning_ctx: &datafusion::logical_expr::physical_planning_context::PhysicalPlanningContext,
    ) -> DFResult<Option<Arc<dyn ExecutionPlan>>> {
        if let Some(materialized) = node.as_any().downcast_ref::<MaterializedCteNode>() {
            if physical_inputs.len() != 2 {
                return internal_err!(
                    "{MATERIALIZED_CTE_NODE_NAME} expected 2 physical inputs, got {}",
                    physical_inputs.len()
                );
            }
            let producer = Arc::clone(&physical_inputs[0]);
            let consumer = Arc::clone(&physical_inputs[1]);
            return Ok(Some(Arc::new(MaterializedCteExec::new(
                materialized.name.clone(),
                producer,
                consumer,
                Arc::clone(&materialized.slot),
            ))));
        }

        if let Some(scan) = node.as_any().downcast_ref::<CteScanNode>() {
            if !physical_inputs.is_empty() {
                return internal_err!("{CTE_SCAN_NODE_NAME} expected 0 physical inputs");
            }
            return Ok(Some(Arc::new(CteScanExec::new(
                scan.name.clone(),
                Arc::clone(scan.schema.inner()),
                Arc::clone(&scan.slot),
            ))));
        }

        Ok(None)
    }
}

#[derive(Debug)]
struct MaterializedCteExec {
    name: String,
    producer: Arc<dyn ExecutionPlan>,
    consumer: Arc<dyn ExecutionPlan>,
    slot: Arc<MaterializedCteSlot>,
}

impl MaterializedCteExec {
    fn new(
        name: String,
        producer: Arc<dyn ExecutionPlan>,
        consumer: Arc<dyn ExecutionPlan>,
        slot: Arc<MaterializedCteSlot>,
    ) -> Self {
        slot.set_producer(Arc::clone(&producer));
        Self {
            name,
            producer,
            consumer,
            slot,
        }
    }
}

impl DisplayAs for MaterializedCteExec {
    fn fmt_as(&self, t: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        match t {
            DisplayFormatType::Default | DisplayFormatType::Verbose => {
                write!(f, "MaterializedCteExec: name={}", self.name)
            }
            DisplayFormatType::TreeRender => write!(f, "name={}", self.name),
        }
    }
}

impl ExecutionPlan for MaterializedCteExec {
    fn name(&self) -> &'static str {
        "MaterializedCteExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        self.consumer.properties()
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
        vec![&self.producer, &self.consumer]
    }

    fn maintains_input_order(&self) -> Vec<bool> {
        vec![false, true]
    }

    fn benefits_from_input_partitioning(&self) -> Vec<bool> {
        vec![false, false]
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        if children.len() != 2 {
            return internal_err!("MaterializedCteExec requires exactly two children");
        }
        Ok(Arc::new(Self::new(
            self.name.clone(),
            Arc::clone(&children[0]),
            Arc::clone(&children[1]),
            Arc::clone(&self.slot),
        )))
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        let consumer = Arc::clone(&self.consumer);
        let slot = Arc::clone(&self.slot);
        let ctx = Arc::clone(&context);
        let materialize: BoxFuture<'static, Result<Arc<MaterializedCteData>>> =
            Box::pin(async move { ensure_materialized(slot, ctx).await });

        Ok(Box::pin(MaterializedCteStream {
            materialize: Some(materialize),
            consumer,
            context,
            partition,
            inner: None,
            schema: self.consumer.schema(),
        }))
    }
}

struct MaterializedCteStream {
    materialize: Option<BoxFuture<'static, Result<Arc<MaterializedCteData>>>>,
    consumer: Arc<dyn ExecutionPlan>,
    context: Arc<TaskContext>,
    partition: usize,
    inner: Option<SendableRecordBatchStream>,
    schema: SchemaRef,
}

impl Stream for MaterializedCteStream {
    type Item = Result<RecordBatch>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        loop {
            if let Some(inner) = self.inner.as_mut() {
                return inner.as_mut().poll_next(cx);
            }

            let Some(fut) = self.materialize.as_mut() else {
                return Poll::Ready(Some(internal_err!(
                    "MaterializedCteStream polled after materialization future was dropped"
                )));
            };

            match fut.as_mut().poll(cx) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(Err(e)) => {
                    self.materialize = None;
                    return Poll::Ready(Some(Err(e)));
                }
                Poll::Ready(Ok(_)) => {
                    self.materialize = None;
                    match self
                        .consumer
                        .execute(self.partition, Arc::clone(&self.context))
                    {
                        Ok(stream) => self.inner = Some(stream),
                        Err(e) => return Poll::Ready(Some(Err(e))),
                    }
                }
            }
        }
    }
}

impl RecordBatchStream for MaterializedCteStream {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }
}

async fn ensure_materialized(
    slot: Arc<MaterializedCteSlot>,
    context: Arc<TaskContext>,
) -> Result<Arc<MaterializedCteData>> {
    let data = slot
        .cell
        .get_or_try_init(|| {
            let name = slot.name.clone();
            let producer = slot.producer.read().as_ref().map(Arc::clone);
            async move {
                let Some(producer) = producer else {
                    return exec_err!("CTE '{name}' was scanned before its producer was planned");
                };
                collect_producer(producer, context, name).await
            }
        })
        .await?;
    Ok(Arc::clone(data))
}

async fn collect_producer(
    producer: Arc<dyn ExecutionPlan>,
    context: Arc<TaskContext>,
    name: String,
) -> Result<Arc<MaterializedCteData>> {
    let reservation =
        MemoryConsumer::new(format!("MaterializedCte:{name}")).register(context.memory_pool());
    let schema = producer.schema();
    // Drive every producer partition concurrently. Sequential `execute(0),
    // drain, execute(1), …` deadlocks on `RepartitionExec`: that operator
    // starts a background task that writes every input row onto N output
    // channels, and a bounded unread channel stalls the producer (TPC-DS Q95
    // `ws_wh` self-join hung for hours at <1% CPU).
    let collect_plan: Arc<dyn ExecutionPlan> =
        if producer.output_partitioning().partition_count() <= 1 {
            producer
        } else {
            Arc::new(CoalescePartitionsExec::new(producer))
        };
    let mut stream = collect_plan.execute(0, Arc::clone(&context))?;
    let mut batches = Vec::new();
    while let Some(batch) = stream.next().await {
        let batch = batch?;
        reservation.try_grow(batch.get_array_memory_size())?;
        batches.push(batch);
    }

    tracing::debug!(
        cte = name.as_str(),
        batches = batches.len(),
        "Finished materializing CTE"
    );

    Ok(Arc::new(MaterializedCteData {
        batches,
        schema,
        _reservation: reservation,
    }))
}

#[derive(Debug)]
struct CteScanExec {
    name: String,
    slot: Arc<MaterializedCteSlot>,
    cache: Arc<PlanProperties>,
}

impl CteScanExec {
    fn new(name: String, schema: SchemaRef, slot: Arc<MaterializedCteSlot>) -> Self {
        let cache = Arc::new(PlanProperties::new(
            EquivalenceProperties::new(schema),
            Partitioning::UnknownPartitioning(1),
            EmissionType::Incremental,
            Boundedness::Bounded,
        ));
        Self { name, slot, cache }
    }
}

/// Test leaf that reports `name() == "CteScanExec"` so the sort-merge
/// rewriter can see a materialized CTE without executing one.
#[cfg(test)]
pub(crate) fn test_cte_scan_exec(name: &str, schema: SchemaRef) -> Arc<dyn ExecutionPlan> {
    Arc::new(CteScanExec::new(
        name.to_string(),
        schema,
        Arc::new(MaterializedCteSlot::new(name.to_string())),
    ))
}

impl DisplayAs for CteScanExec {
    fn fmt_as(&self, t: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        match t {
            DisplayFormatType::Default | DisplayFormatType::Verbose => {
                write!(f, "CteScanExec: name={}", self.name)
            }
            DisplayFormatType::TreeRender => write!(f, "name={}", self.name),
        }
    }
}

impl ExecutionPlan for CteScanExec {
    fn name(&self) -> &'static str {
        "CteScanExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.cache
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

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        if children.is_empty() {
            Ok(self)
        } else {
            internal_err!("CteScanExec is a leaf")
        }
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        if partition != 0 {
            return exec_err!(
                "CteScanExec for CTE '{}' got partition {partition} (expected 0)",
                self.name
            );
        }
        let slot = Arc::clone(&self.slot);
        let schema = self.schema();
        let load: BoxFuture<'static, Result<Arc<MaterializedCteData>>> =
            Box::pin(async move { ensure_materialized(slot, context).await });
        Ok(Box::pin(CteScanStream {
            load: Some(load),
            data: None,
            index: 0,
            schema,
        }))
    }
}

struct CteScanStream {
    load: Option<BoxFuture<'static, Result<Arc<MaterializedCteData>>>>,
    data: Option<Arc<MaterializedCteData>>,
    index: usize,
    schema: SchemaRef,
}

impl Stream for CteScanStream {
    type Item = Result<RecordBatch>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        loop {
            if let Some(batch) = self
                .data
                .as_ref()
                .and_then(|data| data.batches.get(self.index).cloned())
            {
                self.index += 1;
                return Poll::Ready(Some(Ok(batch)));
            }
            if self.data.is_some() {
                return Poll::Ready(None);
            }

            let Some(fut) = self.load.as_mut() else {
                return Poll::Ready(Some(internal_err!(
                    "CteScanStream polled after the load future was dropped"
                )));
            };

            match fut.as_mut().poll(cx) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(Err(e)) => {
                    self.load = None;
                    return Poll::Ready(Some(Err(e)));
                }
                Poll::Ready(Ok(data)) => {
                    self.load = None;
                    self.data = Some(data);
                }
            }
        }
    }
}

impl RecordBatchStream for CteScanStream {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::array::{Int64Array, StringArray};
    use datafusion::arrow::datatypes::{Field, Schema};
    use datafusion::catalog::MemTable;
    use datafusion::execution::SessionStateBuilder;
    use datafusion::optimizer::Optimizer;
    use datafusion::physical_plan::displayable;
    use datafusion::prelude::{SessionConfig, SessionContext};
    use runtime_datafusion::extension::ExtensionPlanQueryPlanner;

    use super::*;

    fn rule() -> CayenneCteMaterialization {
        CayenneCteMaterialization::new_with_table_source_predicate(|_| true)
    }

    fn batches() -> Result<Vec<RecordBatch>> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("x", DataType::Int64, false),
            Field::new("y", DataType::Int64, false),
            Field::new("label", DataType::Utf8, false),
        ]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from(vec![1, 1, 2, 2, 3])),
                Arc::new(Int64Array::from(vec![10, 20, 30, 40, 50])),
                Arc::new(StringArray::from(vec!["a", "a", "b", "b", "c"])),
            ],
        )?;
        Ok(vec![batch])
    }

    fn ctx_with_table() -> Result<SessionContext> {
        let ctx = SessionContext::new();
        let rows = batches()?;
        let schema = rows[0].schema();
        ctx.register_table("t", Arc::new(MemTable::try_new(schema, vec![rows])?))?;
        Ok(ctx)
    }

    async fn unoptimized(ctx: &SessionContext, sql: &str) -> Result<LogicalPlan> {
        Ok(ctx.sql(sql).await?.logical_plan().clone())
    }

    fn apply_rule(plan: LogicalPlan) -> Result<Transformed<LogicalPlan>> {
        rule().rewrite(plan, &datafusion::optimizer::OptimizerContext::new())
    }

    fn materialized_cte_names(plan: &LogicalPlan) -> Vec<String> {
        let mut names = Vec::new();
        let _ = plan.apply_with_subqueries(|node| {
            if let LogicalPlan::Extension(extension) = node
                && let Some(materialized) = extension
                    .node
                    .as_any()
                    .downcast_ref::<MaterializedCteNode>()
            {
                names.push(materialized.name.clone());
            }
            Ok(TreeNodeRecursion::Continue)
        });
        names
    }

    fn materialized_producer(plan: &LogicalPlan) -> Option<LogicalPlan> {
        let mut producer = None;
        let _ = plan.apply_with_subqueries(|node| {
            if let LogicalPlan::Extension(extension) = node
                && let Some(materialized) = extension
                    .node
                    .as_any()
                    .downcast_ref::<MaterializedCteNode>()
            {
                producer = Some(materialized.producer.clone());
            }
            Ok(TreeNodeRecursion::Continue)
        });
        producer
    }

    fn plan_contains_node(plan: &LogicalPlan, name: &str) -> bool {
        let mut found = false;
        let _ = plan.apply_with_subqueries(|node| {
            if let LogicalPlan::Extension(extension) = node
                && extension.node.name() == name
            {
                found = true;
                return Ok(TreeNodeRecursion::Stop);
            }
            Ok(TreeNodeRecursion::Continue)
        });
        found
    }

    fn count_aggregates(plan: &LogicalPlan) -> usize {
        let mut count = 0;
        let _ = plan.apply(|node| {
            if matches!(node, LogicalPlan::Aggregate(_)) {
                count += 1;
            }
            Ok(TreeNodeRecursion::Continue)
        });
        count
    }

    #[tokio::test]
    async fn multi_ref_aggregate_cte_is_materialized() -> Result<()> {
        let ctx = ctx_with_table()?;
        let plan = unoptimized(
            &ctx,
            "WITH expensive AS (SELECT x, sum(y) AS s FROM t GROUP BY x) \
             SELECT a.x, b.s FROM expensive a JOIN expensive b ON a.x = b.x",
        )
        .await?;
        let rewritten = apply_rule(plan)?;
        assert!(
            rewritten.transformed,
            "expected a rewrite: {}",
            rewritten.data
        );
        assert!(
            plan_contains_node(&rewritten.data, MATERIALIZED_CTE_NODE_NAME),
            "missing MaterializedCte:\n{}",
            rewritten.data
        );
        assert!(
            plan_contains_node(&rewritten.data, CTE_SCAN_NODE_NAME),
            "missing CteScan:\n{}",
            rewritten.data
        );
        assert_eq!(
            count_aggregates(&rewritten.data),
            1,
            "aggregate should run once:\n{}",
            rewritten.data
        );
        Ok(())
    }

    #[tokio::test]
    async fn multi_ref_scalar_subquery_cte_is_materialized() -> Result<()> {
        let ctx = ctx_with_table()?;
        let plan = unoptimized(
            &ctx,
            "WITH expensive AS (SELECT x, sum(y) AS s FROM t GROUP BY x) \
             SELECT x, s FROM expensive WHERE s = (SELECT max(s) FROM expensive)",
        )
        .await?;
        let rewritten = apply_rule(plan)?;
        assert!(
            rewritten.transformed,
            "expected a rewrite of a CTE used in FROM and in a scalar subquery: {}",
            rewritten.data
        );
        assert!(
            plan_contains_node(&rewritten.data, MATERIALIZED_CTE_NODE_NAME),
            "missing MaterializedCte:\n{}",
            rewritten.data
        );
        assert_eq!(
            count_aggregates(&rewritten.data),
            1,
            "GROUP BY aggregate should run once:\n{}",
            rewritten.data
        );
        Ok(())
    }

    #[tokio::test]
    async fn explain_analyze_of_a_materialized_cte_runs() -> Result<()> {
        let ctx = session_with_rule();
        register_i64(&ctx, "t", "x", &[1, 1, 2])?;
        let batches = collect_sql(
            &ctx,
            "EXPLAIN ANALYZE WITH expensive AS (SELECT x, count(*) AS n FROM t GROUP BY x) \
             SELECT a.x, b.n FROM expensive a JOIN expensive b ON a.x = b.x",
        )
        .await?;
        let plan = utf8_col(&batches, 1);
        assert!(
            plan.iter()
                .flatten()
                .any(|text| text.contains("MaterializedCteExec: name=expensive")),
            "{plan:?}"
        );
        Ok(())
    }

    #[tokio::test]
    async fn single_ref_cte_is_not_materialized() -> Result<()> {
        let ctx = ctx_with_table()?;
        let plan = unoptimized(
            &ctx,
            "WITH expensive AS (SELECT x, sum(y) AS s FROM t GROUP BY x) \
             SELECT * FROM expensive",
        )
        .await?;
        let rewritten = apply_rule(plan)?;
        assert!(
            !rewritten.transformed,
            "single-ref CTE should stay inlined:\n{}",
            rewritten.data
        );
        Ok(())
    }

    #[tokio::test]
    async fn pass_through_multi_ref_cte_is_materialized() -> Result<()> {
        // `DuckDB` keeps a multi-reference CTE materialized unless it is cheap
        // or the consumer has LIMIT / TOP_N.
        let ctx = ctx_with_table()?;
        let plan = unoptimized(
            &ctx,
            "WITH base AS (SELECT * FROM t) \
             SELECT a.x FROM base a JOIN base b ON a.x = b.x",
        )
        .await?;
        let rewritten = apply_rule(plan)?;
        assert!(
            rewritten.transformed,
            "`DuckDB` materializes a multi-reference pass-through CTE:\n{}",
            rewritten.data
        );
        Ok(())
    }

    #[tokio::test]
    async fn pass_through_cte_with_limit_is_inlined() -> Result<()> {
        // `DuckDB` `ContainsLimit`: inlining lets LIMIT abort the CTE body.
        let ctx = ctx_with_table()?;
        let plan = unoptimized(
            &ctx,
            "WITH base AS (SELECT * FROM t) \
             SELECT a.x FROM base a JOIN base b ON a.x = b.x \
             LIMIT 10",
        )
        .await?;
        let rewritten = apply_rule(plan)?;
        assert!(
            !rewritten.transformed,
            "`DuckDB` inlines a non-aggregate CTE under LIMIT:\n{}",
            rewritten.data
        );
        Ok(())
    }

    #[tokio::test]
    async fn aggregate_cte_with_limit_stays_materialized() -> Result<()> {
        let ctx = ctx_with_table()?;
        let plan = unoptimized(
            &ctx,
            "WITH expensive AS (SELECT x, sum(y) AS s FROM t GROUP BY x) \
             SELECT a.x FROM expensive a JOIN expensive b ON a.x = b.x \
             LIMIT 10",
        )
        .await?;
        let rewritten = apply_rule(plan)?;
        assert!(
            rewritten.transformed,
            "`DuckDB` still materializes an aggregate CTE under LIMIT:\n{}",
            rewritten.data
        );
        Ok(())
    }

    #[tokio::test]
    async fn pass_through_scalar_subquery_cte_is_materialized() -> Result<()> {
        let ctx = ctx_with_table()?;
        let plan = unoptimized(
            &ctx,
            "WITH base AS (SELECT * FROM t) \
             SELECT x FROM base WHERE x = (SELECT max(x) FROM base)",
        )
        .await?;
        let rewritten = apply_rule(plan)?;
        assert!(
            rewritten.transformed,
            "`DuckDB` materializes a pass-through CTE used in FROM and in a scalar subquery:\n{}",
            rewritten.data
        );
        Ok(())
    }

    #[tokio::test]
    async fn prefers_outer_aggregate_cte_over_inner_union() -> Result<()> {
        // TPC-DS Q2: `wscs` is a union of scans, `wswscs` aggregates it and is
        // read twice. Materializing `wscs` buffers the unfiltered fact union
        // and still runs the weekly aggregate twice.
        let ctx = session_with_rule();
        register_i64(&ctx, "web", "x", &[1, 2])?;
        register_i64(&ctx, "cat", "x", &[3, 4])?;
        let sql = "WITH wscs AS ( \
                     SELECT x FROM (SELECT x FROM web UNION ALL SELECT x FROM cat) \
                   ), \
                   wswscs AS ( \
                     SELECT x, count(*) AS n FROM wscs GROUP BY x \
                   ) \
                   SELECT a.x FROM wswscs a JOIN wswscs b ON a.x = b.x \
                   ORDER BY a.x";
        let plan = optimized_plan(&ctx, sql).await?;
        let names = materialized_cte_names(&plan);
        assert!(
            names.iter().any(|name| name == "wswscs"),
            "expected MaterializedCte wswscs, got {names:?}:\n{plan}"
        );
        assert!(
            names.iter().all(|name| name != "wscs"),
            "inner union must stay inlined, got {names:?}:\n{plan}"
        );
        let batches = collect_sql(&ctx, sql).await?;
        assert_eq!(
            i64_col(&batches, 0),
            vec![Some(1), Some(2), Some(3), Some(4)]
        );
        Ok(())
    }

    #[tokio::test]
    async fn prefers_outer_join_aggregate_over_inner_aggregate() -> Result<()> {
        // TPC-DS Q64: `cs_ui` is a small inner aggregate; `cross_sales` is the
        // large join+aggregate used twice. Materializing `cs_ui` still runs
        // the big join twice.
        let ctx = session_with_rule();
        register_i64(&ctx, "t", "x", &[1, 1, 2, 2])?;
        let sql = "WITH cs_ui AS ( \
                     SELECT x, count(*) AS n FROM t GROUP BY x \
                   ), \
                   cross_sales AS ( \
                     SELECT c.x, sum(c.n) AS s FROM cs_ui c JOIN t u ON c.x = u.x GROUP BY c.x \
                   ) \
                   SELECT a.x FROM cross_sales a JOIN cross_sales b ON a.x = b.x \
                   ORDER BY a.x";
        let plan = optimized_plan(&ctx, sql).await?;
        let names = materialized_cte_names(&plan);
        assert!(
            names.iter().any(|name| name == "cross_sales"),
            "expected MaterializedCte cross_sales, got {names:?}:\n{plan}"
        );
        assert!(
            names.iter().all(|name| name != "cs_ui"),
            "inner aggregate must stay inside the outer producer, got {names:?}:\n{plan}"
        );
        Ok(())
    }

    #[tokio::test]
    async fn absorbs_distinct_literal_filters_into_producer() -> Result<()> {
        // TPC-DS Q64 / Q75: each reference of the aggregate CTE is filtered
        // to a different year. OR those literals onto the producer so the
        // buffered body is not every year.
        let ctx = ctx_with_table()?;
        let sql = "WITH sales AS ( \
                     SELECT x, y, sum(y) AS s FROM t GROUP BY x, y \
                   ) \
                   SELECT a.x FROM sales a, sales b \
                   WHERE a.y = 10 AND b.y = 20 AND a.x = b.x \
                   ORDER BY a.x";
        let plan = unoptimized(&ctx, sql).await?;
        let rewritten = apply_rule(plan)?;
        assert!(
            rewritten.transformed,
            "expected to materialize sales:\n{}",
            rewritten.data
        );
        let names = materialized_cte_names(&rewritten.data);
        assert!(
            names.iter().any(|name| name == "sales"),
            "expected MaterializedCte sales, got {names:?}:\n{}",
            rewritten.data
        );
        let producer =
            materialized_producer(&rewritten.data).expect("materialized CTE must have a producer");
        let display = format!("{producer}");
        assert!(
            display.contains("y = Int64(10)") && display.contains("y = Int64(20)"),
            "producer should OR the consumer literal filters:\n{display}"
        );
        assert!(
            display.contains(" OR "),
            "expected a disjunction on the producer:\n{display}"
        );

        let exec_ctx = session_with_rule();
        let rows = batches()?;
        let schema = rows[0].schema();
        exec_ctx.register_table("t", Arc::new(MemTable::try_new(schema, vec![rows])?))?;
        let result = collect_sql(&exec_ctx, sql).await?;
        assert_eq!(i64_col(&result, 0), vec![Some(1)]);
        Ok(())
    }

    #[tokio::test]
    async fn producer_keeps_the_rows_that_a_consumer_filter_cannot_drop() -> Result<()> {
        // Both references are filtered, but not directly: dropping the rows in
        // the producer changes what the operator below the filter returns.
        let ctx = session_with_rule();
        collect_sql(
            &ctx,
            "CREATE TABLE emp(id BIGINT, manager_id BIGINT, active BOOLEAN) AS VALUES \
             (1, NULL, false), (2, 1, true), (3, NULL, true), (4, 3, true), (5, 3, false)",
        )
        .await?;
        collect_sql(&ctx, "CREATE SCHEMA hr").await?;
        collect_sql(&ctx, "CREATE TABLE hr.x AS SELECT * FROM emp").await?;
        let expected = [
            (
                ", org AS (SELECT id FROM staff WHERE manager_id IS NULL UNION ALL \
                 SELECT e.id FROM staff e JOIN org ON e.manager_id = org.id) \
                 SELECT a.id FROM staff a JOIN staff b ON a.manager_id = b.manager_id \
                 JOIN org ON a.id = org.id WHERE a.id = 5 AND b.id = 4",
                vec![5],
            ),
            (
                "SELECT hr.x.id FROM hr.x JOIN (SELECT id AS boss, active FROM staff) x \
                 ON boss = hr.x.manager_id JOIN staff e ON e.id = hr.x.id \
                 WHERE hr.x.active AND e.active",
                vec![2, 4],
            ),
            (
                "SELECT staff.id FROM staff JOIN (SELECT staff.id FROM staff) boss \
                 ON staff.manager_id = boss.id WHERE staff.active",
                vec![2, 4],
            ),
            (
                "SELECT d.id FROM (SELECT d.id, m.manager_id FROM staff d \
                 JOIN staff m ON d.manager_id = m.id WHERE m.active) d \
                 WHERE d.manager_id IS NULL",
                vec![4, 5],
            ),
            (
                "SELECT e.id FROM staff e JOIN staff m ON e.manager_id = m.id \
                 WHERE e.id > ANY (SELECT id + 1 FROM emp WHERE emp.id = e.manager_id) AND m.active",
                vec![5],
            ),
            (
                "SELECT e.id FROM staff e LEFT JOIN staff m ON e.manager_id = m.id \
                 WHERE e.active AND m.id IS NULL",
                vec![3],
            ),
            (
                "SELECT e.id FROM staff m RIGHT JOIN staff e ON e.manager_id = m.id \
                 WHERE e.active AND m.id IS NULL",
                vec![3],
            ),
            (
                "SELECT e.id FROM staff e LEFT JOIN staff m \
                 ON e.manager_id = m.id AND e.active AND m.active",
                vec![1, 2, 3, 4, 5],
            ),
            (
                "SELECT l.id FROM (SELECT count(*) AS id FROM staff) l \
                 CROSS JOIN (SELECT max(id) AS id FROM staff) r WHERE l.id > 4 AND r.id > 4",
                vec![5],
            ),
            (
                "SELECT l.id FROM (SELECT * FROM staff ORDER BY id LIMIT 3) l \
                 JOIN (SELECT * FROM staff ORDER BY id LIMIT 3) r ON l.id = r.id \
                 WHERE l.id > 2 AND r.id > 2",
                vec![3],
            ),
            (
                "SELECT l.id FROM (SELECT manager_id AS id FROM staff) l \
                 JOIN (SELECT manager_id AS id FROM staff) r ON l.id = r.id \
                 WHERE l.id = 1 AND r.id = 1",
                vec![1],
            ),
            (
                "SELECT t.id FROM emp t \
                 WHERE EXISTS (SELECT 1 FROM staff WHERE staff.manager_id = t.id) \
                   AND NOT EXISTS (SELECT 1 FROM staff WHERE staff.id = t.manager_id)",
                vec![1, 3],
            ),
        ]
        .map(|(query, ids)| (query, Ok(ids.into_iter().map(Some).collect::<Vec<_>>())));
        let mut actual = Vec::new();
        for (query, _) in &expected {
            let sql = format!(
                "WITH RECURSIVE staff AS (SELECT id, manager_id, active FROM emp) {query} ORDER BY 1"
            );
            let ids = materialized_sql(&ctx, &sql)
                .await
                .map(|batches| i64_col(&batches, 0))
                .map_err(|error| error.to_string());
            actual.push((*query, ids));
        }
        assert_eq!(actual, expected);
        Ok(())
    }

    #[tokio::test]
    async fn producer_gets_the_filters_that_reach_every_reference() -> Result<()> {
        let ctx = session_with_rule();
        collect_sql(
            &ctx,
            "CREATE TABLE emp(id BIGINT, manager_id BIGINT, active BOOLEAN, name VARCHAR) \
             AS VALUES (1, 2, true, 'a')",
        )
        .await?;
        for (query, filter) in [
            (
                "SELECT e.id FROM staff e JOIN staff m ON e.manager_id = m.id \
                 WHERE e.id > 3 AND m.active",
                "emp.id > Int64(3) OR emp.active",
            ),
            (
                "SELECT l.boss FROM (SELECT id + 1 AS next, manager_id AS boss FROM staff) l \
                 JOIN staff m ON l.boss = m.id WHERE l.boss > 3 AND m.active",
                "emp.manager_id > Int64(3) OR emp.active",
            ),
            (
                "SELECT e.id FROM staff e LEFT JOIN staff m \
                 ON e.manager_id = m.id AND m.active WHERE e.id > 3",
                "emp.id > Int64(3) OR emp.active",
            ),
            (
                "SELECT l.boss FROM (SELECT manager_id AS boss, count(*) FROM staff GROUP BY 1) l \
                 JOIN staff m ON l.boss = m.id WHERE l.boss > 3 AND m.active",
                "emp.manager_id > Int64(3) OR emp.active",
            ),
            (
                "SELECT e.id FROM staff e JOIN staff m ON e.manager_id = m.id \
                 WHERE CAST(e.name AS BIGINT) > 0 AND lower(e.name) = 'a' AND m.active",
                "(TRY_CAST(emp.name AS Int64) > Int64(0) OR \
                 emp.name IS NOT NULL AND TRY_CAST(emp.name AS Int64) IS NULL) \
                 AND lower(emp.name) = Utf8(\"a\") OR emp.active",
            ),
            (
                "SELECT e.id FROM staff e JOIN staff m ON e.manager_id = m.id \
                 WHERE 6 / e.id > 1 AND m.active",
                "Int64(6) / CASE WHEN emp.id = Int64(0) THEN Int64(NULL) ELSE emp.id END > Int64(1) \
                 OR emp.id = Int64(0) OR emp.active",
            ),
            (
                "SELECT l.id FROM (SELECT id, 6 / id > 1 AS low, id AS n FROM staff) l \
                 WHERE l.low AND 6 / l.n > 1 AND l.n > 3 UNION ALL \
                 SELECT id FROM staff WHERE 6 / id > 1",
                "(Int64(6) / CASE WHEN emp.id = Int64(0) THEN Int64(NULL) ELSE emp.id END > Int64(1) \
                 OR emp.id = Int64(0)) AND emp.id > Int64(3) OR \
                 Int64(6) / CASE WHEN emp.id = Int64(0) THEN Int64(NULL) ELSE emp.id END > Int64(1) \
                 OR emp.id = Int64(0)",
            ),
            (
                "SELECT l.id FROM (SELECT id, 'a' AS kind FROM staff) l \
                 JOIN staff m ON l.id = m.id WHERE l.kind = 'b' AND l.id > 3 AND m.active",
                "Utf8(\"a\") = Utf8(\"b\") AND emp.id > Int64(3) OR emp.active",
            ),
            (
                "SELECT l.id FROM (SELECT DISTINCT * FROM staff) l \
                 JOIN (SELECT * FROM staff ORDER BY id) r ON l.manager_id = r.id \
                 WHERE l.id > 3 AND r.active",
                "emp.id > Int64(3) OR emp.active",
            ),
            (
                "SELECT e.id FROM staff e LEFT ANTI JOIN staff m \
                 ON e.manager_id = m.id AND m.active WHERE e.id > 3",
                "emp.id > Int64(3) OR emp.active",
            ),
        ] {
            let sql =
                format!("WITH staff AS (SELECT id, manager_id, active, name FROM emp) {query}");
            let rewritten = apply_rule(unoptimized(&ctx, &sql).await?)?.data;
            let Some(LogicalPlan::Filter(producer)) = materialized_producer(&rewritten) else {
                panic!("the producer has no filter: {rewritten}");
            };
            assert_eq!(producer.predicate.to_string(), filter, "{sql}");
        }
        Ok(())
    }

    #[test]
    fn casts_that_always_fit() {
        use DataType::{
            Binary, Boolean, Date32, Decimal128, Float64, Int32, Int64, UInt32, UInt64, Utf8,
        };
        for (from, to, fits) in [
            (Int32, Int64, true),
            (Int64, Int32, false),
            (UInt32, Int64, true),
            (UInt64, Int64, false),
            (Int32, UInt64, false),
            (UInt32, UInt64, true),
            (Float64, Int64, false),
            (Boolean, Int32, true),
            (Int64, Float64, true),
            (Int64, Decimal128(21, 2), true),
            (Int64, Decimal128(20, 2), false),
            (Decimal128(7, 2), Decimal128(8, 3), true),
            (Decimal128(7, 2), Decimal128(6, 1), false),
            (Decimal128(7, 2), Decimal128(7, 1), true),
            (Float64, Decimal128(38, 2), false),
            (Utf8, DataType::Utf8View, true),
            (Utf8, Date32, false),
            (Utf8, Boolean, false),
            (Binary, Utf8, false),
        ] {
            assert_eq!(always_fits(&from, &to), fits, "{from} to {to}");
        }
    }

    #[tokio::test]
    async fn filter_that_can_fail_keeps_its_guard() -> Result<()> {
        let ctx = session_with_rule();
        collect_sql(
            &ctx,
            "CREATE TABLE item AS SELECT value AS id, \
             CASE WHEN value = 1 THEN 7 WHEN value % 2 = 0 THEN 0 ELSE -1000 END AS num, \
             CASE WHEN value = 1 THEN '7' ELSE 'N/A' END AS name, \
             CASE WHEN value = 1 THEN '2024-06-01' ELSE 'N/A' END AS day \
             FROM generate_series(1, 10)",
        )
        .await?;
        for filter in [
            "CAST(s.name AS BIGINT) > 0",
            "NOT CAST(s.name AS BIGINT) < 0",
            "arrow_cast(s.name, 'Int64') > 0",
            "to_date(s.day) > DATE '2024-01-01'",
            "to_timestamp(s.day) > TIMESTAMP '2024-01-01'",
            "to_unixtime(s.day) > 0",
            "CAST(s.num AS TINYINT) + 1 > 0",
            "CAST(s.num AS INT UNSIGNED) + 1 > 0",
            "CAST(s.num AS DECIMAL(3, 2)) + 1 > 0",
            "CAST(s.num AS DECIMAL(3, 2)) > 6.5",
            "CAST(s.num AS DECIMAL(3, 2)) < 1000",
            "100 / s.num > 1",
        ] {
            let sql = format!(
                "WITH stock AS (SELECT * FROM item) \
                 SELECT id FROM (SELECT *, id = 1 AS listed FROM stock) s WHERE s.listed AND {filter} \
                 UNION ALL SELECT id FROM stock WHERE id = 1"
            );
            let rows = i64_col(&materialized_sql(&ctx, &sql).await?, 0);
            assert_eq!(rows, [Some(1), Some(1)], "{sql}");
        }
        Ok(())
    }

    #[tokio::test]
    async fn filter_that_can_fail_still_restricts_the_cte() -> Result<()> {
        let ctx = session_with_rule();
        collect_sql(
            &ctx,
            "CREATE TABLE emp(id BIGINT, name VARCHAR, num BIGINT, per BIGINT) \
             AS VALUES (1, '7', 1, 2), (2, '42', 2, 2), (1000, 'N/A', NULL, 0), (NULL, 'N/A', 1, 2)",
        )
        .await?;
        for filter in [
            "CAST(s.id AS INT) = 1 AND s.id > 0",
            "CAST(s.id AS INT) = 1 AND s.low",
            "CAST(s.id AS INT) BETWEEN 0 AND 1 AND s.low",
            "CAST(s.id AS INT) IN (0, 1) AND s.low",
            "CAST(s.id AS DECIMAL(3, 1)) = 1 AND s.low",
            "CAST(s.id + s.id AS DECIMAL(3, 1)) = 2 AND s.low",
            "s.num % s.per = 1 AND s.id > 0",
            "6 / s.id > 5 AND s.low",
            "(s.id < 3 AND CAST(s.id AS INT) < 2) AND s.low",
            "CASE WHEN s.id < 3 THEN 6 / s.id END > 5 AND s.low",
        ] {
            let sql = format!(
                "WITH staff AS (SELECT *, CAST(name AS BIGINT) AS n FROM emp) \
                 SELECT n FROM (SELECT *, id < 2 AS low FROM staff) s WHERE {filter} \
                 UNION ALL SELECT n FROM staff WHERE id = 2 ORDER BY n"
            );
            let rows = i64_col(&materialized_sql(&ctx, &sql).await?, 0);
            assert_eq!(rows, [Some(7), Some(42)], "{sql}");
        }
        Ok(())
    }

    #[tokio::test]
    async fn does_not_restrict_producer_when_a_copy_needs_all_rows() -> Result<()> {
        // TPC-H / CH-benCH Q15: one reference is `max()` over the whole CTE.
        let ctx = ctx_with_table()?;
        let plan = unoptimized(
            &ctx,
            "WITH expensive AS (SELECT x, sum(y) AS s FROM t GROUP BY x) \
             SELECT x, s FROM expensive \
             WHERE x = 1 AND s = (SELECT max(s) FROM expensive)",
        )
        .await?;
        let rewritten = apply_rule(plan)?;
        assert!(
            rewritten.transformed,
            "expected to materialize expensive:\n{}",
            rewritten.data
        );
        let producer =
            materialized_producer(&rewritten.data).expect("materialized CTE must have a producer");
        let display = format!("{producer}");
        assert!(
            !display.contains("x = Int64(1)"),
            "a max() copy needs the full CTE, so the producer must stay unfiltered:\n{display}"
        );
        Ok(())
    }

    fn monthly_sales_batches() -> Result<Vec<RecordBatch>> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("cat", DataType::Utf8, false),
            Field::new("yr", DataType::Int64, false),
            Field::new("moy", DataType::Int64, false),
            Field::new("sales", DataType::Int64, false),
        ]));
        let mut cat = vec!["A".to_string()];
        let mut yr = vec![2000_i64];
        let mut moy = vec![12_i64];
        let mut sales = vec![100_i64];
        for month in 1..=12 {
            cat.push("A".to_string());
            yr.push(2001);
            moy.push(month);
            sales.push(100);
        }
        cat.push("A".to_string());
        yr.push(2002);
        moy.push(1);
        sales.push(100);
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(StringArray::from(cat)),
                Arc::new(Int64Array::from(yr)),
                Arc::new(Int64Array::from(moy)),
                Arc::new(Int64Array::from(sales)),
            ],
        )?;
        Ok(vec![batch])
    }

    fn register_monthly_sales(ctx: &SessionContext) -> Result<()> {
        let rows = monthly_sales_batches()?;
        let schema = rows[0].schema();
        ctx.register_table("t", Arc::new(MemTable::try_new(schema, vec![rows])?))?;
        Ok(())
    }

    /// TPC-DS Q47 / Q57: window+rank CTE, lag/lead self-join, outer year filter.
    const Q47_SHAPED_LAG_LEAD_SQL: &str = "WITH v1 AS ( \
             SELECT cat, yr, moy, sum(sales) AS sum_sales, \
                    rank() OVER (PARTITION BY cat ORDER BY yr, moy) AS rn \
             FROM t \
             WHERE (yr = 2001) OR (yr = 2000 AND moy = 12) OR (yr = 2002 AND moy = 1) \
             GROUP BY cat, yr, moy \
           ), \
           v2 AS ( \
             SELECT v1.cat, v1.yr, v1.moy, v1.sum_sales, \
                    v1_lag.sum_sales AS psum, v1_lead.sum_sales AS nsum \
             FROM v1, v1 v1_lag, v1 v1_lead \
             WHERE v1.cat = v1_lag.cat AND v1.cat = v1_lead.cat \
               AND v1.rn = v1_lag.rn + 1 AND v1.rn = v1_lead.rn - 1 \
           ) \
           SELECT yr, moy, CAST(sum_sales AS BIGINT) AS sum_sales, \
                  CAST(psum AS BIGINT) AS psum, CAST(nsum AS BIGINT) AS nsum \
           FROM v2 \
           WHERE yr = 2001 \
           ORDER BY yr, moy";

    #[tokio::test]
    async fn does_not_absorb_outer_year_filter_through_lag_lead_join() -> Result<()> {
        // TPC-DS Q47 / Q57: `v1` is a window+rank monthly aggregate, `v2`
        // self-joins it as lag/lead, and the outer query keeps one year.
        // DuckDB's CTEFilterPusher only OR-s filters that sit directly on a
        // CTE ref after pushdown. A filter on the join output (`v2.yr = 2001`)
        // is not local to the lag/lead copies — they still need Dec 2000 and
        // Jan 2002 so January and December 2001 have neighbors.
        let ctx = SessionContext::new();
        register_monthly_sales(&ctx)?;
        let plan = unoptimized(&ctx, Q47_SHAPED_LAG_LEAD_SQL).await?;
        let rewritten = apply_rule(plan)?;
        assert!(
            rewritten.transformed,
            "expected to materialize v1:\n{}",
            rewritten.data
        );
        let names = materialized_cte_names(&rewritten.data);
        assert!(
            names.iter().any(|name| name == "v1"),
            "expected MaterializedCte v1, got {names:?}:\n{}",
            rewritten.data
        );
        let producer =
            materialized_producer(&rewritten.data).expect("materialized CTE must have a producer");
        let display = format!("{producer}");
        // The CTE body itself filters `t.yr` to 2000-12/2001/2002-01. An extra
        // unqualified `yr = 2001` wrap would drop Dec 2000 / Jan 2002 from the
        // shared buffer.
        assert!(
            !display.contains("Filter: yr = Int64(2001)"),
            "outer v2.yr = 2001 must not wrap the shared v1 producer:\n{display}\nfull plan:\n{}",
            rewritten.data
        );
        assert!(
            !matches!(producer, LogicalPlan::Filter(_)),
            "producer must stay the window body, not a consumer-filter wrap:\n{display}"
        );

        let auto_ctx = session_with_rule();
        register_monthly_sales(&auto_ctx)?;
        let auto = materialized_sql(&auto_ctx, Q47_SHAPED_LAG_LEAD_SQL).await?;
        let off_ctx = SessionContext::new();
        register_monthly_sales(&off_ctx)?;
        let off = collect_sql(&off_ctx, Q47_SHAPED_LAG_LEAD_SQL).await?;
        let expected_moy: Vec<Option<i64>> = (1..=12).map(Some).collect();
        assert_eq!(
            i64_col(&off, 1),
            expected_moy,
            "inlined plan must keep every 2001 month (Jan needs Dec 2000, Dec needs Jan 2002)"
        );
        assert_eq!(i64_col(&auto, 0), i64_col(&off, 0), "yr");
        assert_eq!(i64_col(&auto, 1), i64_col(&off, 1), "moy");
        assert_eq!(i64_col(&auto, 2), i64_col(&off, 2), "sum_sales");
        assert_eq!(i64_col(&auto, 3), i64_col(&off, 3), "psum");
        assert_eq!(i64_col(&auto, 4), i64_col(&off, 4), "nsum");
        assert_eq!(
            i64_col(&auto, 3)[0],
            Some(100),
            "January 2001 lag must be December 2000"
        );
        assert_eq!(
            i64_col(&auto, 4)[11],
            Some(100),
            "December 2001 lead must be January 2002"
        );
        Ok(())
    }

    #[tokio::test]
    async fn does_not_absorb_joined_dimension_filter() -> Result<()> {
        // TPC-DS Q2: year is a filter on `date_dim` joined to `wswscs`, not a
        // predicate on the CTE itself. Absorbing it would drop weeks.
        let ctx = session_with_rule();
        register_i64(&ctx, "web", "x", &[1, 2])?;
        register_i64(&ctx, "cat", "x", &[3, 4])?;
        register_i64(&ctx, "dim", "week", &[1, 2])?;
        let sql = "WITH wscs AS ( \
                     SELECT x FROM (SELECT x FROM web UNION ALL SELECT x FROM cat) \
                   ), \
                   wswscs AS ( \
                     SELECT x, count(*) AS n FROM wscs GROUP BY x \
                   ) \
                   SELECT a.x FROM wswscs a, dim d1, wswscs b, dim d2 \
                   WHERE d1.week = a.x AND d1.week = 1 \
                     AND d2.week = b.x AND d2.week = 2 \
                     AND a.x = b.x";
        let plan = unoptimized(&ctx, sql).await?;
        let rewritten = apply_rule(plan)?;
        let names = materialized_cte_names(&rewritten.data);
        assert!(
            names.iter().any(|name| name == "wswscs"),
            "expected MaterializedCte wswscs, got {names:?}:\n{}",
            rewritten.data
        );
        let producer =
            materialized_producer(&rewritten.data).expect("materialized CTE must have a producer");
        let display = format!("{producer}");
        assert!(
            !display.contains("week = Int64(1)") && !display.contains("week = Int64(2)"),
            "Q2 year filter lives on date_dim, not on wswscs:\n{display}"
        );
        Ok(())
    }

    #[tokio::test]
    async fn non_cayenne_scans_are_skipped() -> Result<()> {
        let ctx = ctx_with_table()?;
        let plan = unoptimized(
            &ctx,
            "WITH expensive AS (SELECT x, sum(y) AS s FROM t GROUP BY x) \
             SELECT a.x, b.s FROM expensive a JOIN expensive b ON a.x = b.x",
        )
        .await?;
        let default_rule = CayenneCteMaterialization::new();
        let rewritten =
            default_rule.rewrite(plan, &datafusion::optimizer::OptimizerContext::new())?;
        assert!(
            !rewritten.transformed,
            "default Cayenne predicate must not rewrite MemTable scans:\n{}",
            rewritten.data
        );
        Ok(())
    }

    /// TPC-DS Q64 `cross_sales` is an 18-way join referenced twice. Materializing
    /// it must not send that island through join reorder: EXPLAIN on the lab
    /// timed out at 30s and warmup hung at 200% CPU.
    #[tokio::test]
    async fn q64_shaped_materialized_cross_sales_plans_in_bounded_time() -> Result<()> {
        use std::time::{Duration, Instant};

        let ctx = SessionContext::new_with_state(
            SessionStateBuilder::new()
                .with_default_features()
                .with_optimizer_rules(q64_optimizer_rules())
                .with_query_planner(Arc::new(
                    ExtensionPlanQueryPlanner::from_extension_planners(vec![Arc::new(
                        CayenneCteMaterializationPlanner,
                    )]),
                ))
                .build(),
        );
        register_q64_tpcds_tables(&ctx)?;

        let sql = include_str!("../../test-framework/src/queries/tpcds/q64.sql");
        let start = Instant::now();
        let plan_fut = async {
            let df = ctx.sql(sql).await?;
            let plan = df.into_optimized_plan()?;
            let physical = ctx.state().create_physical_plan(&plan).await?;
            Ok::<_, datafusion::common::DataFusionError>((plan, physical))
        };
        let (plan, physical) = tokio::time::timeout(Duration::from_secs(5), plan_fut)
            .await
            .expect("TPC-DS Q64 with CTE auto timed out after 5s")?;
        let elapsed = start.elapsed();
        assert!(
            elapsed < Duration::from_secs(5),
            "TPC-DS Q64 with CTE auto + join reorder took {elapsed:?}"
        );
        assert!(
            plan_contains_node(&plan, MATERIALIZED_CTE_NODE_NAME),
            "expected to materialize cross_sales:\n{plan}"
        );
        let physical_display = displayable(physical.as_ref()).indent(true).to_string();
        assert!(
            physical_display.contains("MaterializedCte") || physical_display.contains("CteScan"),
            "expected materialized CTE physical plan:\n{physical_display}"
        );
        Ok(())
    }

    fn q64_optimizer_rules() -> Vec<Arc<dyn datafusion::optimizer::OptimizerRule + Send + Sync>> {
        use datafusion_optimizer_rules::logical_plan::ReorderJoinRule;

        use crate::logical_optimizer::{
            CayennePropagateFilterAcrossEquiJoinKeys, CayennePushDownSemiJoin,
            CayenneReassociateCrossJoin,
        };

        let mut rules = Optimizer::new().rules;
        rules.insert(0, Arc::new(rule()));
        let insert_at = rules
            .iter()
            .position(|r| r.name() == "decorrelate_predicate_subquery")
            .unwrap_or(rules.len());
        rules.insert(
            insert_at,
            Arc::new(
                CayennePropagateFilterAcrossEquiJoinKeys::new_with_table_source_predicate(|_| true),
            ),
        );
        let insert_at = rules
            .iter()
            .position(|r| r.name() == "decorrelate_predicate_subquery")
            .map_or(rules.len(), |i| i + 1);
        rules.insert(
            insert_at,
            Arc::new(CayennePushDownSemiJoin::new_with_table_source_predicate(
                |_| true,
            )),
        );
        let insert_at = rules
            .iter()
            .position(|r| r.name() == "eliminate_cross_join")
            .map_or(rules.len(), |i| i + 1);
        rules.insert(
            insert_at,
            Arc::new(CayenneReassociateCrossJoin::new_with_table_source_predicate(|_| true)),
        );
        let insert_at = [
            "push_down_filter",
            "cayenne_reassociate_cross_join",
            "eliminate_cross_join",
        ]
        .iter()
        .filter_map(|name| rules.iter().position(|rule| rule.name() == *name))
        .max()
        .map_or(rules.len(), |position| position + 1);
        rules.insert(insert_at, Arc::new(ReorderJoinRule::default()));
        rules
    }

    fn register_q64_tpcds_tables(ctx: &SessionContext) -> Result<()> {
        use async_trait::async_trait;
        use datafusion::catalog::{Session, TableProvider};
        use datafusion::common::stats::Precision;
        use datafusion::common::{ColumnStatistics, Statistics};
        use datafusion::datasource::empty::EmptyTable;
        use datafusion::logical_expr::{Expr, TableType};
        use datafusion::physical_plan::ExecutionPlan;

        #[derive(Debug)]
        struct StatsTable {
            schema: Arc<Schema>,
            num_rows: usize,
        }

        #[async_trait]
        impl TableProvider for StatsTable {
            fn schema(&self) -> Arc<Schema> {
                Arc::clone(&self.schema)
            }
            fn table_type(&self) -> TableType {
                TableType::Base
            }
            fn statistics(&self) -> Option<Statistics> {
                let column_statistics = self
                    .schema
                    .fields()
                    .iter()
                    .map(|_| ColumnStatistics {
                        null_count: Precision::Absent,
                        max_value: Precision::Absent,
                        min_value: Precision::Absent,
                        sum_value: Precision::Absent,
                        distinct_count: Precision::Inexact(self.num_rows.max(1)),
                        byte_size: Precision::Absent,
                    })
                    .collect();
                Some(Statistics {
                    num_rows: Precision::Inexact(self.num_rows),
                    total_byte_size: Precision::Absent,
                    column_statistics,
                })
            }
            async fn scan(
                &self,
                state: &dyn Session,
                projection: Option<&[usize]>,
                filters: &[Expr],
                limit: Option<usize>,
            ) -> Result<Arc<dyn ExecutionPlan>> {
                EmptyTable::new(Arc::clone(&self.schema))
                    .scan(state, projection, filters, limit)
                    .await
            }
        }

        fn empty(ctx: &SessionContext, name: &str, cols: &[(&str, DataType)]) -> Result<()> {
            let schema = Arc::new(Schema::new(
                cols.iter()
                    .map(|(n, t)| Field::new(*n, t.clone(), true))
                    .collect::<Vec<_>>(),
            ));
            // SF-1-ish TPC-DS sizes so filter-propagation cardinality gates fire
            // the way they do on the lab (`EmptyTable` has no stats → skip).
            let num_rows = match name {
                "store_sales" | "catalog_sales" => 2_880_000,
                "store_returns" | "catalog_returns" => 280_000,
                "customer" => 100_000,
                "customer_address" => 50_000,
                "customer_demographics" => 1_920_800,
                "date_dim" => 73_049,
                "household_demographics" => 7_200,
                "income_band" => 20,
                "item" => 18_000,
                "promotion" => 300,
                "store" => 12,
                other => panic!("missing TPC-DS SF-1 row count for {other}"),
            };
            ctx.register_table(name, Arc::new(StatsTable { schema, num_rows }))?;
            Ok(())
        }

        empty(
            ctx,
            "catalog_sales",
            &[
                ("cs_item_sk", DataType::Int64),
                ("cs_order_number", DataType::Int64),
                ("cs_ext_list_price", DataType::Int64),
            ],
        )?;
        empty(
            ctx,
            "catalog_returns",
            &[
                ("cr_item_sk", DataType::Int64),
                ("cr_order_number", DataType::Int64),
                ("cr_refunded_cash", DataType::Int64),
                ("cr_reversed_charge", DataType::Int64),
                ("cr_store_credit", DataType::Int64),
            ],
        )?;
        empty(
            ctx,
            "store_sales",
            &[
                ("ss_sold_date_sk", DataType::Int64),
                ("ss_item_sk", DataType::Int64),
                ("ss_customer_sk", DataType::Int64),
                ("ss_cdemo_sk", DataType::Int64),
                ("ss_hdemo_sk", DataType::Int64),
                ("ss_addr_sk", DataType::Int64),
                ("ss_store_sk", DataType::Int64),
                ("ss_promo_sk", DataType::Int64),
                ("ss_ticket_number", DataType::Int64),
                ("ss_wholesale_cost", DataType::Int64),
                ("ss_list_price", DataType::Int64),
                ("ss_coupon_amt", DataType::Int64),
            ],
        )?;
        empty(
            ctx,
            "store_returns",
            &[
                ("sr_item_sk", DataType::Int64),
                ("sr_ticket_number", DataType::Int64),
            ],
        )?;
        empty(
            ctx,
            "date_dim",
            &[("d_date_sk", DataType::Int64), ("d_year", DataType::Int64)],
        )?;
        empty(
            ctx,
            "store",
            &[
                ("s_store_sk", DataType::Int64),
                ("s_store_name", DataType::Utf8),
                ("s_zip", DataType::Utf8),
            ],
        )?;
        empty(
            ctx,
            "customer",
            &[
                ("c_customer_sk", DataType::Int64),
                ("c_current_cdemo_sk", DataType::Int64),
                ("c_current_hdemo_sk", DataType::Int64),
                ("c_current_addr_sk", DataType::Int64),
                ("c_first_sales_date_sk", DataType::Int64),
                ("c_first_shipto_date_sk", DataType::Int64),
            ],
        )?;
        empty(
            ctx,
            "customer_demographics",
            &[
                ("cd_demo_sk", DataType::Int64),
                ("cd_marital_status", DataType::Utf8),
            ],
        )?;
        empty(ctx, "promotion", &[("p_promo_sk", DataType::Int64)])?;
        empty(
            ctx,
            "household_demographics",
            &[
                ("hd_demo_sk", DataType::Int64),
                ("hd_income_band_sk", DataType::Int64),
            ],
        )?;
        empty(
            ctx,
            "customer_address",
            &[
                ("ca_address_sk", DataType::Int64),
                ("ca_street_number", DataType::Utf8),
                ("ca_street_name", DataType::Utf8),
                ("ca_city", DataType::Utf8),
                ("ca_zip", DataType::Utf8),
            ],
        )?;
        empty(
            ctx,
            "income_band",
            &[("ib_income_band_sk", DataType::Int64)],
        )?;
        empty(
            ctx,
            "item",
            &[
                ("i_item_sk", DataType::Int64),
                ("i_product_name", DataType::Utf8),
                ("i_color", DataType::Utf8),
                ("i_current_price", DataType::Int64),
            ],
        )?;
        Ok(())
    }

    fn session_with_rule() -> SessionContext {
        session_with_rule_and_partitions(4)
    }

    fn session_with_rule_and_partitions(target_partitions: usize) -> SessionContext {
        let mut rules = Optimizer::new().rules;
        rules.insert(0, Arc::new(rule()));
        let config = SessionConfig::new().with_target_partitions(target_partitions);
        let state = SessionStateBuilder::new()
            .with_default_features()
            .with_config(config)
            .with_optimizer_rules(rules)
            .with_query_planner(Arc::new(
                ExtensionPlanQueryPlanner::from_extension_planners(vec![Arc::new(
                    CayenneCteMaterializationPlanner,
                )]),
            ))
            .build();
        SessionContext::new_with_state(state)
    }

    fn register_i64_partitioned(
        ctx: &SessionContext,
        table: &str,
        col: &str,
        partitions: &[&[i64]],
    ) -> Result<()> {
        let schema = Arc::new(Schema::new(vec![Field::new(col, DataType::Int64, false)]));
        let mut parts = Vec::with_capacity(partitions.len());
        for values in partitions {
            let batch = RecordBatch::try_new(
                Arc::clone(&schema),
                vec![Arc::new(Int64Array::from(values.to_vec()))],
            )?;
            parts.push(vec![batch]);
        }
        ctx.register_table(table, Arc::new(MemTable::try_new(schema, parts)?))?;
        Ok(())
    }

    fn register_i64(ctx: &SessionContext, table: &str, col: &str, values: &[i64]) -> Result<()> {
        let schema = Arc::new(Schema::new(vec![Field::new(col, DataType::Int64, false)]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Int64Array::from(values.to_vec()))],
        )?;
        ctx.register_table(
            table,
            Arc::new(MemTable::try_new(schema, vec![vec![batch]])?),
        )?;
        Ok(())
    }

    fn register_nullable_i64(
        ctx: &SessionContext,
        table: &str,
        col: &str,
        values: &[Option<i64>],
    ) -> Result<()> {
        let schema = Arc::new(Schema::new(vec![Field::new(col, DataType::Int64, true)]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Int64Array::from(values.to_vec()))],
        )?;
        ctx.register_table(
            table,
            Arc::new(MemTable::try_new(schema, vec![vec![batch]])?),
        )?;
        Ok(())
    }

    async fn collect_sql(ctx: &SessionContext, sql: &str) -> Result<Vec<RecordBatch>> {
        ctx.sql(sql).await?.collect().await
    }

    async fn optimized_plan(ctx: &SessionContext, sql: &str) -> Result<LogicalPlan> {
        ctx.sql(sql).await?.into_optimized_plan()
    }

    fn assert_materialized(plan: &LogicalPlan, sql: &str) {
        assert!(
            plan_contains_node(plan, MATERIALIZED_CTE_NODE_NAME),
            "expected MaterializedCte for {sql}:\n{plan}"
        );
        assert!(
            plan_contains_node(plan, CTE_SCAN_NODE_NAME),
            "expected CteScan for {sql}:\n{plan}"
        );
    }

    fn assert_not_materialized(plan: &LogicalPlan, sql: &str) {
        assert!(
            !plan_contains_node(plan, MATERIALIZED_CTE_NODE_NAME),
            "pass-through or single-ref CTE should stay inlined for {sql}:\n{plan}"
        );
    }

    fn i64_col(batches: &[RecordBatch], col: usize) -> Vec<Option<i64>> {
        let mut out = Vec::new();
        for batch in batches {
            let array = batch
                .column(col)
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("int64 column");
            out.extend(array.iter());
        }
        out
    }

    fn utf8_col(batches: &[RecordBatch], col: usize) -> Vec<Option<String>> {
        let mut out = Vec::new();
        for batch in batches {
            let array = batch
                .column(col)
                .as_any()
                .downcast_ref::<StringArray>()
                .expect("utf8 column");
            out.extend(array.iter().map(|value| value.map(str::to_owned)));
        }
        out
    }

    async fn materialized_sql(ctx: &SessionContext, sql: &str) -> Result<Vec<RecordBatch>> {
        let plan = optimized_plan(ctx, sql).await?;
        assert_materialized(&plan, sql);
        collect_sql(ctx, sql).await
    }

    async fn inlined_sql(ctx: &SessionContext, sql: &str) -> Result<Vec<RecordBatch>> {
        let plan = optimized_plan(ctx, sql).await?;
        assert_not_materialized(&plan, sql);
        collect_sql(ctx, sql).await
    }

    #[tokio::test]
    async fn materialized_cte_join_returns_correct_rows() -> Result<()> {
        let ctx = session_with_rule();
        let rows = batches()?;
        let schema = rows[0].schema();
        ctx.register_table("t", Arc::new(MemTable::try_new(schema, vec![rows])?))?;

        let plan = ctx
            .sql(
                "WITH expensive AS (SELECT x, sum(y) AS s FROM t GROUP BY x) \
                 SELECT a.x, a.s, b.s FROM expensive a JOIN expensive b ON a.x = b.x \
                 ORDER BY a.x",
            )
            .await?
            .into_optimized_plan()?;
        assert!(
            plan_contains_node(&plan, MATERIALIZED_CTE_NODE_NAME),
            "optimized plan should materialize the CTE:\n{plan}"
        );

        let results = ctx
            .sql(
                "WITH expensive AS (SELECT x, sum(y) AS s FROM t GROUP BY x) \
                 SELECT a.x, a.s, b.s FROM expensive a JOIN expensive b ON a.x = b.x \
                 ORDER BY a.x",
            )
            .await?
            .collect()
            .await?;
        assert_eq!(results.len(), 1);
        let batch = &results[0];
        let x = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("x");
        let s1 = batch
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("s1");
        let s2 = batch
            .column(2)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("s2");
        assert_eq!(x.values().as_ref(), &[1, 2, 3]);
        assert_eq!(s1.values().as_ref(), &[30, 70, 50]);
        assert_eq!(s2.values().as_ref(), &[30, 70, 50]);
        Ok(())
    }

    // Cases adapted from `DuckDB` `test/sql/cte/materialized/` (v2.0-cyanoptera).
    // `DuckDB`'s `AS MATERIALIZED` is not SQL here; each query uses a
    // multi-reference expensive CTE so auto-materialize rewrites, then checks
    // `DuckDB`'s expected values. Recursive CTEs, DML, EXPLAIN REGEX, `range()`,
    // and `AS [NOT] MATERIALIZED` syntax are not ported.

    #[tokio::test]
    async fn duckdb_multi_use_same_cte_cartesian() -> Result<()> {
        // test_cte_materialized.test: multiple uses of same CTE → 42, 42
        let ctx = session_with_rule();
        register_i64(&ctx, "a", "i", &[42])?;
        let sql = "WITH cte1 AS (SELECT i AS j, count(*) AS n FROM a GROUP BY i) \
                   SELECT cte11.j AS j1, cte12.j AS j2 FROM cte1 cte11, cte1 cte12";
        let batches = materialized_sql(&ctx, sql).await?;
        assert_eq!(i64_col(&batches, 0), vec![Some(42)]);
        assert_eq!(i64_col(&batches, 1), vec![Some(42)]);
        Ok(())
    }

    #[tokio::test]
    async fn duckdb_cte_referenced_in_subquery() -> Result<()> {
        // test_cte_materialized.test: `j = (select max(j) from cte1)`
        let ctx = session_with_rule();
        register_i64(&ctx, "a", "i", &[42])?;
        let sql = "WITH cte1 AS (SELECT i AS j, count(*) AS n FROM a GROUP BY i) \
                   SELECT j FROM cte1 WHERE j = (SELECT max(j) FROM cte1)";
        let batches = materialized_sql(&ctx, sql).await?;
        assert_eq!(i64_col(&batches, 0), vec![Some(42)]);
        Ok(())
    }

    #[tokio::test]
    async fn duckdb_chained_ctes_cross_join() -> Result<()> {
        // test_cte_materialized.test: cte1/cte2/cte3 → 42, 43
        let ctx = session_with_rule();
        register_i64(&ctx, "a", "i", &[42])?;
        let sql = "WITH cte1 AS (SELECT i AS j, count(*) AS n FROM a GROUP BY i), \
                        cte2 AS (SELECT j AS k FROM cte1), \
                        cte3 AS (SELECT j + 1 AS i FROM cte1) \
                   SELECT k, i FROM cte2, cte3";
        let batches = materialized_sql(&ctx, sql).await?;
        assert_eq!(i64_col(&batches, 0), vec![Some(42)]);
        assert_eq!(i64_col(&batches, 1), vec![Some(43)]);
        Ok(())
    }

    #[tokio::test]
    async fn duckdb_chained_ctes_union_all() -> Result<()> {
        // test_cte_materialized.test: cte2 UNION ALL cte3 → 42, 43
        let ctx = session_with_rule();
        register_i64(&ctx, "a", "i", &[42])?;
        let sql = "WITH cte1 AS (SELECT i AS j, count(*) AS n FROM a GROUP BY i), \
                        cte2 AS (SELECT j AS k FROM cte1), \
                        cte3 AS (SELECT j + 1 AS i FROM cte1) \
                   SELECT k FROM cte2 UNION ALL SELECT i FROM cte3";
        let batches = materialized_sql(&ctx, sql).await?;
        assert_eq!(i64_col(&batches, 0), vec![Some(42), Some(43)]);
        Ok(())
    }

    #[tokio::test]
    async fn duckdb_cte_column_aliases() -> Result<()> {
        // test_cte_materialized.test: `WITH cte1(xxx) AS ... SELECT xxx`
        let ctx = session_with_rule();
        register_i64(&ctx, "a", "i", &[42])?;
        let sql = "WITH cte1(xxx, n) AS (SELECT i, count(*) FROM a GROUP BY i) \
                   SELECT t1.xxx FROM cte1 t1 JOIN cte1 t2 ON t1.xxx = t2.xxx";
        let batches = materialized_sql(&ctx, sql).await?;
        assert_eq!(i64_col(&batches, 0), vec![Some(42)]);
        Ok(())
    }

    #[tokio::test]
    async fn duckdb_union_all_two_refs() -> Result<()> {
        // test_cte_materialized.test: two reads of the same materialized CTE
        let ctx = session_with_rule();
        register_i64(&ctx, "a", "i", &[42])?;
        let sql = "WITH cte1 AS (SELECT i AS j, count(*) AS n FROM a GROUP BY i) \
                   SELECT j FROM cte1 UNION ALL SELECT j FROM cte1";
        let batches = materialized_sql(&ctx, sql).await?;
        assert_eq!(i64_col(&batches, 0), vec![Some(42), Some(42)]);
        Ok(())
    }

    #[tokio::test]
    async fn duckdb_nested_with_inner_materialized() -> Result<()> {
        // test_cte_in_cte_materialized.test: WITH inside a CTE, inner used twice
        let ctx = session_with_rule();
        register_i64(&ctx, "a", "i", &[42])?;
        let sql = "WITH cte1 AS ( \
                     WITH b AS (SELECT i AS j, count(*) AS n FROM a GROUP BY i) \
                     SELECT b.j FROM b JOIN b AS b2 ON b.j = b2.j \
                   ) SELECT j FROM cte1";
        let batches = materialized_sql(&ctx, sql).await?;
        assert_eq!(i64_col(&batches, 0), vec![Some(42)]);
        Ok(())
    }

    #[tokio::test]
    async fn duckdb_cte_in_subquery_tableref() -> Result<()> {
        // test_cte_in_cte_materialized.test: CTE in a subquery FROM, plus outer ref
        let ctx = session_with_rule();
        register_i64(&ctx, "a", "i", &[42])?;
        let sql = "WITH cte1 AS (SELECT i AS j, count(*) AS n FROM a GROUP BY i) \
                   SELECT f.j FROM ( \
                     WITH cte2 AS (SELECT max(j) AS j FROM cte1) \
                     SELECT cte2.j FROM cte2, cte1 \
                   ) f";
        let batches = materialized_sql(&ctx, sql).await?;
        assert_eq!(i64_col(&batches, 0), vec![Some(42)]);
        Ok(())
    }

    #[tokio::test]
    async fn materializing_a_repartitioned_join_cte_does_not_deadlock() -> Result<()> {
        // Producer is a join over a four-partition table, so physical planning
        // inserts `RepartitionExec`. Sequential collect of that producer
        // deadlocks; `CoalescePartitionsExec` drives every partition at once.
        // Completeness of the eight input keys is the check that every
        // producer partition was drained once.
        let ctx = session_with_rule_and_partitions(4);
        register_i64_partitioned(&ctx, "t", "x", &[&[1, 2], &[3, 4], &[5, 6], &[7, 8]])?;
        let sql = "WITH expensive AS ( \
                     SELECT a.x FROM t a JOIN t b ON a.x = b.x \
                   ) \
                   SELECT e1.x FROM expensive e1 JOIN expensive e2 ON e1.x = e2.x \
                   ORDER BY e1.x";
        let df = ctx.sql(sql).await?;
        let plan = df.clone().into_optimized_plan()?;
        assert_materialized(&plan, sql);
        let physical = df.create_physical_plan().await?;
        let physical_display = displayable(physical.as_ref()).indent(true).to_string();
        assert!(
            physical_display.contains("CoalescePartitionsExec"),
            "multi-partition CTE producer must coalesce partitions:\n{physical_display}"
        );
        assert!(
            physical_display.contains("MaterializedCteExec"),
            "physical plan should materialize the CTE:\n{physical_display}"
        );
        let batches =
            tokio::time::timeout(std::time::Duration::from_secs(10), collect_sql(&ctx, sql))
                .await
                .expect("materializing a hash-repartitioned CTE must not deadlock")?;
        assert_eq!(
            i64_col(&batches, 0),
            vec![
                Some(1),
                Some(2),
                Some(3),
                Some(4),
                Some(5),
                Some(6),
                Some(7),
                Some(8)
            ]
        );
        Ok(())
    }

    #[tokio::test]
    async fn duckdb_generate_series_self_join_cartesian() -> Result<()> {
        // test_materialized_cte.test: generate_series(1,3) self-join → 9 rows
        let ctx = session_with_rule();
        register_i64(&ctx, "series", "i", &[1, 2, 3])?;
        let sql = "WITH t AS (SELECT i, count(*) AS n FROM series GROUP BY i) \
                   SELECT t1.i AS x, t2.i AS y FROM t t1, t t2 ORDER BY t1.i, t2.i";
        let batches = materialized_sql(&ctx, sql).await?;
        assert_eq!(
            i64_col(&batches, 0),
            vec![
                Some(1),
                Some(1),
                Some(1),
                Some(2),
                Some(2),
                Some(2),
                Some(3),
                Some(3),
                Some(3)
            ]
        );
        assert_eq!(
            i64_col(&batches, 1),
            vec![
                Some(1),
                Some(2),
                Some(3),
                Some(1),
                Some(2),
                Some(3),
                Some(1),
                Some(2),
                Some(3)
            ]
        );
        Ok(())
    }

    #[tokio::test]
    async fn duckdb_generate_series_self_join_sum() -> Result<()> {
        // test_materialized_cte.test: `sum(a.i + b.i)` over range(3) → 18
        let ctx = session_with_rule();
        register_i64(&ctx, "series", "i", &[0, 1, 2])?;
        let sql = "WITH t AS (SELECT i, count(*) AS n FROM series GROUP BY i) \
                   SELECT CAST(sum(a.i + b.i) AS BIGINT) AS s FROM t a, t b";
        let batches = materialized_sql(&ctx, sql).await?;
        assert_eq!(i64_col(&batches, 0), vec![Some(18)]);
        Ok(())
    }

    #[tokio::test]
    async fn duckdb_nested_cte_wraps_inner() -> Result<()> {
        // test_materialized_cte.test: t wrapping u → 42
        let ctx = session_with_rule();
        register_i64(&ctx, "a", "i", &[42])?;
        let sql = "WITH t AS ( \
                     WITH u AS (SELECT i AS x, count(*) AS n FROM a GROUP BY i) \
                     SELECT u.x FROM u JOIN u u2 ON u.x = u2.x \
                   ) SELECT x FROM t";
        let batches = materialized_sql(&ctx, sql).await?;
        assert_eq!(i64_col(&batches, 0), vec![Some(42)]);
        Ok(())
    }

    #[tokio::test]
    async fn duckdb_union_all_derived_and_base() -> Result<()> {
        // test_materialized_cte.test: `TABLE u UNION ALL TABLE t` → 2, 1
        let ctx = session_with_rule();
        register_i64(&ctx, "a", "i", &[1])?;
        let sql = "WITH t AS (SELECT i AS x, count(*) AS n FROM a GROUP BY i), \
                        u AS (SELECT x + 1 AS x FROM t) \
                   SELECT x FROM (SELECT x FROM u UNION ALL SELECT x FROM t) q \
                   ORDER BY x DESC";
        let batches = materialized_sql(&ctx, sql).await?;
        assert_eq!(i64_col(&batches, 0), vec![Some(2), Some(1)]);
        Ok(())
    }

    #[tokio::test]
    async fn duckdb_full_outer_join_two_ctes() -> Result<()> {
        // test_materialized_cte.test: FULL OUTER JOIN of two CTEs → 2, 1
        let ctx = session_with_rule();
        register_i64(&ctx, "a", "i", &[1])?;
        let sql = "WITH t AS (SELECT i AS x, count(*) AS n FROM a GROUP BY i), \
                        u AS (SELECT i + 1 AS x, count(*) AS n FROM a GROUP BY i) \
                   SELECT u.x AS ux, t.x AS tx \
                   FROM u FULL OUTER JOIN t ON true \
                   WHERE (SELECT count(*) FROM u) > 0 AND (SELECT count(*) FROM t) > 0";
        let batches = materialized_sql(&ctx, sql).await?;
        assert_eq!(i64_col(&batches, 0), vec![Some(2)]);
        assert_eq!(i64_col(&batches, 1), vec![Some(1)]);
        Ok(())
    }

    #[tokio::test]
    async fn duckdb_null_sum_and_count_scalars() -> Result<()> {
        // test_materialized_cte.test: four scalar refs of `d` over range(16)
        let ctx = session_with_rule();
        let series: Vec<i64> = (0..16).collect();
        register_i64(&ctx, "series", "i", &series)?;
        let sql = "WITH d AS ( \
                     SELECT DISTINCT i AS c0, \
                            CASE WHEN i % 4 = 0 THEN CAST(NULL AS BIGINT) ELSE i END AS c1 \
                     FROM series \
                   ) \
                   SELECT \
                     CAST((SELECT sum(c0) FROM d) AS BIGINT) AS sum_c0, \
                     CAST((SELECT sum(c1) FROM d) AS BIGINT) AS sum_c1, \
                     CAST((SELECT count(c0) FROM d) AS BIGINT) AS count_c0, \
                     CAST((SELECT count(c1) FROM d) AS BIGINT) AS count_c1";
        let batches = materialized_sql(&ctx, sql).await?;
        assert_eq!(i64_col(&batches, 0), vec![Some(120)]);
        assert_eq!(i64_col(&batches, 1), vec![Some(96)]);
        assert_eq!(i64_col(&batches, 2), vec![Some(16)]);
        assert_eq!(i64_col(&batches, 3), vec![Some(12)]);
        Ok(())
    }

    #[tokio::test]
    async fn duckdb_correlated_subquery_two_refs() -> Result<()> {
        // test_materialized_cte.test: lhs vs rhs on the same CTE. The
        // correlated `rhs.i = lhs.i` matches each of the 16 `lhs` rows once.
        let ctx = session_with_rule();
        let series: Vec<i64> = (0..16).collect();
        register_i64(&ctx, "series", "i", &series)?;
        let sql = "WITH d AS (SELECT DISTINCT i, i AS q FROM series) \
                   SELECT CAST(count(*) AS BIGINT) AS c \
                   FROM d lhs \
                   WHERE q < (SELECT avg(q) + 1 FROM d rhs WHERE rhs.i = lhs.i)";
        let batches = materialized_sql(&ctx, sql).await?;
        assert_eq!(i64_col(&batches, 0), vec![Some(16)]);
        Ok(())
    }

    #[tokio::test]
    async fn duckdb_tpch_q15_revenue_cte() -> Result<()> {
        // automatic_cte_materialization.test_slow: TPC-H Q15 revenue CTE used
        // in FROM and in a max() subquery.
        let ctx = session_with_rule();
        let rows = batches()?;
        let schema = rows[0].schema();
        ctx.register_table("lineitem", Arc::new(MemTable::try_new(schema, vec![rows])?))?;
        let sql = "WITH revenue AS ( \
                     SELECT x AS supplier_no, sum(y) AS total_revenue \
                     FROM lineitem GROUP BY x \
                   ) \
                   SELECT supplier_no, CAST(total_revenue AS BIGINT) AS total_revenue \
                   FROM revenue \
                   WHERE total_revenue = (SELECT max(total_revenue) FROM revenue) \
                   ORDER BY supplier_no";
        let batches = materialized_sql(&ctx, sql).await?;
        assert_eq!(i64_col(&batches, 0), vec![Some(2)]);
        assert_eq!(i64_col(&batches, 1), vec![Some(70)]);
        Ok(())
    }

    #[tokio::test]
    async fn duckdb_tpcds_q57_triple_self_join() -> Result<()> {
        // automatic_cte_materialization.test_slow: TPC-DS Q57 `v1` self-joined
        // three times after a window aggregate.
        let ctx = session_with_rule();
        let rows = batches()?;
        let schema = rows[0].schema();
        ctx.register_table(
            "catalog_sales",
            Arc::new(MemTable::try_new(schema, vec![rows])?),
        )?;
        let sql = "WITH v1 AS ( \
                     SELECT x AS i_category, sum(y) AS sum_sales, \
                            rank() OVER (PARTITION BY x ORDER BY x) AS rn \
                     FROM catalog_sales \
                     GROUP BY x \
                   ) \
                   SELECT a.i_category, CAST(a.sum_sales AS BIGINT) AS sum_sales \
                   FROM v1 a, v1 v1_lag, v1 v1_lead \
                   WHERE a.i_category = v1_lag.i_category \
                     AND a.i_category = v1_lead.i_category \
                     AND a.rn = v1_lag.rn \
                     AND a.rn = v1_lead.rn \
                   ORDER BY a.i_category";
        let batches = materialized_sql(&ctx, sql).await?;
        assert_eq!(i64_col(&batches, 0), vec![Some(1), Some(2), Some(3)]);
        assert_eq!(i64_col(&batches, 1), vec![Some(30), Some(70), Some(50)]);
        Ok(())
    }

    #[tokio::test]
    async fn duckdb_filter_on_materialized_cte() -> Result<()> {
        // cte_filter_pusher.test: generate_series(1,10), x < 8, x % 3 = 1 → 1,4,7
        let ctx = session_with_rule();
        let series: Vec<i64> = (1..=10).collect();
        register_i64(&ctx, "series", "i", &series)?;
        let sql = "WITH a AS (SELECT DISTINCT i AS x FROM series) \
                   SELECT t1.x \
                   FROM a t1 JOIN a t2 ON t1.x = t2.x \
                   WHERE t1.x < 8 AND t1.x % 3 = 1 \
                   ORDER BY t1.x";
        let batches = materialized_sql(&ctx, sql).await?;
        assert_eq!(i64_col(&batches, 0), vec![Some(1), Some(4), Some(7)]);
        Ok(())
    }

    #[tokio::test]
    async fn duckdb_filter_cross_join_or_predicate() -> Result<()> {
        // cte_filter_pusher.test: `v IN (1..6) OR s.x > 100` → 180
        let ctx = session_with_rule();
        let series: Vec<i64> = (0..100).collect();
        register_i64(&ctx, "series", "i", &series)?;
        register_nullable_i64(&ctx, "filter_ctx", "x", &[Some(10), Some(20), None])?;
        let sql = "WITH cte AS (SELECT DISTINCT i AS k, i % 10 AS v FROM series) \
                   SELECT CAST(count(*) AS BIGINT) AS c \
                   FROM cte c, filter_ctx s \
                   WHERE (c.v IN (1, 2, 3, 4, 5, 6) OR s.x > 100) \
                     AND (SELECT count(*) FROM cte) > 0";
        let batches = materialized_sql(&ctx, sql).await?;
        assert_eq!(i64_col(&batches, 0), vec![Some(180)]);
        Ok(())
    }

    #[tokio::test]
    async fn duckdb_nulls_and_duplicates_projection() -> Result<()> {
        // cte_filter_pusher.test: NULLs and duplicate keys in a computed projection
        let ctx = session_with_rule();
        let schema = Arc::new(Schema::new(vec![
            Field::new("i", DataType::Int64, true),
            Field::new("payload", DataType::Utf8, true),
        ]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from(vec![Some(1), Some(1), None, Some(2)])),
                Arc::new(StringArray::from(vec![
                    Some("a"),
                    Some("b"),
                    Some("c"),
                    None,
                ])),
            ],
        )?;
        ctx.register_table(
            "src",
            Arc::new(MemTable::try_new(schema, vec![vec![batch]])?),
        )?;
        let sql = "WITH cte AS ( \
                     SELECT DISTINCT i + 1 AS x, upper(payload) AS payload FROM src \
                   ) \
                   SELECT coalesce(t1.x, -1) AS x, coalesce(t1.payload, 'NULL') AS payload \
                   FROM cte t1 \
                   WHERE (t1.x = 2 OR t1.x IS NULL) \
                     AND (SELECT count(*) FROM cte) > 0 \
                   ORDER BY x, payload";
        let batches = materialized_sql(&ctx, sql).await?;
        assert_eq!(i64_col(&batches, 0), vec![Some(-1), Some(2), Some(2)]);
        assert_eq!(
            utf8_col(&batches, 1),
            vec![
                Some("C".to_string()),
                Some("A".to_string()),
                Some("B".to_string())
            ]
        );
        Ok(())
    }

    #[tokio::test]
    async fn duckdb_issue_10260_join_cte() -> Result<()> {
        // test_issue_10260.test: JOIN inside a CTE that is then materialized
        let ctx = session_with_rule();
        register_i64(&ctx, "t0", "c1", &[1])?;
        register_i64(&ctx, "t1", "c1", &[1])?;
        let sql = "WITH cte AS ( \
                     SELECT t0.c1 AS c0, a1 \
                     FROM t0 \
                     LEFT JOIN (SELECT c1 AS a1 FROM t1) t1s ON t0.c1 = a1 \
                   ) \
                   SELECT c_left.a1 \
                   FROM cte c_left \
                   JOIN cte c_right ON c_left.a1 = c_right.a1";
        let batches = materialized_sql(&ctx, sql).await?;
        assert_eq!(i64_col(&batches, 0), vec![Some(1)]);
        Ok(())
    }

    #[tokio::test]
    async fn duckdb_empty_cte_two_refs() -> Result<()> {
        // materialized_cte_order_preservation.test: empty producer, two consumers
        let ctx = session_with_rule();
        register_i64(&ctx, "a", "i", &[42])?;
        let sql = "WITH d AS (SELECT i FROM a WHERE i < 0 GROUP BY i) \
                   SELECT CAST((SELECT count(*) FROM d) AS BIGINT) AS c1, \
                          CAST((SELECT count(*) FROM d) AS BIGINT) AS c2";
        let batches = materialized_sql(&ctx, sql).await?;
        assert_eq!(i64_col(&batches, 0), vec![Some(0)]);
        assert_eq!(i64_col(&batches, 1), vec![Some(0)]);
        Ok(())
    }

    #[tokio::test]
    async fn duckdb_sorted_limit_on_materialized_cte() -> Result<()> {
        // test_materialized_cte.test: DISTINCT + ORDER + LIMIT on generate_series
        let ctx = session_with_rule();
        let series: Vec<i64> = (1..=10).collect();
        register_i64(&ctx, "series", "i", &series)?;
        let sql = "WITH t AS (SELECT i FROM series WHERE i <= 4 GROUP BY i) \
                   SELECT t1.i FROM t t1 JOIN t t2 ON t1.i = t2.i \
                   ORDER BY t1.i DESC LIMIT 2";
        let batches = materialized_sql(&ctx, sql).await?;
        assert_eq!(i64_col(&batches, 0), vec![Some(4), Some(3)]);
        Ok(())
    }

    // Cases adapted from `DuckDB` `test/sql/cte/` (v2.0-cyanoptera).
    // Materialize vs inline follows `DuckDB` `CTEInlining`; result values
    // still match `DuckDB`. Recursive CTEs, DML, DESCRIBE/SUMMARIZE, storage
    // back-compat, and unused-CTE lazy bind are not ported.

    #[tokio::test]
    async fn duckdb_inlined_single_ref() -> Result<()> {
        // test_cte.test: `with cte1 as (Select i as j from a) select * from cte1`
        let ctx = session_with_rule();
        register_i64(&ctx, "a", "i", &[42])?;
        let sql = "WITH cte1 AS (SELECT i AS j FROM a) SELECT j FROM cte1";
        let batches = inlined_sql(&ctx, sql).await?;
        assert_eq!(i64_col(&batches, 0), vec![Some(42)]);
        Ok(())
    }

    #[tokio::test]
    async fn duckdb_inlined_column_alias() -> Result<()> {
        // test_cte.test: `with cte1(xxx) as (Select i as j from a) select xxx`
        let ctx = session_with_rule();
        register_i64(&ctx, "a", "i", &[42])?;
        let sql = "WITH cte1(xxx) AS (SELECT i AS j FROM a) SELECT xxx FROM cte1";
        let batches = inlined_sql(&ctx, sql).await?;
        assert_eq!(i64_col(&batches, 0), vec![Some(42)]);
        Ok(())
    }

    #[tokio::test]
    async fn duckdb_inlined_chained_ctes_cross_join() -> Result<()> {
        // test_cte.test: cte1/cte2/cte3 without MATERIALIZED → 42, 43
        let ctx = session_with_rule();
        register_i64(&ctx, "a", "i", &[42])?;
        let sql = "WITH cte1 AS (SELECT i AS j FROM a), \
                        cte2 AS (SELECT j AS k FROM cte1), \
                        cte3 AS (SELECT j + 1 AS i FROM cte1) \
                   SELECT k, i FROM cte2, cte3";
        let batches = materialized_sql(&ctx, sql).await?;
        assert_eq!(i64_col(&batches, 0), vec![Some(42)]);
        assert_eq!(i64_col(&batches, 1), vec![Some(43)]);
        Ok(())
    }

    #[tokio::test]
    async fn duckdb_inlined_chained_ctes_union_all() -> Result<()> {
        // test_cte.test: cte2 UNION ALL cte3 → 42, 43
        let ctx = session_with_rule();
        register_i64(&ctx, "a", "i", &[42])?;
        let sql = "WITH cte1 AS (SELECT i AS j FROM a), \
                        cte2 AS (SELECT j AS k FROM cte1), \
                        cte3 AS (SELECT j + 1 AS i FROM cte1) \
                   SELECT k FROM cte2 UNION ALL SELECT i FROM cte3";
        let batches = materialized_sql(&ctx, sql).await?;
        assert_eq!(i64_col(&batches, 0), vec![Some(42), Some(43)]);
        Ok(())
    }

    #[tokio::test]
    async fn duckdb_inlined_multi_use_same_cte_cartesian() -> Result<()> {
        // test_cte.test: multiple uses of a pass-through CTE → 42, 42
        let ctx = session_with_rule();
        register_i64(&ctx, "a", "i", &[42])?;
        let sql = "WITH cte1 AS (SELECT i AS j FROM a) \
                   SELECT cte11.j AS j1, cte12.j AS j2 FROM cte1 cte11, cte1 cte12";
        let batches = materialized_sql(&ctx, sql).await?;
        assert_eq!(i64_col(&batches, 0), vec![Some(42)]);
        assert_eq!(i64_col(&batches, 1), vec![Some(42)]);
        Ok(())
    }

    #[tokio::test]
    async fn duckdb_inlined_cte_referenced_in_subquery() -> Result<()> {
        // test_cte.test: `j = (select max(j) from cte1)` on a pass-through CTE
        let ctx = session_with_rule();
        register_i64(&ctx, "a", "i", &[42])?;
        let sql = "WITH cte1 AS (SELECT i AS j FROM a) \
                   SELECT j FROM cte1 WHERE j = (SELECT max(j) FROM cte1)";
        let batches = materialized_sql(&ctx, sql).await?;
        assert_eq!(i64_col(&batches, 0), vec![Some(42)]);
        Ok(())
    }

    #[tokio::test]
    async fn duckdb_inlined_union_all_two_refs() -> Result<()> {
        // test_cte.test: two reads of the same inlined CTE
        let ctx = session_with_rule();
        register_i64(&ctx, "a", "i", &[42])?;
        let sql = "WITH cte1 AS (SELECT i AS j FROM a) \
                   SELECT j FROM cte1 UNION ALL SELECT j FROM cte1";
        let batches = materialized_sql(&ctx, sql).await?;
        assert_eq!(i64_col(&batches, 0), vec![Some(42), Some(42)]);
        Ok(())
    }

    #[tokio::test]
    async fn duckdb_inlined_cte_in_union_all_branch() -> Result<()> {
        // test_cte.test: `SELECT 1 UNION ALL (WITH cte AS (SELECT 42) SELECT * FROM cte)`
        let ctx = session_with_rule();
        register_i64(&ctx, "a", "i", &[42])?;
        let sql = "SELECT CAST(1 AS BIGINT) AS j \
                   UNION ALL (WITH cte AS (SELECT i AS j FROM a) SELECT j FROM cte)";
        let batches = inlined_sql(&ctx, sql).await?;
        assert_eq!(i64_col(&batches, 0), vec![Some(1), Some(42)]);
        Ok(())
    }

    #[tokio::test]
    async fn duckdb_inlined_cte_in_nested_set_operation() -> Result<()> {
        // test_cte.test: CTE used twice inside a UNION ALL branch → 1, 42, 42
        let ctx = session_with_rule();
        register_i64(&ctx, "a", "i", &[42])?;
        let sql = "SELECT CAST(1 AS BIGINT) AS j UNION ALL ( \
                     WITH cte AS (SELECT i AS j FROM a) \
                     SELECT j FROM cte UNION ALL SELECT j FROM cte \
                   )";
        let batches = materialized_sql(&ctx, sql).await?;
        assert_eq!(i64_col(&batches, 0), vec![Some(1), Some(42), Some(42)]);
        Ok(())
    }

    #[tokio::test]
    async fn duckdb_inlined_multi_column_alias() -> Result<()> {
        // test_cte.test: `with cte1(x, y) as (select 42 a, 84 b)`
        let ctx = session_with_rule();
        let sql = "WITH cte1(x, y) AS (SELECT CAST(42 AS BIGINT) AS a, CAST(84 AS BIGINT) AS b) \
                   SELECT x, y FROM cte1";
        let batches = inlined_sql(&ctx, sql).await?;
        assert_eq!(i64_col(&batches, 0), vec![Some(42)]);
        assert_eq!(i64_col(&batches, 1), vec![Some(84)]);
        Ok(())
    }

    #[tokio::test]
    async fn duckdb_inlined_nested_with() -> Result<()> {
        // test_cte_in_cte.test: WITH inside a CTE
        let ctx = session_with_rule();
        register_i64(&ctx, "a", "i", &[42])?;
        let sql = "WITH cte1 AS ( \
                     WITH b AS (SELECT i AS j FROM a) \
                     SELECT j FROM b \
                   ) SELECT j FROM cte1";
        let batches = inlined_sql(&ctx, sql).await?;
        assert_eq!(i64_col(&batches, 0), vec![Some(42)]);
        Ok(())
    }

    #[tokio::test]
    async fn duckdb_inlined_nested_with_column_aliases() -> Result<()> {
        // test_cte_in_cte.test: `with cte1(xxx) as (with ncte(yyy) as ...)`
        let ctx = session_with_rule();
        register_i64(&ctx, "a", "i", &[42])?;
        let sql = "WITH cte1(xxx) AS ( \
                     WITH ncte(yyy) AS (SELECT i AS j FROM a) \
                     SELECT yyy FROM ncte \
                   ) SELECT xxx FROM cte1";
        let batches = inlined_sql(&ctx, sql).await?;
        assert_eq!(i64_col(&batches, 0), vec![Some(42)]);
        Ok(())
    }

    #[tokio::test]
    async fn duckdb_inlined_nested_with_cross_join() -> Result<()> {
        // test_cte_in_cte.test: nested WITH producing cte1 × cte2 → 42, 43
        let ctx = session_with_rule();
        register_i64(&ctx, "a", "i", &[42])?;
        let sql = "WITH cte1 AS ( \
                     WITH b AS (SELECT i AS j FROM a) SELECT j FROM b \
                   ), cte2 AS ( \
                     WITH c AS (SELECT j + 1 AS k FROM cte1) SELECT k FROM c \
                   ) SELECT j, k FROM cte1, cte2";
        let batches = materialized_sql(&ctx, sql).await?;
        assert_eq!(i64_col(&batches, 0), vec![Some(42)]);
        assert_eq!(i64_col(&batches, 1), vec![Some(43)]);
        Ok(())
    }

    #[tokio::test]
    async fn duckdb_inlined_cte_in_subquery_tableref() -> Result<()> {
        // test_cte_in_cte.test: CTE in a subquery FROM
        let ctx = session_with_rule();
        register_i64(&ctx, "a", "i", &[42])?;
        let sql = "WITH cte1 AS (SELECT i AS j FROM a) \
                   SELECT j FROM ( \
                     WITH cte2 AS (SELECT max(j) AS j FROM cte1) \
                     SELECT j FROM cte2 \
                   ) f";
        let batches = inlined_sql(&ctx, sql).await?;
        assert_eq!(i64_col(&batches, 0), vec![Some(42)]);
        Ok(())
    }

    #[tokio::test]
    async fn duckdb_inlined_cte_in_subquery_expression() -> Result<()> {
        // test_cte_in_cte.test: `j = (with cte2 as (select max(j) from cte1) ...)`
        let ctx = session_with_rule();
        register_i64(&ctx, "a", "i", &[42])?;
        let sql = "WITH cte1 AS (SELECT i AS j FROM a) \
                   SELECT j FROM cte1 \
                   WHERE j = (WITH cte2 AS (SELECT max(j) AS j FROM cte1) SELECT j FROM cte2)";
        let batches = materialized_sql(&ctx, sql).await?;
        assert_eq!(i64_col(&batches, 0), vec![Some(42)]);
        Ok(())
    }

    #[tokio::test]
    async fn duckdb_inlined_bug_922_empty() -> Result<()> {
        // test_bug_922.test: VALUES + LIMIT 0 OFFSET 1 → no rows
        let ctx = session_with_rule();
        let sql = "WITH my_list(value) AS ( \
                     SELECT * FROM (VALUES \
                       (CAST(1 AS BIGINT)), \
                       (CAST(2 AS BIGINT)), \
                       (CAST(3 AS BIGINT)) \
                     ) AS v(value) \
                   ) SELECT value FROM my_list LIMIT 0 OFFSET 1";
        let batches = inlined_sql(&ctx, sql).await?;
        assert_eq!(i64_col(&batches, 0), Vec::<Option<i64>>::new());
        Ok(())
    }

    #[tokio::test]
    async fn duckdb_inlined_null_filter() -> Result<()> {
        // cte_null_values.test: NULL in a CTE, then a predicate that rejects it
        let ctx = session_with_rule();
        let sql = "WITH cte1 AS (SELECT CAST(NULL AS TIMESTAMP) AS y), \
                        cte1_filter AS ( \
                          SELECT y FROM cte1 \
                          WHERE y < CAST('2025-12-01' AS TIMESTAMP) \
                        ) \
                   SELECT y FROM cte1_filter";
        let batches = inlined_sql(&ctx, sql).await?;
        assert!(
            batches.iter().all(|batch| batch.num_rows() == 0),
            "NULL timestamp should not pass y < timestamp"
        );
        Ok(())
    }

    #[tokio::test]
    async fn duckdb_inlined_issue_5673_name_shadow() -> Result<()> {
        // test_issue_5673.test: CTE named `orders` shadows the table of the same name
        let ctx = session_with_rule();
        register_i64(&ctx, "orders", "ordered_at", &[1])?;
        register_i64(&ctx, "stg_orders", "ordered_at", &[1])?;
        let sql = "WITH orders AS ( \
                     SELECT ordered_at FROM stg_orders \
                     WHERE ordered_at >= (SELECT max(ordered_at) FROM orders) \
                   ), some_more_logic AS ( \
                     SELECT ordered_at FROM orders \
                   ) \
                   SELECT ordered_at FROM some_more_logic";
        let batches = inlined_sql(&ctx, sql).await?;
        assert_eq!(i64_col(&batches, 0), vec![Some(1)]);
        Ok(())
    }

    #[tokio::test]
    async fn duckdb_inlined_issue_10074_column_name() -> Result<()> {
        // cte_colname_issue_10074.test: join of two CTEs keeps `id`
        let ctx = session_with_rule();
        let sql = "WITH q AS (SELECT CAST(1 AS BIGINT) AS id, CAST(42 AS BIGINT) AS s), \
                        a AS (SELECT CAST(42 AS BIGINT) AS s) \
                   SELECT id FROM q JOIN a ON q.s = a.s";
        let batches = inlined_sql(&ctx, sql).await?;
        assert_eq!(i64_col(&batches, 0), vec![Some(1)]);
        Ok(())
    }

    #[tokio::test]
    async fn duckdb_inlined_schema_vs_cte_name() -> Result<()> {
        // cte_schema.test: table `s1.tbl` vs CTE `tbl` → hello, world
        let ctx = session_with_rule();
        ctx.sql("CREATE SCHEMA s1").await?.collect().await?;
        let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Utf8, false)]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(StringArray::from(vec!["hello"]))],
        )?;
        ctx.register_table(
            datafusion::common::TableReference::partial("s1", "tbl"),
            Arc::new(MemTable::try_new(schema, vec![vec![batch]])?),
        )?;
        let sql = "WITH tbl AS (SELECT 'world' AS b) SELECT a, b FROM s1.tbl, tbl";
        let batches = inlined_sql(&ctx, sql).await?;
        assert_eq!(utf8_col(&batches, 0), vec![Some("hello".to_string())]);
        assert_eq!(utf8_col(&batches, 1), vec![Some("world".to_string())]);
        Ok(())
    }
}
