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

//! `text_match(column, query)`: a boolean full-text predicate for `WHERE` clauses.
//!
//! Unlike `text_search`, it does not score or rank, and it has no row limit, so a count,
//! `GROUP BY` or time-window filter sees every matching row:
//!
//! ```sql
//! SELECT count(*) FROM logs WHERE text_match("Body", '+failed +order') AND "Service" = 'checkout'
//! ```
//!
//! [`TextMatchUdf`] works on any string column: it builds an in-memory index per batch. When the
//! column has a full-text index, [`TextMatchToIndexScan`] removes the call from the filter and
//! replaces the table scan with a [`TextMatchProvider`] that reads the matches from that index:
//!
//! ```text
//! Filter: text_match(Body, 'q') AND Service = 'checkout'      Filter: Service = 'checkout'
//!   TableScan: logs                                      =>     TableScan: logs (TextMatchProvider)
//! ```
//!
//! `push_down_filter` then pushes the other predicates into the new scan.

use std::sync::{Arc, LazyLock};

use arrow_schema::DataType;
use datafusion::{
    catalog::TableProvider,
    common::{
        Column, plan_err,
        tree_node::{Transformed, TreeNode, TreeNodeRecursion},
    },
    datasource::{provider_as_source, source_as_provider},
    error::{DataFusionError, Result as DataFusionResult},
    logical_expr::{
        ColumnarValue, DocSection, Documentation, Expr, Filter, LogicalPlan, ScalarUDFImpl,
        Signature, SubqueryAlias, TableScan, Volatility,
        expr::ScalarFunction,
        utils::{conjunction, split_conjunction},
    },
    optimizer::{ApplyOrder, OptimizerConfig, OptimizerRule},
    scalar::ScalarValue,
};
use datafusion_expr::ScalarFunctionArgs;
use search::{
    generation::text_search::{
        index::FullTextDatabaseIndex,
        text_match::{
            InMemoryTextMatcher, NativeTextMatchBackend, TantivyTextMatchBackend,
            TextMatchProvider, TextMatchQuery,
        },
    },
    index::native_text::NativeTextIndex,
};

use crate::table_provider_explorer::TableProviderExplorer;

pub const TEXT_MATCH_UDF_NAME: &str = "text_match";
runtime_udfs_api::register_spice_function!(TEXT_MATCH_SPICE_FUNCTION, TEXT_MATCH_UDF_NAME);

/// Name of [`TextMatchToIndexScan`] in the optimizer's rule list.
pub const TEXT_MATCH_TO_INDEX_SCAN_RULE_NAME: &str = "text_match_to_index_scan";

static TEXT_MATCH_SIGNATURE: LazyLock<Signature> =
    LazyLock::new(|| Signature::any(2, Volatility::Stable));

static TEXT_MATCH_DOCUMENTATION: LazyLock<Documentation> = LazyLock::new(|| Documentation {
    doc_section: DocSection::default(),
    description: "True for rows whose column matches a full-text query. Unlike text_search, \
        matches are not scored or limited. Works on any string column; it is fastest as a \
        top-level AND condition of a WHERE clause on a column with full_text_search enabled."
        .to_string(),
    syntax_example: "text_match(column, 'query')".to_string(),
    sql_example: Some(
        "SELECT count(*) FROM logs \
         WHERE text_match(body, '+failed +order') AND service = 'checkout'"
            .to_string(),
    ),
    arguments: Some(vec![
        (
            "column".to_string(),
            "String column. A full-text search index on it makes the match faster.".to_string(),
        ),
        (
            "query".to_string(),
            "String literal in the full-text query syntax: terms, +required, -excluded, \
             \"phrases\", AND/OR/NOT, and field:/regex/."
                .to_string(),
        ),
    ]),
    alternative_syntax: None,
    related_udfs: None,
});

/// The `text_match` scalar function.
///
/// [`TextMatchToIndexScan`] replaces a call on a column with a full-text index by a scan of the
/// index. Any other call runs here, on an in-memory index built per batch, and gives the same
/// answer.
#[derive(Debug, Default)]
pub struct TextMatchUdf {
    matcher: Arc<InMemoryTextMatcher>,
}

impl TextMatchUdf {
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }
}

// Every instance behaves the same; the matcher only holds caches.
impl PartialEq for TextMatchUdf {
    fn eq(&self, _other: &Self) -> bool {
        true
    }
}

impl Eq for TextMatchUdf {}

impl std::hash::Hash for TextMatchUdf {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        TEXT_MATCH_UDF_NAME.hash(state);
    }
}

impl ScalarUDFImpl for TextMatchUdf {
    fn name(&self) -> &str {
        TEXT_MATCH_UDF_NAME
    }

    fn signature(&self) -> &Signature {
        &TEXT_MATCH_SIGNATURE
    }

    fn documentation(&self) -> Option<&Documentation> {
        Some(&*TEXT_MATCH_DOCUMENTATION)
    }

    fn return_type(&self, _arg_types: &[DataType]) -> DataFusionResult<DataType> {
        Ok(DataType::Boolean)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DataFusionResult<ColumnarValue> {
        let [values, query] = args.args.as_slice() else {
            return plan_err!(
                "{TEXT_MATCH_UDF_NAME} takes two arguments, a column and a query string, but got {}.",
                args.args.len()
            );
        };
        let ColumnarValue::Scalar(
            ScalarValue::Utf8(Some(query))
            | ScalarValue::LargeUtf8(Some(query))
            | ScalarValue::Utf8View(Some(query)),
        ) = query
        else {
            return plan_err!(
                "The second argument of {TEXT_MATCH_UDF_NAME} must be a non-null string literal."
            );
        };
        // For a column argument, DataFusion names the argument's field after the column.
        let field_name = args.arg_fields.first().map_or("", |f| f.name().as_str());

        match values {
            ColumnarValue::Array(array) => Ok(ColumnarValue::Array(Arc::new(
                self.matcher.evaluate(field_name, array.as_ref(), query)?,
            ))),
            ColumnarValue::Scalar(scalar) => {
                let array = scalar.to_array_of_size(1)?;
                let matched = self.matcher.evaluate(field_name, array.as_ref(), query)?;
                Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(
                    &matched, 0,
                )?))
            }
        }
    }
}

fn is_text_match(expr: &Expr) -> bool {
    matches!(expr, Expr::ScalarFunction(f) if f.func.inner().is::<TextMatchUdf>())
}

fn contains_text_match(expr: &Expr) -> DataFusionResult<bool> {
    expr.exists(|e| Ok(is_text_match(e)))
}

/// Adds the scans that supply the columns `expr`, an expression of `plan`, reads. `false`
/// when one cannot be traced to its scan.
fn trace_columns<'a>(
    plan: &'a LogicalPlan,
    expr: &Expr,
    scans: &mut Vec<&'a TableScan>,
) -> DataFusionResult<bool> {
    let untraceable = expr.exists(|expr| {
        Ok(matches!(
            expr,
            Expr::OuterReferenceColumn(..)
                | Expr::ScalarSubquery(_)
                | Expr::Exists(_)
                | Expr::InSubquery(_)
        ))
    })?;
    if untraceable {
        return Ok(false);
    }
    for column in expr.column_refs() {
        let mut supplied = false;
        if let LogicalPlan::TableScan(scan) = plan {
            supplied = true;
            scans.push(scan);
        }
        for input in plan.inputs() {
            if input.schema().has_column(column) {
                supplied = true;
                if !trace_column(input, column, scans)? {
                    return Ok(false);
                }
            }
        }
        if !supplied {
            return Ok(false);
        }
    }
    Ok(true)
}

/// [`trace_columns`] for a column `plan` outputs.
fn trace_column<'a>(
    plan: &'a LogicalPlan,
    column: &Column,
    scans: &mut Vec<&'a TableScan>,
) -> DataFusionResult<bool> {
    match plan {
        LogicalPlan::Projection(projection) => {
            match projection.schema.maybe_index_of_column(column) {
                Some(index) => trace_columns(plan, &projection.expr[index], scans),
                None => Ok(false),
            }
        }
        LogicalPlan::SubqueryAlias(alias) => match alias.schema.maybe_index_of_column(column) {
            Some(index) => {
                let below = Column::from(alias.input.schema().qualified_field(index));
                trace_column(&alias.input, &below, scans)
            }
            None => Ok(false),
        },
        LogicalPlan::TableScan(_)
        | LogicalPlan::Filter(_)
        | LogicalPlan::Sort(_)
        | LogicalPlan::Limit(_)
        | LogicalPlan::Join(_) => trace_columns(plan, &Expr::Column(column.clone()), scans),
        _ => Ok(false),
    }
}

/// The arguments of one `text_match(column, 'query')` call.
#[derive(Debug)]
struct TextMatchCall {
    column: Column,
    query: TextMatchQuery,
}

impl TextMatchCall {
    /// `None` unless the call is `text_match(<column>, <string literal>)`.
    fn from_function(function: &ScalarFunction) -> Option<Self> {
        let [Expr::Column(column), query] = function.args.as_slice() else {
            return None;
        };
        let Expr::Literal(
            ScalarValue::Utf8(Some(query))
            | ScalarValue::LargeUtf8(Some(query))
            | ScalarValue::Utf8View(Some(query)),
            _,
        ) = query
        else {
            return None;
        };
        Some(Self {
            column: column.clone(),
            query: TextMatchQuery::new(query.clone()),
        })
    }
}

/// The plans this rule accepts as the input of the filter: a table scan, optionally renamed by
/// a `FROM t AS alias`.
enum ScanInput<'a> {
    Scan(&'a TableScan),
    Aliased(&'a SubqueryAlias, &'a TableScan),
}

impl<'a> ScanInput<'a> {
    fn find(plan: &'a LogicalPlan) -> Option<Self> {
        match plan {
            LogicalPlan::TableScan(scan) => Some(Self::Scan(scan)),
            LogicalPlan::SubqueryAlias(alias) => match alias.input.as_ref() {
                LogicalPlan::TableScan(scan) => Some(Self::Aliased(alias, scan)),
                _ => None,
            },
            _ => None,
        }
    }

    fn scan(&self) -> &'a TableScan {
        match self {
            Self::Scan(scan) | Self::Aliased(_, scan) => scan,
        }
    }

    /// This input with its table scan replaced by `scan`.
    fn with_scan(&self, scan: TableScan) -> DataFusionResult<LogicalPlan> {
        let scan = LogicalPlan::TableScan(scan);
        match self {
            Self::Scan(_) => Ok(scan),
            Self::Aliased(alias, _) => Ok(LogicalPlan::SubqueryAlias(SubqueryAlias::try_new(
                Arc::new(scan),
                alias.alias.clone(),
            )?)),
        }
    }
}

/// Rewrites `Filter(text_match(col, 'q') AND rest) -> TableScan(t)` to
/// `Filter(rest) -> TableScan(t)`, where the new scan reads only the rows of `t` that match `q`
/// (see [`TextMatchProvider`]).
///
/// It must run before `push_down_filter`, so that `rest` is pushed into the new scan.
///
/// The rule is only an optimization. It leaves the plan unchanged, and
/// [`TextMatchUdf::invoke_with_args`] evaluates the call row by row, when:
/// - the call is inside `OR`, `NOT` or another expression, or in a `SELECT` list;
/// - a filter holds more than one `text_match` call;
/// - the filter is not directly over a table scan (or an aliased table scan);
/// - the arguments are not a column and a string literal;
/// - the column has no full-text index.
///
/// An invalid query is a planning error on the index path, as it is at execution on the
/// row-by-row path.
#[derive(Debug)]
pub struct TextMatchToIndexScan<E: TableProviderExplorer> {
    explorer: E,
}

impl<E: TableProviderExplorer> TextMatchToIndexScan<E> {
    #[must_use]
    pub fn new(explorer: E) -> Self {
        Self { explorer }
    }

    fn try_rewrite(&self, filter: &Filter) -> DataFusionResult<Option<LogicalPlan>> {
        let (calls, rest): (Vec<&Expr>, Vec<&Expr>) = split_conjunction(&filter.predicate)
            .into_iter()
            .partition(|e| is_text_match(e));
        let [Expr::ScalarFunction(call)] = calls.as_slice() else {
            return Ok(None);
        };
        for expr in &rest {
            if contains_text_match(expr)? {
                return Ok(None);
            }
        }
        let Some(input) = ScanInput::find(filter.input.as_ref()) else {
            return Ok(None);
        };
        let scan = input.scan();
        for expr in &scan.filters {
            if contains_text_match(expr)? {
                return Ok(None);
            }
        }
        let Ok(table) = source_as_provider(&scan.source) else {
            return Ok(None);
        };

        let Some(call) = TextMatchCall::from_function(call) else {
            return Ok(None);
        };
        let Some(provider) = self.text_match_provider(&table, call)? else {
            return Ok(None);
        };

        let mut new_scan = scan.clone();
        new_scan.source = provider_as_source(Arc::new(provider));
        let new_input = input.with_scan(new_scan)?;

        let plan = match conjunction(rest.into_iter().cloned()) {
            Some(predicate) => {
                LogicalPlan::Filter(Filter::try_new(predicate, Arc::new(new_input))?)
            }
            None => new_input,
        };
        Ok(Some(plan))
    }

    /// Refuses a plan node that evaluates `text_match` over rows of a table whose full-text
    /// index is not filled while its source, which may return no rows, serves the scan. Every
    /// scan beneath the node counts when the matched column cannot be traced to its own.
    fn check_rows_are_complete(&self, plan: &LogicalPlan) -> DataFusionResult<()> {
        let mut evaluates = false;
        let mut traced = true;
        let mut matched = Vec::new();
        plan.apply_expressions(|expr| {
            expr.apply(|expr| {
                if let Expr::ScalarFunction(call) = expr
                    && is_text_match(expr)
                {
                    evaluates = true;
                    for arg in &call.args {
                        traced &= trace_columns(plan, arg, &mut matched)?;
                    }
                }
                Ok(TreeNodeRecursion::Continue)
            })
        })?;
        // A correlated subquery can match a column of the plan around it.
        plan.apply_subqueries(|subquery| {
            subquery.apply_with_subqueries(|node| {
                node.apply_expressions(|expr| {
                    if contains_text_match(expr)? {
                        evaluates = true;
                        traced = false;
                    }
                    Ok(TreeNodeRecursion::Continue)
                })
            })
        })?;
        if !evaluates {
            return Ok(());
        }
        if traced {
            for scan in matched {
                if let Ok(table) = source_as_provider(&scan.source)
                    && let Some(error) = self.explorer.text_match_unavailable_error(&table)
                {
                    return Err(error);
                }
            }
            return Ok(());
        }
        plan.apply_with_subqueries(|node| {
            if let LogicalPlan::TableScan(scan) = node
                && let Ok(table) = source_as_provider(&scan.source)
                && let Some(error) = self.explorer.text_match_unavailable_error(&table)
            {
                return Err(error);
            }
            Ok(TreeNodeRecursion::Continue)
        })?;
        Ok(())
    }

    /// A [`TextMatchProvider`] over `table`, using the full-text index of `call.column`, or
    /// `None` when the column has no full-text index.
    fn text_match_provider(
        &self,
        table: &Arc<dyn TableProvider>,
        call: TextMatchCall,
    ) -> DataFusionResult<Option<TextMatchProvider>> {
        let column = call.column.name.as_str();
        // An index the accelerator owns returns the matching rows itself. A table that is not
        // loaded yet keeps the plain scan, which reports that.
        if let Some((indexes, _)) = self.explorer.find_index::<NativeTextIndex>(table)
            && let Some(index) = indexes.into_iter().find(|index| index.column() == column)
            && self.explorer.not_ready_error(table).is_none()
        {
            let backend = NativeTextMatchBackend::new(index.clone(), table.schema());
            return TextMatchProvider::try_new(Arc::new(backend), call.query).map(Some);
        }
        if self.explorer.full_text_unavailable_error(table).is_some() {
            return Ok(None);
        }
        let index = self
            .explorer
            .find_index::<FullTextDatabaseIndex>(table)
            .and_then(|(indexes, _)| {
                indexes
                    .into_iter()
                    .find(|index| index.search_fields.iter().any(|f| f == column))
            });
        let Some(index) = index else {
            return Ok(None);
        };
        let field_index = index
            .full_text_search_field_index(column)
            .map_err(|e| DataFusionError::Plan(format!("{TEXT_MATCH_UDF_NAME}: {e}")))?;
        let backend = TantivyTextMatchBackend::new(field_index, Arc::clone(table));
        TextMatchProvider::try_new(Arc::new(backend), call.query).map(Some)
    }
}

impl<E: TableProviderExplorer> OptimizerRule for TextMatchToIndexScan<E> {
    fn name(&self) -> &str {
        TEXT_MATCH_TO_INDEX_SCAN_RULE_NAME
    }

    fn apply_order(&self) -> Option<ApplyOrder> {
        Some(ApplyOrder::TopDown)
    }

    fn rewrite(
        &self,
        plan: LogicalPlan,
        _config: &dyn OptimizerConfig,
    ) -> DataFusionResult<Transformed<LogicalPlan>> {
        self.check_rows_are_complete(&plan)?;
        let LogicalPlan::Filter(filter) = &plan else {
            return Ok(Transformed::no(plan));
        };
        match self.try_rewrite(filter)? {
            Some(rewritten) => Ok(Transformed::yes(rewritten)),
            None => Ok(Transformed::no(plan)),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow::array::AsArray;
    use arrow::array::{BooleanArray, Int64Array, RecordBatch, record_batch};
    use datafusion::{
        catalog::TableProvider,
        common::tree_node::{TreeNode, TreeNodeRecursion},
        datasource::{MemTable, source_as_provider},
        error::DataFusionError,
        execution::SessionStateBuilder,
        logical_expr::{LogicalPlan, ScalarUDF},
        optimizer::{Optimizer, OptimizerContext, OptimizerRule},
        prelude::SessionContext,
    };
    use search::generation::text_search::{
        index::{FullTextDatabaseIndex, IndexLifetime},
        text_match::TextMatchProvider,
    };
    use search::index::native_text::{NativeTextIndex, NativeTextRequest};
    use spice_table::{Index, IndexLayer, LayerWalk, SpiceTable};

    use super::{TEXT_MATCH_TO_INDEX_SCAN_RULE_NAME, TextMatchToIndexScan, TextMatchUdf};
    use crate::table_provider_explorer::TableProviderExplorer;

    /// Finds indexes through [`SpiceTable`] index layers, as the runtime does.
    #[derive(Debug, Clone)]
    struct LayerExplorer {
        /// Whether the table's source serves its scans while the acceleration loads.
        source_serves_scans: bool,
    }

    const LOADED: LayerExplorer = LayerExplorer {
        source_serves_scans: false,
    };

    impl TableProviderExplorer for LayerExplorer {
        fn find_concrete<'a, T: TableProvider + 'static>(
            &self,
            _tbl: &'a Arc<dyn TableProvider>,
        ) -> Option<&'a T> {
            None
        }

        fn find_index<'a, T: Index + 'static>(
            &self,
            tbl: &'a Arc<dyn TableProvider>,
        ) -> Option<(Vec<&'a T>, Arc<dyn TableProvider>)> {
            spice_table::nodes(tbl.as_ref(), LayerWalk::Index).find_map(|node| {
                let found: Vec<&T> = node
                    .indexes()
                    .iter()
                    .filter_map(|index| index.as_any().downcast_ref::<T>())
                    .collect();
                (!found.is_empty()).then(|| (found, Arc::clone(node.below())))
            })
        }

        fn not_ready_error(&self, _tbl: &Arc<dyn TableProvider>) -> Option<DataFusionError> {
            None
        }

        fn search_not_ready_error(&self, _tbl: &Arc<dyn TableProvider>) -> Option<DataFusionError> {
            None
        }

        fn full_text_unavailable_error(
            &self,
            tbl: &Arc<dyn TableProvider>,
        ) -> Option<DataFusionError> {
            spice_table::nodes(tbl.as_ref(), LayerWalk::Index)
                .any(|node| node.indexes().iter().any(|index| !index.is_filled()))
                .then(|| DataFusionError::Execution("index not filled".to_string()))
        }

        fn text_match_unavailable_error(
            &self,
            tbl: &Arc<dyn TableProvider>,
        ) -> Option<DataFusionError> {
            self.source_serves_scans
                .then(|| self.full_text_unavailable_error(tbl))
                .flatten()
        }
    }

    fn logs_batch() -> RecordBatch {
        record_batch!(
            ("id", Int64, [1, 2, 3, 4, 5]),
            (
                "service",
                Utf8,
                ["checkout", "checkout", "cart", "cart", "checkout"]
            ),
            (
                "body",
                Utf8,
                [
                    "failed to place order",
                    "order placed",
                    "failed to load cart",
                    "cart loaded",
                    "connection refused"
                ]
            )
        )
        .expect("valid test batch")
    }

    /// `logs`: `body` has a full-text index keyed on `id`; `service` has none.
    async fn logs_table() -> Arc<dyn TableProvider> {
        let batch = logs_batch();
        let base: Arc<dyn TableProvider> = Arc::new(
            MemTable::try_new(batch.schema(), vec![vec![batch.clone()]]).expect("valid test table"),
        );
        let index = FullTextDatabaseIndex::try_new(
            Arc::clone(&base),
            vec!["body".to_string()],
            Some(vec!["id".to_string()]),
            None,
            &[],
            false,
        )
        .expect("valid full-text index");
        index
            .compute_index(vec![batch])
            .await
            .expect("documents are indexed");
        index.reader.reload().expect("reader reloads");
        SpiceTable::over(
            Arc::new(IndexLayer::with_indexes(vec![Arc::new(index)])),
            base,
        ) as Arc<dyn TableProvider>
    }

    /// The default optimizer rules, with [`TextMatchToIndexScan`] placed before
    /// `push_down_filter` as the runtime places it.
    fn optimizer_rules() -> Vec<Arc<dyn OptimizerRule + Send + Sync>> {
        let mut rules = Optimizer::new().rules;
        let at = rules
            .iter()
            .position(|rule| rule.name() == "push_down_filter")
            .expect("push_down_filter is a default rule");
        rules.insert(at, Arc::new(TextMatchToIndexScan::new(LOADED)));
        rules
    }

    async fn context() -> SessionContext {
        let state = SessionStateBuilder::new()
            .with_default_features()
            .with_optimizer_rules(optimizer_rules())
            .build();
        let ctx = SessionContext::new_with_state(state);
        ctx.register_udf(ScalarUDF::from(TextMatchUdf::new()));
        ctx.register_table("logs", logs_table().await)
            .expect("table registers");
        ctx
    }

    /// The SQL planner's plan for `sql`, after only [`TextMatchToIndexScan`] has run.
    async fn rewrite_only(sql: &str) -> Result<LogicalPlan, DataFusionError> {
        let ctx = context().await;
        let plan = ctx.sql(sql).await?.logical_plan().clone();
        let rules: Vec<Arc<dyn OptimizerRule + Send + Sync>> =
            vec![Arc::new(TextMatchToIndexScan::new(LOADED))];
        Optimizer::with_rules(rules).optimize(plan, &OptimizerContext::new(), |_, _| {})
    }

    /// Whether any table scan in `plan` reads from a [`TextMatchProvider`].
    fn scans_text_match_provider(plan: &LogicalPlan) -> bool {
        let mut found = false;
        plan.apply(|node| {
            if let LogicalPlan::TableScan(scan) = node
                && source_as_provider(&scan.source)
                    .is_ok_and(|p| p.downcast_ref::<TextMatchProvider>().is_some())
            {
                found = true;
            }
            Ok(TreeNodeRecursion::Continue)
        })
        .expect("plan walk does not fail");
        found
    }

    async fn ids(ctx: &SessionContext, sql: &str) -> Vec<i64> {
        let batches = ctx
            .sql(sql)
            .await
            .expect("query plans")
            .collect()
            .await
            .expect("query runs");
        batches
            .iter()
            .flat_map(|batch| {
                batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .expect("first column is Int64")
                    .iter()
                    .flatten()
                    .collect::<Vec<_>>()
            })
            .collect()
    }

    /// `logs` over a per-instance index that nothing has filled, in a context whose rule uses
    /// `explorer`.
    fn unfilled_context(explorer: LayerExplorer) -> SessionContext {
        let batch = logs_batch();
        let base: Arc<dyn TableProvider> = Arc::new(
            MemTable::try_new(batch.schema(), vec![vec![batch]]).expect("valid test table"),
        );
        let index = FullTextDatabaseIndex::try_new_with_lifetime(
            Arc::clone(&base),
            vec!["body".to_string()],
            Some(vec!["id".to_string()]),
            None,
            &[],
            false,
            IndexLifetime::TableInstance,
        )
        .expect("valid full-text index");
        let mut rules = Optimizer::new().rules;
        rules.insert(0, Arc::new(TextMatchToIndexScan::new(explorer)));
        let state = SessionStateBuilder::new()
            .with_default_features()
            .with_optimizer_rules(rules)
            .build();
        let ctx = SessionContext::new_with_state(state);
        ctx.register_udf(ScalarUDF::from(TextMatchUdf::new()));
        ctx.register_table(
            "logs",
            SpiceTable::over(
                Arc::new(IndexLayer::with_indexes(vec![Arc::new(index)])),
                base,
            ) as Arc<dyn TableProvider>,
        )
        .expect("table registers");
        ctx
    }

    /// Queries that match `body` on every path: as a plain filter, inside expressions the rule
    /// does not rewrite, under another name, and from a correlated subquery.
    const MATCHES: [&str; 6] = [
        "SELECT id FROM logs WHERE text_match(body, 'failed') ORDER BY id",
        "SELECT id FROM logs WHERE text_match(body, 'failed') OR id < 0 ORDER BY id",
        "SELECT id FROM logs WHERE NOT (NOT text_match(body, 'failed')) ORDER BY id",
        "SELECT id FROM (SELECT id, body AS b FROM logs) WHERE text_match(b, 'failed') ORDER BY id",
        "SELECT id FROM (SELECT id, text_match(body, 'failed') AS m FROM logs) WHERE m ORDER BY id",
        "SELECT id FROM logs WHERE id IN (SELECT id FROM logs WHERE text_match(body, 'failed')) ORDER BY id",
    ];

    /// An index that holds none of the table's rows must not answer: over the acceleration the
    /// match is evaluated row by row, with the answer a filled index gives.
    #[tokio::test]
    async fn an_unfilled_index_is_not_used() {
        let filled = context().await;
        let unfilled = unfilled_context(LOADED);
        for sql in MATCHES {
            let expected = ids(&filled, sql).await;
            assert!(!expected.is_empty(), "{sql}");
            assert_eq!(ids(&unfilled, sql).await, expected, "{sql}");
        }
    }

    /// While the source serves the scan it may return none of the rows, so no `text_match` may
    /// be evaluated over it, wherever the call is in the plan.
    #[tokio::test]
    async fn text_match_over_the_source_of_an_unfilled_index_is_refused() {
        let ctx = unfilled_context(LayerExplorer {
            source_serves_scans: true,
        });
        for sql in MATCHES {
            let error = match ctx.sql(sql).await {
                Ok(query) => query.collect().await.expect_err(sql),
                Err(error) => error,
            };
            assert!(
                error.find_root().to_string().contains("index not filled"),
                "{sql}: {error}"
            );
        }
        assert_eq!(
            ids(&ctx, "SELECT id FROM logs WHERE id > 0 ORDER BY id").await,
            ids(
                &context().await,
                "SELECT id FROM logs WHERE id > 0 ORDER BY id"
            )
            .await,
            "a query without text_match is unaffected"
        );
    }

    /// Only the table whose column is matched has to be complete.
    #[tokio::test]
    async fn text_match_beside_a_table_that_is_not_filled_is_answered() {
        let ctx = unfilled_context(LayerExplorer {
            source_serves_scans: true,
        });
        let docs = logs_batch();
        ctx.register_table(
            "docs",
            Arc::new(MemTable::try_new(docs.schema(), vec![vec![docs]]).expect("valid test table")),
        )
        .expect("table registers");
        for sql in [
            "SELECT d.id FROM docs d JOIN logs l ON d.id = l.id WHERE text_match(d.body, 'failed') ORDER BY d.id",
            "SELECT id FROM (SELECT d.id, d.body AS b FROM docs d JOIN logs l ON d.id = l.id) WHERE text_match(b, 'failed') ORDER BY id",
            "SELECT id FROM docs WHERE text_match(body, 'failed') AND id IN (SELECT id FROM logs) ORDER BY id",
        ] {
            assert_eq!(ids(&ctx, sql).await, [1, 3], "{sql}");
        }
        for sql in [
            "SELECT d.id FROM docs d JOIN logs l ON d.id = l.id WHERE text_match(l.body, 'failed')",
            "SELECT id FROM (SELECT d.id, l.body AS b FROM docs d JOIN logs l ON d.id = l.id) WHERE text_match(b, 'failed')",
        ] {
            let error = match ctx.sql(sql).await {
                Ok(query) => query.collect().await.expect_err(sql),
                Err(error) => error,
            };
            assert!(
                error.find_root().to_string().contains("index not filled"),
                "{sql}: {error}"
            );
        }
    }

    #[tokio::test]
    async fn rewrites_text_match_and_keeps_the_other_predicates() {
        let plan = rewrite_only(
            "SELECT id FROM logs WHERE text_match(body, '+failed +order') AND service = 'checkout' AND id > 0",
        )
        .await
        .expect("plan rewrites");
        assert!(scans_text_match_provider(&plan));
        insta::assert_snapshot!(
            "text_match_and_other_predicates",
            plan.display_indent().to_string()
        );
    }

    #[tokio::test]
    async fn rewrites_text_match_through_a_table_alias() {
        let plan = rewrite_only("SELECT l.id FROM logs AS l WHERE text_match(l.body, 'failed')")
            .await
            .expect("plan rewrites");
        assert!(scans_text_match_provider(&plan));
        insta::assert_snapshot!("text_match_aliased", plan.display_indent().to_string());
    }

    #[tokio::test]
    async fn leaves_text_match_inside_or_unchanged() {
        let plan = rewrite_only(
            "SELECT id FROM logs WHERE text_match(body, 'failed') OR service = 'cart'",
        )
        .await
        .expect("plan does not fail");
        assert!(!scans_text_match_provider(&plan));
        insta::assert_snapshot!("text_match_inside_or", plan.display_indent().to_string());
    }

    #[tokio::test]
    async fn leaves_text_match_in_a_projection_unchanged() {
        let plan = rewrite_only("SELECT id, text_match(body, 'failed') AS hit FROM logs")
            .await
            .expect("plan does not fail");
        assert!(!scans_text_match_provider(&plan));
        insta::assert_snapshot!(
            "text_match_in_projection",
            plan.display_indent().to_string()
        );
    }

    #[tokio::test]
    async fn leaves_text_match_on_a_column_with_no_index_unchanged() {
        let plan = rewrite_only("SELECT id FROM logs WHERE text_match(service, 'checkout')")
            .await
            .expect("plan does not fail");
        assert!(!scans_text_match_provider(&plan));
        insta::assert_snapshot!("text_match_no_index", plan.display_indent().to_string());
    }

    #[tokio::test]
    async fn leaves_a_query_that_is_not_a_string_literal_unchanged() {
        let plan = rewrite_only("SELECT id FROM logs WHERE text_match(body, service)")
            .await
            .expect("plan does not fail");
        assert!(!scans_text_match_provider(&plan));
    }

    #[tokio::test]
    async fn runs_text_match_with_other_predicates() {
        let ctx = context().await;
        assert_eq!(
            ids(
                &ctx,
                "SELECT id FROM logs WHERE text_match(body, 'failed') ORDER BY id"
            )
            .await,
            vec![1, 3]
        );
        assert_eq!(
            ids(
                &ctx,
                "SELECT id FROM logs WHERE text_match(body, '+failed +order') AND service = 'checkout' ORDER BY id"
            )
            .await,
            vec![1]
        );
        assert_eq!(
            ids(
                &ctx,
                "SELECT count(*) FROM logs WHERE text_match(body, 'body:/conn.*/ OR cart')"
            )
            .await,
            vec![3]
        );
    }

    /// The row-by-row fallback answers the calls the rule leaves in place.
    #[tokio::test]
    async fn runs_text_match_without_the_index_rewrite() {
        let ctx = context().await;
        assert_eq!(
            ids(
                &ctx,
                "SELECT id FROM logs WHERE text_match(body, 'failed') OR service = 'cart' ORDER BY id"
            )
            .await,
            vec![1, 3, 4]
        );
        assert_eq!(
            ids(
                &ctx,
                "SELECT id FROM logs WHERE text_match(service, 'checkout') ORDER BY id"
            )
            .await,
            vec![1, 2, 5]
        );
        assert_eq!(
            ids(
                &ctx,
                "SELECT id FROM logs WHERE NOT text_match(body, 'failed') ORDER BY id"
            )
            .await,
            vec![2, 4, 5]
        );
        let batches = ctx
            .sql("SELECT text_match(body, 'body:/conn.*/') AS hit FROM logs ORDER BY id")
            .await
            .expect("query plans")
            .collect()
            .await
            .expect("query runs");
        let hits: Vec<Option<bool>> = batches
            .iter()
            .flat_map(|batch| {
                batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<BooleanArray>()
                    .expect("text_match returns Boolean")
                    .iter()
                    .collect::<Vec<_>>()
            })
            .collect();
        assert_eq!(
            hits,
            vec![
                Some(false),
                Some(false),
                Some(false),
                Some(false),
                Some(true)
            ]
        );
    }

    /// The index path and the row-by-row fallback return the same rows. `OR id IS NULL` (never
    /// true here) keeps the call out of the rule's reach, so it runs row by row.
    #[tokio::test]
    async fn the_index_path_and_the_fallback_agree() {
        let ctx = context().await;
        for query in [
            "failed",
            "+failed +order",
            "failed -cart",
            "\"place order\"",
            "body:/conn.*/",
            "orders",
            "-cart",
        ] {
            let indexed = ids(
                &ctx,
                &format!("SELECT id FROM logs WHERE text_match(body, '{query}') ORDER BY id"),
            )
            .await;
            let fallback = ids(
                &ctx,
                &format!(
                    "SELECT id FROM logs WHERE text_match(body, '{query}') OR id IS NULL ORDER BY id"
                ),
            )
            .await;
            assert_eq!(indexed, fallback, "query {query}");
        }
    }

    /// The requests a fake accelerator index received, with their query text.
    type NativeCalls = Arc<std::sync::Mutex<Vec<(String, NativeTextRequest)>>>;

    /// `native_logs`: the rows of [`logs_batch`], with a [`NativeTextIndex`] on `body` whose
    /// fake accelerator returns the rows whose `body` contains the query word.
    fn native_logs_table(calls: &NativeCalls) -> Arc<dyn TableProvider> {
        let batch = logs_batch();
        let base: Arc<dyn TableProvider> = Arc::new(
            MemTable::try_new(batch.schema(), vec![vec![batch.clone()]]).expect("valid test table"),
        );
        let calls = Arc::clone(calls);
        let index = NativeTextIndex::new("body".to_string(), move |text, request| {
            calls
                .lock()
                .expect("lock")
                .push((text.to_string(), request));
            let body = batch.column(2).as_string::<i32>();
            let keep: BooleanArray = body.iter().map(|b| b.map(|b| b.contains(text))).collect();
            let hits = datafusion::arrow::compute::filter_record_batch(&batch, &keep)?;
            Ok(
                Arc::new(MemTable::try_new(hits.schema(), vec![vec![hits]])?)
                    as Arc<dyn TableProvider>,
            )
        });
        SpiceTable::over(
            Arc::new(IndexLayer::with_indexes(vec![Arc::new(index)])),
            base,
        ) as Arc<dyn TableProvider>
    }

    #[tokio::test]
    async fn reads_text_match_from_a_native_index() {
        let calls = NativeCalls::default();
        let ctx = context().await;
        ctx.register_table("native_logs", native_logs_table(&calls))
            .expect("table registers");
        let sql =
            "SELECT id FROM native_logs WHERE text_match(body, 'failed') AND service = 'checkout'";
        let plan = ctx
            .sql(sql)
            .await
            .expect("query plans")
            .into_optimized_plan()
            .expect("plan optimizes");
        assert!(scans_text_match_provider(&plan));
        // Rows 1 and 3 contain "failed"; only row 1 is in "checkout".
        assert_eq!(ids(&ctx, sql).await, vec![1]);
        // text_match asks for every matching row, unscored.
        assert!(
            calls
                .lock()
                .expect("lock")
                .iter()
                .all(|call| call == &("failed".to_string(), NativeTextRequest::Match))
        );
    }

    #[test]
    fn rule_name_is_stable() {
        assert_eq!(
            TextMatchToIndexScan::new(LOADED).name(),
            TEXT_MATCH_TO_INDEX_SCAN_RULE_NAME
        );
    }
}
