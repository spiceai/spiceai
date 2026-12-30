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

//! The rewrite of `json_get_*(<column>, '<key>', rest...)` over a Cayenne scan to
//! `json_get_*(<key column>, rest...)`, where the scan returns, per row, the text
//! of the value under `key` ([`super::top_level_value`]).
//!
//! The functions answer the same on that text as on the whole document (see the
//! parent module), so the rewrite changes no answer. What it changes is what the
//! scan reads: a file that stores a key's values is read for them instead of its
//! JSON column, and the JSON column leaves the scan when nothing else reads it.
//! With no path left after the key, the call becomes the function's value
//! function instead ([`super::value`]), which answers as the function does on a
//! value's text without parsing it as JSON where its spelling is plain; and for
//! `json_get_str`, `json_get_int`, `json_get_float` and `json_get_bool`
//! ([`super::JsonAnswer`]) it becomes an *answer column* of the scan, which a file
//! that stores the function's answer for the key serves as is, and any other file
//! computes with the value function, from its stored key text where it has it.
//!
//! The rewritten scan is a [`JsonKeyScanTable`] over the table: its schema is the
//! table's followed by the key columns. Planning it asks the table for the key
//! columns through [`JsonKeyColumnScan`]; a table that cannot serve them at that
//! moment (an acceleration not ready and reading its source) is scanned for the
//! JSON columns instead, and the key columns are computed from them above the scan.
//! Both give the same rows.

use std::collections::HashSet;
use std::fmt;
use std::sync::Arc;

use arrow::datatypes::{DataType, Schema, SchemaRef};
use async_trait::async_trait;
use datafusion::catalog::{ScanArgs, ScanResult, Session};
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::common::{
    ColumnStatistics, Constraints, DFSchema, Result, ScalarValue, Statistics, TableReference,
    internal_datafusion_err, internal_err,
};
use datafusion::datasource::{DefaultTableSource, TableProvider, TableType};
use datafusion::logical_expr::expr::{Cast, ScalarFunction};
use datafusion::logical_expr::expr_rewriter::NamePreserver;
use datafusion::logical_expr::{
    Aggregate, Expr, Filter, LogicalPlan, Projection, TableProviderFilterPushDown, TableScan,
    TableScanBuilder,
};
use datafusion::optimizer::{ApplyOrder, OptimizerConfig, OptimizerRule};
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::{ExecutionPlan, PhysicalExpr};

use super::value::{is_rewritten_function, value_function_for};
use super::{
    JsonAnswer, JsonKeyColumn, JsonKeyColumnScan, is_json_text_type, schema_with_json_keys,
};
use crate::provider::CayenneTableProvider;

/// Finds, in a table's provider, the table that serves its scans' key columns:
/// the provider itself when it is a Cayenne table, or the layer through which a
/// scan reads one in its place. `None` for any other table, which the rewrite then
/// leaves alone.
pub type JsonKeyScanResolver = Arc<
    dyn for<'a> Fn(&'a dyn TableProvider) -> Option<Box<dyn JsonKeyColumnScan + 'a>> + Send + Sync,
>;

/// `provider` as a Cayenne table, which serves its own scans' key columns.
fn cayenne_table_scan(provider: &dyn TableProvider) -> Option<Box<dyn JsonKeyColumnScan + '_>> {
    provider
        .downcast_ref::<CayenneTableProvider>()
        .map(|table| Box::new(table) as Box<dyn JsonKeyColumnScan + '_>)
}

/// Logical rule rewriting `f(<json column>, '<key>', rest...)` in a projection over
/// a Cayenne scan (through any filters between them) to `f(<key column>, rest...)`,
/// for `f` one of `json_get`, `json_get_str`, `json_get_int`, `json_get_float`,
/// `json_get_bool`, `json_get_json`, `json_get_array`, `json_as_text` and
/// `json_length`, where `<key>` is a non-NULL string literal that does not parse as
/// an integer and every argument after it is a non-NULL string or integer literal.
/// With no argument after the key, `f(<key column>)` is `f`'s value function, which
/// gives `f`'s answers and output field; for a function whose answer a file can
/// store ([`super::JsonAnswer`]), the call is instead a column of the scan holding
/// that answer, typed as `f`'s result, which each file serves from its stored
/// answer where it has one and computes otherwise.
///
/// `DataFusion`'s leaf-expression extraction has already moved such calls into a
/// projection directly over their scan by the time this rule runs, which is why the
/// projection is the one shape it rewrites. Output column names are preserved. The
/// JSON column leaves the scan when no remaining expression, filter or pushed-down
/// scan filter reads it.
pub struct CayenneJsonKeyRewrite {
    resolver: JsonKeyScanResolver,
    /// Whether a call whose answer a file can store becomes an answer column.
    answer_columns: bool,
    /// Which string answer columns the scan returns as dictionaries.
    dictionary_answers: DictionaryAnswers,
}

/// Which `json_get_str` answer columns a rewritten scan returns as dictionaries.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum DictionaryAnswers {
    /// Those every file the table reads stores as one
    /// ([`JsonKeyColumnScan::stores_dictionary`]).
    Stored,
    /// Every one, whatever the files store: every row not read from a dictionary
    /// is cast to one. For tests and benchmarks.
    Always,
    /// None. For tests and benchmarks.
    Never,
}

impl Default for CayenneJsonKeyRewrite {
    fn default() -> Self {
        Self::new()
    }
}

impl fmt::Debug for CayenneJsonKeyRewrite {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CayenneJsonKeyRewrite").finish()
    }
}

impl CayenneJsonKeyRewrite {
    /// The rule over scans whose provider is a [`CayenneTableProvider`].
    #[must_use]
    pub fn new() -> Self {
        Self::new_with_resolver(Arc::new(cayenne_table_scan))
    }

    /// The rule over scans whose provider `resolver` resolves.
    #[must_use]
    pub fn new_with_resolver(resolver: JsonKeyScanResolver) -> Self {
        Self {
            resolver,
            answer_columns: true,
            dictionary_answers: DictionaryAnswers::Stored,
        }
    }

    /// The rule rewriting every call with no path left to its value function over
    /// the key's text column, never to an answer column. It answers the same;
    /// tests and benchmarks compare the two plans. (Where the plan pushes the
    /// value function into the scan, the expression is the answer column's, and a
    /// file storing the answer still serves it.)
    #[doc(hidden)]
    #[must_use]
    pub fn without_answer_columns(self) -> Self {
        Self {
            answer_columns: false,
            ..self
        }
    }

    /// The rule returning every `json_get_str` answer column as a dictionary,
    /// whatever the files store: rows a file does not store as one are cast to
    /// it. It answers the same; tests use it to reach every path a dictionary
    /// takes through the scan.
    #[doc(hidden)]
    #[must_use]
    pub fn always_dictionary_answers(self) -> Self {
        Self {
            dictionary_answers: DictionaryAnswers::Always,
            ..self
        }
    }

    /// The rule returning no answer column as a dictionary. It answers the same;
    /// benchmarks compare the two plans.
    #[doc(hidden)]
    #[must_use]
    pub fn never_dictionary_answers(self) -> Self {
        Self {
            dictionary_answers: DictionaryAnswers::Never,
            ..self
        }
    }

    fn rewrite_projection(&self, plan: LogicalPlan) -> Result<Transformed<LogicalPlan>> {
        let LogicalPlan::Projection(projection) = plan else {
            return Ok(Transformed::no(plan));
        };
        match self.rewritten_projection(&projection)? {
            Some(rewritten) => Ok(Transformed::yes(LogicalPlan::Projection(rewritten))),
            None => Ok(Transformed::no(LogicalPlan::Projection(projection))),
        }
    }

    fn rewritten_projection(&self, projection: &Projection) -> Result<Option<Projection>> {
        let Some(scan) = scan_below(&projection.input) else {
            return Ok(None);
        };
        let Some(source) = scan.source.downcast_ref::<DefaultTableSource>() else {
            return Ok(None);
        };
        // A scan this rule already rewrote keeps its key columns and gains more.
        let (table, table_schema, mut keys) =
            match source.table_provider.downcast_ref::<JsonKeyScanTable>() {
                Some(rewritten) => (
                    Arc::clone(&rewritten.inner),
                    Arc::clone(&rewritten.table_schema),
                    rewritten.keys.to_vec(),
                ),
                None => (
                    Arc::clone(&source.table_provider),
                    source.table_provider.schema(),
                    Vec::new(),
                ),
            };
        let Some(served) =
            (self.resolver)(table.as_ref()).filter(|served| served.serves_json_keys())
        else {
            return Ok(None);
        };

        let dictionary = |key: &JsonKeyColumn| match self.dictionary_answers {
            DictionaryAnswers::Stored => served.stores_dictionary(key),
            DictionaryAnswers::Always => true,
            DictionaryAnswers::Never => false,
        };
        let names = NamePreserver::new_for_projection();
        let mut rewrote = false;
        let mut exprs = Vec::with_capacity(projection.expr.len());
        for expr in &projection.expr {
            let saved = names.save(expr);
            let rewritten = expr.clone().transform_up(|expr| {
                Ok(
                    match key_column_call(
                        &expr,
                        &scan.table_name,
                        &table_schema,
                        &mut keys,
                        self.answer_columns
                            .then_some(&dictionary as &dyn Fn(&JsonKeyColumn) -> bool),
                    ) {
                        Some(call) => Transformed::yes(call),
                        None => Transformed::no(expr),
                    },
                )
            })?;
            rewrote |= rewritten.transformed;
            exprs.push(saved.restore(rewritten.data));
        }
        if !rewrote {
            return Ok(None);
        }
        // A table column named like a key column would make the scan's schema
        // ambiguous.
        if keys
            .iter()
            .any(|key| table_schema.field_with_name(key.name()).is_ok())
        {
            return Ok(None);
        }

        // What the rewritten plan still reads from the scan.
        let mut read: HashSet<&str> = HashSet::new();
        let mut filters = Vec::new();
        let mut node = projection.input.as_ref();
        while let LogicalPlan::Filter(filter) = node {
            filters.push(&filter.predicate);
            node = filter.input.as_ref();
        }
        for expr in exprs.iter().chain(filters).chain(&scan.filters) {
            read.extend(
                expr.column_refs()
                    .into_iter()
                    .map(|column| column.name.as_str()),
            );
        }
        let table_columns = table_schema.fields().len();
        let scanned: Vec<usize> = match &scan.projection {
            Some(projection) => projection.clone(),
            None => (0..scan.source.schema().fields().len()).collect(),
        };
        // Every table column still read must already be scanned.
        let scanned_names: HashSet<&str> = scan
            .projected_schema
            .fields()
            .iter()
            .map(|field| field.name().as_str())
            .collect();
        if read.iter().any(|name| {
            !scanned_names.contains(name) && !keys.iter().any(|key| key.name() == *name)
        }) {
            return Ok(None);
        }
        let mut new_projection: Vec<usize> = scanned
            .iter()
            .copied()
            .filter(|&index| {
                index < table_columns && read.contains(table_schema.field(index).name().as_str())
            })
            .collect();
        new_projection.extend(
            keys.iter()
                .enumerate()
                .filter(|(_, key)| read.contains(key.name()))
                .map(|(position, _)| table_columns + position),
        );

        // `served` borrows `table`, which the rewritten scan takes over.
        drop(served);
        let rewritten_table: Arc<dyn TableProvider> = Arc::new(JsonKeyScanTable::new(
            table,
            table_schema,
            keys,
            Arc::clone(&self.resolver),
        ));
        let new_scan = TableScanBuilder::new(
            scan.table_name.clone(),
            Arc::new(DefaultTableSource::new(rewritten_table)),
        )
        .with_projection(Some(new_projection))
        .with_filters(scan.filters.clone())
        .with_fetch(scan.fetch)
        .with_skip(scan.skip)
        .with_statistics_requests((*scan.statistics_requests).clone())
        .build()?;
        let input = replace_scan(&projection.input, LogicalPlan::TableScan(new_scan))?;
        let rewritten = Projection::try_new(exprs, Arc::new(input))?;
        // The rewrite must not change what the projection outputs.
        if !same_fields(projection, &rewritten) {
            return Ok(None);
        }
        Ok(Some(rewritten))
    }
}

impl OptimizerRule for CayenneJsonKeyRewrite {
    fn name(&self) -> &'static str {
        "cayenne_json_key_rewrite"
    }

    fn apply_order(&self) -> Option<ApplyOrder> {
        // Walks the plan itself, subqueries included.
        None
    }

    fn rewrite(
        &self,
        plan: LogicalPlan,
        _config: &dyn OptimizerConfig,
    ) -> Result<Transformed<LogicalPlan>> {
        // A DML statement reads its target through its own plan; leave it as written.
        if plan.exists(|node| {
            Ok(matches!(
                node,
                LogicalPlan::Dml(_) | LogicalPlan::Copy(_) | LogicalPlan::Ddl(_)
            ))
        })? {
            return Ok(Transformed::no(plan));
        }
        plan.transform_up_with_subqueries(|node| self.rewrite_projection(node))?
            .transform_data(|plan| plan.transform_up_with_subqueries(filter_on_dictionaries))?
            .transform_data(|plan| {
                plan.transform_up_with_subqueries(|node| self.group_on_dictionaries(node))
            })
    }
}

impl CayenneJsonKeyRewrite {
    /// `plan` grouping on dictionaries where it can, when `plan` is an aggregate:
    /// on the string columns of a Cayenne scan that every file stores as a
    /// dictionary ([`Self::reading_group_columns_as_dictionaries`]), and on the
    /// answer columns the scan returns as dictionaries ([`group_on_dictionaries`]).
    fn group_on_dictionaries(&self, plan: LogicalPlan) -> Result<Transformed<LogicalPlan>> {
        let LogicalPlan::Aggregate(aggregate) = plan else {
            return Ok(Transformed::no(plan));
        };
        if let Some(reading) = self.reading_group_columns_as_dictionaries(&aggregate)?
            && let Some(rewritten) = grouped_on_dictionaries(&reading)
        {
            return Ok(Transformed::yes(rewritten));
        }
        Ok(group_on_dictionaries(LogicalPlan::Aggregate(aggregate)))
    }

    /// `aggregate` reading each string column of a Cayenne scan that it groups on,
    /// and that every file the scan reads stores as a dictionary
    /// ([`JsonKeyColumnScan::stores_dictionary`]), as the scan's dictionary of
    /// that column ([`JsonKeyColumn::table_column_dictionary`]) cast back to the
    /// column's type: the input [`grouped_on_dictionaries`] then groups on the
    /// dictionary. `None` when no group key qualifies.
    ///
    /// The scan is directly under the aggregate, or under a projection directly
    /// under it, through any filters. A group key qualifies when it is a table
    /// column of the scan (through the projection, the projection's column for it
    /// is the scan's column itself) that nothing else reads: no aggregate
    /// function, other group expression, filter, filter pushed into the scan, or
    /// other projection expression. Such a column is then read only as the
    /// dictionary, never also as itself. The input must keep its exact output
    /// (names, qualifiers, types, nullability, metadata), or the aggregate is
    /// left alone, as it is when the new plan cannot be built. A table that
    /// maintains aggregates says its columns are not stored as dictionaries
    /// (`CayenneTableProvider`'s `stores_dictionary`), so its aggregates keep the
    /// scan its maintained aggregates are matched against.
    fn reading_group_columns_as_dictionaries(
        &self,
        aggregate: &Aggregate,
    ) -> Result<Option<Aggregate>> {
        if self.dictionary_answers == DictionaryAnswers::Never
            || aggregate
                .group_expr
                .iter()
                .any(|expr| matches!(expr, Expr::GroupingSet(_)))
        {
            return Ok(None);
        }
        let (projection, below) = match aggregate.input.as_ref() {
            LogicalPlan::Projection(projection) => (Some(projection), projection.input.as_ref()),
            input => (None, input),
        };
        let Some(scan) = scan_below(below) else {
            return Ok(None);
        };
        let Some(source) = scan.source.downcast_ref::<DefaultTableSource>() else {
            return Ok(None);
        };
        let (table, table_schema, mut keys) =
            match source.table_provider.downcast_ref::<JsonKeyScanTable>() {
                Some(rewritten) => (
                    Arc::clone(&rewritten.inner),
                    Arc::clone(&rewritten.table_schema),
                    rewritten.keys.to_vec(),
                ),
                None => (
                    Arc::clone(&source.table_provider),
                    source.table_provider.schema(),
                    Vec::new(),
                ),
            };
        let Some(served) =
            (self.resolver)(table.as_ref()).filter(|served| served.serves_json_keys())
        else {
            return Ok(None);
        };

        let of_scan = |column: &datafusion::common::Column| {
            column
                .relation
                .as_ref()
                .is_none_or(|relation| *relation == scan.table_name)
        };
        let mut filters = Vec::new();
        let mut node = below;
        while let LogicalPlan::Filter(filter) = node {
            filters.push(&filter.predicate);
            node = filter.input.as_ref();
        }
        let read_by_filters: HashSet<&str> = filters
            .iter()
            .copied()
            .chain(&scan.filters)
            .flat_map(Expr::column_refs)
            .map(|column| column.name.as_str())
            .collect();
        // By name, whatever the qualifier: a column of that name read elsewhere
        // keeps the group key off the dictionary.
        let read_by_functions: HashSet<&str> = aggregate
            .aggr_expr
            .iter()
            .flat_map(Expr::column_refs)
            .map(|column| column.name.as_str())
            .collect();
        let read_inside_groups: HashSet<&str> = aggregate
            .group_expr
            .iter()
            .filter(|group| !matches!(group, Expr::Column(_)))
            .flat_map(Expr::column_refs)
            .map(|column| column.name.as_str())
            .collect();

        // The scan column each qualifying group key reads, and its dictionary.
        let mut dictionaries: Vec<(String, JsonKeyColumn)> = Vec::new();
        for group in &aggregate.group_expr {
            let Expr::Column(grouped) = group else {
                continue;
            };
            if read_by_functions.contains(grouped.name.as_str())
                || read_inside_groups.contains(grouped.name.as_str())
            {
                continue;
            }
            let scan_column = match projection {
                Some(projection) => {
                    let Some(index) = projection.schema.maybe_index_of_column(grouped) else {
                        continue;
                    };
                    let Some(column) = bare_column(&projection.expr[index]) else {
                        continue;
                    };
                    // No other projection expression reads it.
                    if projection.expr.iter().enumerate().any(|(other, expr)| {
                        other != index
                            && expr
                                .column_refs()
                                .iter()
                                .any(|read| read.name == column.name)
                    }) {
                        continue;
                    }
                    column
                }
                None => grouped,
            };
            if !of_scan(scan_column)
                || read_by_filters.contains(scan_column.name.as_str())
                || dictionaries
                    .iter()
                    .any(|(name, _)| *name == scan_column.name)
            {
                continue;
            }
            let Ok(index) = table_schema.index_of(&scan_column.name) else {
                continue;
            };
            let Some(key) =
                JsonKeyColumn::table_column_dictionary(index, table_schema.field(index))
            else {
                continue;
            };
            let stored = match self.dictionary_answers {
                DictionaryAnswers::Stored => served.stores_dictionary(&key),
                DictionaryAnswers::Always => true,
                DictionaryAnswers::Never => false,
            };
            if stored && table_schema.field_with_name(key.name()).is_err() {
                dictionaries.push((scan_column.name.clone(), key));
            }
        }
        if dictionaries.is_empty() {
            return Ok(None);
        }
        for (_, key) in &dictionaries {
            position_or_push(&mut keys, key.clone());
        }

        // Each read of a qualifying column, as its dictionary cast back to its type.
        let as_dictionary = |column: &datafusion::common::Column| -> Option<Expr> {
            if !of_scan(column) {
                return None;
            }
            let (_, key) = dictionaries.iter().find(|(name, _)| *name == column.name)?;
            Some(Expr::Cast(Cast::new(
                Box::new(Expr::Column(datafusion::common::Column::new(
                    Some(scan.table_name.clone()),
                    key.name(),
                ))),
                key.value_type().clone(),
            )))
        };
        let exprs: Vec<Expr> = match projection {
            Some(projection) => {
                let names = NamePreserver::new_for_projection();
                projection
                    .expr
                    .iter()
                    .map(|expr| {
                        let saved = names.save(expr);
                        let rewritten = expr.clone().transform_up(|expr| {
                            Ok(match &expr {
                                Expr::Column(column) => as_dictionary(column)
                                    .map_or(Transformed::no(expr), Transformed::yes),
                                _ => Transformed::no(expr),
                            })
                        })?;
                        Ok(saved.restore(rewritten.data))
                    })
                    .collect::<Result<_>>()?
            }
            None => aggregate
                .input
                .schema()
                .iter()
                .map(|(qualifier, field)| {
                    let column = datafusion::common::Column::from((qualifier, field.as_ref()));
                    match as_dictionary(&column) {
                        Some(cast) => cast.alias_qualified(qualifier.cloned(), field.name()),
                        None => Expr::Column(column),
                    }
                })
                .collect(),
        };

        // The scan reads what the new expressions, the filters and the scan's own
        // filters read: the dictionaries, not the columns they replace.
        let read: HashSet<&str> = exprs
            .iter()
            .chain(filters.iter().copied())
            .chain(&scan.filters)
            .flat_map(Expr::column_refs)
            .map(|column| column.name.as_str())
            .collect();
        let table_columns = table_schema.fields().len();
        let scanned: Vec<usize> = match &scan.projection {
            Some(projection) => projection.clone(),
            None => (0..scan.source.schema().fields().len()).collect(),
        };
        let mut new_projection: Vec<usize> = scanned
            .iter()
            .copied()
            .filter(|&index| {
                index < table_columns && read.contains(table_schema.field(index).name().as_str())
            })
            .collect();
        new_projection.extend(
            keys.iter()
                .enumerate()
                .filter(|(_, key)| read.contains(key.name()))
                .map(|(position, _)| table_columns + position),
        );
        let scanned_names: HashSet<&str> = scan
            .projected_schema
            .fields()
            .iter()
            .map(|field| field.name().as_str())
            .collect();
        if read.iter().any(|name| {
            !scanned_names.contains(name) && !keys.iter().any(|key| key.name() == *name)
        }) {
            return Ok(None);
        }

        // `served` borrows `table`, which the rewritten scan takes over.
        drop(served);
        let rewritten_table: Arc<dyn TableProvider> = Arc::new(JsonKeyScanTable::new(
            table,
            table_schema,
            keys,
            Arc::clone(&self.resolver),
        ));
        // A plan this cannot build is left as it is rather than failing the query.
        let Ok(new_scan) = TableScanBuilder::new(
            scan.table_name.clone(),
            Arc::new(DefaultTableSource::new(rewritten_table)),
        )
        .with_projection(Some(new_projection))
        .with_filters(scan.filters.clone())
        .with_fetch(scan.fetch)
        .with_skip(scan.skip)
        .with_statistics_requests((*scan.statistics_requests).clone())
        .build() else {
            return Ok(None);
        };
        let Ok(below) = replace_scan(below, LogicalPlan::TableScan(new_scan)) else {
            return Ok(None);
        };
        let Ok(input) = Projection::try_new(exprs, Arc::new(below)) else {
            return Ok(None);
        };
        // The aggregate must read exactly what it read before.
        if !same_schema(aggregate.input.schema(), &input.schema) {
            return Ok(None);
        }
        Ok(Aggregate::try_new(
            Arc::new(LogicalPlan::Projection(input)),
            aggregate.group_expr.clone(),
            aggregate.aggr_expr.clone(),
        )
        .ok())
    }
}

/// The column `expr` is, through any aliases.
fn bare_column(expr: &Expr) -> Option<&datafusion::common::Column> {
    match expr {
        Expr::Column(column) => Some(column),
        Expr::Alias(alias) => bare_column(&alias.expr),
        _ => None,
    }
}

/// Where `item` is in `items`, appending it first when it is not there.
fn position_or_push<T: PartialEq>(items: &mut Vec<T>, item: T) -> usize {
    if let Some(position) = items.iter().position(|existing| *existing == item) {
        return position;
    }
    items.push(item);
    items.len() - 1
}

/// The scan under `plan`, through any filters.
fn scan_below(plan: &LogicalPlan) -> Option<&TableScan> {
    match plan {
        LogicalPlan::TableScan(scan) => Some(scan),
        LogicalPlan::Filter(filter) => scan_below(&filter.input),
        _ => None,
    }
}

/// `plan` with the scan under its filters replaced by `scan`.
fn replace_scan(plan: &LogicalPlan, scan: LogicalPlan) -> Result<LogicalPlan> {
    match plan {
        LogicalPlan::TableScan(_) => Ok(scan),
        LogicalPlan::Filter(filter) => Ok(LogicalPlan::Filter(Filter::try_new(
            filter.predicate.clone(),
            Arc::new(replace_scan(&filter.input, scan)?),
        )?)),
        _ => internal_err!("Expected a table scan under filters"),
    }
}

/// Whether two projections output the same columns: names, types, nullability and
/// metadata.
fn same_fields(before: &Projection, after: &Projection) -> bool {
    same_schema(&before.schema, &after.schema)
}

/// Whether two plans' schemas hold the same columns: qualifiers, names, types,
/// nullability and metadata.
fn same_schema(before: &DFSchema, after: &DFSchema) -> bool {
    before.fields().len() == after.fields().len()
        && before.iter().zip(after.iter()).all(
            |((before_qualifier, before_field), (after_qualifier, after_field))| {
                before_qualifier == after_qualifier && before_field == after_field
            },
        )
}

/// `expr` reading `scan_name`'s key column instead of its JSON column, registering
/// the key column in `keys`, when `expr` is a call the rule rewrites. With
/// `answer_columns`, a call with no path left whose answer a file can store reads
/// the scan's answer column for it instead: a dictionary of the function's type,
/// cast back to it, when `answer_columns` says the scan returns that column as
/// one.
fn key_column_call(
    expr: &Expr,
    scan_name: &TableReference,
    table_schema: &Schema,
    keys: &mut Vec<JsonKeyColumn>,
    answer_columns: Option<&dyn Fn(&JsonKeyColumn) -> bool>,
) -> Option<Expr> {
    let Expr::ScalarFunction(call) = expr else {
        return None;
    };
    if !is_rewritten_function(call.func.as_ref()) {
        return None;
    }
    let [Expr::Column(column), Expr::Literal(key, _), rest @ ..] = call.args.as_slice() else {
        return None;
    };
    if column
        .relation
        .as_ref()
        .is_some_and(|relation| relation != scan_name)
        || !rest.iter().all(is_path_literal)
    {
        return None;
    }
    let (ScalarValue::Utf8(Some(key))
    | ScalarValue::Utf8View(Some(key))
    | ScalarValue::LargeUtf8(Some(key))) = key
    else {
        return None;
    };
    let source = table_schema.index_of(&column.name).ok()?;
    if !is_json_text_type(table_schema.field(source).data_type()) {
        return None;
    }
    // The answer itself, when a file can store it: a column of the scan, typed as
    // the function's result, or as a dictionary of it cast back to the result.
    if let Some(dictionary) = answer_columns
        && rest.is_empty()
        && let Some(answer) = JsonAnswer::of(call.func.as_ref())
    {
        let answer_column = JsonKeyColumn::answer(source, &column.name, key, answer)?;
        // A column the scan already has keeps the type it was given, so one name
        // never has two types.
        let existing = keys
            .iter()
            .position(|existing| existing.name() == answer_column.name());
        let position = if let Some(position) = existing {
            position
        } else {
            let answer_column = match answer_column.as_dictionary() {
                Some(as_dictionary) if dictionary(&as_dictionary) => as_dictionary,
                _ => answer_column,
            };
            keys.push(answer_column);
            keys.len() - 1
        };
        let key = &keys[position];
        let read = Expr::Column(datafusion::common::Column::new(
            Some(scan_name.clone()),
            key.name(),
        ));
        if key.is_dictionary() {
            return Some(Expr::Cast(Cast::new(
                Box::new(read),
                key.value_type().clone(),
            )));
        }
        return Some(read);
    }
    // The function over the key column: its value function when no path is left.
    let function = if rest.is_empty() {
        value_function_for(call.func.as_ref())?
    } else {
        Arc::clone(&call.func)
    };
    let key_column = JsonKeyColumn::new(source, &column.name, key)?;
    let position = position_or_push(keys, key_column);
    let mut args = Vec::with_capacity(rest.len() + 1);
    args.push(Expr::Column(datafusion::common::Column::new(
        Some(scan_name.clone()),
        keys[position].name(),
    )));
    args.extend(rest.iter().cloned());
    Some(Expr::ScalarFunction(ScalarFunction::new_udf(
        function, args,
    )))
}

/// `plan` grouping on dictionary answer columns themselves where it groups on
/// their cast to the function's type, when `plan` is such an aggregate.
///
/// An answer column a scan returns as a dictionary is read as
/// `CAST(<column> AS <type>)` (see [`key_column_call`]), so a `GROUP BY` of the
/// function groups on that cast, which expands the dictionary into a value per
/// row and compares every value. The cast of a dictionary to its value type is
/// injective, so grouping on the dictionary itself (by value, as `DataFusion`
/// groups dictionaries) makes the same groups, and casting each group's value
/// above the aggregate gives the same rows in the same types. The aggregate's
/// output is restored exactly — names, qualifiers, types — or `plan` is left
/// alone.
///
/// The cast is the group expression itself, or a column of the projection
/// directly under the aggregate that is that cast. A grouping set, and a group
/// key an aggregate function also reads, are left as they are.
fn group_on_dictionaries(plan: LogicalPlan) -> Transformed<LogicalPlan> {
    let LogicalPlan::Aggregate(aggregate) = plan else {
        return Transformed::no(plan);
    };
    match grouped_on_dictionaries(&aggregate) {
        Some(rewritten) => Transformed::yes(rewritten),
        None => Transformed::no(LogicalPlan::Aggregate(aggregate)),
    }
}

/// [`group_on_dictionaries`]: the rewritten plan, or `None` to leave it.
fn grouped_on_dictionaries(aggregate: &Aggregate) -> Option<LogicalPlan> {
    if aggregate
        .group_expr
        .iter()
        .any(|expr| matches!(expr, Expr::GroupingSet(_)))
    {
        return None;
    }
    let dictionaries = dictionary_answer_columns(&aggregate.input);
    if dictionaries.is_empty() {
        return None;
    }
    // A group key an aggregate function also reads keeps its type for it.
    let read_by_functions: HashSet<datafusion::common::Column> = aggregate
        .aggr_expr
        .iter()
        .flat_map(Expr::column_refs)
        .cloned()
        .collect();
    // `expr` (over `schema`) when it casts one of those dictionaries to its own
    // value type, which is injective: the dictionary column itself.
    let dictionary_cast = |expr: &Expr, schema: &DFSchema| -> Option<Expr> {
        let Expr::Cast(Cast { expr, field }) = expr.clone().unalias() else {
            return None;
        };
        let Expr::Column(column) = expr.as_ref() else {
            return None;
        };
        let (_, source) = schema.qualified_field_from_column(column).ok()?;
        let DataType::Dictionary(_, values) = source.data_type() else {
            return None;
        };
        (field.metadata().is_empty()
            && values.as_ref() == field.data_type()
            && dictionaries
                .iter()
                .any(|key| key.name() == column.name && key.value_type() == field.data_type()))
        .then(|| Expr::Column(column.clone()))
    };
    // A projection column some group expression reads other than as itself keeps
    // its type for that expression.
    let read_inside_groups: HashSet<datafusion::common::Column> = aggregate
        .group_expr
        .iter()
        .filter(|group| !matches!(group, Expr::Column(_)))
        .flat_map(Expr::column_refs)
        .cloned()
        .collect();

    // The projection under the aggregate, with each grouped cast column read as the
    // dictionary itself.
    let mut input = Arc::clone(&aggregate.input);
    if let LogicalPlan::Projection(projection) = aggregate.input.as_ref() {
        let mut exprs = projection.expr.clone();
        let mut changed = false;
        for group in &aggregate.group_expr {
            let Expr::Column(grouped) = group else {
                continue;
            };
            if read_by_functions.contains(grouped) || read_inside_groups.contains(grouped) {
                continue;
            }
            let Some(index) = projection.schema.maybe_index_of_column(grouped) else {
                continue;
            };
            if let Some(dictionary) = dictionary_cast(&exprs[index], projection.input.schema()) {
                let (qualifier, field) = projection.schema.qualified_field(index);
                exprs[index] = dictionary.alias_qualified(qualifier.cloned(), field.name());
                changed = true;
            }
        }
        if changed {
            input = Arc::new(LogicalPlan::Projection(
                Projection::try_new(exprs, Arc::clone(&projection.input)).ok()?,
            ));
        }
    }
    // Group expressions that are the cast themselves group on the dictionary.
    let group_expr: Vec<Expr> = aggregate
        .group_expr
        .iter()
        .map(
            |group| match dictionary_cast(group, aggregate.input.schema()) {
                Some(dictionary)
                    if !matches!(group, Expr::Column(_))
                        && dictionary
                            .column_refs()
                            .iter()
                            .all(|column| !read_by_functions.contains(*column)) =>
                {
                    dictionary
                }
                _ => group.clone(),
            },
        )
        .collect();
    if Arc::ptr_eq(&input, &aggregate.input) && group_expr == aggregate.group_expr {
        return None;
    }
    let grouped = Aggregate::try_new(input, group_expr, aggregate.aggr_expr.clone()).ok()?;

    // Above it, each output in its original name and type: a group key that is now
    // a dictionary is cast back to the type it had.
    let restored: Vec<Expr> = aggregate
        .schema
        .iter()
        .zip(grouped.schema.iter())
        .map(|((qualifier, field), (new_qualifier, new_field))| {
            let column = Expr::Column(datafusion::common::Column::from((
                new_qualifier,
                new_field.as_ref(),
            )));
            let read = if new_field.data_type() == field.data_type() {
                column
            } else {
                Expr::Cast(Cast::new(Box::new(column), field.data_type().clone()))
            };
            // A cast is named after the column it reads: a qualified column's
            // cast names an unqualified output after both, so it takes the
            // output's own qualifier and name.
            let named = read
                .qualified_name()
                .eq(&(qualifier.cloned(), field.name().clone()));
            if named {
                read
            } else {
                read.alias_qualified(qualifier.cloned(), field.name())
            }
        })
        .collect();
    let restored = Projection::try_new(restored, Arc::new(LogicalPlan::Aggregate(grouped))).ok()?;
    let same = restored.schema.fields().len() == aggregate.schema.fields().len()
        && restored.schema.iter().zip(aggregate.schema.iter()).all(
            |((restored_qualifier, restored), (qualifier, field))| {
                restored_qualifier == qualifier && restored == field
            },
        );
    same.then_some(LogicalPlan::Projection(restored))
}

/// `plan` filtering a scan's dictionary answer columns directly, when it is a
/// filter over a projection that casts them to the function's type.
///
/// `DataFusion` keeps a filter above the projection its leaf-expression
/// extraction made, so the filter would compare a string cast from the
/// dictionary for every row. Below it, the predicate reads the cast itself, which
/// `DataFusion` then folds into a comparison with the dictionary's values. Only a
/// predicate reading plain columns and such casts moves, so it computes nothing
/// the projection computed for it.
fn filter_on_dictionaries(plan: LogicalPlan) -> Result<Transformed<LogicalPlan>> {
    let LogicalPlan::Filter(filter) = &plan else {
        return Ok(Transformed::no(plan));
    };
    let LogicalPlan::Projection(projection) = filter.input.as_ref() else {
        return Ok(Transformed::no(plan));
    };
    if scan_below(&projection.input).is_none() {
        return Ok(Transformed::no(plan));
    }
    let dictionaries = dictionary_answer_columns(&projection.input);
    let projected = |column: &datafusion::common::Column| {
        let index = projection.schema.maybe_index_of_column(column)?;
        Some(projection.expr[index].clone().unalias())
    };
    let casts_a_dictionary = |expr: &Expr| {
        let Expr::Cast(Cast { expr, field }) = expr else {
            return false;
        };
        let Expr::Column(column) = expr.as_ref() else {
            return false;
        };
        dictionaries
            .iter()
            .any(|key| key.name() == column.name && key.value_type() == field.data_type())
    };
    let mut reads_a_dictionary = false;
    for column in filter.predicate.column_refs() {
        match projected(column) {
            Some(Expr::Column(_)) => {}
            Some(expr) if casts_a_dictionary(&expr) => reads_a_dictionary = true,
            _ => return Ok(Transformed::no(plan)),
        }
    }
    if !reads_a_dictionary || filter.predicate.is_volatile() {
        return Ok(Transformed::no(plan));
    }
    let predicate = filter
        .predicate
        .clone()
        .transform_up(|expr| {
            Ok(match &expr {
                Expr::Column(column) => {
                    projected(column).map_or(Transformed::no(expr), Transformed::yes)
                }
                _ => Transformed::no(expr),
            })
        })?
        .data;
    let filtered = Filter::try_new(predicate, Arc::clone(&projection.input))?;
    let moved = Projection::try_new(
        projection.expr.clone(),
        Arc::new(LogicalPlan::Filter(filtered)),
    )?;
    if !same_fields(projection, &moved) {
        return Ok(Transformed::no(plan));
    }
    Ok(Transformed::yes(LogicalPlan::Projection(moved)))
}

/// The answer columns `plan` reads as dictionaries: those of the rewritten scan
/// under it, through projections and filters.
fn dictionary_answer_columns(plan: &LogicalPlan) -> Vec<JsonKeyColumn> {
    match plan {
        LogicalPlan::Projection(projection) => dictionary_answer_columns(&projection.input),
        LogicalPlan::Filter(filter) => dictionary_answer_columns(&filter.input),
        LogicalPlan::TableScan(scan) => scan
            .source
            .downcast_ref::<DefaultTableSource>()
            .and_then(|source| source.table_provider.downcast_ref::<JsonKeyScanTable>())
            .map_or_default(|table| {
                table
                    .keys
                    .iter()
                    .filter(|key| key.is_dictionary())
                    .cloned()
                    .collect()
            }),
        _ => Vec::new(),
    }
}

/// A path element the rewrite carries over unchanged: a non-NULL string or integer
/// literal, the forms the extraction was proven exact for.
fn is_path_literal(expr: &Expr) -> bool {
    let Expr::Literal(value, _) = expr else {
        return false;
    };
    !value.is_null() && (is_json_text_type(&value.data_type()) || value.data_type().is_integer())
}

/// A Cayenne table scanned with [`JsonKeyColumn`]s after its own columns: the
/// table the rewritten plan reads. Projection indices below the table's column
/// count select table columns; the rest select key columns.
pub struct JsonKeyScanTable {
    inner: Arc<dyn TableProvider>,
    /// The table's schema when the rewrite planned this scan. Columns a table
    /// gains later come after these, so these indices stay the table's.
    table_schema: SchemaRef,
    keys: Arc<[JsonKeyColumn]>,
    schema: SchemaRef,
    resolver: JsonKeyScanResolver,
}

impl fmt::Debug for JsonKeyScanTable {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("JsonKeyScanTable")
            .field("keys", &self.keys)
            .finish_non_exhaustive()
    }
}

/// Where an output column of a [`JsonKeyScanTable`] scan comes from in the plan it
/// is built on, whose columns are the table columns then the key columns.
enum ScanColumn {
    Table(usize),
    Key(usize),
}

impl JsonKeyScanTable {
    fn new(
        inner: Arc<dyn TableProvider>,
        table_schema: SchemaRef,
        keys: Vec<JsonKeyColumn>,
        resolver: JsonKeyScanResolver,
    ) -> Self {
        let mut fields: Vec<_> = table_schema.fields().iter().cloned().collect();
        fields.extend(keys.iter().map(JsonKeyColumn::field));
        let schema = Arc::new(Schema::new_with_metadata(
            fields,
            table_schema.metadata().clone(),
        ));
        Self {
            inner,
            table_schema,
            keys: keys.into(),
            schema,
            resolver,
        }
    }

    /// The table this scan reads.
    #[must_use]
    pub fn inner(&self) -> &Arc<dyn TableProvider> {
        &self.inner
    }

    /// The key columns this table adds to its table's columns.
    #[must_use]
    pub fn keys(&self) -> &[JsonKeyColumn] {
        &self.keys
    }

    /// The table columns `projection` selects, then `keys`: served by the table when
    /// it can, computed from its JSON columns otherwise.
    async fn scan_keys(
        &self,
        state: &dyn Session,
        projection: &[usize],
        keys: &[JsonKeyColumn],
        args: &ScanArgs<'_>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let filters = args.filters().unwrap_or(&[]);
        if let Some(table) = (self.resolver)(self.inner.as_ref())
            && table.serves_json_keys()
            && let Some(plan) = table
                .scan_with_json_keys(state, projection, keys, filters, args.limit())
                .await?
        {
            let expected = schema_with_json_keys(&self.table_schema, Some(projection), keys)?;
            let actual = plan.schema();
            let matches = actual.fields().len() == expected.fields().len()
                && actual
                    .fields()
                    .iter()
                    .zip(expected.fields())
                    .skip(projection.len())
                    .all(|(actual, expected)| {
                        actual.name() == expected.name()
                            && actual.data_type() == expected.data_type()
                    });
            if !matches {
                return internal_err!(
                    "A scan of table columns {projection:?} with JSON key columns {:?} returned columns {:?}",
                    keys.iter().map(JsonKeyColumn::name).collect::<Vec<_>>(),
                    actual
                        .fields()
                        .iter()
                        .map(|field| field.name())
                        .collect::<Vec<_>>()
                );
            }
            return Ok(plan);
        }
        self.computed_scan(state, projection, keys, args).await
    }

    /// The table columns `projection` selects and the JSON columns of `keys`, with
    /// the key columns computed from them above the scan.
    async fn computed_scan(
        &self,
        state: &dyn Session,
        projection: &[usize],
        keys: &[JsonKeyColumn],
        args: &ScanArgs<'_>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let mut scanned = projection.to_vec();
        let mut sources = Vec::with_capacity(keys.len());
        for key in keys {
            if !key.matches(&self.table_schema) {
                return internal_err!(
                    "JSON key column '{}' does not match the table's schema",
                    key.name()
                );
            }
            let position = position_or_push(&mut scanned, key.source());
            sources.push(position);
        }
        let scan_args = ScanArgs::default()
            .with_projection(Some(&scanned))
            .with_filters(args.filters())
            .with_limit(args.limit())
            .with_statistics_requests(args.statistics_requests());
        let plan = self
            .inner
            .scan_with_args(state, scan_args)
            .await?
            .into_inner();
        let input = plan.schema();
        if input.fields().len() != scanned.len() {
            return internal_err!(
                "A scan of {} columns returned {}",
                scanned.len(),
                input.fields().len()
            );
        }
        let config = Arc::new(state.config_options().clone());
        let mut exprs: Vec<(Arc<dyn PhysicalExpr>, String)> =
            Vec::with_capacity(projection.len() + keys.len());
        for (index, field) in input.fields().iter().enumerate().take(projection.len()) {
            exprs.push((
                Arc::new(Column::new(field.name(), index)),
                field.name().clone(),
            ));
        }
        for (key, &position) in keys.iter().zip(&sources) {
            let json: Arc<dyn PhysicalExpr> =
                Arc::new(Column::new(input.field(position).name(), position));
            exprs.push((
                key.computed_from(json, &input, &config)?,
                key.name().to_string(),
            ));
        }
        Ok(Arc::new(ProjectionExec::try_new(exprs, plan)?))
    }
}

#[async_trait]
impl TableProvider for JsonKeyScanTable {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }

    fn constraints(&self) -> Option<&Constraints> {
        // Key columns follow the table's, so its constraints' indices still hold.
        self.inner.constraints()
    }

    fn table_type(&self) -> TableType {
        self.inner.table_type()
    }

    async fn scan(
        &self,
        state: &dyn Session,
        projection: Option<&[usize]>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let args = ScanArgs::default()
            .with_projection(projection)
            .with_filters(Some(filters))
            .with_limit(limit);
        Ok(self.scan_with_args(state, args).await?.into_inner())
    }

    async fn scan_with_args<'a>(
        &self,
        state: &dyn Session,
        args: ScanArgs<'a>,
    ) -> Result<ScanResult> {
        let all: Vec<usize>;
        let projection = if let Some(projection) = args.projection() {
            projection
        } else {
            all = (0..self.schema.fields().len()).collect();
            &all
        };
        let table_columns = self.table_schema.fields().len();
        let mut table_projection = Vec::with_capacity(projection.len());
        let mut keys: Vec<JsonKeyColumn> = Vec::new();
        let mut columns = Vec::with_capacity(projection.len());
        for &index in projection {
            if index < table_columns {
                columns.push(ScanColumn::Table(table_projection.len()));
                table_projection.push(index);
                continue;
            }
            let key = self.keys.get(index - table_columns).ok_or_else(|| {
                internal_datafusion_err!(
                    "Projection index {index} is out of bounds for a scan of {} columns",
                    self.schema.fields().len()
                )
            })?;
            columns.push(ScanColumn::Key(position_or_push(&mut keys, key.clone())));
        }

        let plan = if keys.is_empty() {
            let table_args = ScanArgs::default()
                .with_projection(Some(&table_projection))
                .with_filters(args.filters())
                .with_limit(args.limit())
                .with_statistics_requests(args.statistics_requests());
            self.inner
                .scan_with_args(state, table_args)
                .await?
                .into_inner()
        } else {
            self.scan_keys(state, &table_projection, &keys, &args)
                .await?
        };

        // The plan holds the table columns, then the key columns; put them in the
        // order the projection asked for.
        let order: Vec<usize> = columns
            .iter()
            .map(|column| match column {
                ScanColumn::Table(position) => *position,
                ScanColumn::Key(position) => table_projection.len() + position,
            })
            .collect();
        if order.iter().copied().eq(0..plan.schema().fields().len()) {
            return Ok(ScanResult::new(plan));
        }
        let input = plan.schema();
        let exprs: Vec<(Arc<dyn PhysicalExpr>, String)> = order
            .iter()
            .map(|&position| {
                let name = input.field(position).name().clone();
                (
                    Arc::new(Column::new(&name, position)) as Arc<dyn PhysicalExpr>,
                    name,
                )
            })
            .collect();
        Ok(ScanResult::new(Arc::new(ProjectionExec::try_new(
            exprs, plan,
        )?)))
    }

    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> Result<Vec<TableProviderFilterPushDown>> {
        // A filter on a key column stays above the scan; the table's own filters
        // are the table's to decide.
        let reads_key = |filter: &Expr| {
            filter
                .column_refs()
                .iter()
                .any(|column| self.keys.iter().any(|key| key.name() == column.name))
        };
        let (table_filters, positions): (Vec<&Expr>, Vec<usize>) = filters
            .iter()
            .enumerate()
            .filter(|(_, filter)| !reads_key(filter))
            .map(|(position, filter)| (*filter, position))
            .unzip();
        let mut support = vec![TableProviderFilterPushDown::Unsupported; filters.len()];
        if !table_filters.is_empty() {
            let answers = self.inner.supports_filters_pushdown(&table_filters)?;
            if answers.len() != table_filters.len() {
                return internal_err!(
                    "Table answered filter pushdown for {} of {} filters",
                    answers.len(),
                    table_filters.len()
                );
            }
            for (position, answer) in positions.into_iter().zip(answers) {
                support[position] = answer;
            }
        }
        Ok(support)
    }

    fn statistics(&self) -> Option<Statistics> {
        let mut statistics = self.inner.statistics()?;
        let table_columns = self.table_schema.fields().len();
        statistics
            .column_statistics
            .resize(table_columns, ColumnStatistics::new_unknown());
        // A table column returned as a dictionary holds the column's values, so
        // it has the column's statistics; a JSON key's values have none.
        let keys: Vec<ColumnStatistics> = self
            .keys
            .iter()
            .map(|key| {
                statistics
                    .column_statistics
                    .get(key.source())
                    .filter(|_| key.is_table_column())
                    .map_or_else(ColumnStatistics::new_unknown, |column| {
                        super::dictionary_column_statistics(
                            column,
                            &statistics.num_rows,
                            key.field().data_type(),
                        )
                    })
            })
            .collect();
        statistics.column_statistics.extend(keys);
        Some(statistics)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_literal_strings_and_integers_are_carried_as_path() {
        assert!(is_path_literal(&Expr::Literal(
            ScalarValue::Utf8(Some("a".into())),
            None
        )));
        assert!(is_path_literal(&Expr::Literal(
            ScalarValue::Int64(Some(0)),
            None
        )));
        assert!(!is_path_literal(&Expr::Literal(
            ScalarValue::Utf8(None),
            None
        )));
        assert!(!is_path_literal(&Expr::Literal(
            ScalarValue::Float64(Some(0.0)),
            None
        )));
        assert!(!is_path_literal(&Expr::Column(
            datafusion::common::Column::from_name("a")
        )));
    }

    #[test]
    fn key_column_names_never_collide() {
        // Without the length prefix, ("a:b", "c") and ("a", "b:c") would share a name.
        assert_ne!(
            super::super::hidden_column_name("a:b", "c"),
            super::super::hidden_column_name("a", "b:c")
        );
        assert_eq!(
            super::super::hidden_column_name("attributes", "url.path"),
            "__cayenne_json_key:v1:10:attributes:url.path"
        );
        // An answer column names its function and both rules' versions, and never
        // takes a key column's name, whatever the column and key.
        assert_eq!(
            super::super::hidden_answer_column_name("attributes", "url.path", JsonAnswer::Str),
            "__cayenne_json_key:v1:json_get_str.v1:10:attributes:url.path"
        );
        let mut names = HashSet::new();
        for (column, key) in [
            ("a", "b"),
            ("a:b", "c"),
            ("a", "b:c"),
            ("10", "x"),
            ("a", "1x"),
        ] {
            assert!(names.insert(super::super::hidden_column_name(column, key)));
            for answer in JsonAnswer::ALL {
                assert!(
                    names.insert(super::super::hidden_answer_column_name(column, key, answer)),
                    "{column} {key} {answer:?}"
                );
            }
        }
    }
}
