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

//! UDTF argument types and expression builders for vector search and text search.
//!
//! These types are extracted from the runtime so that crates outside of
//! `runtime` can construct UDTF call expressions without depending on
//! `DataFusion` or `embeddings` internals.

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use chunking::Chunker;
use itertools::Itertools;
use spicepod::component::embeddings::EmbeddingAggregation;

use datafusion::common::Column;
use datafusion::common::TableReference;
use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion::error::{DataFusionError, Result as DataFusionResult};
use datafusion::logical_expr::expr::{FieldMetadata, ScalarFunction};
use datafusion::prelude::Expr;
use datafusion::scalar::ScalarValue;

// ---------------------------------------------------------------------------
// Shared utility
// ---------------------------------------------------------------------------

/// Convert a [`Column`] expression (as produced by `DataFusion` SQL parsing of
/// a dotted table name) back into a [`TableReference`].
#[must_use]
pub fn table_ref_from_column_expr(c: &Column) -> TableReference {
    let table: Arc<str> = c.name.clone().into();
    let schema: Option<&str> = c.relation.as_ref().map(TableReference::table);
    let catalog: Option<&str> = c.relation.as_ref().and_then(TableReference::schema);
    match (catalog, schema) {
        // Catalog without schema is impossible.
        (None | Some(_), None) => TableReference::Bare { table },
        (None, Some(s)) => TableReference::Partial {
            schema: s.into(),
            table,
        },
        (Some(c), Some(s)) => TableReference::Full {
            catalog: c.into(),
            schema: s.into(),
            table,
        },
    }
}

/// The name `arg` is written under, when it is written `name => value`.
fn argument_name(arg: &Expr) -> Option<&str> {
    const PARAMETER_NAME: &str = "spice.parameter_name";
    let metadata = match arg {
        Expr::Literal(_, Some(metadata)) => metadata,
        Expr::Alias(alias) => alias.metadata.as_ref()?,
        _ => return None,
    };
    metadata.inner().get(PARAMETER_NAME).map(String::as_str)
}

/// Whether `arg` is written `name => value`. A table function takes its named
/// arguments apart from its positional ones, wherever the call wrote them.
#[must_use]
pub fn is_named_argument(arg: &Expr) -> bool {
    argument_name(arg).is_some()
}

/// The table a `text_search` or `vector_search` call with `args` searches: its first
/// positional argument, which both functions take as a table reference. `None` when the
/// call names no table there, which neither function plans.
#[must_use]
pub fn searched_table_argument(args: &[Expr]) -> Option<TableReference> {
    match args.iter().find(|arg| !is_named_argument(arg))? {
        Expr::Column(table) => Some(table_ref_from_column_expr(table)),
        _ => None,
    }
}

/// The tables a call of the table function `function` with `args` reads, when the call
/// names every one of them and its rows depend on nothing else: a `text_search` or
/// `vector_search` call names the table it searches, and an `rrf` or `rerank` call holds
/// such calls as arguments.
///
/// `None` when that cannot be shown, and the call may read what it does not name: for
/// any other function; for a search whose table argument is not a table name; for an
/// `rrf` or `rerank` that holds no search; for an `rrf` with a `time_column`, whose
/// scores decay with the time of the call; and for a call with an argument that is
/// neither a value computed from the input row nor one of these calls (a subquery, or a
/// call of any other function, which may be a table function).
#[must_use]
pub fn tables_named_by_call(function: &str, args: &[Expr]) -> Option<Vec<TableReference>> {
    let mut tables = Vec::new();
    call_names_its_tables(function, args, &mut tables).then_some(tables)
}

fn call_names_its_tables(function: &str, args: &[Expr], tables: &mut Vec<TableReference>) -> bool {
    let searches = is_search_function(function);
    if searches {
        let Some(table) = searched_table_argument(args) else {
            return false;
        };
        tables.push(table);
    } else if function == crate::rrf::RRF_UDF_NAME {
        if args
            .iter()
            .any(|arg| argument_name(arg) == Some("time_column"))
        {
            return false;
        }
    } else if function != crate::rerank::RERANK_UDTF_NAME {
        return false;
    }
    let named_before = tables.len();
    args.iter()
        .all(|arg| argument_names_its_tables(arg, tables))
        && (searches || tables.len() > named_before)
}

/// Whether `arg` reads no table, or only the tables of the calls it holds, which it
/// adds to `tables`.
fn argument_names_its_tables(arg: &Expr, tables: &mut Vec<TableReference>) -> bool {
    let mut proved = true;
    // The closure is infallible, so the returned Result cannot be an error.
    let _ = arg.apply(|expr| {
        let (walk, holds) = match expr {
            // Values of the input row, and a table's name as a search takes it.
            Expr::Literal(..)
            | Expr::Column(_)
            | Expr::OuterReferenceColumn(..)
            | Expr::Alias(_)
            | Expr::Cast(_)
            | Expr::TryCast(_)
            | Expr::Negative(_)
            | Expr::BinaryExpr(_) => (TreeNodeRecursion::Continue, true),
            // A list of queries or of values.
            Expr::ScalarFunction(call) if call.func.name() == "make_array" => {
                (TreeNodeRecursion::Continue, true)
            }
            // A search, or an `rrf` or `rerank` of searches, checked with its own arguments.
            Expr::ScalarFunction(call) => (
                TreeNodeRecursion::Jump,
                call_names_its_tables(call.func.name(), &call.args, tables),
            ),
            _ => (TreeNodeRecursion::Stop, false),
        };
        proved &= holds;
        Ok(if holds { walk } else { TreeNodeRecursion::Stop })
    });
    proved
}

/// Whether `name` is `text_search` or `vector_search`, the table functions that search
/// the table of their first argument.
#[must_use]
pub fn is_search_function(name: &str) -> bool {
    name == TEXT_SEARCH_UDTF_NAME || name == VECTOR_SEARCH_UDTF_NAME
}

/// Convert a [`TableReference`] into the [`Column`] encoding used by UDTFs
/// that accept a table name as an expression argument.
#[must_use]
pub fn to_column_expr(tbl: &TableReference) -> Column {
    match tbl {
        TableReference::Bare { table } => Column::new_unqualified(table.to_string()),
        TableReference::Partial { schema, table } => Column::new(
            Some(TableReference::Bare {
                table: Arc::clone(schema),
            }),
            table.to_string(),
        ),
        TableReference::Full {
            catalog,
            schema,
            table,
        } => Column::new(
            Some(TableReference::Partial {
                schema: Arc::clone(catalog),
                table: Arc::clone(schema),
            }),
            table.to_string(),
        ),
    }
}

// ---------------------------------------------------------------------------
// Vector search
// ---------------------------------------------------------------------------

pub static VECTOR_SEARCH_UDTF_NAME: &str = "vector_search";

#[derive(Debug, PartialEq, Clone, Copy)]
pub enum DistanceMetric {
    /// Cosine similarity (default).
    Cosine,
    /// Negated Euclidean distance.
    L2,
    /// Dot product.
    Dot,
}

impl DistanceMetric {
    /// Parse a user-provided distance metric name.
    ///
    /// # Errors
    ///
    /// Returns an error when `s` is not one of the supported values for
    /// `vector_search`: `cosine`, `l2`, or `dot` (including aliases).
    pub fn parse(s: &str) -> DataFusionResult<Self> {
        match s.to_ascii_lowercase().as_str() {
            "cosine" | "cos" => Ok(Self::Cosine),
            "l2" | "euclidean" | "euclid" => Ok(Self::L2),
            "dot" | "inner" | "ip" => Ok(Self::Dot),
            other => Err(DataFusionError::Plan(format!(
                "Unsupported distance_metric '{other}' for {VECTOR_SEARCH_UDTF_NAME}. Supported: 'cosine', 'l2', 'dot'."
            ))),
        }
    }

    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Cosine => "cosine",
            Self::L2 => "l2",
            Self::Dot => "dot",
        }
    }
}

#[derive(Debug, PartialEq, Clone)]
pub struct VectorSearchTableFuncArgs {
    pub tbl: TableReference,
    pub query: String,
    pub queries: Vec<String>,
    pub column: Option<String>,
    pub limit: Option<usize>,
    pub include_score: Option<bool>,
    pub distance_metric: Option<DistanceMetric>,
}

impl VectorSearchTableFuncArgs {
    /// Build the expression list for a `vector_search(...)` UDTF invocation.
    ///
    /// # Errors
    ///
    /// Returns an error when `limit` cannot be represented as `u64`.
    pub fn to_expr(&self) -> DataFusionResult<Vec<Expr>> {
        let query_expr = if self.queries.len() > 1 {
            let make_array = datafusion::functions_nested::make_array::make_array_udf();
            Expr::ScalarFunction(ScalarFunction::new_udf(
                make_array,
                self.queries
                    .iter()
                    .map(|q| Expr::Literal(ScalarValue::Utf8(Some(q.clone())), None))
                    .collect(),
            ))
        } else {
            let q = self
                .queries
                .first()
                .cloned()
                .unwrap_or_else(|| self.query.clone());
            Expr::Literal(ScalarValue::Utf8(Some(q)), None)
        };
        let mut expr = vec![Expr::Column(to_column_expr(&self.tbl)), query_expr];

        if let Some(col) = self.column.as_ref() {
            expr.push(Expr::Column(Column::new_unqualified(col)));
        }
        if let Some(limit) = self.limit {
            let limit_u64 = u64::try_from(limit).map_err(|_| {
                DataFusionError::Plan(format!(
                    "vector_search: limit value {limit} is out of range for u64."
                ))
            })?;
            expr.push(Expr::Literal(ScalarValue::UInt64(Some(limit_u64)), None));
        }
        if let Some(include_score) = self.include_score {
            expr.push(Expr::Literal(
                ScalarValue::Boolean(Some(include_score)),
                None,
            ));
        }
        if let Some(metric) = self.distance_metric {
            let meta = FieldMetadata::new(BTreeMap::from([(
                "spice.parameter_name".to_string(),
                "distance_metric".to_string(),
            )]));
            expr.push(Expr::Literal(
                ScalarValue::Utf8(Some(metric.as_str().to_string())),
                Some(meta),
            ));
        }
        Ok(expr)
    }

    /// Check [`Self::column`] is valid, attempt to pick a default, and retrieve the associated [`EmbeddingColumnConfig`].
    ///
    /// # Errors
    ///
    /// Returns an error when:
    /// - A requested column is not indexed for vector search.
    /// - No column is provided and there are multiple indexed columns.
    /// - The table has no indexed embedding columns.
    pub fn get_column_and_config<S: std::hash::BuildHasher>(
        &self,
        embedded_columns: &HashMap<String, EmbeddingColumnConfig, S>,
    ) -> DataFusionResult<(String, EmbeddingColumnConfig)> {
        let cfg = self
            .column
            .as_ref()
            .and_then(|c| embedded_columns.get(c))
            .cloned();
        match (self.column.as_deref(), cfg) {
            (Some(col), Some(cfg)) => Ok((col.to_string(), cfg)),
            (Some(col), None) => {
                let mut available: Vec<String> = embedded_columns.keys().cloned().collect();
                available.sort();
                let suggestion = closest_column(col, &available)
                    .map_or_default(|s| format!(" Did you mean '{s}'?"));
                Err(DataFusionError::Plan(format!(
                    "User function 'vector_search' is called on table '{}' that does not have an embedding index on '{col}' column. Indexed column(s): {}.{suggestion}",
                    self.tbl,
                    available.iter().join(", ")
                )))
            }
            (None, _) => {
                if embedded_columns.len() > 1 {
                    let mut available: Vec<String> = embedded_columns.keys().cloned().collect();
                    available.sort();
                    return Err(DataFusionError::Plan(format!(
                        "User function 'vector_search' is called on table '{}' that has {} vector search columns ({}). Must call 'vector_search' with column parameter, e.g. `vector_search(\"my table\", 'my query', my_embedded_col)`.",
                        self.tbl,
                        embedded_columns.len(),
                        available.iter().join(", ")
                    )));
                }
                if let Some((col, cfg)) = embedded_columns.iter().next() {
                    Ok((col.clone(), cfg.clone()))
                } else {
                    Err(DataFusionError::Plan(format!(
                        "User function 'vector_search' is called on table '{}' that has no associated embedding index.",
                        self.tbl,
                    )))
                }
            }
        }
    }
}

// ---------------------------------------------------------------------------
// Embedding column config
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq)]
pub enum EmbeddingInputMode {
    Scalar,
    ListMulti {
        aggregation: EmbeddingAggregation,
        max_elements_per_row: usize,
    },
}

impl EmbeddingInputMode {
    #[must_use]
    pub fn is_list_multi(&self) -> bool {
        matches!(self, Self::ListMulti { .. })
    }
}

#[derive(Clone)]
pub struct EmbeddingColumnConfig {
    pub model_name: String,
    pub vector_size: i32,
    pub in_base_table: bool,
    pub chunker: Option<Arc<dyn Chunker>>,
    pub input_mode: EmbeddingInputMode,
}

impl std::fmt::Debug for EmbeddingColumnConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("EmbeddingColumnConfig")
            .field("model_name", &self.model_name)
            .field("vector_size", &self.vector_size)
            .field("in_base_table", &self.in_base_table)
            .field("input_mode", &self.input_mode)
            .finish_non_exhaustive()
    }
}

/// Find the closest column name via Levenshtein distance.
#[must_use]
pub fn closest_column(target: &str, candidates: &[String]) -> Option<String> {
    let target_lower = target.to_lowercase();
    let (best, distance) = candidates
        .iter()
        .map(|c| {
            (
                c,
                util::levenshtein::distance(&target_lower, &c.to_lowercase()),
            )
        })
        .min_by_key(|(_, d)| *d)?;
    let threshold = target.len().div_ceil(2).max(2);
    if distance <= threshold {
        Some(best.clone())
    } else {
        None
    }
}

/// Parse a scalar value as a u64 limit parameter.
///
/// # Errors
///
/// Returns an error if `scalar` is not a non-negative integer value (or a
/// string that parses to one).
pub fn parse_limit_scalar(scalar: &ScalarValue) -> DataFusionResult<u64> {
    crate::request::check_sql_search_limit(parse_non_negative_limit(scalar)?)
}

fn parse_non_negative_limit(scalar: &ScalarValue) -> DataFusionResult<u64> {
    match scalar {
        ScalarValue::Int64(Some(limit)) => u64::try_from(*limit).map_err(|_| {
            DataFusionError::Plan(format!(
                "Limit argument must be a non-negative integer, but got {limit}."
            ))
        }),
        ScalarValue::UInt64(Some(limit)) => Ok(*limit),
        ScalarValue::Utf8(Some(limit_str)) => limit_str.parse::<u64>().map_err(|_| {
            DataFusionError::Plan(format!(
                "Limit argument must be a non-negative integer, but got '{limit_str}'."
            ))
        }),
        _ => Err(DataFusionError::Plan(format!(
            "Limit argument must be a non-negative integer, but got {scalar}."
        ))),
    }
}

// ---------------------------------------------------------------------------
// Text search
// ---------------------------------------------------------------------------

pub static TEXT_SEARCH_UDTF_NAME: &str = "text_search";

#[derive(Debug, PartialEq, Clone)]
pub struct TextSearchTableFuncArgs {
    pub tbl: TableReference,
    pub query: String,
    pub column: Option<String>,
    pub limit: Option<usize>,
    pub include_score: Option<bool>,
}

impl TextSearchTableFuncArgs {
    /// Build the expression list for a `text_search(...)` UDTF invocation.
    #[must_use]
    pub fn to_expr(&self) -> Vec<Expr> {
        let mut expr = vec![
            Expr::Column(to_column_expr(&self.tbl)),
            Expr::Literal(ScalarValue::Utf8(Some(self.query.clone())), None),
        ];

        if let Some(col) = self.column.as_ref() {
            expr.push(Expr::Column(Column::new_unqualified(col)));
        }

        if let Some(limit) = self.limit {
            expr.push(Expr::Literal(
                ScalarValue::UInt64(Some(u64::try_from(limit).unwrap_or(u64::MAX))),
                None,
            ));
        }

        if let Some(include_score) = self.include_score {
            expr.push(Expr::Literal(
                ScalarValue::Boolean(Some(include_score)),
                None,
            ));
        }

        expr
    }

    /// Find column to perform full text search upon.
    ///
    /// # Errors
    ///
    /// Returns an error when:
    /// - A requested column is not indexed for text search.
    /// - No column is provided and multiple indexed columns exist.
    /// - The table has no indexed text-search columns.
    pub fn column(&self, search_fields: &[String]) -> DataFusionResult<String> {
        if let Some(col) = &self.column {
            if !search_fields.contains(col) {
                return Err(DataFusionError::Plan(format!(
                    "User function 'text_search' is called on table '{}' that does not have a full text search index on '{col}' column. Index is on column(s): {}.{}",
                    self.tbl,
                    search_fields.join(", "),
                    closest_column(col, search_fields)
                        .map_or_default(|s| format!(" Did you mean '{s}'?"))
                )));
            }
            Ok(col.clone())
        } else {
            let mut fields = search_fields.iter();
            match (fields.next(), fields.next()) {
                (Some(field), None) => Ok(field.clone()),
                (Some(_), Some(_)) => Err(DataFusionError::Plan(format!(
                    "User function 'text_search' is called on table '{}' that has {} full text search columns ({}). Must call 'text_search' with column parameter, e.g. `text_search(\"my table\", 'my query', my_search_col)`",
                    self.tbl,
                    search_fields.len(),
                    search_fields.join(", ")
                ))),
                _ => Err(DataFusionError::Plan(format!(
                    "User function 'text_search' is called on table '{}' that has no associated full text search index",
                    self.tbl
                ))),
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::datatypes::DataType;
    use datafusion::logical_expr::expr::Alias;
    use datafusion::logical_expr::{ColumnarValue, LogicalPlanBuilder, Volatility, create_udf};

    use super::*;

    /// A call of the function `name`, as a table function call is held among the
    /// arguments of another.
    fn call(name: &str, args: Vec<Expr>) -> Expr {
        let function = create_udf(
            name,
            vec![],
            DataType::Utf8,
            Volatility::Stable,
            Arc::new(|_| Ok(ColumnarValue::Scalar(ScalarValue::Utf8(None)))),
        );
        Expr::ScalarFunction(ScalarFunction::new_udf(Arc::new(function), args))
    }

    fn table(name: &str) -> Expr {
        Expr::Column(Column::new_unqualified(name))
    }

    fn text(value: &str) -> Expr {
        Expr::Literal(ScalarValue::Utf8(Some(value.to_string())), None)
    }

    /// A column of the `LATERAL` input.
    fn of_the_row(column: &str) -> Expr {
        Expr::Column(Column::new(Some("q"), column))
    }

    fn parameter(name: &str) -> FieldMetadata {
        FieldMetadata::new(BTreeMap::from([(
            "spice.parameter_name".to_string(),
            name.to_string(),
        )]))
    }

    /// `name => value` for a literal, and for a value read from the input row.
    fn named(name: &str, value: Expr) -> Expr {
        match value {
            Expr::Literal(value, _) => Expr::Literal(value, Some(parameter(name))),
            value => Expr::Alias(
                Alias::new(value, None::<TableReference>, name)
                    .with_metadata(Some(parameter(name))),
            ),
        }
    }

    fn tables(names: &[&str]) -> Vec<TableReference> {
        names
            .iter()
            .map(|name| TableReference::bare(*name))
            .collect()
    }

    #[test]
    fn a_search_call_names_the_table_it_searches() {
        assert_eq!(
            tables_named_by_call("text_search", &[table("docs"), of_the_row("term")]),
            Some(tables(&["docs"]))
        );
        assert_eq!(
            tables_named_by_call(
                "text_search",
                &[
                    named("limit", Expr::Literal(ScalarValue::Int64(Some(3)), None)),
                    table("docs"),
                    of_the_row("term"),
                ]
            ),
            Some(tables(&["docs"])),
            "a named argument first"
        );
        assert_eq!(
            tables_named_by_call(
                "vector_search",
                &[
                    table("vdocs"),
                    call("make_array", vec![text("a"), of_the_row("term")]),
                ]
            ),
            Some(tables(&["vdocs"])),
            "several queries"
        );
    }

    #[test]
    fn a_fusion_of_searches_names_the_table_of_each() {
        let fused = vec![
            call("text_search", vec![table("docs"), text("zulu")]),
            call("vector_search", vec![table("vdocs"), text("zulu")]),
            named("limit", of_the_row("n")),
        ];
        assert_eq!(
            tables_named_by_call("rrf", &fused),
            Some(tables(&["docs", "vdocs"]))
        );
        assert_eq!(
            tables_named_by_call("rerank", &[call("rrf", fused), text("zulu")]),
            Some(tables(&["docs", "vdocs"]))
        );
    }

    #[test]
    fn a_call_that_does_not_name_every_table_it_reads_names_none() {
        let docs = || call("text_search", vec![table("docs"), text("zulu")]);
        let subquery = datafusion::logical_expr::scalar_subquery(Arc::new(
            LogicalPlanBuilder::empty(true).build().expect("plan"),
        ));
        for (why, function, args) in [
            (
                "a function that is no search",
                "read_rows",
                vec![table("docs")],
            ),
            (
                "a search whose table is a string",
                "text_search",
                vec![text("docs"), text("zulu")],
            ),
            (
                "a search whose table is computed",
                "text_search",
                vec![call("lower", vec![text("docs")]), text("zulu")],
            ),
            (
                "a search with no table",
                "text_search",
                vec![named(
                    "limit",
                    Expr::Literal(ScalarValue::Int64(Some(3)), None),
                )],
            ),
            (
                "a search whose query another function computes",
                "text_search",
                vec![table("docs"), call("lower", vec![of_the_row("term")])],
            ),
            (
                "a search whose query is a subquery",
                "text_search",
                vec![table("docs"), subquery],
            ),
            (
                "a fusion with a search that names no table",
                "rrf",
                vec![
                    docs(),
                    call("vector_search", vec![text("vdocs"), text("zulu")]),
                ],
            ),
            (
                "a fusion with a call that is no search",
                "rrf",
                vec![docs(), call("read_rows", vec![table("notes")])],
            ),
            (
                "a fusion of no search",
                "rrf",
                vec![named("limit", of_the_row("n"))],
            ),
            (
                "a fusion whose scores decay with the time of the call",
                "rrf",
                vec![
                    docs(),
                    call("vector_search", vec![table("vdocs"), text("zulu")]),
                    named("time_column", text("created_at")),
                ],
            ),
            (
                "a fusion whose scores decay with the time of the call, by a column",
                "rrf",
                vec![
                    docs(),
                    call("vector_search", vec![table("vdocs"), text("zulu")]),
                    named("time_column", table("created_at")),
                ],
            ),
        ] {
            assert_eq!(tables_named_by_call(function, &args), None, "{why}");
        }
    }
}
