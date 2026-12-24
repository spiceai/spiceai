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
use ::search::aggregation::reciprocal_rank::{DEFAULT_RRF_K, rrf_candidate_pool_size};
use ::search::{SEARCH_MATCH_COLUMN_NAME, SEARCH_SCORE_COLUMN_NAME, SEARCH_VALUE_COLUMN_NAME};
use arrow_schema::{DataType, SchemaRef};
use async_trait::async_trait;
use datafusion::catalog::{Session, TableFunctionImpl, TableProvider};
use datafusion::common::{
    Column, Constraint, DataFusionError, JoinType, Result, ScalarValue, TableReference, exec_err,
    not_impl_err,
};
use datafusion::datasource::TableType;
use datafusion::functions_aggregate::expr_fn::{first_value, sum};
use datafusion::functions_window::expr_fn::row_number;
use datafusion::logical_expr::{
    ColumnarValue, DocSection, Documentation, Expr, Partitioning, ScalarFunctionArgs,
    ScalarUDFImpl, Signature, Volatility,
};
use datafusion::physical_plan::ExecutionPlan;
use datafusion::prelude::{DataFrame, SessionContext, coalesce, exp, greatest, now, to_unixtime};
use datafusion_expr::expr::ScalarFunction;
use datafusion_expr::{ExprFunctionExt, TableProviderFilterPushDown, col, ident, lit};
use itertools::Itertools;
use runtime_datafusion_udfs::digest_many::digest_many;
use std::any::Any;
use std::collections::{HashMap, HashSet};
use std::fmt::Debug;
use std::str::FromStr;
use std::sync::{Arc, LazyLock};

use runtime_proto::{
    RrfArgs as SerializableRrfArgs, RrfNestedQuery, RrfTextSearchQuery, RrfVectorSearchQuery,
    TextSearchArgs, VectorSearchArgs, rrf_nested_query::Query,
};

pub trait RrfNestedQueryExt {
    fn text_search(args: TextSearchArgs, rank_weight: Option<f64>) -> RrfNestedQuery;
    fn vector_search(args: VectorSearchArgs, rank_weight: Option<f64>) -> RrfNestedQuery;
}

impl RrfNestedQueryExt for RrfNestedQuery {
    fn text_search(args: TextSearchArgs, rank_weight: Option<f64>) -> RrfNestedQuery {
        RrfNestedQuery {
            query: Some(Query::TextSearch(RrfTextSearchQuery {
                args: Some(args),
                rank_weight,
            })),
        }
    }

    fn vector_search(args: VectorSearchArgs, rank_weight: Option<f64>) -> RrfNestedQuery {
        RrfNestedQuery {
            query: Some(Query::VectorSearch(RrfVectorSearchQuery {
                args: Some(args),
                rank_weight,
            })),
        }
    }
}

use crate::udtf::{TEXT_SEARCH_UDTF_NAME, VECTOR_SEARCH_UDTF_NAME, table_ref_from_column_expr};

pub static RRF_UDF_NAME: &str = "rrf";

/// Column name for the fused score computed by RRF.
pub static RRF_FUSED_SCORE_COLUMN_NAME: &str = "_fused_score";

/// Internal column name for the synthetic row ID used when no user-provided join key exists.
const RRF_ROW_ID_COLUMN_NAME: &str = "__spice_rrf_row_id";

pub static DOCUMENTATION: LazyLock<Documentation> = LazyLock::new(|| {
    Documentation {
    doc_section: DocSection::default(),
    description: "Merge several search queries by re-ranking them into a single result set considering each result set's orders, rank weights (if requested), and recency (if requested).".to_string(),
    syntax_example: "rrf(query_1, query_2, ..., [named_arguments])".to_string(),
    sql_example: None,
    arguments: Some(vec![
        (
            "query...".to_string(),
            "Inline text_search or vector_search UDTF invocations".to_string(),
        ),
        ("k".to_string(), "RRF smoothing parameter (default: 60.0)".to_string()),
        ("limit".to_string(), "Upper bound on fused result rows. Nested searches without an explicit limit contribute a wider RRF candidate pool before this final limit is applied.".to_string()),
        ("join_key".to_string(), "Column name to use for joining results instead of auto-generated row ID".to_string()),
        ("time_column".to_string(), "Column name containing timestamps for recency boosting".to_string()),
        ("recency_decay".to_string(), "Type of decay function: 'linear' or 'exponential' (default: 'exponential')".to_string()),
        ("decay_constant".to_string(), "Decay rate constant for exponential decay (default: 0.01)".to_string()),
        ("decay_scale_secs".to_string(), "Time scale in seconds for decay calculation (default: 86400)".to_string()),
        ("decay_window_secs".to_string(), "Window size for linear decay function (default: 86400)".to_string()),
        ("rank_weight".to_string(), "Per-query rank weighting factor (used within individual search queries)".to_string()),
    ]),
    alternative_syntax: None,
    related_udfs: Some(vec!["text_search".to_string(), "vector_search".to_string()]),
}
});

/// Upper bound on nested search-subquery arguments `rrf` accepts positionally.
///
/// `Signature::user_defined`'s named-argument resolution assigns each declared
/// parameter name a fixed slot equal to its index in `parameter_names`, and
/// fills positional args into slots `0..N` in call order. `rrf`'s real
/// positional arguments are a variable-length list of nested search
/// subqueries, so the named option slots below must sit past any plausible
/// source count — otherwise a named option (e.g. `k => 60`) can land in the
/// same slot as a positional search subquery, and `DataFusion` rejects the
/// call ("Parameter 'k' specified multiple times") instead of accepting it.
const RRF_MAX_SOURCES: usize = 16;

/// Signature for the scalar documentation stub used when `rrf` is nested in
/// another table function, such as `rerank`.
pub static SIGNATURE: LazyLock<Signature> = LazyLock::new(|| {
    let param_names = (0..RRF_MAX_SOURCES)
        .map(|i| format!("_source_{i}"))
        .chain(
            [
                "k",
                "limit",
                "join_key",
                "time_column",
                "recency_decay",
                "decay_constant",
                "decay_scale_secs",
                "decay_window_secs",
                "rank_weight",
            ]
            .into_iter()
            .map(str::to_string),
        )
        .collect();
    match Signature::user_defined(Volatility::Stable).with_parameter_names(param_names) {
        Ok(signature) => signature,
        Err(_) => Signature::variadic_any(Volatility::Stable),
    }
});

/// Evaluates to `Result<Option<_>>`: `Ok(None)` when `$key` is absent, and an
/// error when it is present but cannot be read as `$kind` (for example
/// `k => 'abc'` or `k => NULL`), so a bad value never silently becomes the
/// default.
macro_rules! extract_scalar_base {
    ($map:expr, $key:literal, $kind:literal, $datatype:expr, $pattern:pat => $value:expr) => {
        match $map.get($key) {
            None => Ok(None),
            Some(sv) => match sv.cast_to(&$datatype) {
                Ok($pattern) => Ok(Some($value)),
                _ => Err(DataFusionError::Plan(format!(
                    "{RRF_UDF_NAME}: '{}' must be {}, got: {sv}",
                    $key, $kind
                ))),
            },
        }
    };
}

macro_rules! extract_f64 {
      ($map:expr, $key:literal) => {
          extract_scalar_base!(
              $map,
              $key,
              "a number",
              DataType::Float64,
              ScalarValue::Float64(Some(val), ..) => val
          )
      };
  }

macro_rules! extract_string {
      ($map:expr, $key:literal) => {
          extract_scalar_base!(
              $map,
              $key,
              "a string",
              DataType::Utf8,
              ScalarValue::Utf8(Some(val), ..) => val
          )
      };
  }

macro_rules! col_qualified {
    ($column:expr) => {
        Expr::Column(Column::from_qualified_name_ignore_case($column))
    };
    ($table:expr, $column:expr) => {
        Expr::Column(Column::new(Some($table), $column))
    };
}

#[derive(Debug, Clone, Copy)]
enum RecencyDecay {
    Linear,
    Exponential,
}

impl FromStr for RecencyDecay {
    type Err = DataFusionError;

    fn from_str(s: &str) -> std::result::Result<Self, Self::Err> {
        match s.to_lowercase().as_str() {
            "linear" => Ok(RecencyDecay::Linear),
            "exponential" => Ok(RecencyDecay::Exponential),
            other => not_impl_err!("{RRF_UDF_NAME} does not implement decay function {other}"),
        }
    }
}

#[derive(Debug, Default)]
struct ReciprocalRankFusionSubqueryArgs {
    pub rank_weight: Option<f64>,
}

/// Checks if an expression is a scalar function, possibly wrapped in an `Alias`.
/// In `DataFusion` v51+, function calls with named arguments may be wrapped in `Alias`.
fn is_scalar_function_expr(expr: &Expr) -> bool {
    match expr {
        Expr::ScalarFunction(_) => true,
        Expr::Alias(alias) => matches!(alias.expr.as_ref(), Expr::ScalarFunction(_)),
        _ => false,
    }
}

/// Unwraps an expression that may be wrapped in an `Alias` to get the inner `ScalarFunction`.
fn unwrap_scalar_function(expr: Expr) -> Expr {
    match expr {
        Expr::Alias(alias) => {
            if matches!(alias.expr.as_ref(), Expr::ScalarFunction(_)) {
                (*alias.expr).clone()
            } else {
                Expr::Alias(alias)
            }
        }
        other => other,
    }
}

impl ReciprocalRankFusionSubqueryArgs {
    pub fn from_scalar_function_expr(
        expr: &Expr,
    ) -> Result<(Expr, ReciprocalRankFusionSubqueryArgs)> {
        if let Expr::ScalarFunction(ScalarFunction { args, func }) = expr {
            // A non-literal `rank_weight` is not extracted below, and the
            // nested search call ignores it, so it would be silently dropped.
            if let Some(Expr::Alias(alias)) = args.iter().find(|arg| {
                matches!(arg, Expr::Alias(alias) if alias.metadata.as_ref().and_then(|m| m.inner().get("spice.parameter_name")).is_some_and(|name| name == "rank_weight"))
            }) {
                return Err(DataFusionError::Plan(format!(
                    "{RRF_UDF_NAME}: 'rank_weight' must be a number literal, got: {}",
                    alias.expr
                )));
            }
            let mut args = args.clone();
            // Only `rank_weight` belongs to `rrf`. Other named arguments, such as
            // `limit`, stay on the nested search call.
            let rrf_args = args
                .extract_if(.., |arg| {
                    matches!(arg, Expr::Literal(_, Some(meta)) if meta.inner().get("spice.parameter_name").is_some_and(|name| name == "rank_weight"))
                })
                .filter_map(|arg| match arg {
                    Expr::Literal(value, Some(meta)) => meta
                        .inner()
                        .get("spice.parameter_name")
                        .map(|name| (name.clone(), value)),
                    _ => None,
                })
                .collect::<HashMap<String, ScalarValue>>();

            Ok((
                Expr::ScalarFunction(ScalarFunction {
                    args,
                    func: Arc::clone(func),
                }),
                ReciprocalRankFusionSubqueryArgs {
                    rank_weight: extract_f64!(rrf_args, "rank_weight")?,
                },
            ))
        } else {
            not_impl_err!("{RRF_UDF_NAME} subquery arguments require a scalar function invocation.")
        }
    }
}

#[derive(Debug, Default)]
struct ReciprocalRankFusionArgs {
    pub search_udtf_exprs: Vec<Expr>,
    pub rrf_subquery_arguments: Vec<ReciprocalRankFusionSubqueryArgs>,
    pub k: f64,
    pub join_key: Option<Expr>,
    pub time_column: Option<Expr>,
    pub recency_decay: Option<RecencyDecay>,
    pub decay_constant: Option<f64>,
    pub decay_scale_secs: Option<f64>,
    pub decay_window_secs: Option<f64>,
    /// Optional upper bound on the fused result set. When set, also used as a
    /// default limit for any nested search subquery that does not specify its own.
    pub limit: Option<usize>,
}

type SearchUdtfArgs = (
    String,
    String,
    Option<String>,
    Option<usize>,
    Option<bool>,
    Option<String>,
);

impl ReciprocalRankFusionArgs {
    /// Constructs `ReciprocalRankFusionArgs` from an rrf UDTF invocation, which is a `TableScan` node
    /// that looks like this...
    /// ```text
    /// TableScan: rrf(text_search(wiki_a_potion, Utf8("apple")), vector_search(wiki_a_potion, Utf8("apple")))
    /// ```
    /// ...into a neat struct of subquery expressions and an optional user-provided smoothing parameter.
    ///
    /// # Arguments
    /// * `args` - A slice of `Expr` containing search UDTF invocations and optional named arguments
    ///
    /// # Returns
    /// * `Ok(ReciprocalRankFusionArgs)` - Successfully parsed arguments
    /// * `Err` - If fewer than 2 search queries are provided or if unparsing fails
    pub fn from_udtf_exprs(args: &[Expr]) -> Result<ReciprocalRankFusionArgs> {
        let mut rrf_args = args.to_vec();

        // In DataFusion v51+, function calls with named arguments may be wrapped in Alias.
        // Use is_scalar_function_expr to handle both wrapped and unwrapped cases.
        let (search_udtfs, subquery_args): (Vec<_>, Vec<_>) = rrf_args
            .extract_if(.., |arg| is_scalar_function_expr(arg))
            .map(|e| {
                let unwrapped = unwrap_scalar_function(e);
                ReciprocalRankFusionSubqueryArgs::from_scalar_function_expr(&unwrapped)
            })
            .collect::<Result<Vec<(Expr, ReciprocalRankFusionSubqueryArgs)>>>()?
            .into_iter()
            .unzip();

        let rrf_args = rrf_args
            .iter()
            .map(|arg| match arg {
                Expr::Literal(value, Some(meta)) => {
                    match meta.inner().get("spice.parameter_name") {
                        Some(name) => Ok((name.clone(), value.clone())),
                        None => {
                            not_impl_err!("{RRF_UDF_NAME} does not yet support {arg} arguments.")
                        }
                    }
                }
                // Identifier passed as a named argument (e.g. `time_column => mycol`).
                // The Spice DataFusion fork wraps non-literal named arguments in an
                // `Expr::Alias` carrying the parameter name in `spice.parameter_name`.
                // Treat the column's name as the string value so it slots into the
                // existing string-based extraction (`time_column`, `join_key`, ...).
                Expr::Alias(alias) => {
                    if let (Expr::Column(column), Some(name)) = (
                        alias.expr.as_ref(),
                        alias
                            .metadata
                            .as_ref()
                            .and_then(|m| m.inner().get("spice.parameter_name")),
                    ) {
                        Ok((name.clone(), ScalarValue::Utf8(Some(column.name.clone()))))
                    } else {
                        not_impl_err!("{RRF_UDF_NAME} does not yet support {arg} arguments.")
                    }
                }
                // Show a useful error for the rest
                other_expr => {
                    not_impl_err!("{RRF_UDF_NAME} does not yet support {other_expr} arguments.")
                }
            })
            .collect::<Result<HashMap<String, ScalarValue>>>()?;

        if search_udtfs.len() < 2 {
            return Err(DataFusionError::Plan(format!(
                "{RRF_UDF_NAME} needs at least 2 search queries to fuse results."
            )));
        }
        if search_udtfs.len() > RRF_MAX_SOURCES {
            return Err(DataFusionError::Plan(format!(
                "{RRF_UDF_NAME} supports at most {RRF_MAX_SOURCES} search queries, got {}.",
                search_udtfs.len()
            )));
        }

        Ok(Self {
            search_udtf_exprs: search_udtfs,
            rrf_subquery_arguments: subquery_args,
            k: extract_f64!(rrf_args, "k")?.unwrap_or(DEFAULT_RRF_K),
            join_key: extract_string!(rrf_args, "join_key")?.map(ident),
            time_column: extract_string!(rrf_args, "time_column")?.map(ident),
            recency_decay: extract_string!(rrf_args, "recency_decay")?
                .map(|rd| RecencyDecay::from_str(&rd))
                .transpose()?,
            decay_constant: extract_f64!(rrf_args, "decay_constant")?,
            decay_scale_secs: extract_f64!(rrf_args, "decay_scale_secs")?,
            decay_window_secs: extract_f64!(rrf_args, "decay_window_secs")?,
            // Validate `limit` explicitly so bad values fail fast instead of
            // silently becoming `None` (cast failure) or `usize::MAX`
            // (try_from saturation). Reuses the same helpers the nested search
            // UDTFs use for their positional `limit` argument.
            limit: match rrf_args.get("limit") {
                Some(ScalarValue::UInt64(Some(v))) => Some(Self::parse_limit_u64(*v)?),
                Some(ScalarValue::Int64(Some(v))) => Some(Self::parse_limit_i64(*v)?),
                Some(ScalarValue::Int32(Some(v))) => Some(Self::parse_limit_i64(i64::from(*v))?),
                Some(ScalarValue::UInt32(Some(v))) => Some(Self::parse_limit_u64(u64::from(*v))?),
                Some(other) => {
                    return exec_err!(
                        "{RRF_UDF_NAME} 'limit' must be a non-negative integer, got: {other}"
                    );
                }
                None => None,
            },
        })
    }

    /// Converts the internal RRF arguments to a serializable form for distributed execution.
    ///
    /// This extracts the nested search UDTF invocations and converts them to `RrfNestedQuery`
    /// variants that can be serialized and sent to remote executors.
    fn to_serializable(&self) -> Result<SerializableRrfArgs> {
        let queries = self
            .search_udtf_exprs
            .iter()
            .zip(self.rrf_subquery_arguments.iter())
            .map(|(expr, subquery_args)| {
                Self::expr_to_nested_query(expr, subquery_args.rank_weight)
            })
            .collect::<Result<Vec<_>>>()?;

        Ok(SerializableRrfArgs {
            queries,
            k: Some(self.k),
            join_key: self.join_key.as_ref().map(|e| e.qualified_name().1),
            time_column: self.time_column.as_ref().map(|e| e.qualified_name().1),
            recency_decay: self.recency_decay.as_ref().map(|rd| match rd {
                RecencyDecay::Linear => "linear".to_string(),
                RecencyDecay::Exponential => "exponential".to_string(),
            }),
            decay_constant: self.decay_constant,
            decay_scale_secs: self.decay_scale_secs,
            decay_window_secs: self.decay_window_secs,
            limit: self
                .limit
                .map(|l| {
                    u64::try_from(l).map_err(|_| {
                        DataFusionError::Plan(format!(
                            "{RRF_UDF_NAME}: limit value {l} cannot be represented as u64 for serialization."
                        ))
                    })
                })
                .transpose()?,
        })
    }

    /// Converts a scalar function expression to an `RrfNestedQuery`.
    fn expr_to_nested_query(expr: &Expr, rank_weight: Option<f64>) -> Result<RrfNestedQuery> {
        let Expr::ScalarFunction(ScalarFunction { func, args }) = expr else {
            return exec_err!("Expected scalar function expression for nested RRF query");
        };

        let func_name = func.name();
        match func_name {
            name if name == TEXT_SEARCH_UDTF_NAME => {
                let search_args = Self::parse_search_args(args)?;
                Self::check_nested_limit(search_args.3)?;
                Ok(RrfNestedQuery::text_search(
                    TextSearchArgs {
                        table: search_args.0,
                        query: search_args.1,
                        column: search_args.2,
                        limit: search_args.3.map(|l| l as u64),
                        include_score: search_args.4,
                    },
                    rank_weight,
                ))
            }
            name if name == VECTOR_SEARCH_UDTF_NAME => {
                let search_args = Self::parse_search_args(args)?;
                Self::check_nested_limit(search_args.3)?;
                Ok(RrfNestedQuery::vector_search(
                    VectorSearchArgs {
                        table: search_args.0,
                        query: search_args.1,
                        column: search_args.2,
                        limit: search_args.3.map(|l| l as u64),
                        include_score: search_args.4,
                        distance_metric: search_args.5,
                    },
                    rank_weight,
                ))
            }
            _ => exec_err!(
                "{RRF_UDF_NAME} only supports {TEXT_SEARCH_UDTF_NAME} and {VECTOR_SEARCH_UDTF_NAME} nested queries, got: {func_name}"
            ),
        }
    }

    /// A nested `text_search` or `vector_search` takes the same `limit` range as one called alone.
    fn check_nested_limit(limit: Option<usize>) -> Result<()> {
        if let Some(limit) = limit {
            crate::request::check_sql_search_limit(u64::try_from(limit).unwrap_or(u64::MAX))?;
        }
        Ok(())
    }

    fn parse_limit_u64(value: u64) -> Result<usize> {
        usize::try_from(value).map_err(|_| {
            DataFusionError::Plan(format!(
                "{RRF_UDF_NAME} limit value {value} exceeds usize range."
            ))
        })
    }

    fn parse_limit_i64(value: i64) -> Result<usize> {
        if value < 0 {
            return exec_err!("{RRF_UDF_NAME} limit value {value} must be non-negative");
        }

        let value = u64::try_from(value).map_err(|_| {
            DataFusionError::Plan(format!(
                "{RRF_UDF_NAME} limit value {value} exceeds usize range."
            ))
        })?;
        Self::parse_limit_u64(value)
    }

    /// Parses common search UDTF arguments from expressions.
    ///
    /// Returns: (table, query, column, limit, `include_score`, `distance_metric`)
    ///
    /// Handles both positional arguments and named arguments (which the Spice
    /// `DataFusion` fork wraps in `Expr::Literal` / `Expr::Alias` with a
    /// `spice.parameter_name` metadata key). Named args are extracted into a
    /// map first so they are not silently dropped — otherwise a caller like
    /// `text_search(foo, 'q', limit => 1000)` or
    /// `vector_search(foo, 'q', distance_metric => 'l2')` nested inside
    /// `rrf(...)` would lose the named arg on the way through and execute
    /// with the wrong semantics.
    fn parse_search_args(args: &[Expr]) -> Result<SearchUdtfArgs> {
        fn named_param(e: &Expr) -> Option<(&str, &Expr)> {
            match e {
                Expr::Literal(_, Some(meta)) => meta
                    .inner()
                    .get("spice.parameter_name")
                    .map(|n| (n.as_str(), e)),
                Expr::Alias(alias) => alias
                    .metadata
                    .as_ref()
                    .and_then(|m| m.inner().get("spice.parameter_name"))
                    .map(|n| (n.as_str(), alias.expr.as_ref())),
                _ => None,
            }
        }

        // Split args into positional (no spice.parameter_name) and named.
        let mut named: std::collections::HashMap<&str, &Expr> = std::collections::HashMap::new();
        let mut positional: Vec<&Expr> = Vec::with_capacity(args.len());
        for a in args {
            if let Some((name, inner)) = named_param(a) {
                named.insert(name, inner);
            } else {
                positional.push(a);
            }
        }

        // Extract table reference from first positional arg
        let table = match positional.first() {
            Some(Expr::Column(c)) => table_ref_from_column_expr(c).to_quoted_string(),
            _ => {
                return exec_err!("First argument to search UDTF must be a table reference");
            }
        };

        // Extract query string from second positional arg
        let query = match positional.get(1) {
            Some(Expr::Literal(ScalarValue::Utf8(Some(q)), _)) => q.clone(),
            _ => {
                return exec_err!("Second argument to search UDTF must be a query string");
            }
        };

        // Extract optional column, limit, include_score from remaining positional args
        let mut column = None;
        let mut limit = None;
        let mut include_score = None;

        // An argument of the wrong kind is an error, not skipped: skipping
        // it would silently run the search without the caller's limit or
        // option.
        for arg in positional.iter().skip(2) {
            match arg {
                Expr::Column(Column { name, .. }) => {
                    column = Some(name.clone());
                }
                Expr::Literal(ScalarValue::UInt64(Some(l)), _) => {
                    limit = Some(Self::parse_limit_u64(*l)?);
                }
                Expr::Literal(ScalarValue::Int64(Some(l)), _) => {
                    limit = Some(Self::parse_limit_i64(*l)?);
                }
                Expr::Literal(ScalarValue::Boolean(Some(b)), _) => {
                    include_score = Some(*b);
                }
                other => {
                    return Err(DataFusionError::Plan(format!(
                        "Search UDTF optional arguments must be a column, an integer limit or a boolean include_score, got: {other}"
                    )));
                }
            }
        }

        // Merge in named args for any field not already set positionally.
        if column.is_none() {
            match named.get("column") {
                None => {}
                Some(Expr::Column(Column { name, .. })) => column = Some(name.clone()),
                Some(Expr::Literal(ScalarValue::Utf8(Some(s)), _)) => column = Some(s.clone()),
                Some(other) => {
                    return Err(DataFusionError::Plan(format!(
                        "Search UDTF named 'column' argument must be a column reference or string, got: {other}"
                    )));
                }
            }
        }
        if limit.is_none() {
            match named.get("limit") {
                None => {}
                Some(Expr::Literal(ScalarValue::UInt64(Some(l)), _)) => {
                    limit = Some(Self::parse_limit_u64(*l)?);
                }
                Some(Expr::Literal(ScalarValue::Int64(Some(l)), _)) => {
                    limit = Some(Self::parse_limit_i64(*l)?);
                }
                Some(other) => {
                    return Err(DataFusionError::Plan(format!(
                        "Search UDTF named 'limit' argument must be an integer literal, got: {other}"
                    )));
                }
            }
        }
        if include_score.is_none() {
            match named.get("include_score") {
                None => {}
                Some(Expr::Literal(ScalarValue::Boolean(Some(b)), _)) => include_score = Some(*b),
                Some(other) => {
                    return Err(DataFusionError::Plan(format!(
                        "Search UDTF named 'include_score' argument must be a boolean literal, got: {other}"
                    )));
                }
            }
        }

        let distance_metric = match named.get("distance_metric") {
            None => None,
            Some(Expr::Literal(ScalarValue::Utf8(Some(s)), _)) => Some(s.clone()),
            Some(other) => {
                return Err(DataFusionError::Plan(format!(
                    "Search UDTF named 'distance_metric' argument must be a string literal, got: {other}"
                )));
            }
        };

        Ok((table, query, column, limit, include_score, distance_metric))
    }
}

impl Debug for ReciprocalRankFusion {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "ReciprocalRankFusion")
    }
}

pub struct ReciprocalRankFusion {
    pub session_context: Arc<SessionContext>,
    // store a pointer to use for Hash/Eq since UDTF impls require this trait bound but we cannot feasibly make `SessionContext` implement them.
    session_ptr: u64,
    /// Output schema, derived once in `call()` by building the fused `DataFrame`.
    schema: Option<SchemaRef>,
    /// Stores the original RRF arguments so that `scan()` can rebuild the
    /// fused `DataFrame` with pre-filters injected into each sub-query.
    rrf_args: Option<Arc<ReciprocalRankFusionArgs>>,
    /// Stores the original RRF arguments for distributed serialization.
    ///
    /// This is set when the provider is created via the `rrf()` UDTF and enables
    /// `SpiceLogicalCodec` to serialize and reconstruct this provider on remote executors.
    pub rrf_source: Option<SerializableRrfArgs>,
}

impl PartialEq for ReciprocalRankFusion {
    fn eq(&self, other: &Self) -> bool {
        self.session_ptr == other.session_ptr
    }
}

impl Eq for ReciprocalRankFusion {}

impl std::hash::Hash for ReciprocalRankFusion {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        self.session_ptr.hash(state);
    }
}

// TODO: DF support for nested UDTF calls without ScalarUDF "hack"
impl ReciprocalRankFusion {
    #[must_use]
    pub fn from_ctx(session_context: &Arc<SessionContext>) -> Self {
        let ptr = Arc::as_ptr(session_context) as u64;

        Self {
            session_context: Arc::clone(session_context),
            session_ptr: ptr,
            schema: None,
            rrf_args: None,
            rrf_source: None,
        }
    }

    #[must_use]
    pub fn as_any(&self) -> &dyn Any {
        self
    }

    #[must_use]
    fn with_schema(mut self, schema: SchemaRef) -> Self {
        self.schema = Some(schema);
        self
    }

    #[must_use]
    fn with_rrf_args(mut self, args: Arc<ReciprocalRankFusionArgs>) -> Self {
        self.rrf_args = Some(args);
        self
    }

    /// Sets the RRF source for distributed serialization.
    #[must_use]
    pub fn with_rrf_source(mut self, source: SerializableRrfArgs) -> Self {
        self.rrf_source = Some(source);
        self
    }

    fn scalar_stub_error<T>() -> Result<T, DataFusionError> {
        exec_err!(
            "{RRF_UDF_NAME} is a table function with a scalar stub. Please call as a table function."
        )
    }

    /// The query's `now()`. The fused results are planned as a query of their own,
    /// whose `now()` would differ between two scans in one query.
    fn query_time(state: &dyn Session) -> Expr {
        state
            .execution_props()
            .query_execution_start_time
            .and_then(|time| time.timestamp_nanos_opt())
            .map_or_else(now, |nanos| {
                lit(ScalarValue::TimestampNanosecond(
                    Some(nanos),
                    Some("+00:00".into()),
                ))
            })
    }

    fn compute_score_expr(
        args: &ReciprocalRankFusionArgs,
        subquery_dfs: &[DataFrame],
        query_time: Expr,
    ) -> Result<Expr> {
        // Compute base score expression with boost
        let score_expr = (0..subquery_dfs.len())
            .map(|i| {
                // Either use 1 as dividend or user provided boost
                let dividend: f64 = args
                    .rrf_subquery_arguments
                    .get(i)
                    .and_then(|args| args.rank_weight)
                    .unwrap_or(1.0f64);

                lit(dividend)
                    / (lit(args.k)
                        + coalesce(vec![
                            col_qualified!(format!("search_{i}.rank")),
                            lit(f64::INFINITY),
                        ]))
            })
            .reduce(|a, b| a + b);

        let score_expr = if let Some(score_expr) = score_expr {
            score_expr.alias(RRF_FUSED_SCORE_COLUMN_NAME)
        } else {
            return exec_err!("{RRF_UDF_NAME} unable to compute {RRF_FUSED_SCORE_COLUMN_NAME}");
        };

        // If user specifies a recency column, we enable recency boosting
        let qualified_recency_col = if let Some(recency_col) = args.time_column.clone() {
            let (_, qname) = recency_col.qualified_name();
            let cols = subquery_dfs
                .iter()
                .enumerate()
                .map(|(i, df)| {
                    Self::first_qualified_field(df, &qname)
                        .map(|(_, q)| col_qualified!(format!("search_{i}"), q))
                })
                .collect::<Result<Vec<_>>>()?;
            coalesce(cols)
        } else {
            return Ok(score_expr);
        };

        // Defaults: exponential decay over days (86400s)
        let recency_decay = args.recency_decay.unwrap_or(RecencyDecay::Exponential);
        let decay_scale_secs = args.decay_scale_secs.unwrap_or(86400.0);

        // Lots of casting annoyances are avoided by treating everything as `long`.
        let today_epoch = to_unixtime(vec![query_time]);
        let recency_col_epoch = to_unixtime(vec![qualified_recency_col]);

        Ok((score_expr
            * Self::recency_boost_expr(
                recency_decay,
                args.decay_constant,
                decay_scale_secs,
                args.decay_window_secs,
                today_epoch,
                recency_col_epoch,
            ))
        .alias(RRF_FUSED_SCORE_COLUMN_NAME))
    }

    fn recency_boost_expr(
        recency_decay: RecencyDecay,
        decay_constant: Option<f64>,
        decay_scale_secs: f64,
        decay_window_secs: Option<f64>,
        current_time_epoch: Expr,
        recency_time_epoch: Expr,
    ) -> Expr {
        let age_in_seconds = current_time_epoch - recency_time_epoch;

        let recency_expr = match recency_decay {
            // e^(-alpha * age units)
            RecencyDecay::Exponential => {
                let decay_constant = decay_constant.unwrap_or(0.01);
                #[expect(clippy::neg_multiply)]
                exp(lit(-1.0f64 * decay_constant) * (age_in_seconds / lit(decay_scale_secs)))
            }
            // The linear decay window is expressed in seconds.
            RecencyDecay::Linear => {
                let decay_window_secs = decay_window_secs.unwrap_or(86400.0);
                let boost = lit(1.0) - (age_in_seconds / lit(decay_window_secs));
                greatest(vec![lit(0.0), boost])
            }
        };

        // Fall back to the original score expression if a recency boost cannot be computed
        coalesce(vec![recency_expr, lit(1.0)])
    }

    // Given arguments to n search calls: execute searches, generate row IDs, rank by score, JOIN,
    // then finally re-rank and sort fused results
    fn rerank_and_fuse_df(
        &self,
        args: &ReciprocalRankFusionArgs,
        filters: &[Expr],
        query_time: Expr,
    ) -> Result<DataFrame> {
        let (subquery_dfs, join_key) = self.prepare_and_execute_subqueries(args, filters)?;
        let score_expr = Self::compute_score_expr(args, &subquery_dfs, query_time)?;

        // Create column expressions for final projection.
        // Only include columns that exist in *all* subquery schemas so that
        // cross-backend RRF (e.g. vector_search + Elasticsearch text_search)
        // doesn't fail when one backend returns extra columns (e.g. `_value`,
        // `content_offset`) that the other doesn't.
        let mut columns: Vec<Expr> = vec![score_expr];
        columns.extend(subquery_dfs[0].schema().columns().iter().filter_map(|c| {
            match c.name.as_str() {
                "rank" | "_score" => None,
                // TODO: do we want the embedding in the final projection?
                other if other.ends_with("_embedding") => None,
                other => {
                    // Skip columns that don't exist in every subquery schema.
                    let in_all = subquery_dfs
                        .iter()
                        .all(|df| df.schema().has_column_with_unqualified_name(other));
                    if !in_all {
                        return None;
                    }
                    Some(
                        coalesce(
                            (0..subquery_dfs.len())
                                .map(|i| col_qualified!(format!("search_{i}"), other))
                                .collect(),
                        )
                        .alias(other),
                    )
                }
            }
        }));

        let join_key_name = join_key.qualified_name().1;
        let mut subquery_iter = subquery_dfs.into_iter();
        let maybe_joined = subquery_iter
            .next()
            .map(|first| {
                subquery_iter.try_fold(first, |a, b| Self::fold_join(a, b, join_key_name.as_str()))
            })
            .transpose()?;

        if let Some(joined) = maybe_joined {
            tracing::trace!("{RRF_UDF_NAME} made reranked & fused DF for: {args:?}");
            let mut agg_cols =
                vec![sum(ident(RRF_FUSED_SCORE_COLUMN_NAME)).alias(RRF_FUSED_SCORE_COLUMN_NAME)];

            // The first column is the score_expr, which gets special treatment above.
            // These are unaliased, because they get flattened by coalesce() in the first select.
            agg_cols.extend(columns.iter().skip(1).filter_map(|c| {
                let (_, cname) = c.qualified_name();

                // Do not aggregate the join key
                if cname == join_key.qualified_name().1 {
                    None
                } else {
                    Some(
                        first_value(
                            ident(&cname),
                            vec![ident(RRF_FUSED_SCORE_COLUMN_NAME).sort(false, false)],
                        )
                        .alias(&cname),
                    )
                }
            }));

            // Rows tied on fused score are ordered by the join key (the primary key, or the
            // internal row id when there is none), so `limit` keeps the same rows on every run.
            let sorted = joined
                .select(columns)?
                .aggregate(vec![join_key], agg_cols)?
                .sort(vec![
                    ident(RRF_FUSED_SCORE_COLUMN_NAME).sort(false, false),
                    ident(&join_key_name).sort(true, true),
                ])?
                .drop_columns(&[RRF_ROW_ID_COLUMN_NAME])?;

            // Apply the RRF-level limit so `FROM rrf(..., limit => N)` alone is
            // sufficient — users don't have to add an outer LIMIT clause.
            if let Some(l) = args.limit {
                sorted.limit(0, Some(l))
            } else {
                Ok(sorted)
            }
        } else {
            exec_err!("{RRF_UDF_NAME}: Unable to join result sets")
        }
    }

    /// For a set of primary keys, return an inferred join key expression if all tables share the same PK.
    ///
    /// Only single-column PKs are supported for now.
    fn infer_join_key(table_pks: &[Option<Vec<String>>]) -> Option<Expr> {
        let inferred_key = table_pks.iter().find(|&s| s.is_some())?.clone()?;
        if table_pks
            .iter()
            .all(|pk_opt| pk_opt.as_ref() == Some(&inferred_key))
            && inferred_key.len() == 1
        {
            Some(ident(&inferred_key[0]))
        } else {
            None
        }
    }

    // Given RRF args with unparsed search udtf exprs, turn each subquery into a DF,
    // add a hashed row ID, rank it, then give it an alias of `search_{i_in_argv}`
    //
    // When `filters` is non-empty, each filter whose referenced columns all
    // exist in a sub-query's schema is applied as a pre-filter on that
    // sub-query *before* ranking. This narrows the candidate set so that
    // ranks reflect position within the filtered population — matching user
    // intent for queries like `WHERE review_date > '2015-06-15' AND product_category = 'some category'`.
    #[expect(deprecated)] // DF54: TableFunctionImpl::call deferred (needs Session); see follow-up
    fn prepare_and_execute_subqueries(
        &self,
        args: &ReciprocalRankFusionArgs,
        filters: &[Expr],
    ) -> Result<(Vec<DataFrame>, Expr)> {
        tracing::trace!("{RRF_UDF_NAME} preparing subqueries for: {:?}", args);

        let (search_dfs, per_table_pks): (Vec<DataFrame>, Vec<Option<Vec<String>>>) = args
            .search_udtf_exprs
            .iter()
            .map(|expr| {
                let Expr::ScalarFunction(sf) = expr else {
                    return exec_err!(
                        "{RRF_UDF_NAME}: expected a scalar function expression, got {expr:?}"
                    );
                };
                self.session_context
                    .table_function(sf.name())
                    .and_then(|udtf| udtf.create_table_provider(&sf.args))
                    .and_then(|provider| {
                        let pk = provider.constraints().as_ref().and_then(|&cs| {
                            cs.iter().find_map(|c| match c {
                                Constraint::PrimaryKey(pk) => provider
                                    .schema()
                                    .project(pk)
                                    .map(|x| {
                                        x.fields()
                                            .iter()
                                            .map(|f| f.name().clone())
                                            .collect::<Vec<_>>()
                                    })
                                    .ok(),
                                Constraint::Unique(_) => None,
                            })
                        });
                        Ok((self.session_context.read_table(provider)?, pk))
                    })
            })
            .collect::<Result<Vec<_>>>()?
            .into_iter()
            .unzip();

        let join_key = args
            .join_key
            .clone()
            .or(Self::infer_join_key(per_table_pks.as_slice()));

        let rank_tie_break = join_key.as_ref().map_or_else(
            || RRF_ROW_ID_COLUMN_NAME.to_string(),
            |key| key.qualified_name().1,
        );

        let prepared_dfs: Vec<DataFrame> = search_dfs
            .into_iter()
            .enumerate()
            .map(|(i, df)| {
                // Ensure that all projections have a score column
                if !df.schema().has_column_with_unqualified_name("_score") {
                    return exec_err!(
                        "{RRF_UDF_NAME}: Query at position {i} does not have a `_score` column."
                    );
                }

                // Apply pre-filters: only keep filters whose columns all exist
                // in this sub-query's schema. This narrows the candidate set
                // *before* ranking so ranks reflect position within the
                // filtered population.
                let df = if filters.is_empty() {
                    df
                } else {
                    let schema = df.schema();
                    if let Some(combined) = filters
                        .iter()
                        .filter(|f| {
                            f.column_refs()
                                .iter()
                                .all(|c| schema.has_column_with_unqualified_name(c.name()))
                        })
                        .cloned()
                        .reduce(Expr::and)
                    {
                        df.filter(combined)?
                    } else {
                        df
                    }
                };

                // Propagate the RRF-level `limit` into each subquery as a wider
                // candidate pool — but only when the subquery itself does not
                // already specify an explicit `limit` argument. We
                // must not override a user-provided limit (e.g.
                // `text_search(..., 1000)` nested inside `rrf(..., limit => 25)`).
                //
                // The subquery search providers honor scan-level limits (pushed
                // down through DataFusion's optimizer), so this reduces work in
                // the underlying search indexes and network overhead. We
                // use the shared RRF candidate-pool policy so the rank-fusion has
                // enough overlap candidates to produce a stable top-`l` result;
                // the final `.limit(0, Some(l))` after fusion still caps the
                // user-visible output exactly.
                let subquery_has_explicit_limit = args
                    .search_udtf_exprs
                    .get(i)
                    .and_then(|e| match e {
                        Expr::ScalarFunction(sf) => {
                            ReciprocalRankFusionArgs::parse_search_args(&sf.args)
                                .ok()
                                .map(|a| a.3.is_some())
                        }
                        _ => None,
                    })
                    .unwrap_or(false);

                let df = match args.limit {
                    Some(l) if !subquery_has_explicit_limit => {
                        let pool = rrf_candidate_pool_size(l);
                        df.limit(0, Some(pool))?
                    }
                    _ => df,
                };

                let df_with_id = match join_key {
                    Some(_) => Ok(df),
                    None => Self::with_rrf_rowid(df),
                }?
                // Normalize to a single partition before window ranking.
                // This avoids downstream order-property mismatches when
                // subqueries carry conflicting pre-existing sort orders.
                .repartition(Partitioning::RoundRobinBatch(1))?;

                // A `join_key` naming no column is reported when the results are fused.
                let tie_break = df_with_id
                    .schema()
                    .has_column_with_unqualified_name(&rank_tie_break)
                    .then(|| ident(&rank_tie_break));
                Self::with_rank(df_with_id, tie_break)
                    .and_then(|df| df.alias(&format!("search_{i}")))
            })
            .collect::<Result<Vec<_>>>()?;

        Ok((
            prepared_dfs,
            join_key.unwrap_or(ident(RRF_ROW_ID_COLUMN_NAME)),
        ))
    }

    // Given a DF with overlapping unqualified names (as produced by JOIN), where column values
    // are equivalent, return the first (arbitrary) qualified name.
    fn first_qualified_field(df: &DataFrame, name: &str) -> Result<(TableReference, String)> {
        df.schema()
            .qualified_fields_with_unqualified_name(name)
            .first()
            .and_then(|(maybe_table_reference, f)| {
                maybe_table_reference.map(|tr| (tr.clone(), f.name().clone()))
            })
            .ok_or(DataFusionError::Execution(format!(
                "{RRF_UDF_NAME}: Cannot resolve column {name} when fusing results"
            )))
    }

    fn coalesced_qualified_field(df: &DataFrame, name: &str) -> Result<Expr> {
        let mut qualified_fields = df
            .schema()
            .qualified_fields_with_unqualified_name(name)
            .iter()
            .filter_map(|(maybe_table_reference, field)| {
                maybe_table_reference
                    .map(|table_reference| col_qualified!(table_reference.clone(), field.name()))
            })
            .collect::<Vec<_>>();

        match qualified_fields.len() {
            0 => exec_err!("{RRF_UDF_NAME}: Cannot resolve column {name} when fusing results"),
            1 => Ok(qualified_fields.swap_remove(0)),
            _ => Ok(coalesce(qualified_fields)),
        }
    }

    // Reduces 2 or more search subquery DFs into a single one
    fn fold_join(a: DataFrame, b: DataFrame, join_key: &str) -> Result<DataFrame> {
        let key_a = Self::coalesced_qualified_field(&a, join_key)?;
        let key_b = Self::coalesced_qualified_field(&b, join_key)?;

        // Drop embedding columns before the full outer join — they are non-nullable
        // in Arrow but the join produces nulls for unmatched rows, causing a schema
        // violation. They are excluded from the final projection anyway.
        let drop_embedding_cols = |df: DataFrame| -> Result<DataFrame> {
            let to_drop: Vec<String> = df
                .schema()
                .fields()
                .iter()
                .filter(|f| f.name().ends_with("_embedding"))
                .map(|f| f.name().clone())
                .collect();
            if to_drop.is_empty() {
                Ok(df)
            } else {
                let to_drop_refs: Vec<&str> = to_drop.iter().map(String::as_str).collect();
                df.drop_columns(&to_drop_refs)
            }
        };
        let a = drop_embedding_cols(a)?;
        let b = drop_embedding_cols(b)?;

        a.join_on(b, JoinType::Full, vec![key_a.eq(key_b)])
    }

    // Window and rank a search subquery by `_score` descending. Rows tied on score are ranked by
    // `tie_break` ascending (the join key), not by the order the search returned them in: a
    // full-text index orders tied rows by where it wrote them, which differs between builds of
    // the same data.
    fn with_rank(df: DataFrame, tie_break: Option<Expr>) -> Result<DataFrame> {
        let mut order = vec![col("_score").sort(false, false)];
        order.extend(tie_break.map(|key| key.sort(true, true)));
        let rank_expr = row_number().order_by(order).build()?.alias("rank");

        df.window(vec![rank_expr])
    }

    // Create an internal row ID for rows that don't have a user-provided join key.
    //
    // To keep this cheap, only hash columns whose data type is identity-like
    // (ints, floats, bool, date/time, decimal, fixed/variable-size binary,
    // and strings — which commonly back UUID/hash primary keys). Primary keys
    // are nearly always one of these, and these types serialize compactly
    // compared to list/struct columns.
    //
    // The search outputs (`_score`, and the chunk text in `_value`/`_match`) and
    // embeddings are never hashed: the same row has different values in each
    // subquery.
    //
    // If a schema has no identity-like columns (rare — e.g. a table of only
    // list/struct columns), fall back to hashing all the other columns so
    // correctness is preserved.
    fn with_rrf_rowid(df: DataFrame) -> Result<DataFrame> {
        let schema = df.schema();
        let is_identity_like = |dt: &DataType| -> bool {
            matches!(
                dt,
                DataType::Int8
                    | DataType::Int16
                    | DataType::Int32
                    | DataType::Int64
                    | DataType::UInt8
                    | DataType::UInt16
                    | DataType::UInt32
                    | DataType::UInt64
                    | DataType::Float16
                    | DataType::Float32
                    | DataType::Float64
                    | DataType::Boolean
                    | DataType::Date32
                    | DataType::Date64
                    | DataType::Time32(_)
                    | DataType::Time64(_)
                    | DataType::Timestamp(_, _)
                    | DataType::Duration(_)
                    | DataType::Interval(_)
                    | DataType::Decimal128(_, _)
                    | DataType::Decimal256(_, _)
                    | DataType::FixedSizeBinary(_)
                    | DataType::Binary
                    | DataType::LargeBinary
                    | DataType::BinaryView
                    | DataType::Utf8
                    | DataType::LargeUtf8
                    | DataType::Utf8View
            )
        };

        let candidates: Vec<(&str, &DataType)> = schema
            .fields()
            .iter()
            .map(|f| (f.name().as_str(), f.data_type()))
            .filter(|(name, _)| {
                ![
                    SEARCH_SCORE_COLUMN_NAME,
                    SEARCH_VALUE_COLUMN_NAME,
                    SEARCH_MATCH_COLUMN_NAME,
                ]
                .iter()
                .any(|output| output == name)
                    && !name.ends_with("_embedding")
            })
            .collect();

        let mut selected: Vec<Expr> = candidates
            .iter()
            .filter(|(_, dt)| is_identity_like(dt))
            .sorted_by_key(|(name, _)| *name)
            .map(|(name, _)| ident(*name))
            .collect();

        // Fallback: no identity-like columns, so hash all the candidates.
        if selected.is_empty() {
            selected = candidates
                .iter()
                .sorted_by_key(|(name, _)| *name)
                .map(|(name, _)| ident(*name))
                .collect();
        }

        df.with_column(RRF_ROW_ID_COLUMN_NAME, digest_many(selected, "md5"))
    }
}

/// This is only implemented as a documentation stub, so that we show up in `SHOW FUNCTIONS`
impl ScalarUDFImpl for ReciprocalRankFusion {
    fn name(&self) -> &str {
        RRF_UDF_NAME
    }

    fn signature(&self) -> &Signature {
        &SIGNATURE
    }

    fn return_type(&self, _arg_types: &[DataType]) -> datafusion::common::Result<DataType> {
        Self::scalar_stub_error()
    }

    fn invoke_with_args(&self, _args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        Self::scalar_stub_error()
    }

    fn documentation(&self) -> Option<&Documentation> {
        Some(&*DOCUMENTATION)
    }
}

impl TableFunctionImpl for ReciprocalRankFusion {
    fn volatility(&self) -> Volatility {
        Volatility::Stable
    }

    /// Runs the fusion once for each row of a `LATERAL` input whose options read its
    /// columns. The nested search calls take literal arguments only: `DataFusion` evaluates
    /// an input-dependent argument for each row, and a search call is not an expression it
    /// can evaluate.
    fn bind_with_input(
        &self,
        args: datafusion::catalog::TableFunctionArgs,
        input: &datafusion::common::DFSchema,
    ) -> datafusion::common::Result<
        Option<datafusion::physical_plan::table_function::TableFunctionBinding>,
    > {
        runtime_datafusion_udfs::lateral::bind_per_row(
            RRF_UDF_NAME,
            Arc::new(ReciprocalRankFusion::from_ctx(&self.session_context)),
            &args,
            input,
            runtime_datafusion_udfs::lateral::NullRows::Skip,
        )
    }

    fn call(&self, args: &[Expr]) -> Result<Arc<dyn TableProvider>> {
        let rrf_args = Arc::new(ReciprocalRankFusionArgs::from_udtf_exprs(args)?);
        let serializable_args = rrf_args.to_serializable()?;
        let schema_df = self.rerank_and_fuse_df(&rrf_args, &[], now())?;
        let schema = Arc::clone(schema_df.schema().inner());
        Ok(Arc::new(
            ReciprocalRankFusion::from_ctx(&self.session_context)
                .with_schema(schema)
                .with_rrf_args(rrf_args)
                .with_rrf_source(serializable_args),
        ))
    }
}

#[deny(clippy::missing_trait_methods)]
#[async_trait]
impl TableProvider for ReciprocalRankFusion {
    fn schema(&self) -> SchemaRef {
        match self.schema.as_ref() {
            Some(schema) => Arc::clone(schema),
            None => panic!("ReciprocalRankFusion schema is not set. This is a bug in Spice.ai"),
        }
    }

    fn table_type(&self) -> TableType {
        TableType::Temporary
    }

    /// The scan takes no offset, so an `OFFSET` stays above it.
    fn supports_skip_pushdown(&self) -> bool {
        false
    }

    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> Result<Vec<TableProviderFilterPushDown>> {
        let schema = self.schema();
        // `fused_score` is computed by RRF; all other columns come from the
        // underlying search subqueries and are safe to push down.
        let base_field_names: HashSet<&str> = schema
            .fields()
            .iter()
            .map(|f| f.name().as_str())
            .filter(|name| *name != RRF_FUSED_SCORE_COLUMN_NAME)
            .collect();

        filters
            .iter()
            .map(|f| {
                let pushable = f
                    .column_refs()
                    .iter()
                    .all(|c| base_field_names.contains(c.name()));

                Ok(if pushable {
                    TableProviderFilterPushDown::Exact
                } else {
                    TableProviderFilterPushDown::Unsupported
                })
            })
            .collect()
    }

    async fn scan(
        &self,
        state: &dyn Session,
        projection: Option<&[usize]>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let Some(ref rrf_args) = self.rrf_args else {
            return exec_err!(
                "ReciprocalRankFusion has no stored args — cannot create physical plan"
            );
        };
        let mut df = self.rerank_and_fuse_df(rrf_args, filters, Self::query_time(state))?;

        // Also apply filters post-fusion as a safety net: pre-filters are
        // only injected into sub-queries whose schema contains the
        // referenced columns. If sub-queries have different schemas a
        // filter may be skipped for some, letting unfiltered rows leak
        // through the FULL JOIN. The post-fusion filter guarantees correctness.
        if let Some(post_filter) = filters.iter().cloned().reduce(Expr::and) {
            df = df.filter(post_filter)?;
        }

        if let Some(projection) = projection {
            df = df.select(
                self.schema()
                    .project(projection)?
                    .fields
                    .iter()
                    .map(|f| ident(f.name())),
            )?;
        }

        df.limit(0, limit)?.create_physical_plan().await
    }

    fn constraints(&self) -> Option<&datafusion::common::Constraints> {
        None
    }

    fn get_table_definition(&self) -> Option<&str> {
        None
    }

    fn get_logical_plan(
        &self,
    ) -> Option<std::borrow::Cow<'_, datafusion::logical_expr::LogicalPlan>> {
        None
    }

    fn get_column_default(&self, _column: &str) -> Option<&datafusion::prelude::Expr> {
        None
    }

    async fn scan_with_args<'a>(
        &self,
        state: &dyn datafusion::catalog::Session,
        args: datafusion::catalog::ScanArgs<'a>,
    ) -> Result<datafusion::catalog::ScanResult> {
        let filters = args.filters().unwrap_or(&[]);
        let projection = args.projection();
        let limit = args.limit();
        let plan = self.scan(state, projection, filters, limit).await?;
        Ok(datafusion::catalog::ScanResult::new(plan))
    }

    fn statistics(&self) -> Option<datafusion::common::Statistics> {
        None
    }

    async fn insert_into(
        &self,
        _state: &dyn datafusion::catalog::Session,
        _input: Arc<dyn datafusion::physical_plan::ExecutionPlan>,
        _insert_op: datafusion::logical_expr::dml::InsertOp,
    ) -> Result<Arc<dyn datafusion::physical_plan::ExecutionPlan>> {
        not_impl_err!("ReciprocalRankFusion does not support insert_into")
    }

    async fn delete_from(
        &self,
        _state: &dyn datafusion::catalog::Session,
        _filters: Vec<datafusion::prelude::Expr>,
    ) -> Result<Arc<dyn datafusion::physical_plan::ExecutionPlan>> {
        not_impl_err!("ReciprocalRankFusion does not support delete_from")
    }

    async fn update(
        &self,
        _state: &dyn datafusion::catalog::Session,
        _assignments: Vec<(String, datafusion::prelude::Expr)>,
        _filters: Vec<datafusion::prelude::Expr>,
    ) -> Result<Arc<dyn datafusion::physical_plan::ExecutionPlan>> {
        not_impl_err!("ReciprocalRankFusion does not support update")
    }

    async fn truncate(
        &self,
        _state: &dyn datafusion::catalog::Session,
    ) -> Result<Arc<dyn datafusion::physical_plan::ExecutionPlan>> {
        not_impl_err!("ReciprocalRankFusion does not support truncate")
    }

    async fn merge_into(
        &self,
        _state: &dyn datafusion::catalog::Session,
        _source: Arc<dyn datafusion::physical_plan::ExecutionPlan>,
        _merge_schema: datafusion::common::DFSchemaRef,
        _on: datafusion::prelude::Expr,
        _clauses: Vec<datafusion::logical_expr::dml::MergeIntoClause>,
    ) -> Result<Arc<dyn datafusion::physical_plan::ExecutionPlan>> {
        not_impl_err!("ReciprocalRankFusion does not support merge_into")
    }
}

#[cfg(test)]
mod tests {
    use crate::rrf::RecencyDecay;
    use crate::rrf::ReciprocalRankFusion;
    use crate::rrf::ReciprocalRankFusionArgs;
    use crate::rrf::{RRF_MAX_SOURCES, SIGNATURE};
    use arrow::array::{Float64Array, StringArray, TimestampSecondArray};
    use arrow::record_batch::RecordBatch;
    use datafusion::arrow::datatypes::DataType;
    use datafusion::arrow::util::pretty::pretty_format_batches;
    use datafusion::catalog::{MemTable, TableFunctionImpl, TableProvider};

    use datafusion::logical_expr::Expr;
    use datafusion::logical_expr::expr::FieldMetadata;
    use datafusion::logical_expr::{ColumnarValue, Volatility, create_udf};
    use datafusion::prelude::{SessionContext, coalesce};
    use datafusion::scalar::ScalarValue;
    use datafusion_expr::expr::ScalarFunction;
    use datafusion_expr::{col, lit};
    use runtime_proto::rrf_nested_query::Query;
    use std::collections::BTreeMap;
    use std::sync::Arc;
    use std::time::{Duration, UNIX_EPOCH};

    macro_rules! spice_named_lit {
        ($name:literal, $value:expr) => {{
            let scalar_value = ScalarValue::from($value);
            let spice_metadata = FieldMetadata::new(BTreeMap::from([(
                "spice.parameter_name".to_string(),
                $name.to_string(),
            )]));
            Expr::Literal(scalar_value, Some(spice_metadata))
        }};
    }

    fn col_expr(name: &str) -> Expr {
        Expr::Column(datafusion::common::Column::new_unqualified(name))
    }

    fn lit_str(s: &str) -> Expr {
        lit(s)
    }

    fn named_arg(name: &str, value: impl Into<ScalarValue>) -> Expr {
        let meta = FieldMetadata::new(BTreeMap::from([(
            "spice.parameter_name".to_string(),
            name.to_string(),
        )]));
        Expr::Literal(value.into(), Some(meta))
    }

    fn vector_search_expr(table: &str, query: &str) -> Expr {
        let stub_udf = create_udf(
            "vector_search",
            vec![],
            DataType::Utf8,
            Volatility::Stable,
            Arc::new(|_| {
                Ok(ColumnarValue::Scalar(ScalarValue::Utf8(Some(
                    "stub".to_string(),
                ))))
            }),
        );
        Expr::ScalarFunction(ScalarFunction::new_udf(
            Arc::new(stub_udf),
            vec![col_expr(table), lit_str(query)],
        ))
    }

    fn text_search_expr(table: &str, query: &str) -> Expr {
        let stub_udf = create_udf(
            "text_search",
            vec![],
            DataType::Utf8,
            Volatility::Stable,
            Arc::new(|_| {
                Ok(ColumnarValue::Scalar(ScalarValue::Utf8(Some(
                    "stub".to_string(),
                ))))
            }),
        );
        Expr::ScalarFunction(ScalarFunction::new_udf(
            Arc::new(stub_udf),
            vec![col_expr(table), lit_str(query)],
        ))
    }

    #[test]
    fn test_parse_argument_exprs() {
        // Empty call
        let result = ReciprocalRankFusionArgs::from_udtf_exprs(&[]);

        assert!(
            result
                .as_ref()
                .is_err_and(|e| e.to_string().contains("at least 2")),
            "Expected 'at least 2' in error message, got: {result:?}"
        );

        // Single search query - should fail
        let result =
            ReciprocalRankFusionArgs::from_udtf_exprs(&[vector_search_expr("foo", "query")]);
        assert!(result.is_err(), "Expected error for single search query");

        // Two search queries - should succeed
        let result = ReciprocalRankFusionArgs::from_udtf_exprs(&[
            vector_search_expr("foo", "query1"),
            vector_search_expr("foo", "query2"),
        ]);
        assert!(result.is_ok(), "Expected success for two search queries");

        // Two queries with named args - should succeed
        let result = ReciprocalRankFusionArgs::from_udtf_exprs(&[
            vector_search_expr("foo", "query1"),
            vector_search_expr("foo", "query2"),
            spice_named_lit!("k", 42.0f64),
        ]);

        let parsed = result.expect("Expected success for two queries with named args");
        assert_eq!(parsed.k, 42.0);
        assert_eq!(parsed.search_udtf_exprs.len(), 2);
    }

    #[test]
    fn test_parse_join_key() {
        let result = ReciprocalRankFusionArgs::from_udtf_exprs(&[
            vector_search_expr("foo", "query1"),
            text_search_expr("foo", "query2"),
            spice_named_lit!("join_key", "id"),
        ]);
        let parsed = result.expect("Expected success");
        // The argument's value names the column the fused results are joined on.
        assert_eq!(parsed.join_key, Some(col_expr("id")));
    }

    #[test]
    fn test_parse_time_column() {
        let result = ReciprocalRankFusionArgs::from_udtf_exprs(&[
            vector_search_expr("foo", "query1"),
            text_search_expr("foo", "query2"),
            spice_named_lit!("time_column", "created_at"),
        ]);

        let parsed = result.expect("Expected success");
        // The argument's value names the column recency decay reads.
        assert_eq!(parsed.time_column, Some(col_expr("created_at")));
    }

    #[test]
    fn test_parse_limit() {
        let result = ReciprocalRankFusionArgs::from_udtf_exprs(&[
            vector_search_expr("foo", "query1"),
            text_search_expr("foo", "query2"),
            named_arg("limit", ScalarValue::UInt64(Some(10))),
        ]);
        let parsed = result.expect("Expected success");
        assert_eq!(parsed.limit, Some(10));
    }

    #[test]
    fn test_parse_rank_weight() {
        // rank_weight is a sub-query arg, not a top-level named arg
        let stub_udf = create_udf(
            "vector_search",
            vec![],
            DataType::Utf8,
            Volatility::Stable,
            Arc::new(|_| {
                Ok(ColumnarValue::Scalar(ScalarValue::Utf8(Some(
                    "stub".to_string(),
                ))))
            }),
        );
        let vs_with_weight = Expr::ScalarFunction(ScalarFunction::new_udf(
            Arc::new(stub_udf),
            vec![
                col_expr("foo"),
                lit_str("query"),
                spice_named_lit!("rank_weight", 2.5f64),
            ],
        ));

        let result = ReciprocalRankFusionArgs::from_udtf_exprs(&[
            vs_with_weight,
            vector_search_expr("foo", "query2"),
        ]);
        let parsed = result.expect("Expected success");
        assert_eq!(
            parsed.rrf_subquery_arguments[0].rank_weight,
            Some(2.5),
            "rank_weight should be 2.5"
        );
    }

    #[test]
    fn nested_search_keeps_its_named_arguments() {
        let with_named_args = |expr: Expr, named_args: Vec<Expr>| {
            let Expr::ScalarFunction(mut search) = expr else {
                panic!("search stubs are scalar functions");
            };
            search.args.extend(named_args);
            Expr::ScalarFunction(search)
        };

        let parsed = ReciprocalRankFusionArgs::from_udtf_exprs(&[
            with_named_args(
                vector_search_expr("foo", "query"),
                vec![
                    named_arg("limit", ScalarValue::Int64(Some(5))),
                    named_arg("include_score", false),
                    named_arg("distance_metric", "l2"),
                    named_arg("rank_weight", 2.5f64),
                ],
            ),
            with_named_args(
                text_search_expr("foo", "query"),
                vec![named_arg("limit", ScalarValue::Int64(Some(7)))],
            ),
        ])
        .expect("Expected success");
        let queries = parsed
            .to_serializable()
            .expect("Expected serializable args")
            .queries;

        let Some(Query::VectorSearch(vector_search)) = &queries[0].query else {
            panic!("Expected a vector_search query, got {:?}", queries[0]);
        };
        let vector_args = vector_search.args.as_ref().expect("vector_search args");
        assert_eq!(vector_args.limit, Some(5));
        assert_eq!(vector_args.include_score, Some(false));
        assert_eq!(vector_args.distance_metric.as_deref(), Some("l2"));
        assert_eq!(vector_search.rank_weight, Some(2.5));

        let Some(Query::TextSearch(text_search)) = &queries[1].query else {
            panic!("Expected a text_search query, got {:?}", queries[1]);
        };
        assert_eq!(
            text_search.args.as_ref().and_then(|args| args.limit),
            Some(7)
        );
    }

    #[test]
    fn scalar_stub_declares_named_arguments() {
        let parameter_names = SIGNATURE
            .parameter_names
            .as_ref()
            .expect("rrf scalar stub should declare named parameters");
        assert!(parameter_names.iter().any(|name| name == "join_key"));
        assert!(parameter_names.iter().any(|name| name == "rank_weight"));
    }

    #[tokio::test]
    async fn nested_rrf_named_arguments_do_not_fail_signature_validation() {
        let ctx = Arc::new(SessionContext::new());
        let stub = |name| {
            create_udf(
                name,
                vec![],
                DataType::Utf8,
                Volatility::Stable,
                Arc::new(|_| Ok(ColumnarValue::Scalar(ScalarValue::Utf8(None)))),
            )
        };
        ctx.register_udf(stub("vector_search"));
        ctx.register_udf(stub("text_search"));
        ctx.register_udf(ReciprocalRankFusion::from_ctx(&ctx).into());

        let error = ctx
            .state()
            .create_logical_plan(
                "SELECT rrf(vector_search('foo', 'query'), text_search('foo', 'query'), join_key => 'id')",
            )
            .await
            .expect_err("the scalar documentation stub must not be executable");
        assert!(
            !error
                .to_string()
                .contains("does not support named arguments")
        );
    }

    #[tokio::test]
    async fn nested_rrf_named_k_does_not_collide_with_positional_sources() {
        // Regression test: with only 2 leading positional search sources, `k`
        // (the 2nd entry in SIGNATURE's un-padded parameter list) used to land
        // in the same resolved slot as the 2nd positional source, producing
        // "Parameter 'k' specified multiple times" instead of accepting the call.
        let ctx = Arc::new(SessionContext::new());
        let stub = |name| {
            create_udf(
                name,
                vec![],
                DataType::Utf8,
                Volatility::Stable,
                Arc::new(|_| Ok(ColumnarValue::Scalar(ScalarValue::Utf8(None)))),
            )
        };
        ctx.register_udf(stub("vector_search"));
        ctx.register_udf(stub("text_search"));
        ctx.register_udf(ReciprocalRankFusion::from_ctx(&ctx).into());

        let error = ctx
            .state()
            .create_logical_plan(
                "SELECT rrf(vector_search('foo', 'query'), text_search('foo', 'query'), join_key => 'id', k => 60.0)",
            )
            .await
            .expect_err("the scalar documentation stub must not be executable");
        assert!(
            !error.to_string().contains("specified multiple times"),
            "named args must not collide with positional search sources, got: {error}"
        );
    }

    #[test]
    fn from_udtf_exprs_rejects_unreadable_named_args() {
        // `k => 'abc'` or `recency_decay => 5`-style values used to become the
        // default silently.
        let cases = [
            (
                named_arg("k", ScalarValue::Utf8(Some("abc".to_string()))),
                "'k' must be a number",
            ),
            (
                named_arg("k", ScalarValue::Float64(None)),
                "'k' must be a number",
            ),
            (
                named_arg("decay_constant", ScalarValue::Boolean(None)),
                "'decay_constant' must be a number",
            ),
        ];
        for (arg, expected) in cases {
            let error = ReciprocalRankFusionArgs::from_udtf_exprs(&[
                vector_search_expr("foo", "query1"),
                text_search_expr("foo", "query2"),
                arg,
            ])
            .expect_err("unreadable named argument must be rejected");
            assert!(
                error.to_string().contains(expected),
                "expected {expected:?} in {error}"
            );
        }
    }

    #[test]
    fn from_udtf_exprs_rejects_non_literal_rank_weight() {
        let meta = FieldMetadata::new(BTreeMap::from([(
            "spice.parameter_name".to_string(),
            "rank_weight".to_string(),
        )]));
        let weighted = match vector_search_expr("foo", "query1") {
            Expr::ScalarFunction(mut sf) => {
                sf.args
                    .push(col_expr("w").alias_with_metadata("rank_weight", Some(meta)));
                Expr::ScalarFunction(sf)
            }
            other => other,
        };
        let error = ReciprocalRankFusionArgs::from_udtf_exprs(&[
            weighted,
            text_search_expr("foo", "query2"),
        ])
        .expect_err("non-literal rank_weight must be rejected");
        assert!(
            error
                .to_string()
                .contains("'rank_weight' must be a number literal"),
            "got: {error}"
        );
    }

    #[test]
    fn parse_search_args_rejects_unreadable_optional_args() {
        let named = |name: &str| {
            let meta = FieldMetadata::new(BTreeMap::from([(
                "spice.parameter_name".to_string(),
                name.to_string(),
            )]));
            col_expr("k").alias_with_metadata(name, Some(meta))
        };
        let cases = [
            (
                Expr::Literal(ScalarValue::Float64(Some(1.5)), None),
                "optional arguments must be",
            ),
            (
                named("limit"),
                "named 'limit' argument must be an integer literal",
            ),
            (
                named("include_score"),
                "named 'include_score' argument must be a boolean literal",
            ),
            (
                named("distance_metric"),
                "named 'distance_metric' argument must be a string literal",
            ),
        ];
        for (arg, expected) in cases {
            let args = vec![col_expr("docs"), lit_str("q"), arg];
            let error = ReciprocalRankFusionArgs::parse_search_args(&args)
                .expect_err("unreadable optional argument must be rejected");
            assert!(
                error.to_string().contains(expected),
                "expected {expected:?} in {error}"
            );
        }
    }

    #[test]
    fn parse_search_args_accepts_literal_optional_args() {
        let args = vec![
            col_expr("docs"),
            lit_str("q"),
            col_expr("body"),
            Expr::Literal(ScalarValue::Int64(Some(5)), None),
            named_arg("include_score", ScalarValue::Boolean(Some(false))),
        ];
        let parsed =
            ReciprocalRankFusionArgs::parse_search_args(&args).expect("literal args parse");
        assert_eq!(parsed.2.as_deref(), Some("body"));
        assert_eq!(parsed.3, Some(5));
        assert_eq!(parsed.4, Some(false));
    }

    #[test]
    fn from_udtf_exprs_rejects_too_many_search_sources() {
        let sources = (0..=RRF_MAX_SOURCES)
            .map(|i| vector_search_expr("foo", &format!("query{i}")))
            .collect::<Vec<_>>();
        let error = ReciprocalRankFusionArgs::from_udtf_exprs(&sources)
            .expect_err("more than RRF_MAX_SOURCES search queries must be rejected");
        assert!(error.to_string().contains("supports at most"));
    }

    #[derive(Debug)]
    struct OneHit(Arc<MemTable>);

    impl TableFunctionImpl for OneHit {
        fn volatility(&self) -> Volatility {
            Volatility::Stable
        }

        fn call(&self, _args: &[Expr]) -> datafusion::common::Result<Arc<dyn TableProvider>> {
            Ok(Arc::clone(&self.0) as Arc<dyn TableProvider>)
        }
    }

    /// `rrf` is declared stable, so the recency boost of every scan in a query
    /// must measure age from the same instant.
    #[tokio::test]
    async fn recency_is_measured_from_the_start_of_the_query() {
        const ROW_TIME_SECS: u64 = 1_700_000_000;
        let schema = Arc::new(arrow_schema::Schema::new(vec![
            arrow_schema::Field::new("id", DataType::Utf8, false),
            arrow_schema::Field::new(
                "seen",
                DataType::Timestamp(arrow_schema::TimeUnit::Second, None),
                false,
            ),
            arrow_schema::Field::new("_score", DataType::Float64, false),
        ]));
        let hit = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(StringArray::from(vec!["A"])),
                Arc::new(TimestampSecondArray::from(vec![
                    i64::try_from(ROW_TIME_SECS).expect("in range"),
                ])),
                Arc::new(Float64Array::from(vec![0.9])),
            ],
        )
        .expect("valid batch");
        let hits = Arc::new(MemTable::try_new(schema, vec![vec![hit]]).expect("valid memtable"));
        let ctx = Arc::new(SessionContext::new());
        for name in ["vector_search", "text_search"] {
            ctx.register_udtf(name, Arc::new(OneHit(Arc::clone(&hits))));
        }
        let provider = ReciprocalRankFusion::from_ctx(&ctx)
            .call_with_args(datafusion::catalog::TableFunctionArgs::new(
                &[
                    vector_search_expr("foo", "query"),
                    text_search_expr("foo", "query"),
                    named_arg("join_key", "id"),
                    named_arg("time_column", "seen"),
                    named_arg("recency_decay", "linear"),
                    named_arg("decay_window_secs", 100.0),
                ],
                &ctx.state(),
            ))
            .expect("rrf plans");

        let score_column = provider
            .schema()
            .index_of(super::RRF_FUSED_SCORE_COLUMN_NAME)
            .expect("a fused score");

        // Two sources rank the row first: 2 / (60 + 1), times 1 - age / 100.
        for (age_secs, expected) in [(0_u64, 2.0 / 61.0), (50, 1.0 / 61.0), (100, 0.0)] {
            let mut state = ctx.state();
            let started = UNIX_EPOCH + Duration::from_secs(ROW_TIME_SECS + age_secs);
            state.execution_props_mut().query_execution_start_time = Some(started.into());
            let plan = provider
                .scan(&state, Some(&[score_column]), &[], None)
                .await
                .expect("rrf scans");
            let batches = datafusion::physical_plan::collect(plan, ctx.task_ctx())
                .await
                .expect("rrf runs");
            let [batch] = batches.as_slice() else {
                panic!("one row in one batch, got {batches:?}");
            };
            assert_eq!(batch.num_rows(), 1);
            let score = batch
                .column(0)
                .as_any()
                .downcast_ref::<Float64Array>()
                .expect("a float score")
                .value(0);
            assert!(
                (score - expected).abs() < 1e-12,
                "a row {age_secs}s old at the query's start scores {expected}, got {score}"
            );
        }
    }

    /// Chunked search returns the matching chunk in `_value` (and `text_search` in `_match`),
    /// which differs between subqueries for the same row.
    #[tokio::test]
    async fn the_row_id_ignores_search_output_columns() {
        let ctx = SessionContext::new();
        let schema = Arc::new(arrow_schema::Schema::new(vec![
            arrow_schema::Field::new("id", DataType::Utf8, false),
            arrow_schema::Field::new("_value", DataType::Utf8, false),
            arrow_schema::Field::new("_match", DataType::Utf8, false),
            arrow_schema::Field::new("_score", DataType::Float64, false),
        ]));
        let row_id = async |chunk: &str, matched: &str, score: f64| {
            let batch = RecordBatch::try_new(
                Arc::clone(&schema),
                vec![
                    Arc::new(StringArray::from(vec!["A"])),
                    Arc::new(StringArray::from(vec![chunk])),
                    Arc::new(StringArray::from(vec![matched])),
                    Arc::new(Float64Array::from(vec![score])),
                ],
            )
            .expect("valid batch");
            let batches =
                ReciprocalRankFusion::with_rrf_rowid(ctx.read_batch(batch).expect("a dataframe"))
                    .expect("a row id")
                    .select_columns(&[super::RRF_ROW_ID_COLUMN_NAME])
                    .expect("the row id column")
                    .collect()
                    .await
                    .expect("collect the row id");
            pretty_format_batches(&batches)
                .expect("format the row id")
                .to_string()
        };

        let first = row_id("chunk", "match", 0.9).await;
        assert_eq!(first, row_id("another chunk", "match", 0.4).await);
        assert_eq!(first, row_id("chunk", "another match", 0.4).await);
    }

    #[tokio::test]
    async fn fold_join_merges_rows_missing_from_search_0() {
        let ctx = SessionContext::new();
        let schema = Arc::new(arrow_schema::Schema::new(vec![
            arrow_schema::Field::new("id", DataType::Utf8, false),
            arrow_schema::Field::new("rank", DataType::Float64, false),
        ]));

        let make_table = |ids: Vec<&str>, ranks: Vec<f64>| {
            Arc::new(
                MemTable::try_new(
                    Arc::clone(&schema),
                    vec![vec![
                        RecordBatch::try_new(
                            Arc::clone(&schema),
                            vec![
                                Arc::new(StringArray::from(ids)),
                                Arc::new(Float64Array::from(ranks)),
                            ],
                        )
                        .expect("valid batch"),
                    ]],
                )
                .expect("valid memtable"),
            )
        };

        ctx.register_table("t0", make_table(vec!["A"], vec![1.0]))
            .expect("register t0");
        ctx.register_table("t1", make_table(vec!["B"], vec![1.0]))
            .expect("register t1");
        ctx.register_table("t2", make_table(vec!["B"], vec![2.0]))
            .expect("register t2");

        let joined = ReciprocalRankFusion::fold_join(
            ReciprocalRankFusion::fold_join(
                ctx.table("t0")
                    .await
                    .expect("t0 dataframe")
                    .alias("search_0")
                    .expect("alias search_0"),
                ctx.table("t1")
                    .await
                    .expect("t1 dataframe")
                    .alias("search_1")
                    .expect("alias search_1"),
                "id",
            )
            .expect("first fold join"),
            ctx.table("t2")
                .await
                .expect("t2 dataframe")
                .alias("search_2")
                .expect("alias search_2"),
            "id",
        )
        .expect("second fold join");

        let batches = joined
            .select(vec![
                coalesce(vec![
                    col("search_0.id"),
                    col("search_1.id"),
                    col("search_2.id"),
                ])
                .alias("id"),
            ])
            .expect("select coalesced id")
            .sort(vec![col("id").sort(true, true)])
            .expect("sort ids")
            .collect()
            .await
            .expect("collect joined rows");

        let formatted = pretty_format_batches(&batches)
            .expect("format joined rows")
            .to_string();
        assert_eq!(
            formatted,
            concat!(
                "+----+\n", "| id |\n", "+----+\n", "| A  |\n", "| B  |\n", "+----+"
            )
        );
    }

    #[tokio::test]
    async fn linear_recency_decay_uses_second_window() {
        let ctx = SessionContext::new();
        let fixed_now_epoch_secs = 1_000_000_i64;
        let decay_window_secs = 3_600.0;

        let boost_at_window = ReciprocalRankFusion::recency_boost_expr(
            RecencyDecay::Linear,
            None,
            86_400.0,
            Some(decay_window_secs),
            lit(fixed_now_epoch_secs),
            lit(fixed_now_epoch_secs - 3_600),
        )
        .alias("boost_at_window");
        let boost_halfway_through_window = ReciprocalRankFusion::recency_boost_expr(
            RecencyDecay::Linear,
            None,
            86_400.0,
            Some(decay_window_secs),
            lit(fixed_now_epoch_secs),
            lit(fixed_now_epoch_secs - 1_800),
        )
        .alias("boost_halfway_through_window");

        let batches = ctx
            .sql("SELECT 1")
            .await
            .expect("create single-row dataframe")
            .select(vec![boost_at_window, boost_halfway_through_window])
            .expect("select recency boosts")
            .collect()
            .await
            .expect("collect recency boosts");
        let boosts = &batches[0];
        let boost_at_window = boosts
            .column(0)
            .as_any()
            .downcast_ref::<Float64Array>()
            .expect("boost at window is a Float64 array")
            .value(0);
        let boost_halfway_through_window = boosts
            .column(1)
            .as_any()
            .downcast_ref::<Float64Array>()
            .expect("boost halfway through window is a Float64 array")
            .value(0);

        assert_eq!(boost_at_window, 0.0);
        assert_eq!(boost_halfway_through_window, 0.5);
    }
}
