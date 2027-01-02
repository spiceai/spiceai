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

//! Backend-flavored [`FunctionSupport`] deny-lists.
//!
//! `runtime_udfs_api` owns the registry and the backend-agnostic builders. The
//! deny-lists here are the ones that need a *dialect* to derive what a backend
//! can evaluate natively, which is why they live beside [`crate::dialect`]
//! rather than in the interface crate.

use std::sync::Arc;

use arrow::datatypes::DataType;
use arrow_tools::schema_evolution::is_widening_cast;
use datafusion::{
    common::DFSchema,
    logical_expr::{
        Expr, ExprSchemable as _, Operator, WindowFrameBound, WindowFrameUnits,
        expr::WindowFunctionDefinition,
    },
    scalar::ScalarValue,
};
use datafusion_table_providers::util::supported_functions::{ExpressionSupport, FunctionSupport};
use runtime_udfs_api::{FunctionSupportBuilder, datafusion_nested_function_names};

use crate::dialect::{is_text, is_written_alike_in_mysql, operand_type};

/// The [`FunctionSupport`] for `DuckDB` connectors and accelerators: allows
/// every function the `DuckDB` dialect can rewrite into native SQL (e.g.
/// `cosine_distance` → `array_cosine_distance`, `rand` → `random()`), derived
/// from the dialect so it tracks it automatically.
///
/// On top of that carve-out, the built-ins in [`DUCKDB_DENIED_BUILTINS`] are
/// denied outright — see there for which, and why.
#[must_use]
pub fn deny_spice_functions_for_duckdb() -> Arc<FunctionSupport> {
    Arc::new(deny_spice_functions_for_duckdb_table_providers())
}

/// `DuckDB` deny-list as a value, for
/// `DuckDBTableFactory::with_function_support`. See issue #10703.
///
/// Two layers, both derived from [`crate::dialect`] so they cannot drift from
/// what the dialect can actually render:
///
/// 1. the name carve-out, so the Spice functions the `DuckDB` dialect rewrites
///    into native SQL federate instead of being denied;
/// 2. a per-call check, because a *name* the dialect handles is not a *call*
///    the dialect can render. `regexp_replace(s, p, r, 'U')` has no `DuckDB`
///    rendering — `DuckDB` has no `U` flag — and without this check the
///    refusal reaches the user as a planning error for a query `DataFusion`
///    can answer locally (issue #13900). The check also gates the
///    `DataFusion` built-ins the dialect rewrites, whose untranslatable shapes
///    must stay local the same way.
#[must_use]
pub fn deny_spice_functions_for_duckdb_table_providers() -> FunctionSupport {
    duckdb_function_support()
}

/// The `DataFusion` built-ins `DuckDB` must not be handed, because `DuckDB`
/// cannot evaluate them faithfully: one has a function that looks like the one
/// asked for but answers a different question, and one has no such function at
/// all.
///
/// `regexp_match` returns the first match's *capture groups* as a list, and
/// NULL when nothing matches. `DuckDB` has no function with those semantics:
/// `regexp_extract(s, p, 0)` returns the whole match as a plain string, and the
/// empty string — not NULL — when nothing matches. Translating one into the
/// other answered a different question on both counts (issue #13809), so the
/// call now evaluates locally, above the federated scan, where `DataFusion`'s
/// own implementation runs. That is the same treatment, and for the same
/// reason, that `regexp_match` already gets for `BigQuery`
/// (see [`deny_spice_functions_for_bigquery_table_providers`]).
///
/// The idiom that only asks "does it match at all" —
/// `regexp_match(…) IS [NOT] NULL` — is rewritten into `regexp_like` by
/// [`crate::optimizer_rule::RegexpMatchNullCheckRewrite`], and `regexp_like`
/// the `DuckDB` dialect does render natively (`regexp_matches`), so that shape
/// keeps a boolean instead of a list either way.
///
/// `regexp_instr` is here for the plainer reason that `DuckDB` has no function
/// of that name and the dialect renders none, so a federated call failed
/// remotely with `Catalog Error: Scalar Function with name regexp_instr does not
/// exist!` — the unknown-function failure the deny-list exists to prevent
/// (issue #10703).
///
/// `regexp_like`, `regexp_replace` and `regexp_count` are the three
/// `DataFusion` regexp built-ins the dialect renders, and all three are
/// screened per call by the handler rather than by name: only a literal
/// pattern built from syntax RE2 and the kernel's `regex` crate read alike
/// renders, because the divergences are silent ones that change which rows
/// match (`regexp_like('xy١', '\d')` was `false` federated and `true` locally
/// — issue #14148).
/// `regexp_count` was here until its rendering was made NULL-preserving
/// (issue #13870); the call shapes it still cannot render faithfully are
/// refused by the handler and evaluated locally through the per-call check
/// below, not by name. A denied name is never advertised as native, which
/// [`crate::dialect::duckdb_native_function_names`] enforces should a handled
/// name ever join this list.
///
/// `to_char`, `to_unixtime` and `cardinality` are here because `DuckDB` either
/// has no function of that name (`to_char`, `to_unixtime`: `Scalar Function
/// with name to_char does not exist!`) or one that takes a different type
/// (`cardinality` is `DuckDB`'s map-size function and fails on a list with
/// `Cardinality can only operate on MAPs`). Each failed the whole query where
/// `DataFusion` answers it locally (measured on `DuckDB` v1.4.4).
pub const DUCKDB_DENIED_BUILTINS: &[&str] = &[
    crate::dialect::REGEXP_MATCH_NAME,
    crate::dialect::REGEXP_INSTR_NAME,
    "to_char",
    "to_unixtime",
    "cardinality",
];

/// The deny-list for a consumer that installs the `DuckDB` dialect but wants
/// the **plain** Spice deny-list rather than the `DuckDB` carve-out — today the
/// `DuckLake` catalog connector, which withholds the vector UDFs because the
/// dialect's `cosine_distance` rewrite is not value-preserving (issue #13728).
///
/// It still needs [`DUCKDB_DENIED_BUILTINS`]. Those are `DataFusion` built-ins,
/// so the plain deny-list does not withhold them, and the dialect is the
/// `DuckDB` one — which no longer renders `regexp_match` at all, so without this
/// the call would be unparsed under its `DataFusion` name and fail remotely as
/// an unknown function.
///
/// It also carries the same per-call gate [`duckdb_function_support`] does, for
/// the same reason and by the same route: the gate belongs in
/// [`FunctionSupportBuilder::scalar_call`] so `build` composes it with the live
/// user-function check, because `FunctionSupport::with_scalar_call_support`
/// would replace that check instead. Applying it after `build` at the call site
/// is what regressed #13726/#13868 on this route.
#[must_use]
pub fn deny_spice_functions_for_duckdb_dialect_without_carve_out() -> FunctionSupport {
    FunctionSupportBuilder::new()
        .deny_also(DUCKDB_DENIED_BUILTINS.iter().map(|n| (*n).to_string()))
        .scalar_call(Arc::new(crate::dialect::duckdb_can_translate))
        .aggregate_call(Arc::new(crate::dialect::duckdb_can_translate_aggregate))
        .window_call(Arc::new(crate::dialect::duckdb_can_translate_window))
        .renders_aggregate_order_by(crate::dialect::duckdb_renders_aggregate_order_by)
        .expression(Arc::new(duckdb_can_evaluate_expression))
        .build()
}

/// The one `DuckDB` policy both public accessors return, so the connector and
/// the accelerator cannot be given different pushdown rules.
fn duckdb_function_support() -> FunctionSupport {
    FunctionSupportBuilder::new()
        .native(&crate::dialect::duckdb_native_function_names())
        .deny_also(DUCKDB_DENIED_BUILTINS.iter().map(|n| (*n).to_string()))
        .scalar_call(Arc::new(crate::dialect::duckdb_can_translate))
        .aggregate_call(Arc::new(crate::dialect::duckdb_can_translate_aggregate))
        .window_call(Arc::new(crate::dialect::duckdb_can_translate_window))
        .renders_aggregate_order_by(crate::dialect::duckdb_renders_aggregate_order_by)
        .expression(Arc::new(duckdb_can_evaluate_expression))
        .build()
}

/// Whether `DuckDB` evaluates this non-function expression node the way
/// `DataFusion` does: neither the casts or decimal `/` the dialect refuses
/// ([`crate::dialect::duckdb_can_evaluate_expression`]), a decimal `avg`, nor
/// `x <> ALL (array)`.
///
/// `DuckDB`'s `avg` over a `DECIMAL` answers a `DOUBLE`, which carries about
/// 16 significant digits and rounds, where `DataFusion` divides the exact
/// decimal sum and truncates to `Decimal128(p + 4, s + 4)`. The double comes
/// back cast to that type, so at TPC-H scale it reads one unit high in the
/// last place, and for a large `DECIMAL(38, 2)` it is wrong in the integer
/// digits. A decimal `avg` therefore stays local (issue #14492). `DuckDB`'s
/// decimal `sum` is exact and keeps its pushdown. A decimal `/` is refused
/// by the dialect for the same `DOUBLE` reason.
#[must_use]
pub fn duckdb_can_evaluate_expression(expr: &Expr, schema: Option<&DFSchema>) -> bool {
    crate::dialect::duckdb_can_evaluate_expression(expr, schema)
        && !aggregates_a_decimal(expr, schema, &["avg"])
        && !is_not_equal_all(expr)
}

/// Whether `expr` is a planned `x <> ALL (array)`: a `CASE` that answers true for an empty
/// `array` and ends in `NOT array_eq_any(array, x)`. `DuckDB` would evaluate `x` too, and can
/// answer it differently.
fn is_not_equal_all(expr: &Expr) -> bool {
    fn array_of<'a>(expr: &'a Expr, name: &str) -> Option<&'a Expr> {
        match expr {
            Expr::ScalarFunction(call) if call.func.name() == name => call.args.first(),
            _ => None,
        }
    }
    let Expr::Case(case) = expr else {
        return false;
    };
    let Some(Expr::Not(negated)) = case.else_expr.as_deref() else {
        return false;
    };
    let Some(array) = array_of(negated, "array_eq_any") else {
        return false;
    };
    case.when_then_expr.iter().any(|(when, then)| {
        matches!(then.as_ref(), Expr::Literal(ScalarValue::Boolean(Some(true)), _))
            && matches!(when.as_ref(), Expr::BinaryExpr(test)
                if test.op == Operator::Eq
                    && array_of(&test.left, "array_length") == Some(array)
                    && matches!(test.right.as_ref(), Expr::Literal(ScalarValue::UInt64(Some(0)), _)))
    })
}

/// Whether `expr` is a call of one of the aggregates `names`, plain or as a
/// window function, over an operand that is a decimal or whose type cannot
/// be read (no scope), which is refused rather than assumed.
fn aggregates_a_decimal(expr: &Expr, schema: Option<&DFSchema>, names: &[&str]) -> bool {
    let (name, args) = match expr {
        Expr::AggregateFunction(aggregate) => (aggregate.func.name(), &aggregate.params.args),
        Expr::WindowFunction(window) => match &window.fun {
            WindowFunctionDefinition::AggregateUDF(aggregate) => {
                (aggregate.name(), &window.params.args)
            }
            WindowFunctionDefinition::WindowUDF(_) => return false,
        },
        _ => return false,
    };
    if !names
        .iter()
        .any(|candidate| name.eq_ignore_ascii_case(candidate))
    {
        return false;
    }
    let scope = schema.unwrap_or_else(|| DFSchema::empty_ref());
    args.iter().any(|arg| {
        arg.get_type(scope)
            .map_or(true, |data_type| data_type.is_decimal())
    })
}

/// The [`FunctionSupport`] for `BigQuery` over ADBC, as a value for
/// `AdbcTableFactory::with_function_support`.
///
/// Four layers. Function decisions are derived from [`crate::dialect`] so they
/// cannot drift from what the dialect can actually render; the expression
/// restriction records a `GoogleSQL` capability boundary:
///
/// 1. the name carve-out, so the JSON extraction functions the `BigQuery`
///    dialect rewrites into `JSON_VALUE` federate instead of being denied;
/// 2. a per-call check, because a carved-out *name* is not a carved-out *call*.
///    `json_get_int(doc, key_col)` is legal and has no `BigQuery` translation —
///    its JSON path argument must be a constant — and without this check that
///    call would federate and be unparsed verbatim, which is the
///    unknown-function failure the deny-list exists to prevent (issue #10703).
///    The check also gates the `DataFusion` built-ins the dialect rewrites
///    (e.g. `regexp_like` → `REGEXP_CONTAINS`), whose untranslatable shapes
///    must stay local the same way;
/// 3. case-insensitive [`Expr::Like`] is denied because `GoogleSQL` has no
///    `ILIKE` operator. Both positive and negated forms evaluate locally while
///    ordinary case-sensitive `LIKE` remains pushable;
/// 4. `regexp_match` is denied outright. `BigQuery` has no function of that
///    name — a federated call fails remotely with `Function not found:
///    regexp_match` — and no faithful rendering exists to rewrite it into: its
///    list-of-matches result has no `BigQuery` counterpart that survives the
///    result boundary (`BigQuery` documents that a NULL top-level `ARRAY`
///    comes back as an empty one, where `regexp_match` is NULL for a
///    non-matching row), and `REGEXP_EXTRACT` refuses a pattern with more than
///    one capturing group. The common reason to call it — a NULL-check asking
///    "does it match at all" — is rewritten into `regexp_like` before
///    the `BigQuery` capability check by
///    [`crate::optimizer_rule::RegexpMatchNullCheckRewrite`], which the dialect
///    *can* translate; every remaining shape evaluates locally above the
///    federated scan.
#[must_use]
pub fn deny_spice_functions_for_bigquery_table_providers() -> FunctionSupport {
    FunctionSupportBuilder::new()
        .native(&crate::dialect::bigquery_native_function_names())
        .deny_also([crate::dialect::REGEXP_MATCH_NAME.to_string()])
        .scalar_call(Arc::new(crate::dialect::bigquery_can_translate))
        .aggregate_call(Arc::new(crate::dialect::bigquery_can_translate_aggregate))
        .window_call(Arc::new(crate::dialect::bigquery_can_translate_window))
        .expression(Arc::new(bigquery_can_evaluate_expression))
        .build()
}

/// Whether `BigQuery` can evaluate this non-function expression shape without
/// changing `DataFusion` semantics.
///
/// `GoogleSQL` has case-sensitive `LIKE` but no `ILIKE`. Rewriting through
/// `LOWER` is not known to preserve Unicode, collation, pattern, and escape
/// semantics, so either positive or negated case-insensitive `LIKE` stays
/// local. Binary operator variants are intentionally outside this policy.
///
/// A cast from a fractional value into an integer stays local too: `BigQuery`
/// documents that it rounds one where `DataFusion` truncates
/// ([`crate::dialect::integer_cast_is_renderable`]).
///
/// So does a cast into a decimal scale past `BIGNUMERIC`, which `BigQuery`
/// rounds away silently ([`crate::dialect::bigquery_cast_is_renderable`]).
#[must_use]
pub fn bigquery_can_evaluate_expression(expr: &Expr, schema: Option<&DFSchema>) -> bool {
    !matches!(expr, Expr::Like(like) if like.case_insensitive)
        && crate::dialect::integer_cast_is_renderable(expr, schema)
        && crate::dialect::bigquery_cast_is_renderable(expr)
}

/// The per-expression gate for an engine reached through a generic driver,
/// keyed by the name the driver is configured with — an ADBC `adbc_driver`
/// value, or an ODBC profile — for a connector whose dialect is generic and
/// whose policy is therefore the plain deny-list. The gate is what keeps a
/// cast the engine evaluates differently from `DataFusion` (a fractional value
/// into an integer, which these engines round where `DataFusion` truncates)
/// out of the pushdown on that route too; without it the same statement
/// answered differently through ADBC or ODBC than through the engine's own
/// connector (issue #14482). `SQLite` is keyed for a different reason: it has
/// no date, time or interval types, so its gate also keeps every temporal value
/// local ([`sqlite_driver_can_evaluate_expression`]). `None` for an engine with
/// no such shape, or one this crate has no gate for, which keeps the plain
/// policy.
#[must_use]
pub fn expression_support_for_engine(engine: &str) -> Option<ExpressionSupport> {
    match engine {
        "bigquery" => Some(Arc::new(bigquery_can_evaluate_expression)),
        "duckdb" => Some(Arc::new(crate::dialect::duckdb_can_evaluate_expression)),
        "postgres" | "postgresql" => {
            Some(Arc::new(crate::dialect::postgres_can_evaluate_expression))
        }
        "mysql" => Some(Arc::new(crate::dialect::mysql_can_evaluate_expression)),
        "sqlite" => Some(Arc::new(sqlite_driver_can_evaluate_expression)),
        // Documented to round a fractional value cast into an integer, like the
        // engines above; the gate costs them only the cast's pushdown.
        // Both also read a string's timestamp differently than `DataFusion` (an
        // offset-free `TIMESTAMP_NTZ` / `timestamp` drops a string's offset).
        "snowflake" | "athena" => Some(Arc::new(|expr: &Expr, scope: Option<&DFSchema>| {
            crate::dialect::integer_cast_is_renderable(expr, scope)
                && crate::dialect::string_timestamp_cast_is_renderable(expr, scope)
        })),
        _ => None,
    }
}

/// `DataFusion` built-ins `SQLite` must not be handed.
///
/// `SQLite` has no unparser-dialect seam (`SqliteTable` hardcodes
/// `SqliteDialect`), so a name that is not faithful `SQLite` SQL cannot be
/// rewritten and must stay local:
///
/// * `btrim` — `SQLite` has no function of that name; a federated `trim`
///   fails with `no such function: btrim` (issue #13794).
/// * `upper` / `lower` — `SQLite` folds only ASCII, so `upper('Ångström')`
///   is `'ÅNGSTRöM'` federated and `'ÅNGSTRÖM'` locally.
/// * `concat` — `SQLite`'s `concat` skips a NULL argument (`'bob-'`); the
///   registered Spark `concat` returns NULL for the whole call. A `||`
///   rewrite would match, but there is no dialect seam to install one
///   (the same lever as `btrim`; option 1 of issue #13875).
/// * `to_hex`, `md5`, `sha256`, `encode`, `date_part`, `date_trunc`,
///   `regexp_like`, `regexp_replace`, `regexp_match`, `regexp_instr`,
///   `regexp_count` — `SQLite` has none of these, so a federated call
///   fails with `no such function` or, for `date_trunc`, a cast of the
///   truncated `'2026-01'` text back into a timestamp.
/// * `strpos` (and its aliases `instr` and `position`) — `SQLite` names it
///   `instr`, so a federated call fails with `no such function: strpos`.
///
/// Aggregates (only [`SQLITE_AGGREGATES`] federate), windows, `LIKE` / `ILIKE`
/// and `ROLLUP` / `CUBE` / `GROUPING SETS` are not names the scalar deny-list
/// can see; they are gated by [`sqlite_can_translate_aggregate`],
/// [`sqlite_can_translate_window`] and [`sqlite_can_evaluate_expression`].
pub const SQLITE_DENIED_BUILTINS: &[&str] = &[
    crate::dialect::BTRIM_NAME,
    "upper",
    "lower",
    "concat",
    "to_hex",
    "md5",
    "sha256",
    "encode",
    "date_part",
    "date_trunc",
    "strpos",
    crate::dialect::REGEXP_LIKE_NAME,
    crate::dialect::REGEXP_REPLACE_NAME,
    crate::dialect::REGEXP_MATCH_NAME,
    crate::dialect::REGEXP_INSTR_NAME,
    crate::dialect::REGEXP_COUNT_NAME,
];

/// `SQLite`-flavored deny-list as a value, for
/// `SqliteTableProviderFactory::with_function_support`.
///
/// Every Spice function, plus [`SQLITE_DENIED_BUILTINS`]. `SQLite`'s unparser
/// dialect is constructed inside `datafusion-table-providers` with no seam to
/// install a rewrite through, so each denied name evaluates locally above the
/// federated scan instead. That costs the pushdown for those plans and returns
/// the right rows, which is the trade the deny-list exists to make.
///
/// Casts, `LIKE`/`ILIKE`, grouping sets and decimal aggregates are gated by
/// [`sqlite_can_evaluate_expression`]. Aggregates and windows `SQLite` cannot
/// evaluate are gated by [`sqlite_can_translate_aggregate`] and
/// [`sqlite_can_translate_window`].
#[must_use]
pub fn deny_spice_functions_for_sqlite_table_providers() -> FunctionSupport {
    FunctionSupportBuilder::new()
        .deny_also(SQLITE_DENIED_BUILTINS.iter().map(|n| (*n).to_string()))
        .aggregate_call(Arc::new(sqlite_can_translate_aggregate))
        .window_call(Arc::new(sqlite_can_translate_window))
        .expression(Arc::new(sqlite_can_evaluate_expression))
        .build()
}

/// The aggregates `SQLite` evaluates the way `DataFusion` does. It is an
/// allow-list, so an aggregate nobody has checked against `SQLite` stays local.
///
/// `SQLite` has no function for most of `DataFusion`'s aggregates — `stddev`,
/// `var_pop`, `corr`, `bool_and`, `bit_and`, `median`, `approx_distinct`,
/// `array_agg` and `grouping` among them — and the accelerator registers none,
/// so a federated call fails with `no such function`. `first_value`,
/// `last_value` and `nth_value` exist in `SQLite` only as window functions, so as
/// an aggregate they fail with `misuse of window function`. `string_agg` exists,
/// as an alias of `group_concat`, but stays local: it has no `DISTINCT`/`ORDER
/// BY` contract matching `DataFusion`'s.
///
/// Each of the five takes at most one argument in `SQLite`.
/// [`sqlite_can_translate_aggregate`] holds them to that, because `DataFusion`
/// answers a two-argument `count(a, b)`, while `SQLite` fails it with
/// `wrong number of arguments`. A decimal `sum` or `avg` stays local too, by
/// operand type rather than name: [`sqlite_can_evaluate_expression`] refuses it
/// (issue #14492).
const SQLITE_AGGREGATES: &[&str] = &["count", "sum", "avg", "min", "max"];

/// The window functions `SQLite` has, all of `DataFusion`'s built-in ones, which
/// answer the way `DataFusion`'s do while nulls are respected (see
/// [`sqlite_can_translate_window`]).
const SQLITE_WINDOW_FUNCTIONS: &[&str] = &[
    "row_number",
    "rank",
    "dense_rank",
    "percent_rank",
    "cume_dist",
    "ntile",
    "lag",
    "lead",
    "first_value",
    "last_value",
    "nth_value",
];

/// Whether this aggregate call can be handed to `SQLite`: one of
/// [`SQLITE_AGGREGATES`], with at most one argument.
#[must_use]
pub fn sqlite_can_translate_aggregate(
    call: &datafusion::logical_expr::expr::AggregateFunction,
) -> bool {
    call.params.args.len() <= 1 && names_one_of(call.func.name(), SQLITE_AGGREGATES)
}

/// Whether this window call can be handed to `SQLite`: one of
/// [`SQLITE_WINDOW_FUNCTIONS`], or an aggregate [`sqlite_can_translate_aggregate`]
/// admits, which `SQLite` runs over a window too. `stddev(x) OVER (…)` fails
/// remotely just as `stddev(x)` does.
///
/// A `DISTINCT` window stays local as well: `SQLite` refuses one ("DISTINCT is
/// not supported for window functions"). A window with `IGNORE NULLS`, which the
/// unparser does not render, is refused for every backend by
/// `runtime_udfs_api::window_clauses_survive_unparsing`.
#[must_use]
pub fn sqlite_can_translate_window(call: &datafusion::logical_expr::expr::WindowFunction) -> bool {
    if call.params.distinct {
        return false;
    }
    let name = call.fun.name();
    names_one_of(name, SQLITE_WINDOW_FUNCTIONS)
        || (call.params.args.len() <= 1 && names_one_of(name, SQLITE_AGGREGATES))
}

fn names_one_of(name: &str, names: &[&str]) -> bool {
    names.iter().any(|listed| name.eq_ignore_ascii_case(listed))
}

/// Whether `SQLite` evaluates this non-function expression node the way
/// `DataFusion` does.
///
/// `SQLite` has no `TRY_CAST`, so a federated one fails the query with a
/// syntax error; it always stays local (issue #14398).
///
/// `SQLite`'s `CAST` never fails: it converts the longest numeric prefix of
/// its operand and answers `0` when there is none, and saturates a float too
/// large for an integer. `DataFusion` refuses those values, so a federated cast
/// answers rows where the local query raises — `CAST('abc' AS BIGINT)` is `0`,
/// `CAST('12abc' AS BIGINT)` is `12`, `CAST(1e30 AS BIGINT)` is
/// `9223372036854775807`, and every binary value casts to `0`. In a filter the
/// wrong value then selects rows. The formatting of a cast into text differs
/// too (`1.0e+30` for `1e30`, `1` for `true`), and a binary value cast into
/// text is not validated as UTF-8, so a filter over it matches bytes
/// `DataFusion` refuses. A `SQLite` accelerator stores dates and timestamps
/// in its own representation, and a cast between them selects different rows.
///
/// So a cast federates only when it is one `SQLite` is known to evaluate the
/// same way — see [`sqlite_cast_is_faithful`] — and every other cast stays
/// local, which costs the pushdown and cannot return a wrong row. An operand
/// whose type cannot be read (no scope) is refused rather than assumed. A
/// literal carries its own type; a date literal is the one literal shape
/// admitted beyond that set (see [`sqlite_date_literal_is_canonical`]).
#[must_use]
pub fn sqlite_can_evaluate_expression(expr: &Expr, schema: Option<&DFSchema>) -> bool {
    match expr {
        // `TRY_CAST` is not SQLite SQL (issue #14398). `LIKE` folds ASCII
        // case (`'alice' LIKE '%ALICE%'` is true) and `ILIKE` does not exist,
        // so both Like forms stay local rather than matching the wrong rows
        // or failing remotely. SQLite has no `ROLLUP`, `CUBE` or
        // `GROUPING SETS` (`no such function: ROLLUP`). SQLite has no
        // `IS [NOT] UNKNOWN` and reads `UNKNOWN` as a column name, so the
        // query fails with `no such column: UNKNOWN`.
        Expr::TryCast(_)
        | Expr::Like(_)
        | Expr::GroupingSet(_)
        | Expr::IsUnknown(_)
        | Expr::IsNotUnknown(_) => false,
        // SQLite has no decimal type: it stores a decimal as a REAL or an
        // INTEGER and computes `avg` and `sum` over it in floating point or in
        // 64-bit integers. `avg` reads one unit high in the last place against
        // DataFusion's truncating decimal division, and a `sum` past `i64`
        // fails with `integer overflow`, so both stay local (issue #14492).
        Expr::AggregateFunction(_) | Expr::WindowFunction(_) => {
            !aggregates_a_decimal(expr, schema, &["avg", "sum"])
        }
        Expr::Cast(cast) => {
            let to = cast.field.data_type();
            if let Expr::Literal(value, _) = cast.expr.as_ref() {
                return sqlite_cast_is_faithful(&value.data_type(), to)
                    || sqlite_date_literal_is_canonical(value, to);
            }
            cast.expr
                .get_type(schema.unwrap_or_else(|| DFSchema::empty_ref()))
                .is_ok_and(|from| sqlite_cast_is_faithful(&from, to))
        }
        // `SQLite` stores a decimal as a `REAL` and computes `/` in floating
        // point, so a decimal `/` stays local for the same reason `DuckDB`'s
        // does ([`crate::dialect::divides_a_decimal`]). Integer `/` is
        // integer division and keeps its pushdown.
        Expr::BinaryExpr(_) => !crate::dialect::divides_a_decimal(expr, schema),
        _ => true,
    }
}

/// Whether `SQLite` evaluates this expression node the way `DataFusion` does
/// when the SQL reaches it through a generic driver — an ADBC `sqlite` driver,
/// or an ODBC `SQLite` profile — rather than through Spice's own `SQLite`
/// connector.
///
/// Everything [`sqlite_can_evaluate_expression`] refuses, for the same reasons,
/// and every date, time, timestamp, duration or interval value besides. `SQLite`
/// has none of those types. The ADBC route unparses with the generic dialect,
/// which renders `TIMESTAMP '2026-01-30 23:00:00'` as
/// `CAST('2026-01-30 23:00:00' AS TIMESTAMP)`: `SQLite` gives that cast NUMERIC
/// affinity and answers the integer `2026`, and since every text value compares
/// greater than every number, a filter against it selects every row (issue
/// #14753). A `DATE` literal becomes `2026` the same way, so the canonical date
/// literal [`sqlite_can_evaluate_expression`] admits — safe only where the
/// `SQLite` dialect renders it as text — is refused here. An interval renders as
/// `INTERVAL '1 HOURS'`, which `SQLite` cannot parse (issue #14754). Each of
/// these stays local, where `DataFusion` evaluates it over the values the driver
/// returns.
#[must_use]
pub fn sqlite_driver_can_evaluate_expression(expr: &Expr, schema: Option<&DFSchema>) -> bool {
    match expr {
        Expr::Literal(value, _) => !value.data_type().is_temporal(),
        Expr::Cast(cast) if cast.field.data_type().is_temporal() => false,
        _ => sqlite_can_evaluate_expression(expr, schema),
    }
}

/// Whether a string literal cast into a date is one `SQLite` compares the way
/// `DataFusion` does.
///
/// `DATE '1994-01-01'` reaches federation as a cast of a string literal, which
/// the `SQLite` dialect renders as `CAST('1994-01-01' AS TEXT)`: the string
/// itself, compared as text against the stored `YYYY-MM-DD` values. That is
/// the same comparison exactly when the literal is already written in that
/// form. `DataFusion` also parses `'1994-1-5'` as 1994-01-05, which as text
/// matches no stored date, so a literal in any other spelling stays local.
fn sqlite_date_literal_is_canonical(value: &ScalarValue, to: &DataType) -> bool {
    let (Some(Some(literal)), DataType::Date32) = (value.try_as_str(), to) else {
        return false;
    };
    value
        .cast_to(&DataType::Date32)
        .and_then(|date| date.cast_to(&DataType::Utf8))
        .is_ok_and(|canonical| canonical.try_as_str() == Some(Some(literal)))
}

/// The casts `SQLite` evaluates exactly as `DataFusion` does: between string
/// types, between binary types, an integer widened to an integer that holds
/// every value of it, an integer or `Float32` to `Float64`, and an integer
/// into text.
fn sqlite_cast_is_faithful(from: &DataType, to: &DataType) -> bool {
    if from == to || (from.is_string() && to.is_string()) || (from.is_binary() && to.is_binary()) {
        return true;
    }
    if from.is_integer() {
        // Lossless widening, and only into an integer: `is_widening_cast` also
        // admits floats, which SQLite stores as a double whatever the width.
        return to.is_string()
            || *to == DataType::Float64
            || (to.is_integer() && is_widening_cast(from, to));
    }
    *from == DataType::Float32 && *to == DataType::Float64
}

/// The functions of numbers `MySQL` evaluates the way `DataFusion` does.
/// [`mysql_can_translate`] adds the functions that depend on their arguments. It is
/// an allow-list, so a function nobody has checked against `MySQL` stays local.
/// Checked on `MySQL` 9.7.
///
/// Notable absences, each with a function of that name in `MySQL`:
///
/// * `greatest` and `least`: `MySQL` answers NULL when any argument is NULL,
///   where `DataFusion` ignores the NULL.
/// * `ln`, `log2`, `log10`, `sqrt`, `asin`, `acos` and `power`: outside the
///   function's domain `MySQL` answers NULL or fails, where `DataFusion` answers
///   `NaN` or fails. One-argument `log` is the natural logarithm there.
/// * `ascii`: the first byte, where `DataFusion` answers the code point.
/// * `lpad`, `rpad` and `repeat`: a negative length is NULL or a type Spice
///   cannot read.
/// * `md5`: `MySQL` 9.7 has it only as an optional component.
/// * `regexp_like`: `MySQL` matches in the column's collation.
/// * `from_unixtime`: NULL before 1970.
/// * `version`: `MySQL` answers with its own version.
const MYSQL_NUMERIC_FUNCTIONS: &[&str] = &[
    "abs", "atan", "atan2", "cos", "degrees", "radians", "sin", "tan",
];

/// The functions of text `MySQL` evaluates the way `DataFusion` does. An argument
/// of another type is not text yet when a query is federated, and `MySQL` writes
/// it differently: `reverse(true)` is `1` there.
const MYSQL_TEXT_FUNCTIONS: &[&str] = &["character_length", "lower", "replace", "reverse", "upper"];

/// The `date_part` fields the unparser writes as an `EXTRACT` that `MySQL`
/// reads alike.
const MYSQL_DATE_PART_FIELDS: &[&str] = &["year", "month", "day", "hour", "minute", "second"];

/// Whether `expr` is an integer literal of at least `least`.
fn is_an_integer_from(expr: &Expr, least: i64) -> bool {
    matches!(expr, Expr::Literal(ScalarValue::Int64(Some(value)), _) if *value >= least)
}

/// Whether this scalar call can be handed to `MySQL`: one of
/// [`MYSQL_NUMERIC_FUNCTIONS`] or [`MYSQL_TEXT_FUNCTIONS`] over that type, or a call
/// whose arguments `MySQL` reads alike.
///
/// * `substr` counts a start below 1 from the end there, and answers `''` for 0.
/// * `left` and `right` answer `''` for a negative count, where `DataFusion`
///   drops that many characters from the other end.
/// * `ltrim` and `rtrim` take no second argument.
/// * `round` takes a tie in a `DOUBLE` to the nearest even number.
/// * `ceil` and `floor` keep every digit of an integer, where `DataFusion` reads it
///   as a float, which holds 53 bits.
/// * `octet_length` and `bit_length` count the bytes of the column's character set,
///   and Spice reads text as UTF-8.
/// * `concat` and `concat_ws` write a float or a timestamp as other text, for the
///   reason [`crate::dialect::mysql_can_evaluate_expression`] gives for a cast.
/// * `nullif` compares text in the column's collation, and text with a number, or
///   a decimal with a float, as `DOUBLE`.
/// * `coalesce` of text and a number is text there, and of a decimal and a float a
///   `DOUBLE`, where `DataFusion` answers a decimal.
/// * `date_part` of the difference of two timestamps reads a number there.
fn mysql_can_translate(
    call: &datafusion::logical_expr::expr::ScalarFunction,
    scope: Option<&DFSchema>,
) -> bool {
    let scope = scope.unwrap_or_else(|| DFSchema::empty_ref());
    let operand_is = |operand: &Expr, accepts: fn(&DataType) -> bool| {
        operand_type(operand, scope).is_some_and(|data_type| accepts(&data_type))
    };
    let text = |operand: &Expr| operand_is(operand, is_text);
    match (call.func.name(), call.args.as_slice()) {
        ("substr", [value, start]) => text(value) && is_an_integer_from(start, 1),
        ("substr", [value, start, length]) => {
            text(value) && is_an_integer_from(start, 1) && is_an_integer_from(length, 0)
        }
        ("left" | "right", [value, count]) => text(value) && is_an_integer_from(count, 0),
        ("ltrim" | "rtrim", [value]) => text(value),
        ("round", [value] | [value, Expr::Literal(..)]) => operand_is(value, |data_type| {
            data_type.is_decimal() || data_type.is_signed_integer()
        }),
        ("ceil" | "floor", [value]) => operand_is(value, |data_type| {
            data_type.is_decimal() || data_type.is_floating()
        }),
        ("octet_length" | "bit_length", [value]) => operand_is(value, DataType::is_binary),
        ("concat" | "concat_ws", args) => {
            !args.is_empty()
                && args
                    .iter()
                    .all(|arg| operand_is(arg, is_written_alike_in_mysql))
        }
        ("nullif", [value, other]) => {
            let (Some(value), Some(other)) =
                (operand_type(value, scope), operand_type(other, scope))
            else {
                return false;
            };
            (value.is_integer() && other.is_integer()) || (value == other && !value.is_string())
        }
        ("coalesce", args) => {
            let is_text_or_null =
                |arg: &Expr| operand_is(arg, |data_type| is_text(data_type) || data_type.is_null());
            args.iter().all(is_text_or_null)
                || !(args.iter().any(text)
                    || (args.iter().any(|arg| operand_is(arg, DataType::is_decimal))
                        && args
                            .iter()
                            .any(|arg| operand_is(arg, DataType::is_floating))))
        }
        ("date_part", [Expr::Literal(field, _), source]) => {
            field
                .try_as_str()
                .flatten()
                .is_some_and(|field| names_one_of(field, MYSQL_DATE_PART_FIELDS))
                && operand_is(source, |data_type| {
                    matches!(
                        data_type,
                        DataType::Timestamp(..) | DataType::Date32 | DataType::Date64
                    )
                })
        }
        ("pi" | "random", _) => true,
        ("length", [value]) => operand_is(value, |data_type| {
            is_text(data_type) || data_type.is_binary()
        }),
        (name, args) if names_one_of(name, MYSQL_NUMERIC_FUNCTIONS) => {
            args.iter().all(|arg| operand_is(arg, DataType::is_numeric))
        }
        (name, args) => names_one_of(name, MYSQL_TEXT_FUNCTIONS) && args.iter().all(text),
    }
}

/// The aggregates `MySQL` evaluates the way `DataFusion` does. It is an
/// allow-list, so an aggregate nobody has checked stays local.
///
/// `any_value` is absent, because `MySQL` does not aggregate for it: without a
/// `GROUP BY` it answers a row for each row of the table. So are `bit_and`,
/// `bit_or` and `bit_xor`, which answer an unsigned number, and not NULL over no
/// rows.
const MYSQL_AGGREGATES: &[&str] = &[
    "avg",
    "count",
    "grouping",
    "max",
    "min",
    "stddev",
    "stddev_pop",
    "sum",
    "var",
    "var_pop",
];

/// The window functions `MySQL` evaluates the way `DataFusion` does.
const MYSQL_WINDOW_FUNCTIONS: &[&str] = &[
    "cume_dist",
    "dense_rank",
    "first_value",
    "last_value",
    "percent_rank",
    "rank",
    "row_number",
];

/// Whether `MySQL` has this aggregate: one of [`MYSQL_AGGREGATES`], and not
/// `count(a, b)`, which it takes only with `DISTINCT`.
fn mysql_has_aggregate(name: &str, args: &[Expr], distinct: bool) -> bool {
    names_one_of(name, MYSQL_AGGREGATES) && (name != "count" || distinct || args.len() <= 1)
}

/// `MySQL` has no `FILTER` clause.
fn mysql_can_translate_aggregate(call: &datafusion::logical_expr::expr::AggregateFunction) -> bool {
    call.params.filter.is_none()
        && mysql_has_aggregate(call.func.name(), &call.params.args, call.params.distinct)
}

/// Whether this window call can be handed to `MySQL`, which runs its own
/// aggregates over a window. An offset has to be a literal that is not negative,
/// and `MySQL` has no `GROUPS` frame. The offset of a `RANGE` frame is text until the types
/// of a plan are coerced, and `MySQL` cannot parse `'1' PRECEDING`.
fn mysql_can_translate_window(call: &datafusion::logical_expr::expr::WindowFunction) -> bool {
    let (name, args) = (call.fun.name(), call.params.args.as_slice());
    let frame = &call.params.window_frame;
    let has_an_offset =
        [&frame.start_bound, &frame.end_bound]
            .into_iter()
            .any(|bound| match bound {
                WindowFrameBound::Preceding(offset) | WindowFrameBound::Following(offset) => {
                    !offset.is_null()
                }
                WindowFrameBound::CurrentRow => false,
            });
    match (name, args) {
        _ if call.params.filter.is_some()
            || frame.units == WindowFrameUnits::Groups
            || (frame.units == WindowFrameUnits::Range && has_an_offset) =>
        {
            false
        }
        ("lag" | "lead", [_]) => true,
        ("lag" | "lead", [_, offset, ..]) => is_an_integer_from(offset, 0),
        ("ntile", [buckets]) => is_an_integer_from(buckets, 1),
        ("nth_value", [_, position]) => is_an_integer_from(position, 1),
        _ => names_one_of(name, MYSQL_WINDOW_FUNCTIONS) || mysql_has_aggregate(name, args, false),
    }
}

/// MySQL-flavored function policy as a value, for
/// `MySQLTableFactory::with_function_support`: only the calls
/// `mysql_can_translate`, `mysql_can_translate_aggregate` and
/// `mysql_can_translate_window` admit federate.
///
/// The expressions `MySQL` evaluates differently stay local too
/// ([`crate::dialect::mysql_can_evaluate_expression`]).
#[must_use]
pub fn deny_spice_functions_for_mysql_table_providers() -> FunctionSupport {
    FunctionSupportBuilder::new()
        .deny_also(datafusion_nested_function_names().iter().cloned())
        .scalar_call(Arc::new(mysql_can_translate))
        .aggregate_call(Arc::new(mysql_can_translate_aggregate))
        .window_call(Arc::new(mysql_can_translate_window))
        .expression(Arc::new(crate::dialect::mysql_can_evaluate_expression))
        .build()
}

/// `DataFusion`'s nested array/list/map functions that `PostgreSQL` cannot
/// evaluate are denied for `PostgreSQL` and PostgreSQL-wire backends (e.g.
/// Redshift). The ones that match `PostgreSQL` exactly are listed here so they
/// keep pushing down — this is dialect-level knowledge of what the backend can
/// run, which is why it sits beside [`crate::dialect`] rather than in the UDF
/// registry, whose entries are backend-agnostic.
///
/// Public because it *is* the pushdown allowlist: a caller assembling its own
/// PostgreSQL-flavored [`FunctionSupport`] needs to know which array functions
/// federate, and `runtime`'s deny-list tests assert against it by name.
pub const POSTGRES_PUSHABLE_ARRAY_FUNCTIONS: &[&str] = &[
    "array_append",    // (array, element) — identical to PostgreSQL
    "array_prepend",   // (element, array) — identical to PostgreSQL
    "array_ndims",     // (array) -> int
    "array_position",  // (array, element[, start]) -> int
    "array_positions", // (array, element) -> int[]
    "array_to_string", // (array, delimiter[, null_string]) -> text
    "cardinality",     // (array) -> int
    "string_to_array", // (string, delimiter[, null_string]) -> text[]
];

/// The scalar functions `PostgreSQL` evaluates the way `DataFusion` does, beside
/// [`POSTGRES_PUSHABLE_ARRAY_FUNCTIONS`]. It is an allow-list, so a function
/// nobody has checked against `PostgreSQL` stays local. Checked on
/// `PostgreSQL` 17.
///
/// Notable absences, each with a function of that name in `PostgreSQL`:
///
/// * `to_char`, `to_date` and `to_timestamp` over text: `PostgreSQL` has its own
///   format language, so `to_char(ts, '%Y-%m-%d')` is `%4-%m-%6` there.
/// * `concat`: `PostgreSQL` skips a NULL argument, and the registered Spark
///   `concat` returns NULL for the whole call.
/// * `encode`: `PostgreSQL` pads base64, and has no `encode` over text.
/// * the `regexp_*` functions, for the reason
///   [`crate::dialect::postgres_can_evaluate_expression`] gives for `~`.
/// * `version`: `PostgreSQL` answers with its own version.
/// * `bit_count` and the `sha*` functions: `PostgreSQL` has them only over
///   other types (`function sha256(text) does not exist`).
const POSTGRES_SCALAR_FUNCTIONS: &[&str] = &[
    "abs",
    "acos",
    "acosh",
    "ascii",
    "asin",
    "asinh",
    "atan",
    "atan2",
    "atanh",
    "bit_length",
    crate::dialect::BTRIM_NAME,
    "cbrt",
    "ceil",
    "character_length",
    "chr",
    "coalesce",
    "concat_ws",
    "cos",
    "cosh",
    "cot",
    "date_bin",
    "date_part",
    "date_trunc",
    "degrees",
    "exp",
    "factorial",
    "floor",
    "gcd",
    "greatest",
    "initcap",
    "lcm",
    "least",
    "left",
    "length",
    "ln",
    "log",
    "log10",
    "lower",
    "lpad",
    "ltrim",
    "make_date",
    "make_time",
    "md5",
    "now",
    "nullif",
    "octet_length",
    "overlay",
    "pi",
    "power",
    "radians",
    "random",
    "repeat",
    "replace",
    "reverse",
    "right",
    "round",
    "rpad",
    "rtrim",
    "sin",
    "sinh",
    "split_part",
    "sqrt",
    "starts_with",
    "strpos",
    "substr",
    "tan",
    "tanh",
    "to_hex",
    "translate",
    "trunc",
    "upper",
];

/// The `date_part` fields whose value `PostgreSQL` and `DataFusion` agree on.
/// `second` and `millisecond` are absent: `PostgreSQL` keeps their fraction,
/// which `DataFusion` drops.
const POSTGRES_DATE_PART_FIELDS: &[&str] = &[
    "year",
    "isoyear",
    "quarter",
    "month",
    "week",
    "day",
    "doy",
    "dow",
    "isodow",
    "hour",
    "minute",
    "microsecond",
    "epoch",
];

/// `PostgreSQL` has no `quarters`.
const POSTGRES_DATE_TRUNC_UNITS: &[&str] = &[
    "year",
    "years",
    "quarter",
    "qtr",
    "month",
    "months",
    "week",
    "weeks",
    "day",
    "days",
    "hour",
    "hours",
    "minute",
    "minutes",
    "second",
    "seconds",
    "millisecond",
    "milliseconds",
    "microsecond",
    "microseconds",
];

/// `PostgreSQL` bins neither by months nor by a fraction of a microsecond.
fn is_a_stride_postgres_bins_by(stride: &Expr) -> bool {
    match stride {
        Expr::Literal(ScalarValue::IntervalMonthDayNano(Some(stride)), _) => {
            stride.months == 0 && stride.nanoseconds % 1_000 == 0
        }
        Expr::Literal(ScalarValue::IntervalDayTime(Some(_)), _) => true,
        _ => false,
    }
}

/// Whether this scalar call can be handed to `PostgreSQL`: one of
/// [`POSTGRES_SCALAR_FUNCTIONS`] or [`POSTGRES_PUSHABLE_ARRAY_FUNCTIONS`], with
/// arguments it evaluates alike.
///
/// * `date_bin` needs an origin and a timestamp there, not a time.
/// * Two-argument `log` and `trunc` have no `double precision` form.
/// * `round` takes a float as a decimal of 15 digits: `round(0.285, 2)` is
///   `0.29`, and `0.28` in `DataFusion`. The number of digits has to be an
///   `integer`, which a literal is.
/// * `date_part('epoch', …)` of an interval counts 365.25 days in a year, and 360
///   in `DataFusion`.
/// * `date_part('minute', …)` of the difference of two timestamps, a `Duration`,
///   is the minute within the hour there, and all of its minutes in `DataFusion`.
/// * `date_part` and `date_trunc` have no form over text, which `DataFusion` reads as a
///   timestamp.
/// * `to_hex` of a negative `integer` has 8 digits, and 16 in `DataFusion`. The
///   operand is a `bigint` column or cast, because `PostgreSQL` types an
///   expression such as `0 - id` more narrowly.
/// * `to_timestamp` federates only for whole epoch seconds.
fn postgres_can_translate(
    call: &datafusion::logical_expr::expr::ScalarFunction,
    scope: Option<&DFSchema>,
) -> bool {
    let scope = scope.unwrap_or_else(|| DFSchema::empty_ref());
    let operand_is = |operand: &Expr, accepts: fn(&DataType) -> bool| {
        operand_type(operand, scope).is_some_and(|data_type| accepts(&data_type))
    };
    match (call.func.name(), call.args.as_slice()) {
        ("date_bin", [stride, source, _]) => {
            is_a_stride_postgres_bins_by(stride)
                && operand_is(source, |data_type| {
                    matches!(data_type, DataType::Timestamp(..))
                })
        }
        ("date_trunc", args) => {
            matches!(args, [Expr::Literal(unit, _), source] if unit.try_as_str().flatten()
                .is_some_and(|unit| names_one_of(unit, POSTGRES_DATE_TRUNC_UNITS))
                && !operand_type(source, scope).is_some_and(|data_type| is_text(&data_type)))
        }
        ("date_part", [Expr::Literal(field, _), source]) => {
            field.try_as_str().flatten().is_some_and(|field| {
                names_one_of(field, POSTGRES_DATE_PART_FIELDS)
                    && operand_type(source, scope).is_some_and(|data_type| match data_type {
                        DataType::Interval(_) => !field.eq_ignore_ascii_case("epoch"),
                        DataType::Timestamp(..)
                        | DataType::Date32
                        | DataType::Date64
                        | DataType::Time32(_)
                        | DataType::Time64(_) => true,
                        _ => false,
                    })
            })
        }
        ("log", args) => args.len() == 1,
        ("round", [value] | [value, Expr::Literal(..)]) => operand_is(value, |data_type| {
            data_type.is_decimal() || data_type.is_integer()
        }),
        ("trunc", [value, Expr::Literal(..)]) => operand_is(value, DataType::is_decimal),
        ("date_bin", _) | ("round" | "trunc", [_, _]) => false,
        ("to_hex", [value]) => {
            matches!(value, Expr::Column(_) | Expr::Cast(_))
                && operand_is(value, |data_type| *data_type == DataType::Int64)
        }
        ("to_timestamp", [seconds]) => operand_is(seconds, DataType::is_integer),
        (name, _) => {
            names_one_of(name, POSTGRES_SCALAR_FUNCTIONS)
                || names_one_of(name, POSTGRES_PUSHABLE_ARRAY_FUNCTIONS)
        }
    }
}

/// The aggregates `PostgreSQL` evaluates the way `DataFusion` does. It is an
/// allow-list, so an aggregate nobody has checked stays local.
///
/// `PostgreSQL` has no `median`, `approx_distinct` or `approx_percentile_cont`,
/// and has `first_value`, `last_value` and `nth_value` only as window functions.
const POSTGRES_AGGREGATES: &[&str] = &[
    "any_value",
    "array_agg",
    "avg",
    "bit_and",
    "bit_or",
    "bit_xor",
    "bool_and",
    "bool_or",
    "corr",
    "count",
    "covar_pop",
    "covar_samp",
    "grouping",
    "max",
    "min",
    "percentile_cont",
    "regr_avgx",
    "regr_avgy",
    "regr_count",
    "regr_intercept",
    "regr_r2",
    "regr_slope",
    "regr_sxx",
    "regr_sxy",
    "regr_syy",
    "stddev",
    "stddev_pop",
    "string_agg",
    "sum",
    "var",
    "var_pop",
];

/// The window functions `PostgreSQL` evaluates the way `DataFusion` does.
/// `nth_value` is absent: `PostgreSQL` takes only a positive `integer` position.
const POSTGRES_WINDOW_FUNCTIONS: &[&str] = &[
    "cume_dist",
    "dense_rank",
    "first_value",
    "lag",
    "last_value",
    "lead",
    "ntile",
    "percent_rank",
    "rank",
    "row_number",
];

const POSTGRES_MAX_INTEGER: i64 = i32::MAX as i64;

/// Whether `PostgreSQL` has this aggregate: one of [`POSTGRES_AGGREGATES`], and
/// not `count(a, b)`.
fn postgres_has_aggregate(name: &str, args: &[Expr]) -> bool {
    names_one_of(name, POSTGRES_AGGREGATES) && (name != "count" || args.len() <= 1)
}

/// `percentile_cont` needs `WITHIN GROUP (ORDER BY …)` in `PostgreSQL`, and a
/// percentile that does not depend on the row.
fn postgres_can_translate_aggregate(
    call: &datafusion::logical_expr::expr::AggregateFunction,
) -> bool {
    postgres_has_aggregate(call.func.name(), &call.params.args)
        && (call.func.name() != "percentile_cont"
            || (!call.params.order_by.is_empty()
                && matches!(call.params.args.as_slice(), [_, Expr::Literal(..)])))
}

/// Whether this window call can be handed to `PostgreSQL`, which runs its own
/// aggregates over a window, except `percentile_cont`.
fn postgres_can_translate_window(call: &datafusion::logical_expr::expr::WindowFunction) -> bool {
    let name = call.fun.name();
    if name == "nth_value" {
        return matches!(
            call.params.args.as_slice(),
            [
                _,
                Expr::Literal(ScalarValue::Int64(Some(1..=POSTGRES_MAX_INTEGER)), _)
            ]
        );
    }
    names_one_of(name, POSTGRES_WINDOW_FUNCTIONS)
        || (name != "percentile_cont" && postgres_has_aggregate(name, &call.params.args))
}

/// Postgres-flavored function policy as a value: only the scalar functions
/// `postgres_can_translate` admits and the aggregates in `POSTGRES_AGGREGATES`
/// federate. Used with `PostgresTableProviderFactory::with_function_support`
/// (accelerator) and the `PostgreSQL` connector's federation deny-list. See
/// issue #10703.
///
/// The expressions `PostgreSQL` evaluates differently stay local too
/// ([`crate::dialect::postgres_can_evaluate_expression`]).
#[must_use]
pub fn deny_spice_functions_for_postgres_table_providers() -> FunctionSupport {
    let unsupported_arrays = datafusion_nested_function_names()
        .iter()
        .filter(|name| !POSTGRES_PUSHABLE_ARRAY_FUNCTIONS.contains(&name.as_str()))
        .cloned();
    FunctionSupportBuilder::new()
        .deny_also(unsupported_arrays)
        .scalar_call(Arc::new(postgres_can_translate))
        .aggregate_call(Arc::new(postgres_can_translate_aggregate))
        .window_call(Arc::new(postgres_can_translate_window))
        .expression(Arc::new(crate::dialect::postgres_can_evaluate_expression))
        .build()
}

#[cfg(test)]
mod tests {
    use super::{
        FunctionSupport, deny_spice_functions_for_bigquery_table_providers,
        deny_spice_functions_for_duckdb_dialect_without_carve_out,
        deny_spice_functions_for_duckdb_table_providers,
        deny_spice_functions_for_mysql_table_providers,
        deny_spice_functions_for_postgres_table_providers,
        deny_spice_functions_for_sqlite_table_providers, expression_support_for_engine,
    };
    use std::sync::Arc;

    use arrow::datatypes::{DataType, Field, IntervalUnit, Schema, TimeUnit};
    use datafusion::common::DFSchema;
    use datafusion::functions::core::expr_fn::{
        arrow_cast, arrow_field, arrow_metadata, arrow_try_cast, arrow_typeof, cast_to_type,
        try_cast_to_type, with_metadata,
    };
    use datafusion::functions::regex::expr_fn::{regexp_count, regexp_replace};
    use datafusion::logical_expr::{LogicalPlan, LogicalPlanBuilder, table_scan};
    use datafusion::prelude::{Expr, cast, col, lit, try_cast};
    use datafusion::scalar::ScalarValue;
    use datafusion_table_providers::util::supported_functions::contains_unsupported_functions;
    use runtime_udfs_api::{add_user_function, function_support, remove_user_function};

    /// A scan of `t(s, start)` projecting `expr`, which is the shape federation
    /// is asked to decide about.
    fn plan_projecting(expr: Expr) -> LogicalPlan {
        scan_t()
            .project(vec![expr])
            .expect("project")
            .build()
            .expect("build plan")
    }

    /// A scan of `t(s, start)` filtered by `predicate`.
    fn plan_filtering(predicate: Expr) -> LogicalPlan {
        scan_t()
            .filter(predicate)
            .expect("filter")
            .build()
            .expect("build plan")
    }

    fn scan_t() -> LogicalPlanBuilder {
        let schema = Schema::new(vec![
            Field::new("s", DataType::Utf8, true),
            Field::new("start", DataType::Int64, true),
        ]);
        table_scan(Some("t"), &schema, None).expect("scan t")
    }

    /// Regression test for #14444. `DataFusion`'s own cast built-ins must be
    /// evaluated locally under every backend policy — as a projection and as a
    /// filter — because each backend either lacks the function (`DuckDB` and
    /// `SQLite` failed the query as an unknown function) or, like `DuckDB`'s
    /// `cast_to_type`, casts by its own rules rather than Arrow's.
    #[test]
    fn a_datafusion_cast_builtin_stays_local_on_every_backend() {
        let plans: Vec<(&str, LogicalPlan)> = [
            ("arrow_cast", arrow_cast(col("start"), lit("LargeUtf8"))),
            ("arrow_try_cast", arrow_try_cast(col("s"), lit("Int64"))),
            ("cast_to_type", cast_to_type(col("start"), lit(1_i32))),
            ("try_cast_to_type", try_cast_to_type(col("s"), lit(1_i64))),
        ]
        .into_iter()
        .flat_map(|(name, cast)| {
            [
                (name, plan_projecting(cast.clone())),
                (name, plan_filtering(cast.is_not_null())),
            ]
        })
        .collect();
        // The column itself still federates: the refusal costs only the casts
        // it is about.
        let plain_column = plan_projecting(col("start"));
        let policies = [
            ("plain", function_support()),
            ("DuckDB", deny_spice_functions_for_duckdb_table_providers()),
            (
                "DuckLake",
                deny_spice_functions_for_duckdb_dialect_without_carve_out(),
            ),
            (
                "BigQuery",
                deny_spice_functions_for_bigquery_table_providers(),
            ),
            (
                "PostgreSQL",
                deny_spice_functions_for_postgres_table_providers(),
            ),
            ("SQLite", deny_spice_functions_for_sqlite_table_providers()),
            ("MySQL", deny_spice_functions_for_mysql_table_providers()),
        ];

        for (policy, support) in &policies {
            for (name, plan) in &plans {
                assert!(
                    contains_unsupported_functions(plan, support)
                        .expect("the support check must not error"),
                    "the {policy} policy must evaluate {name} locally rather than federate it:\n{plan}"
                );
            }
            assert!(
                !contains_unsupported_functions(&plain_column, support)
                    .expect("the support check must not error"),
                "the {policy} policy must still federate a plain column"
            );
        }
    }

    /// Whether federation would push this plan into `DuckDB`, which is what
    /// `SqlTable::can_execute_plan` asks of the deny-list.
    fn federates(expr: Expr) -> bool {
        pushes(
            &plan_projecting(expr),
            &deny_spice_functions_for_duckdb_table_providers(),
        )
    }

    /// Regression test for #13900. Federation is an optimization: a call the
    /// `DuckDB` dialect cannot render must not be federated, so `DataFusion`
    /// evaluates it locally instead of the query failing at planning.
    #[test]
    fn a_duckdb_untranslatable_call_is_not_federated() {
        assert!(
            !federates(regexp_replace(col("s"), lit("a"), lit("X"), Some(lit("U")),)),
            "the `U` flag has no DuckDB rendering, so this plan must stay local"
        );
        assert!(
            !federates(regexp_count(col("s"), lit("a"), Some(col("start")), None)),
            "a column start position has no DuckDB rendering, so this plan must stay local"
        );
    }

    /// Regression test for #14334. `arrow_typeof` must not be unparsed into the
    /// SQL sent to a `DuckDB` accelerator, which has no function of that name;
    /// the call describes the `DataFusion` plan's type, so no backend can
    /// answer it and every policy must keep it local. The three siblings from
    /// the same `DataFusion` module are the same class, and the plain policy
    /// every catalog connector takes is covered alongside the backend ones.
    #[test]
    fn a_plan_introspection_builtin_stays_local_on_every_backend() {
        let calls = [
            ("arrow_typeof", arrow_typeof(col("s"))),
            ("arrow_field", arrow_field(col("s"))),
            ("arrow_metadata", arrow_metadata(vec![col("s")])),
            (
                "with_metadata",
                with_metadata(vec![col("s"), lit("k"), lit("v")]),
            ),
        ];
        let policies = [
            ("plain", function_support()),
            ("DuckDB", deny_spice_functions_for_duckdb_table_providers()),
            (
                "DuckLake",
                deny_spice_functions_for_duckdb_dialect_without_carve_out(),
            ),
            (
                "BigQuery",
                deny_spice_functions_for_bigquery_table_providers(),
            ),
            (
                "PostgreSQL",
                deny_spice_functions_for_postgres_table_providers(),
            ),
            ("SQLite", deny_spice_functions_for_sqlite_table_providers()),
            ("MySQL", deny_spice_functions_for_mysql_table_providers()),
        ];

        for (policy, support) in &policies {
            for (name, call) in &calls {
                assert!(
                    contains_unsupported_functions(&plan_projecting(call.clone()), support)
                        .expect("the support check must not error"),
                    "{name} answers about the DataFusion plan, not the data, so the {policy} \
                     policy must evaluate it locally rather than federate it"
                );
            }
        }
    }

    /// The complement: the per-call check must not cost a pushdown that works.
    #[test]
    fn a_duckdb_renderable_call_still_federates() {
        assert!(federates(regexp_replace(
            col("s"),
            lit("a"),
            lit("X"),
            Some(lit("g")),
        )));
        assert!(federates(col("s")));
    }

    #[test]
    fn bigquery_refuses_only_case_insensitive_like_expressions() {
        let support = deny_spice_functions_for_bigquery_table_providers();
        for denied in [col("s").ilike(lit("u%")), col("s").not_ilike(lit("u%"))] {
            assert!(
                contains_unsupported_functions(&plan_projecting(denied), &support)
                    .expect("the support check must not error"),
                "BigQuery has no ILIKE operator, including its negated form"
            );
        }

        assert!(
            !contains_unsupported_functions(&plan_projecting(col("s").like(lit("u%"))), &support,)
                .expect("the support check must not error"),
            "ordinary LIKE is valid GoogleSQL and must keep federating"
        );
    }

    fn sqlite_scope() -> DFSchema {
        DFSchema::try_from(Schema::new(vec![
            Field::new("bin", DataType::Binary, true),
            Field::new("s", DataType::Utf8, true),
            Field::new("i8", DataType::Int8, true),
            Field::new("i32", DataType::Int32, true),
            Field::new("i64", DataType::Int64, true),
            Field::new("u8", DataType::UInt8, true),
            Field::new("u64", DataType::UInt64, true),
            Field::new("f32", DataType::Float32, true),
            Field::new("f64", DataType::Float64, true),
            Field::new("b", DataType::Boolean, true),
            Field::new("d", DataType::Date32, true),
            Field::new("ts", DataType::Timestamp(TimeUnit::Microsecond, None), true),
        ]))
        .expect("scope schema")
    }

    /// Regression test for #14398: `SQLite` has no `TRY_CAST`, and its `CAST`
    /// answers a value where `DataFusion` refuses one, so every `TRY_CAST` and
    /// every cast outside the faithful set stays local.
    #[test]
    fn sqlite_keeps_unfaithful_casts_local() {
        let scope = sqlite_scope();
        let support = deny_spice_functions_for_sqlite_table_providers();
        let mut refused = vec![
            // No `TRY_CAST` in SQLite, whatever the types.
            try_cast(col("bin"), DataType::Utf8),
            try_cast(col("s"), DataType::Int64),
            try_cast(col("i64"), DataType::Utf8),
            try_cast(col("i32"), DataType::Int64),
        ];
        for (operand, target) in [
            // Binary into anything but binary, text included.
            ("bin", DataType::Int64),
            ("bin", DataType::Float64),
            ("bin", DataType::Utf8),
            ("bin", DataType::Utf8View),
            // Text into a number, a boolean, or a date.
            ("s", DataType::Int64),
            ("s", DataType::Float64),
            ("s", DataType::Boolean),
            ("s", DataType::Date32),
            // A float into an integer saturates; into text it formats differently.
            ("f64", DataType::Int64),
            ("f64", DataType::Int32),
            ("f64", DataType::Utf8),
            ("f64", DataType::Float32),
            // Narrowing, and a signed value into an unsigned type.
            ("i64", DataType::Int32),
            ("i32", DataType::UInt64),
            ("u64", DataType::Int64),
            // An integer into Float32: SQLite's REAL is a double.
            ("i32", DataType::Float32),
            ("i32", DataType::Decimal128(10, 2)),
            ("i32", DataType::Boolean),
            // Booleans and temporals.
            ("b", DataType::Utf8),
            ("b", DataType::Int32),
            ("d", DataType::Utf8),
            ("d", DataType::Timestamp(TimeUnit::Microsecond, None)),
            ("ts", DataType::Date32),
        ] {
            refused.push(cast(col(operand), target));
        }
        for expr in refused {
            assert!(
                !support.supports(&expr, Some(&scope)),
                "{expr} has no faithful SQLite rendering and must stay local"
            );
        }
    }

    /// The complement: the casts `SQLite` evaluates the same way still
    /// federate, and a node that is not a cast is not this check's to refuse.
    #[test]
    fn sqlite_federates_faithful_casts() {
        let scope = sqlite_scope();
        let support = deny_spice_functions_for_sqlite_table_providers();
        for (operand, target) in [
            ("s", DataType::LargeUtf8),
            ("s", DataType::Utf8View),
            ("bin", DataType::LargeBinary),
            ("i8", DataType::Int32),
            ("i32", DataType::Int64),
            ("u8", DataType::Int16),
            ("u8", DataType::UInt64),
            ("i32", DataType::Float64),
            ("i64", DataType::Float64),
            ("f32", DataType::Float64),
            ("i64", DataType::Utf8),
            ("u8", DataType::Utf8View),
        ] {
            let expr = cast(col(operand), target);
            assert!(
                support.supports(&expr, Some(&scope)),
                "{expr} is faithful on SQLite and must federate"
            );
        }
        for expr in [col("bin"), col("i32").is_null()] {
            assert!(
                support.supports(&expr, Some(&scope)),
                "{expr} must federate"
            );
        }
        assert!(
            !support.supports(&col("s").like(lit("a%")), Some(&scope)),
            "SQLite LIKE folds ASCII case and must stay local"
        );
    }

    /// With no scope a column's type cannot be read, so a cast of it stays
    /// local; a literal carries its own type.
    #[test]
    fn sqlite_refuses_a_cast_whose_operand_type_cannot_be_read() {
        let support = deny_spice_functions_for_sqlite_table_providers();
        assert!(!support.supports(&cast(col("i32"), DataType::Int64), None));
        assert!(support.supports(&cast(lit(1_i32), DataType::Int64), None));
        assert!(!support.supports(&cast(lit("abc"), DataType::Int64), None));
    }

    /// `DATE '…'` is a cast of a string literal, which `SQLite` compares as
    /// text: only a literal already spelled `YYYY-MM-DD` compares the same way.
    #[test]
    fn sqlite_federates_only_a_canonical_date_literal() {
        let support = deny_spice_functions_for_sqlite_table_providers();
        for canonical in ["1994-01-01", "2024-02-29", "0001-01-01"] {
            assert!(
                support.supports(&cast(lit(canonical), DataType::Date32), None),
                "{canonical} is canonical and must federate"
            );
        }
        for other in [
            "1994-1-5",
            "1994-01-01T00:00:00",
            " 1994-01-01",
            "not a date",
        ] {
            assert!(
                !support.supports(&cast(lit(other), DataType::Date32), None),
                "{other:?} compares differently as text and must stay local"
            );
        }
        assert!(
            !support.supports(
                &cast(
                    lit("1994-01-01"),
                    DataType::Timestamp(TimeUnit::Microsecond, None)
                ),
                None
            ),
            "a timestamp literal is not a date literal"
        );
        assert!(
            !support.supports(&cast(col("s"), DataType::Date32), Some(&sqlite_scope())),
            "a string column cast into a date is not a literal"
        );
    }

    /// The check reaches a cast nested in a filter predicate of a real plan,
    /// which is where a wrong value selects wrong rows.
    #[test]
    fn a_sqlite_plan_filtering_on_an_unfaithful_cast_is_not_federated() {
        let support = deny_spice_functions_for_sqlite_table_providers();
        let schema = Schema::new(vec![
            Field::new("id", DataType::Int64, true),
            Field::new("s", DataType::Utf8, true),
        ]);
        let plan = |predicate: Expr| {
            table_scan(Some("t"), &schema, None)
                .expect("scan t")
                .filter(predicate)
                .expect("filter")
                .project(vec![col("id")])
                .expect("project")
                .build()
                .expect("build plan")
        };
        assert!(
            contains_unsupported_functions(
                &plan(cast(col("s"), DataType::Int64).eq(lit(0_i64))),
                &support
            )
            .expect("the support check must not error"),
            "CAST(s AS BIGINT) = 0 selects 'abc' on SQLite and must stay local"
        );
        assert!(
            !contains_unsupported_functions(
                &plan(cast(col("id"), DataType::Utf8).eq(lit("1"))),
                &support
            )
            .expect("the support check must not error"),
            "an integer cast into text is faithful and must keep federating"
        );
    }

    /// The two layers rank: a name in [`DUCKDB_DENIED_BUILTINS`] does not
    /// federate whatever the per-call check says, and a name that is not
    /// denied federates exactly when the dialect renders the call.
    /// `regexp_count` with an integer start is the second case: the rendering
    /// is value-preserving (#13870), so it is not denied by name and the call
    /// federates; `regexp_match` is the first, denied by name because `DuckDB`
    /// has no faithful rendering of it at all (#13809).
    #[test]
    fn a_denied_name_stays_local_and_a_rendered_name_federates() {
        assert!(
            federates(regexp_count(col("s"), lit("a"), Some(lit(1)), None)),
            "regexp_count is rendered faithfully and not denied by name, so it federates"
        );
        assert!(
            !federates(datafusion::functions::regex::expr_fn::regexp_match(
                col("s"),
                lit("a"),
                None,
            )),
            "regexp_match is denied by name, so no call of it may federate"
        );
    }

    /// A one-argument call of `name`, standing in for a user-registered scalar
    /// function reaching the deny-list.
    fn user_call(name: &str) -> Expr {
        Expr::ScalarFunction(datafusion::logical_expr::expr::ScalarFunction::new_udf(
            std::sync::Arc::new(datafusion::logical_expr::create_udf(
                name,
                vec![DataType::Utf8],
                DataType::Utf8,
                datafusion::logical_expr::Volatility::Immutable,
                std::sync::Arc::new(|_| {
                    Ok(datafusion::logical_expr::ColumnarValue::Scalar(
                        ScalarValue::Utf8(None),
                    ))
                }),
            )),
            vec![col("s")],
        ))
    }

    /// Regression guard for #13726/#13868 on the `DuckDB` route.
    ///
    /// The denied *names* `build` freezes are a snapshot, and providers are
    /// built before the spicepod's `functions:` entries register — so a
    /// function registered afterwards (a hot reload, a tool-backed SQL UDF) is
    /// absent from it. `build` therefore also installs a check that reads the
    /// registry live, and that check is the only thing standing between a
    /// late-registered function and a remote asked to evaluate a function it
    /// does not have.
    ///
    /// `FunctionSupport::with_scalar_call_support` **replaces** that check
    /// rather than composing with it, so supplying a backend's per-call gate
    /// after `build` silently discards it. The gate must go through
    /// [`FunctionSupportBuilder::scalar_call`] instead, which `build` composes
    /// with its own. This test registers the function *after* taking the
    /// support, which is the only ordering that can tell the two apart.
    #[test]
    fn a_late_registered_user_function_does_not_federate_to_duckdb() {
        let support = deny_spice_functions_for_duckdb_table_providers();

        // Registered after the snapshot was frozen, so only the live check can
        // refuse it.
        let name = "late_user_fn_duckdb_function_support";
        add_user_function(name);

        let federates =
            !contains_unsupported_functions(&plan_projecting(user_call(name)), &support)
                .expect("the support check must not error");

        remove_user_function(name);

        assert!(
            !federates,
            "a user function registered after the provider was built must not be pushed into DuckDB"
        );
    }

    /// The `DuckLake` catalog route's accessor must carry the per-call gate
    /// itself, because its one consumer must not add one: applying a gate to
    /// this value with `FunctionSupport::with_scalar_call_support` would replace
    /// the live user-function check `build` installs, which is the #13726/#13868
    /// regression. Asserting the gate is already here is what makes that call
    /// site's setter unnecessary rather than merely discouraged.
    ///
    /// `regexp_replace` is the probe because no name-based layer withholds it —
    /// it is neither a Spice function nor one of [`DUCKDB_DENIED_BUILTINS`] — so
    /// only a per-call gate can refuse the `U` flag, which `DuckDB` has no
    /// rendering for (#13900).
    #[test]
    fn the_ducklake_accessor_carries_the_per_call_gate() {
        let support = deny_spice_functions_for_duckdb_dialect_without_carve_out();

        // `contains_unsupported_functions` is true exactly when the plan holds a
        // call the backend must not be given, so refusing is the true case.
        assert!(
            contains_unsupported_functions(
                &plan_projecting(regexp_replace(col("s"), lit("a"), lit("X"), Some(lit("U")))),
                &support,
            )
            .expect("the support check must not error"),
            "the DuckLake accessor must refuse a call the DuckDB dialect cannot render, so its \
             call site does not have to install a gate that would discard the live \
             user-function check"
        );

        assert!(
            !contains_unsupported_functions(
                &plan_projecting(regexp_replace(col("s"), lit("a"), lit("X"), None)),
                &support,
            )
            .expect("the support check must not error"),
            "the gate must not cost a pushdown DuckDB can render"
        );
    }

    fn decimal_scan() -> datafusion::logical_expr::LogicalPlanBuilder {
        let schema = Schema::new(vec![
            Field::new("g", DataType::Int32, true),
            Field::new("dec", DataType::Decimal128(15, 2), true),
            Field::new("i", DataType::Int64, true),
            Field::new("f", DataType::Float64, true),
        ]);
        table_scan(Some("t"), &schema, None).expect("scan t")
    }

    /// `SELECT g, <aggregate> FROM t GROUP BY g`.
    fn plan_aggregating(aggregate: Expr) -> LogicalPlan {
        decimal_scan()
            .aggregate(vec![col("g")], vec![aggregate])
            .expect("aggregate")
            .build()
            .expect("build plan")
    }

    fn text_scan() -> datafusion::logical_expr::LogicalPlanBuilder {
        let schema = Schema::new(vec![
            Field::new("g", DataType::Int32, true),
            Field::new("s", DataType::Utf8, true),
            Field::new("i", DataType::Int64, true),
        ]);
        table_scan(Some("t"), &schema, None).expect("scan t")
    }

    /// `SELECT g, <aggregate> FROM t GROUP BY g` over a text column.
    fn plan_text_aggregating(aggregate: Expr) -> LogicalPlan {
        text_scan()
            .aggregate(vec![col("g")], vec![aggregate])
            .expect("aggregate")
            .build()
            .expect("build plan")
    }

    /// `SELECT <aggregate>(<column>) OVER (PARTITION BY g) FROM t`.
    fn plan_windowing(
        aggregate: Arc<datafusion::logical_expr::AggregateUDF>,
        column: &str,
    ) -> LogicalPlan {
        use datafusion::logical_expr::{
            ExprFunctionExt as _, WindowFunctionDefinition, expr::WindowFunction,
        };
        let window = Expr::from(WindowFunction::new(
            WindowFunctionDefinition::AggregateUDF(aggregate),
            vec![col(column)],
        ))
        .partition_by(vec![col("g")])
        .build()
        .expect("window expression");
        plan_with_window(window)
    }

    /// `SELECT <window> FROM t`.
    fn plan_with_window(window: Expr) -> LogicalPlan {
        decimal_scan()
            .window(vec![window])
            .expect("window")
            .build()
            .expect("build plan")
    }

    fn pushes(plan: &LogicalPlan, support: &FunctionSupport) -> bool {
        !contains_unsupported_functions(plan, support).expect("the support check must not error")
    }

    /// Regression test for #14492: `SQLite` computes a decimal `avg` and `sum`
    /// in floating point or 64-bit integers, so neither federates; the same
    /// aggregates over integers and floats keep their pushdown.
    #[test]
    fn sqlite_keeps_decimal_avg_and_sum_local() {
        use datafusion::functions_aggregate::average::avg_udaf;
        use datafusion::functions_aggregate::expr_fn::{avg, count, max, min, sum};
        use datafusion::functions_aggregate::sum::sum_udaf;
        let support = deny_spice_functions_for_sqlite_table_providers();
        for refused in [avg(col("dec")), sum(col("dec"))] {
            assert!(
                !pushes(&plan_aggregating(refused.clone()), &support),
                "{refused} must stay local on SQLite"
            );
        }
        for refused in [avg_udaf(), sum_udaf()] {
            assert!(
                !pushes(&plan_windowing(Arc::clone(&refused), "dec"), &support),
                "a decimal windowed {} must stay local on SQLite",
                refused.name()
            );
        }
        assert!(
            pushes(&plan_windowing(avg_udaf(), "f"), &support),
            "a float windowed avg must keep its SQLite pushdown"
        );
        for allowed in [
            avg(col("i")),
            avg(col("f")),
            sum(col("i")),
            sum(col("f")),
            min(col("dec")),
            max(col("dec")),
            count(col("dec")),
        ] {
            assert!(
                pushes(&plan_aggregating(allowed.clone()), &support),
                "{allowed} must keep its SQLite pushdown"
            );
        }
    }

    /// Regression test for #14492: `DuckDB`'s decimal `avg` is a `DOUBLE`, so
    /// it stays local, on the connector, the accelerator and `DuckLake`; its
    /// exact decimal `sum` and a non-decimal `avg` keep their pushdown.
    #[test]
    fn duckdb_keeps_decimal_avg_local() {
        use datafusion::functions_aggregate::average::avg_udaf;
        use datafusion::functions_aggregate::expr_fn::{avg, sum};
        for (route, support) in [
            ("duckdb", deny_spice_functions_for_duckdb_table_providers()),
            (
                "ducklake",
                deny_spice_functions_for_duckdb_dialect_without_carve_out(),
            ),
        ] {
            assert!(
                !pushes(&plan_aggregating(avg(col("dec"))), &support),
                "a decimal avg must stay local on {route}"
            );
            assert!(
                !pushes(&plan_windowing(avg_udaf(), "dec"), &support),
                "a decimal windowed avg must stay local on {route}"
            );
            for allowed in [sum(col("dec")), avg(col("i")), avg(col("f"))] {
                assert!(
                    pushes(&plan_aggregating(allowed.clone()), &support),
                    "{allowed} must keep its {route} pushdown"
                );
            }
        }
    }

    /// `x <> ALL (array)` stays local with whatever computes `x`, which `DuckDB` can answer
    /// differently. `x = ANY (array)` and its negation keep their pushdown.
    #[tokio::test]
    async fn duckdb_keeps_not_equal_all_over_an_array_local() {
        let ctx = datafusion::prelude::SessionContext::new();
        ctx.sql("CREATE TABLE arrs (id INT, x INT, a INT[], n INT[] NOT NULL)")
            .await
            .expect("the table plans")
            .collect()
            .await
            .expect("the table is created");
        for (route, support) in [
            ("duckdb", deny_spice_functions_for_duckdb_table_providers()),
            (
                "ducklake",
                deny_spice_functions_for_duckdb_dialect_without_carve_out(),
            ),
        ] {
            for (predicate, sent) in [
                ("x <> ALL (a)", false),
                ("NOT (x <> ALL (a))", false),
                ("x <> ALL (n)", false),
                (
                    "(CASE WHEN (id ^ x) = 5 THEN x ELSE id END) <> ALL (a)",
                    false,
                ),
                ("CAST(x AS DOUBLE) <> ALL (a)", false),
                ("x <> ALL (ARRAY[id, x])", false),
                ("(id ^ x) <> ALL (ARRAY[id, x])", false),
                ("x = ANY (ARRAY[id, x])", true),
                ("x = ANY (a)", true),
                ("NOT (x = ANY (a))", true),
                (
                    "CASE WHEN array_length(a) = array_length(n) THEN false ELSE NOT (x = ANY (n)) END",
                    true,
                ),
                (
                    "CASE WHEN array_length(a) = 0 THEN true ELSE NOT (x = ANY (n)) END",
                    true,
                ),
                (
                    "CASE WHEN id = 0 THEN true ELSE NOT (x = ANY (a)) END",
                    true,
                ),
            ] {
                for sql in [
                    format!("SELECT {predicate} AS r FROM arrs"),
                    format!("SELECT id FROM arrs WHERE {predicate}"),
                ] {
                    let plan = ctx
                        .sql(&sql)
                        .await
                        .expect("the query plans")
                        .into_unoptimized_plan();
                    let optimized = ctx.state().optimize(&plan).expect("the plan optimizes");
                    for plan in [plan, optimized] {
                        assert_eq!(pushes(&plan, &support), sent, "{route}: {sql}\n{plan}");
                    }
                }
            }
        }
    }

    /// A scan of `t` projecting `expr`.
    fn plan_dividing(expr: Expr) -> LogicalPlan {
        decimal_scan()
            .project(vec![expr])
            .expect("project")
            .build()
            .expect("build plan")
    }

    /// Regression: `DuckDB` evaluates decimal `/` as a `DOUBLE` (the dialect
    /// unparses every `Divide` as `//`), so a decimal `/` stays local on the
    /// connector, the accelerator and `DuckLake`. Integer `/` and float `/`
    /// keep their pushdown, including the integer-division rewrite (#3155).
    #[test]
    fn duckdb_keeps_decimal_division_local() {
        for (route, support) in [
            ("duckdb", deny_spice_functions_for_duckdb_table_providers()),
            (
                "ducklake",
                deny_spice_functions_for_duckdb_dialect_without_carve_out(),
            ),
        ] {
            for refused in [
                col("dec") / lit(3_i64),
                col("i") / col("dec"),
                (col("dec") / lit(3_i64)).gt(lit(0)),
            ] {
                assert!(
                    !pushes(&plan_dividing(refused.clone()), &support),
                    "{refused} must stay local on {route}"
                );
            }
            for allowed in [
                col("i") / lit(2_i64),
                col("f") / lit(2.0_f64),
                lit(7_i64) / lit(2_i64),
                col("dec") + lit(1_i64),
                col("dec") * lit(3_i64),
            ] {
                assert!(
                    pushes(&plan_dividing(allowed.clone()), &support),
                    "{allowed} must keep its {route} pushdown"
                );
            }
        }
    }

    /// Regression: `SQLite` computes decimal `/` in `REAL`, so it stays local.
    /// Integer `/` and float `/` keep their pushdown.
    #[test]
    fn sqlite_keeps_decimal_division_local() {
        let support = deny_spice_functions_for_sqlite_table_providers();
        for refused in [
            col("dec") / lit(3_i64),
            col("i") / col("dec"),
            (col("dec") / lit(3_i64)).gt(lit(0)),
        ] {
            assert!(
                !pushes(&plan_dividing(refused.clone()), &support),
                "{refused} must stay local on SQLite"
            );
        }
        for allowed in [
            col("i") / lit(2_i64),
            col("f") / lit(2.0_f64),
            lit(7_i64) / lit(2_i64),
            col("dec") + lit(1_i64),
        ] {
            assert!(
                pushes(&plan_dividing(allowed.clone()), &support),
                "{allowed} must keep its SQLite pushdown"
            );
        }
    }

    /// An aggregate whose operand type cannot be read is refused, not assumed
    /// to be a non-decimal.
    #[test]
    fn a_decimal_aggregate_check_refuses_an_unreadable_operand() {
        use datafusion::functions_aggregate::expr_fn::{avg, sum};
        assert!(!super::sqlite_can_evaluate_expression(
            &avg(col("dec")),
            None
        ));
        assert!(!super::sqlite_can_evaluate_expression(
            &sum(col("dec")),
            None
        ));
        assert!(!super::duckdb_can_evaluate_expression(
            &avg(col("dec")),
            None
        ));
        assert!(super::duckdb_can_evaluate_expression(
            &sum(col("dec")),
            None
        ));
        assert!(!super::duckdb_can_evaluate_expression(
            &(col("dec") / lit(3_i64)),
            None
        ));
        assert!(!super::sqlite_can_evaluate_expression(
            &(col("dec") / lit(3_i64)),
            None
        ));
        assert!(super::duckdb_can_evaluate_expression(
            &(lit(7_i64) / lit(2_i64)),
            None
        ));
        assert!(super::sqlite_can_evaluate_expression(
            &(lit(7_i64) / lit(2_i64)),
            None
        ));
    }

    fn ordered_string_agg() -> Expr {
        use datafusion::functions_aggregate::string_agg::string_agg;
        use datafusion::logical_expr::ExprFunctionExt as _;
        string_agg(col("s"), lit("|"))
            .distinct()
            .order_by(vec![col("s").sort(true, true)])
            .build()
            .expect("ordered distinct string_agg")
    }

    fn unordered_string_agg() -> Expr {
        datafusion::functions_aggregate::string_agg::string_agg(col("s"), lit("|"))
    }

    /// An aggregate `ORDER BY` federates to `DuckDB` where the dialect renders it:
    /// `string_agg`, `array_agg`, `first_value` and `last_value` take it inside the
    /// call, and `percentile_cont` as `WITHIN GROUP`. An ordering that cannot change
    /// the answer, as on a `sum`, federates too. Any other ordered aggregate would
    /// lose its ordering in the unparser, and `IGNORE NULLS` is never rendered, on an
    /// aggregate or a window, so both stay local on both `DuckDB` accessors.
    /// `approx_distinct` has no `DuckDB` name and stays local.
    #[test]
    fn duckdb_federates_the_ordered_aggregates_it_renders_and_keeps_the_rest_local() {
        use datafusion::functions_aggregate::approx_distinct::approx_distinct_udaf;
        use datafusion::functions_aggregate::expr_fn::{
            approx_distinct, array_agg, first_value, last_value, nth_value, percentile_cont, sum,
        };
        use datafusion::logical_expr::ExprFunctionExt as _;
        use datafusion::logical_expr::expr::NullTreatment;
        let ordered_array_agg = array_agg(col("s"))
            .order_by(vec![col("s").sort(true, true)])
            .build()
            .expect("ordered array_agg");
        let ordered_sum = sum(col("i"))
            .order_by(vec![col("i").sort(true, true)])
            .build()
            .expect("ordered sum");
        let first_value_ignoring_nulls = first_value(col("s"), vec![col("i").sort(true, true)])
            .null_treatment(NullTreatment::IgnoreNulls)
            .build()
            .expect("first_value IGNORE NULLS");
        for (route, support) in [
            ("duckdb", deny_spice_functions_for_duckdb_table_providers()),
            (
                "ducklake",
                deny_spice_functions_for_duckdb_dialect_without_carve_out(),
            ),
        ] {
            for rendered in [
                ordered_string_agg(),
                ordered_array_agg.clone(),
                first_value(col("s"), vec![col("s").sort(true, true)]),
                last_value(col("s"), vec![col("i").sort(false, true)]),
                percentile_cont(col("i").sort(true, false), lit(0.5)),
                unordered_string_agg(),
                ordered_sum.clone(),
            ] {
                assert!(
                    pushes(&plan_text_aggregating(rendered.clone()), &support),
                    "{rendered} renders its ordering for DuckDB, or does not depend on it, \
                     and must keep its {route} pushdown"
                );
            }
            for dropped in [
                nth_value(col("s"), 2, vec![col("i").sort(true, true)]),
                first_value_ignoring_nulls.clone(),
            ] {
                assert!(
                    !pushes(&plan_text_aggregating(dropped.clone()), &support),
                    "{dropped} would lose its ordering or IGNORE NULLS and must stay local on {route}"
                );
            }
            assert!(
                !pushes(&plan_aggregating(approx_distinct(col("i"))), &support),
                "approx_distinct must stay local on {route}"
            );
            assert!(
                !pushes(&plan_windowing(approx_distinct_udaf(), "i"), &support),
                "a windowed approx_distinct must stay local on {route}"
            );
            for window in nullable_value_windows() {
                let respecting = window
                    .clone()
                    .order_by(vec![col("g").sort(true, false)])
                    .build()
                    .expect("window respecting nulls");
                assert!(
                    pushes(&plan_with_window(respecting.clone()), &support),
                    "{respecting} must keep its {route} pushdown"
                );
                let ignoring = ignoring_nulls(window);
                assert!(
                    !pushes(&plan_with_window(ignoring.clone()), &support),
                    "{ignoring} would reach DuckDB respecting nulls and must stay local on {route}"
                );
            }
        }
    }

    /// `encode(x, 'hex')` still federates (the dialect rewrites it);
    /// `encode(x, 'base64')` stays local so `DuckDB` is never asked to
    /// charset-encode a `BLOB`.
    #[test]
    fn duckdb_federates_hex_encode_and_keeps_other_encodings_local() {
        use datafusion::functions::encoding::expr_fn::encode;
        let hex = plan_projecting(encode(col("s"), lit("hex")));
        let upper_hex = plan_projecting(encode(col("s"), lit("HEX")));
        let base64 = plan_projecting(encode(col("s"), lit("base64")));
        assert_duckdb_federation(&[base64, upper_hex], &[hex]);
    }

    /// `SQLite` has no dialect seam, so every built-in it cannot evaluate
    /// faithfully is denied by name or by call shape and stays local.
    #[test]
    fn sqlite_keeps_unfaithful_and_missing_functions_local() {
        use datafusion::functions::crypto::expr_fn::{md5, sha256};
        use datafusion::functions::datetime::expr_fn::{date_part, date_trunc};
        use datafusion::functions::encoding::expr_fn::encode;
        use datafusion::functions::expr_fn::{concat, lower, to_hex, upper};
        use datafusion::functions::regex::expr_fn::{
            regexp_count, regexp_instr, regexp_like, regexp_match, regexp_replace,
        };
        use datafusion::functions_aggregate::approx_distinct::approx_distinct_udaf;
        use datafusion::functions_aggregate::array_agg::array_agg_udaf;
        use datafusion::functions_aggregate::count::count_udaf;
        use datafusion::functions_aggregate::expr_fn::{
            approx_distinct, approx_median, array_agg, bit_and, bool_and, corr, first_value,
            last_value, median, nth_value, stddev, var_pop,
        };
        use datafusion::functions_aggregate::first_last::{first_value_udaf, last_value_udaf};
        use datafusion::functions_aggregate::median::median_udaf;
        use datafusion::logical_expr::expr::AggregateFunction;
        let support = deny_spice_functions_for_sqlite_table_providers();
        let month = Expr::Literal(ScalarValue::Utf8(Some("month".into())), None);

        for refused in [
            upper(col("s")),
            lower(col("s")),
            concat(vec![col("s"), lit("-")]),
            to_hex(col("start")),
            md5(col("s")),
            sha256(col("s")),
            encode(col("s"), lit("hex")),
            date_part(month.clone(), col("s")),
            date_trunc(month, col("s")),
            regexp_like(col("s"), lit("a"), None),
            regexp_replace(col("s"), lit("a"), lit("X"), None),
            regexp_match(col("s"), lit("a"), None),
            regexp_instr(col("s"), lit("a"), None, None, None, None, None),
            regexp_count(col("s"), lit("a"), None, None),
            user_call("btrim"),
        ] {
            assert!(
                !pushes(&plan_projecting(refused.clone()), &support),
                "{refused} must stay local on SQLite"
            );
        }

        for denied in [
            col("s").ilike(lit("%a%")),
            col("s").not_ilike(lit("%a%")),
            col("s").like(lit("%A%")),
            col("s").not_like(lit("%A%")),
        ] {
            assert!(
                !pushes(&plan_projecting(denied), &support),
                "SQLite LIKE folds ASCII case and has no ILIKE, so both stay local"
            );
        }

        // `SQLite` has no aggregate of these names; `first_value`, `last_value`
        // and `nth_value` exist only as window functions there. Its `count`
        // takes one argument.
        let two_argument_count = Expr::AggregateFunction(AggregateFunction::new_udf(
            count_udaf(),
            vec![col("i"), col("g")],
            false,
            None,
            vec![],
            None,
        ));
        for refused in [
            median(col("i")),
            approx_distinct(col("i")),
            array_agg(col("i")),
            first_value(col("i"), vec![]),
            last_value(col("i"), vec![]),
            nth_value(col("i"), 2, vec![col("i").sort(true, false)]),
            stddev(col("i")),
            var_pop(col("i")),
            corr(col("i"), col("g")),
            bool_and(col("i").gt(lit(0))),
            bit_and(col("i")),
            approx_median(col("i")),
            two_argument_count,
        ] {
            assert!(
                !pushes(&plan_aggregating(refused.clone()), &support),
                "{refused} must stay local on SQLite"
            );
        }
        for refused in [ordered_string_agg(), unordered_string_agg()] {
            assert!(
                !pushes(&plan_text_aggregating(refused.clone()), &support),
                "{refused} must stay local on SQLite"
            );
        }
        for refused in [median_udaf(), approx_distinct_udaf(), array_agg_udaf()] {
            assert!(
                !pushes(&plan_windowing(Arc::clone(&refused), "i"), &support),
                "a windowed {} must stay local on SQLite",
                refused.name()
            );
        }
        for window in [first_value_udaf(), last_value_udaf()] {
            assert!(
                pushes(&plan_windowing(Arc::clone(&window), "i"), &support),
                "SQLite runs {} as a window function, so the window must keep its pushdown",
                window.name()
            );
        }
        assert!(
            pushes(&plan_projecting(col("s")), &support),
            "a plain column must still federate on SQLite"
        );
    }

    /// `SQLite` is handed only the aggregates and window functions it has. Of
    /// every aggregate `DataFusion` registers, that is `count`, `sum`, `avg`,
    /// `min` and `max` — one added later stays local until it is listed — and
    /// over a window `first_value`, `last_value` and `nth_value` too. Every
    /// `DataFusion` window function is one `SQLite` has, but not with
    /// `IGNORE NULLS`, nor over a `DISTINCT` window,
    /// which `SQLite` refuses. A grouping set stays local: `SQLite` has none.
    #[test]
    fn postgres_federates_only_the_functions_it_evaluates_alike() {
        use datafusion::functions::datetime::expr_fn::{
            date_bin, date_part, date_trunc, to_char, to_date, to_timestamp, to_unixtime,
        };
        use datafusion::functions::encoding::expr_fn::encode;
        use datafusion::functions::expr_fn::{
            btrim, concat, round, signum, substr, to_hex, trunc, upper,
        };
        use datafusion::functions::regex::expr_fn::{regexp_like, regexp_replace};
        use datafusion::functions_aggregate::expr_fn::{approx_distinct, first_value, median, sum};
        use datafusion::functions_aggregate::first_last::first_value_udaf;
        use datafusion::functions_aggregate::median::median_udaf;
        use datafusion::logical_expr::{Operator, binary_expr};

        let support = deny_spice_functions_for_postgres_table_providers();
        let stamp = || {
            cast(
                col("start"),
                DataType::Timestamp(TimeUnit::Microsecond, None),
            )
        };
        let span = || cast(col("s"), DataType::Interval(IntervalUnit::MonthDayNano));
        let quarter_hour = || lit(ScalarValue::new_interval_mdn(0, 0, 900_000_000_000));
        let float = cast(col("start"), DataType::Float64);
        let decimal = cast(col("start"), DataType::Decimal128(12, 3));
        let regex = |op| binary_expr(col("s"), op, lit(r"\bfoo\b"));

        for refused in [
            to_char(stamp(), lit("%Y-%m-%d")),
            to_date(vec![col("s"), lit("%Y-%m-%d")]),
            to_timestamp(vec![col("s"), lit("%Y-%m-%d")]),
            to_unixtime(vec![stamp()]),
            concat(vec![col("s"), lit("-")]),
            encode(col("s"), lit("hex")),
            signum(col("start")),
            trunc(vec![float.clone(), lit(1)]),
            round(vec![float.clone()]),
            round(vec![float, lit(2)]),
            date_part(lit("epoch"), span()),
            date_part(lit("minute"), stamp() - stamp()),
            date_part(lit("second"), stamp()),
            trunc(vec![col("start"), lit(2)]),
            to_hex(cast(col("start"), DataType::Int32)),
            date_part(lit("year"), stamp()) / lit(4),
            date_part(lit("year"), stamp()) % lit(4),
            (date_part(lit("year"), stamp()) + lit(1)) / lit(4),
            round(vec![col("start"), lit(0)]) / lit(2),
            to_hex(lit(0_i64) - col("start")),
            round(vec![decimal.clone(), col("start")]),
            datafusion::functions::datetime::date_bin().call(vec![quarter_hour(), stamp()]),
            date_bin(
                lit(ScalarValue::new_interval_mdn(1, 0, 0)),
                stamp(),
                stamp(),
            ),
            date_bin(
                lit(ScalarValue::new_interval_mdn(0, 0, 2_400)),
                stamp(),
                stamp(),
            ),
            date_trunc(lit("quarters"), stamp()),
            regexp_like(col("s"), lit(r"\bfoo\b"), None),
            regexp_replace(col("s"), lit("(l+)"), lit("<$1>"), None),
            regex(Operator::RegexMatch),
            regex(Operator::RegexIMatch),
            regex(Operator::RegexNotMatch),
            regex(Operator::RegexNotIMatch),
        ] {
            assert!(
                !pushes(&plan_projecting(refused.clone()), &support),
                "{refused} must stay local on PostgreSQL"
            );
        }
        for federated in [
            upper(col("s")),
            btrim(vec![col("s")]),
            substr(col("s"), lit(2)),
            trunc(vec![col("start")]),
            date_part(lit("YEAR"), stamp()),
            date_part(lit("quarter"), span()),
            date_part(
                lit("epoch"),
                cast(col("s"), DataType::Time64(TimeUnit::Nanosecond)),
            ),
            trunc(vec![decimal.clone(), lit(2)]),
            to_hex(col("start")),
            date_bin(quarter_hour(), stamp(), stamp()),
            date_trunc(lit("quarter"), stamp()),
            date_trunc(lit("HOURS"), stamp()),
            round(vec![decimal, lit(2)]),
            round(vec![col("start"), lit(2)]),
            to_timestamp(vec![col("start")]),
            col("start") / lit(2),
            col("s").like(lit("%a%")),
        ] {
            assert!(
                pushes(&plan_projecting(federated.clone()), &support),
                "{federated} must keep its pushdown on PostgreSQL"
            );
        }

        for refused in [
            median(col("i")),
            approx_distinct(col("i")),
            first_value(col("i"), vec![]),
            datafusion::functions_aggregate::count::count_udaf().call(vec![col("i"), col("g")]),
        ] {
            assert!(
                !pushes(&plan_aggregating(refused.clone()), &support),
                "{refused} must stay local on PostgreSQL"
            );
        }
        assert!(pushes(&plan_aggregating(sum(col("i"))), &support));
        assert!(!pushes(&plan_windowing(median_udaf(), "i"), &support));
        assert!(
            pushes(&plan_windowing(first_value_udaf(), "i"), &support),
            "PostgreSQL has first_value as a window function"
        );
    }

    #[tokio::test]
    async fn postgres_keeps_calls_it_refuses_and_widened_quotients_local() {
        let ctx = datafusion::prelude::SessionContext::new();
        ctx.sql("CREATE TABLE t (id INT, i BIGINT, f DOUBLE, ts TIMESTAMP)")
            .await
            .expect("the table plans")
            .collect()
            .await
            .expect("the table is created");
        let support = deny_spice_functions_for_postgres_table_providers();
        for (sql, sent) in [
            (
                "SELECT date_part('year', ts) / 4, count(*) FROM t GROUP BY date_part('year', ts)",
                false,
            ),
            ("SELECT id FROM t GROUP BY id HAVING sum(i) / 2 = 21", false),
            ("SELECT id, sum(i) OVER (ORDER BY id) / 2 FROM t", false),
            ("SELECT min(date_part('year', ts)) / 4 FROM t", false),
            ("SELECT count(*) / 2 FROM t", true),
            ("SELECT max(i) / 2 FROM t", true),
            ("SELECT sum(i) + 2 FROM t", true),
            ("SELECT percentile_cont(f, 0.5) FROM t", false),
            ("SELECT percentile_cont(f, 0.5) OVER () FROM t", false),
            (
                "SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY f) FROM t",
                true,
            ),
            ("SELECT nth_value(i, -1) OVER (ORDER BY id) FROM t", false),
            ("SELECT nth_value(i, 0) OVER (ORDER BY id) FROM t", false),
            (
                "SELECT nth_value(i, 2147483648) OVER (ORDER BY id) FROM t",
                false,
            ),
            (
                "SELECT nth_value(i, 2147483647) OVER (ORDER BY id) FROM t",
                true,
            ),
            (
                "SELECT date_bin(INTERVAL '15 minutes', CAST(ts AS TIME), TIME '00:00:00') FROM t",
                false,
            ),
            ("SELECT row_number() OVER (ORDER BY id) FROM t", true),
            ("SELECT lag(i) OVER (ORDER BY id) FROM t", true),
        ] {
            let plan = ctx
                .sql(sql)
                .await
                .expect("the query plans")
                .into_unoptimized_plan();
            let optimized = ctx.state().optimize(&plan).expect("the plan optimizes");
            for plan in [plan, optimized] {
                assert_eq!(pushes(&plan, &support), sent, "{sql}\n{plan}");
            }
        }
    }

    #[tokio::test]
    async fn mysql_federates_only_what_it_evaluates_alike() {
        let ctx = datafusion::prelude::SessionContext::new();
        ctx.sql(
            "CREATE TABLE t (id INT, i BIGINT, f DOUBLE, d DECIMAL(12, 3), s VARCHAR, ts TIMESTAMP, u BIGINT UNSIGNED, n INT UNSIGNED, m SMALLINT UNSIGNED)",
        )
        .await
        .expect("the table plans")
        .collect()
        .await
        .expect("the table is created");
        let support = deny_spice_functions_for_mysql_table_providers();
        for (select, sent) in [
            ("substr(s, 1, 2)", true),
            ("substr(s, 2)", true),
            ("substr(s, 0, 2)", false),
            ("substr(s, -1)", false),
            ("substr(s, i)", false),
            ("substr(s, 1, i)", false),
            ("left(s, 2)", true),
            ("left(s, -1)", false),
            ("right(s, 0)", true),
            ("right(s, i)", false),
            ("ltrim(s)", true),
            ("ltrim(s, 'x')", false),
            ("btrim(s)", false),
            ("upper(s)", true),
            ("concat(s, 'x', i)", true),
            ("concat(s, f)", false),
            ("concat(s, ts)", false),
            ("nullif(i, 5)", true),
            ("nullif(s, 'x')", false),
            ("nullif(i, s)", false),
            ("coalesce(i, 0)", true),
            ("coalesce(s, NULL)", true),
            ("s = 'x'", true),
            ("s = 5", false),
            ("CAST(s AS INT)", false),
            ("i = id", true),
            ("ts > TIMESTAMP '2000-01-01'", true),
            ("ts + INTERVAL '1 day'", true),
            ("count(*) OVER (ORDER BY id ROWS 1 PRECEDING)", true),
            ("count(*) OVER (ORDER BY id GROUPS 1 PRECEDING)", false),
            ("coalesce(s, 'x')", true),
            ("greatest(i, 3)", false),
            ("least(i, 3)", false),
            ("log(f)", false),
            ("ln(f)", false),
            ("md5(s)", false),
            ("ascii(s)", false),
            ("round(f)", false),
            ("round(d, 1)", true),
            ("round(i)", true),
            ("round(i, -1)", true),
            ("reverse(s)", true),
            ("replace(s, 'a', 'b')", true),
            ("abs(f)", true),
            ("abs(i)", true),
            ("ceil(d)", true),
            ("ceil(f)", true),
            ("octet_length(s)", false),
            ("bit_length(s)", false),
            ("length(s)", true),
            ("CAST(CAST(ts AS DATE) AS INT)", false),
            ("round(d, id)", false),
            ("trunc(d, 1)", false),
            ("date_part('year', ts)", true),
            ("date_part('SECOND', ts)", true),
            ("date_part('week', ts)", false),
            ("date_part('quarter', ts)", false),
            ("date_part('epoch', ts)", false),
            ("date_part('day', ts - TIMESTAMP '2000-01-01')", false),
            ("date_trunc('month', ts)", false),
            ("to_char(ts, '%Y')", false),
            ("s ~ 'x[0-9]'", false),
            ("s ILIKE 'x'", false),
            ("s LIKE 'x'", true),
            ("CAST(i AS VARCHAR)", true),
            ("CAST(d AS VARCHAR)", true),
            ("CAST(f AS VARCHAR)", false),
            ("CAST(ts AS VARCHAR)", false),
            ("s || 'x'", true),
            ("s || f", false),
            ("i & 3", false),
            ("TRY_CAST(i AS INT)", false),
            ("CAST(i AS SMALLINT)", false),
            ("CAST(i AS BOOLEAN)", false),
            ("CAST(ts AS TIME)", false),
            ("CAST(ts AS TIMESTAMP(3))", false),
            ("CAST(i AS DECIMAL(38, 10))", true),
            ("CAST(i AS DECIMAL(38, 31))", false),
            ("CAST(i AS DECIMAL(18, 0))", false),
            ("CAST(d AS DECIMAL(12, 3))", true),
            ("CAST(d AS DECIMAL(12, 2))", true),
            ("CAST(d AS DECIMAL(11, 2))", false),
            ("CAST(f AS DECIMAL(12, 2))", false),
            ("CAST(u AS BIGINT)", false),
            ("CAST(u AS DECIMAL(20, 0))", true),
            ("CAST(s AS DATE)", false),
            ("CAST('2024-03-15' AS DATE)", true),
            ("ts + INTERVAL '1 month 1 day'", false),
            ("ts + INTERVAL '1 day 2 hours'", true),
            ("i % 3", true),
            ("(u % 2) - 1", false),
            (
                "count(*) OVER (ORDER BY id RANGE BETWEEN 1 PRECEDING AND CURRENT ROW)",
                false,
            ),
            (
                "count(*) OVER (ORDER BY id RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)",
                true,
            ),
            ("CAST(i AS INT)", true),
            ("CAST(ts AS TIME) + INTERVAL '1 second'", false),
            ("i | 8", false),
            ("i >> 1", false),
            ("ts - INTERVAL '1 day'", true),
            ("ts - INTERVAL '1 second'", true),
            ("CAST(ts AS DATE) - INTERVAL '1 day'", true),
            ("CAST(ts AS DATE) + INTERVAL '1 month'", true),
            ("ts - TIMESTAMP '2000-01-01'", false),
            ("u", true),
            ("u / 2", false),
            ("i / 2", true),
            ("row_number() OVER (ORDER BY id) / 2", false),
            ("max(i)", true),
            ("max(s)", false),
            ("min(s) OVER (ORDER BY id)", false),
            ("sum(i)", true),
            ("sum(i) FILTER (WHERE id > 1)", false),
            ("count(*)", true),
            ("count(DISTINCT i)", true),
            ("count(DISTINCT id, i)", true),
            ("count(i, s)", false),
            ("stddev(f)", true),
            ("var_pop(f)", true),
            ("any_value(i)", false),
            ("bit_or(i)", false),
            ("median(f)", false),
            ("row_number() OVER (ORDER BY id)", true),
            ("lag(i) OVER (ORDER BY id)", true),
            ("lag(i, 1, 0) OVER (ORDER BY id)", true),
            ("lag(i, 1, NULL) OVER (ORDER BY id)", true),
            ("lag(s, 1, 'x') OVER (ORDER BY id)", true),
            ("lag(s, 1, true) OVER (ORDER BY id)", false),
            ("lag(d, 1, 0) OVER (ORDER BY id)", true),
            ("lag(i, 1, id) OVER (ORDER BY id)", true),
            (
                "lag(CAST(d AS DECIMAL(20, 3)), 1, id) OVER (ORDER BY id)",
                true,
            ),
            ("lead(id, 1, 2147483647) OVER (ORDER BY id)", true),
            ("lag(n, 1, m) OVER (ORDER BY id)", true),
            ("lag(m, 1, n) OVER (ORDER BY id)", false),
            ("lead(i, -1) OVER (ORDER BY id)", false),
            ("i * d", true),
            ("i IN (SELECT id FROM t)", true),
            ("d * d", true),
            (
                "CAST(d AS DECIMAL(30, 15)) * CAST(d AS DECIMAL(30, 15))",
                true,
            ),
            (
                "CAST(d AS DECIMAL(30, 15)) * CAST(d AS DECIMAL(31, 16))",
                false,
            ),
            ("nth_value(i, 2) OVER (ORDER BY id)", true),
            ("nth_value(i, -1) OVER (ORDER BY id)", false),
            ("ntile(2) OVER (ORDER BY id)", true),
            ("avg(i) OVER (ORDER BY id)", true),
            ("count(i, s) OVER (ORDER BY id)", false),
            ("median(f) OVER (ORDER BY id)", false),
            ("sum(i) FILTER (WHERE id > 1) OVER (ORDER BY id)", false),
        ] {
            let sql = format!("SELECT {select} FROM t");
            let plan = ctx
                .sql(&sql)
                .await
                .expect("the query plans")
                .into_unoptimized_plan();
            let optimized = ctx.state().optimize(&plan).expect("the plan optimizes");
            for plan in [plan, optimized] {
                assert_eq!(pushes(&plan, &support), sent, "{sql}\n{plan}");
            }
        }
        // The optimizer casts the operands of these to one type, which MySQL reads alike.
        for select in [
            "u - 100",
            "i IN ('5', '6')",
            "nullif(d, f)",
            "CAST(id AS DATE)",
            "CAST(830905 AS DATE)",
            "CAST('070523' AS DATE)",
            "d & 1",
            "concat(s, u)",
            "ceil(i)",
            "floor(i)",
            "reverse(s IS NULL)",
            "CAST(ts AS DATE) - INTERVAL '1 second'",
            "CAST(ts AS DATE) + 1",
            "coalesce(i, s)",
            "coalesce(d, f)",
            "lag(i, 1, 0e0) OVER (ORDER BY id)",
            "lag(id, 1, 2147483648) OVER (ORDER BY id)",
            "lag(id, 1, i) OVER (ORDER BY id)",
            "lag(d, 1, 1234567890) OVER (ORDER BY id)",
            "d * CAST(id AS DECIMAL(40, 0))",
            "i IN (SELECT s FROM t)",
            "i NOT IN (SELECT s FROM t)",
            "d = ANY (SELECT f FROM t)",
        ] {
            let plan = ctx
                .sql(&format!("SELECT {select} FROM t"))
                .await
                .expect("the query plans")
                .into_unoptimized_plan();
            assert!(!pushes(&plan, &support), "{plan}");
        }
        for (group, sent) in [
            ("id", true),
            ("ROLLUP (id)", false),
            ("ROLLUP (id, i)", false),
            ("CUBE (id)", false),
            ("GROUPING SETS ((id), ())", false),
        ] {
            let sql = format!("SELECT id, grouping(id), sum(i) FROM t GROUP BY {group}");
            let plan = ctx
                .sql(&sql)
                .await
                .expect("the query plans")
                .into_unoptimized_plan();
            assert_eq!(pushes(&plan, &support), sent, "{sql}");
        }
    }

    /// A scan is asked about each of its filters with a schema that does not qualify
    /// the columns, although the filters do.
    #[test]
    fn mysql_reads_the_type_of_a_qualified_column_in_a_scan_filter() {
        let scope = DFSchema::try_from(Schema::new(vec![
            Field::new("i", DataType::Int64, true),
            Field::new("s", DataType::Utf8, true),
        ]))
        .expect("schema");
        let support = deny_spice_functions_for_mysql_table_providers();
        for (filter, sent) in [
            (
                datafusion::functions::math::expr_fn::abs(col("t.i")).eq(lit(1)),
                true,
            ),
            (
                datafusion::functions::expr_fn::upper(col("t.s")).eq(lit("X")),
                true,
            ),
            (
                datafusion::functions::math::expr_fn::abs(col("t.missing")).eq(lit(1)),
                false,
            ),
        ] {
            assert_eq!(support.supports(&filter, Some(&scope)), sent, "{filter}");
        }
    }

    /// The same for `PostgreSQL`.
    #[test]
    fn postgres_reads_the_type_of_a_qualified_column_in_a_scan_filter() {
        use datafusion::functions::datetime::expr_fn::{date_part, date_trunc};
        use datafusion::functions::expr_fn::round;

        let scope = DFSchema::try_from(Schema::new(vec![
            Field::new("i", DataType::Int64, true),
            Field::new("f", DataType::Float64, true),
            Field::new("s", DataType::Utf8, true),
            Field::new("ts", DataType::Timestamp(TimeUnit::Microsecond, None), true),
        ]))
        .expect("schema");
        let support = deny_spice_functions_for_postgres_table_providers();
        for (filter, sent) in [
            (date_part(lit("year"), col("t.ts")).eq(lit(2024)), true),
            (round(vec![col("t.i"), lit(2)]).eq(lit(1)), true),
            (round(vec![col("t.f"), lit(2)]).eq(lit(1)), false),
            (date_part(lit("year"), col("t.missing")).eq(lit(1)), false),
            (date_part(lit("year"), col("t.s")).eq(lit(2024)), false),
            (date_trunc(lit("year"), col("t.ts")).is_not_null(), true),
            (date_trunc(lit("year"), col("t.s")).is_not_null(), false),
        ] {
            assert_eq!(support.supports(&filter, Some(&scope)), sent, "{filter}");
        }
    }

    /// A misspelled name would silently cost its function the pushdown.
    #[test]
    fn every_function_mysql_is_given_is_a_datafusion_function() {
        let state = datafusion::prelude::SessionContext::new().state();
        for name in super::MYSQL_NUMERIC_FUNCTIONS
            .iter()
            .chain(super::MYSQL_TEXT_FUNCTIONS)
        {
            assert!(state.scalar_functions().contains_key(*name), "{name}");
        }
        for name in super::MYSQL_AGGREGATES {
            assert!(state.aggregate_functions().contains_key(*name), "{name}");
        }
        for name in super::MYSQL_WINDOW_FUNCTIONS {
            assert!(state.window_functions().contains_key(*name), "{name}");
        }
    }

    /// A misspelled name would silently cost its function the pushdown.
    #[test]
    fn every_function_postgres_is_given_is_a_datafusion_function() {
        let context = datafusion::prelude::SessionContext::new();
        let state = context.state();
        for name in super::POSTGRES_SCALAR_FUNCTIONS {
            assert!(state.scalar_functions().contains_key(*name), "{name}");
        }
        for name in super::POSTGRES_AGGREGATES {
            assert!(state.aggregate_functions().contains_key(*name), "{name}");
        }
        for name in super::POSTGRES_WINDOW_FUNCTIONS {
            assert!(
                state.window_functions().contains_key(*name)
                    || state.aggregate_functions().contains_key(*name),
                "{name}"
            );
        }
    }

    #[test]
    fn sqlite_federates_only_the_aggregates_and_windows_it_has() {
        use datafusion::functions_aggregate::all_default_aggregate_functions;
        use datafusion::functions_aggregate::count::count_udaf;
        use datafusion::functions_aggregate::expr_fn::sum;
        use datafusion::functions_window::all_default_window_functions;
        use datafusion::logical_expr::expr::{AggregateFunction, WindowFunction};
        use datafusion::logical_expr::{
            AggregateUDF, ExprFunctionExt as _, GroupingSet, WindowFunctionDefinition,
        };
        let support = deny_spice_functions_for_sqlite_table_providers();
        // Calls over an integer column. With no scope a `sum` or `avg` stays local
        // whatever its name, since its operand could be a decimal.
        let scope = DFSchema::try_from(Schema::new(vec![Field::new("i", DataType::Int64, true)]))
            .expect("scope of i");

        let federated = |definition: fn(Arc<AggregateUDF>) -> Expr| {
            let mut names: Vec<String> = all_default_aggregate_functions()
                .into_iter()
                .filter(|udaf| support.supports(&definition(Arc::clone(udaf)), Some(&scope)))
                .map(|udaf| udaf.name().to_string())
                .collect();
            names.sort();
            names
        };
        assert_eq!(
            federated(|udaf| Expr::AggregateFunction(AggregateFunction::new_udf(
                udaf,
                vec![col("i")],
                false,
                None,
                vec![],
                None,
            ))),
            ["avg", "count", "max", "min", "sum"],
            "only SQLite's own aggregates may federate"
        );
        assert_eq!(
            federated(|udaf| Expr::from(WindowFunction::new(
                WindowFunctionDefinition::AggregateUDF(udaf),
                vec![col("i")],
            ))),
            [
                "avg",
                "count",
                "first_value",
                "last_value",
                "max",
                "min",
                "nth_value",
                "sum"
            ],
            "only an aggregate SQLite runs over a window may federate as one"
        );
        for udwf in all_default_window_functions() {
            let window = Expr::from(WindowFunction::new(
                WindowFunctionDefinition::WindowUDF(Arc::clone(&udwf)),
                vec![col("i")],
            ));
            assert!(
                support.supports(&window, Some(&scope)),
                "SQLite has the {} window function, so it must keep its pushdown",
                udwf.name()
            );
        }

        for window in nullable_value_windows() {
            let respecting = window
                .clone()
                .order_by(vec![col("g").sort(true, false)])
                .build()
                .expect("window respecting nulls");
            assert!(
                pushes(&plan_with_window(respecting.clone()), &support),
                "{respecting} must keep its SQLite pushdown"
            );
            let ignoring = ignoring_nulls(window);
            assert!(
                !pushes(&plan_with_window(ignoring.clone()), &support),
                "{ignoring} would reach SQLite respecting nulls and must stay local"
            );
        }

        let distinct_count = Expr::from(WindowFunction::new(
            WindowFunctionDefinition::AggregateUDF(count_udaf()),
            vec![col("i")],
        ))
        .partition_by(vec![col("g")])
        .distinct()
        .build()
        .expect("count(DISTINCT i) OVER (PARTITION BY g)");
        assert!(
            !pushes(&plan_with_window(distinct_count), &support),
            "SQLite refuses DISTINCT in a window, so it must stay local"
        );

        let rollup = decimal_scan()
            .aggregate(
                vec![Expr::GroupingSet(GroupingSet::Rollup(vec![col("g")]))],
                vec![sum(col("i"))],
            )
            .expect("aggregate")
            .build()
            .expect("build plan");
        assert!(
            !pushes(&rollup, &support),
            "SQLite has no ROLLUP, so the grouping must stay local"
        );
        assert!(
            pushes(&plan_aggregating(sum(col("i"))), &support),
            "a plain GROUP BY with sum must keep its SQLite pushdown"
        );
    }

    /// Every policy keeps `IGNORE NULLS`, and an aggregate `ORDER BY` the answer
    /// depends on, above the federated scan, whatever the backend: `PostgreSQL`
    /// and `MySQL`, whose policies add no aggregate or window check of their own,
    /// included. `PostgreSQL` 17 has no `IGNORE NULLS` and `MySQL` no `ORDER BY`
    /// inside a call. The same window respecting nulls, and an ordering that cannot
    /// change a `sum`, keep their pushdown everywhere, and `DuckDB`, whose dialect
    /// renders an `array_agg` ordering, keeps that one too.
    #[test]
    fn every_backend_keeps_calls_with_unrendered_clauses_local() {
        use datafusion::functions_aggregate::expr_fn::{array_agg, sum};
        use datafusion::functions_window::expr_fn::lag;
        use datafusion::logical_expr::ExprFunctionExt as _;
        let ordered_array_agg = array_agg(col("s"))
            .order_by(vec![col("i").sort(false, true)])
            .build()
            .expect("ordered array_agg");
        let ordered_sum = sum(col("i"))
            .order_by(vec![col("i").sort(false, true)])
            .build()
            .expect("ordered sum");
        let lag_respecting_nulls = lag(col("i"), Some(1), None)
            .order_by(vec![col("g").sort(true, false)])
            .build()
            .expect("lag respecting nulls");
        let mut wrong = Vec::new();
        for (backend, support, renders_array_agg_ordering) in [
            (
                "duckdb",
                deny_spice_functions_for_duckdb_table_providers(),
                true,
            ),
            (
                "ducklake",
                deny_spice_functions_for_duckdb_dialect_without_carve_out(),
                true,
            ),
            (
                "sqlite",
                deny_spice_functions_for_sqlite_table_providers(),
                false,
            ),
            (
                "mysql",
                deny_spice_functions_for_mysql_table_providers(),
                false,
            ),
            (
                "postgres",
                deny_spice_functions_for_postgres_table_providers(),
                false,
            ),
            (
                "bigquery",
                deny_spice_functions_for_bigquery_table_providers(),
                false,
            ),
            (
                "any other source",
                runtime_udfs_api::deny_spice_functions_for_table_providers(),
                false,
            ),
        ] {
            for window in nullable_value_windows() {
                let ignoring = ignoring_nulls(window);
                if pushes(&plan_with_window(ignoring.clone()), &support) {
                    wrong.push(format!(
                        "{backend}: {ignoring} federates, and would come back respecting nulls"
                    ));
                }
            }
            if !pushes(&plan_with_window(lag_respecting_nulls.clone()), &support) {
                wrong.push(format!("{backend}: lag respecting nulls lost its pushdown"));
            }
            if pushes(&plan_text_aggregating(ordered_array_agg.clone()), &support)
                != renders_array_agg_ordering
            {
                wrong.push(format!(
                    "{backend}: array_agg(s ORDER BY i DESC) {}",
                    if renders_array_agg_ordering {
                        "lost the pushdown its dialect renders"
                    } else {
                        "federates without its ordering"
                    }
                ));
            }
            if !pushes(&plan_text_aggregating(ordered_sum.clone()), &support) {
                wrong.push(format!(
                    "{backend}: sum(i ORDER BY i DESC) lost its pushdown, though an ORDER BY \
                     cannot change a sum"
                ));
            }
        }
        assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    }

    /// The window functions whose answer depends on `IGNORE NULLS`, unordered.
    fn nullable_value_windows() -> [Expr; 5] {
        use datafusion::functions_window::expr_fn::{
            first_value, lag, last_value, lead, nth_value,
        };
        [
            lag(col("i"), Some(1), None),
            lead(col("i"), Some(1), None),
            first_value(col("i")),
            last_value(col("i")),
            nth_value(col("i"), 2),
        ]
    }

    /// `window` ordered by `g` with `IGNORE NULLS`.
    fn ignoring_nulls(window: Expr) -> Expr {
        use datafusion::logical_expr::ExprFunctionExt as _;
        use datafusion::logical_expr::expr::NullTreatment;
        window
            .order_by(vec![col("g").sort(true, false)])
            .null_treatment(NullTreatment::IgnoreNulls)
            .build()
            .expect("window ignoring nulls")
    }

    /// A scan of `t(id, s, a)` with `s` text and `a` binary, filtered by
    /// `predicate` and projecting `projection` — the shapes #14355 and #14397
    /// measured.
    fn plan_over_binary(predicate: Option<Expr>, projection: Expr) -> LogicalPlan {
        plan_over(
            vec![
                Field::new("id", DataType::Int64, true),
                Field::new("s", DataType::Utf8, true),
                Field::new("a", DataType::Binary, true),
            ],
            predicate,
            projection,
        )
    }

    /// A scan of `t` with `fields`, filtered by `predicate` and projecting
    /// `projection`.
    fn plan_over(fields: Vec<Field>, predicate: Option<Expr>, projection: Expr) -> LogicalPlan {
        let mut plan = table_scan(Some("t"), &Schema::new(fields), None).expect("scan t");
        if let Some(predicate) = predicate {
            plan = plan.filter(predicate).expect("filter");
        }
        plan.project(vec![projection])
            .expect("project")
            .build()
            .expect("build plan")
    }

    /// Asserts, through both `DuckDB` accessors, that every plan in `local`
    /// stays local and every plan in `federated` still federates.
    fn assert_duckdb_federation(local: &[LogicalPlan], federated: &[LogicalPlan]) {
        for (accessor, support) in [
            (
                "table providers",
                deny_spice_functions_for_duckdb_table_providers(),
            ),
            (
                "DuckLake catalog",
                deny_spice_functions_for_duckdb_dialect_without_carve_out(),
            ),
        ] {
            for plan in local {
                assert!(
                    contains_unsupported_functions(plan, &support)
                        .expect("the support check must not error"),
                    "the {accessor} accessor must keep this plan local:\n{plan}"
                );
            }
            for plan in federated {
                assert!(
                    !contains_unsupported_functions(plan, &support)
                        .expect("the support check must not error"),
                    "the {accessor} accessor must still federate:\n{plan}"
                );
            }
        }
    }

    /// Regression test for #14397, through both `DuckDB` accessors: no cast into
    /// a binary type has a `DuckDB` rendering that answers what `DataFusion`
    /// does, so a plan holding one, in a projection or a filter, stays local.
    #[test]
    fn a_duckdb_cast_into_binary_is_not_federated() {
        assert_duckdb_federation(
            &[
                plan_over_binary(None, cast(col("s"), DataType::Binary)),
                plan_over_binary(None, try_cast(col("s"), DataType::Binary)),
                plan_over_binary(
                    Some(cast(col("s"), DataType::Binary).eq(col("a"))),
                    col("id"),
                ),
                // A literal cast is sent as the bare string, which `DuckDB`
                // reads under its own escape rules.
                plan_over_binary(
                    Some(col("a").eq(cast(lit("\\xFF"), DataType::Binary))),
                    col("id"),
                ),
            ],
            // Casts into other types, and the binary column itself, still
            // federate: the refusal costs only the casts it is about.
            &[
                plan_over_binary(None, col("a")),
                plan_over_binary(None, cast(col("s"), DataType::Utf8View)),
                plan_over_binary(Some(col("a").is_not_null()), col("id")),
            ],
        );
    }

    /// Regression test for #14355, through both `DuckDB` accessors: a cast of a
    /// binary column into text answers with a row on `DuckDB` where
    /// `DataFusion` raises (`CAST`) or answers NULL (`TRY_CAST`), so a plan
    /// holding one, in a projection or a filter, must stay local.
    #[test]
    fn a_duckdb_text_cast_over_a_binary_column_is_not_federated() {
        assert_duckdb_federation(
            &[
                plan_over_binary(None, cast(col("a"), DataType::Utf8)),
                plan_over_binary(None, try_cast(col("a"), DataType::Utf8)),
                plan_over_binary(None, cast(col("a"), DataType::Utf8View)),
                plan_over_binary(
                    Some(cast(col("a"), DataType::Utf8).like(lit("%bad%"))),
                    col("id"),
                ),
            ],
            // The binary column itself, and a text cast over a non-binary
            // column, still federate: the refusal costs only the casts it is
            // about.
            &[
                plan_over_binary(None, col("a")),
                plan_over_binary(None, cast(col("id"), DataType::Utf8)),
                plan_over_binary(Some(col("a").is_not_null()), col("id")),
            ],
        );
    }

    /// A scan of `t(id, f, d)` with `f` a float and `d` a decimal, filtered by
    /// `predicate` and projecting `projection` — the shapes #14482 measured.
    fn plan_over_fractions(predicate: Option<Expr>, projection: Expr) -> LogicalPlan {
        plan_over(
            vec![
                Field::new("id", DataType::Int64, true),
                Field::new("f", DataType::Float64, true),
                Field::new("d", DataType::Decimal128(10, 2), true),
            ],
            predicate,
            projection,
        )
    }

    /// Regression test for #14482, through every policy whose engine rounds a
    /// fractional value cast into an integer where `DataFusion` truncates: a
    /// plan holding such a cast, in a projection or a filter, must stay local
    /// on `DuckDB` (both accessors), `PostgreSQL` and `MySQL`. The same policies
    /// decide the scan-level filter pushdown, so a filter over the cast is kept
    /// out of the pushed-down scan too rather than pre-applied by the engine
    /// with its own rounding.
    #[test]
    fn a_fractional_to_integer_cast_is_not_federated_to_an_engine_that_rounds() {
        for (policy, support) in [
            (
                "DuckDB table providers",
                deny_spice_functions_for_duckdb_table_providers(),
            ),
            (
                "DuckLake catalog",
                deny_spice_functions_for_duckdb_dialect_without_carve_out(),
            ),
            (
                "PostgreSQL",
                deny_spice_functions_for_postgres_table_providers(),
            ),
            ("MySQL", deny_spice_functions_for_mysql_table_providers()),
            (
                "BigQuery",
                deny_spice_functions_for_bigquery_table_providers(),
            ),
        ] {
            for plan in [
                plan_over_fractions(None, cast(col("f"), DataType::Int32)),
                plan_over_fractions(None, try_cast(col("f"), DataType::Int64)),
                plan_over_fractions(None, cast(col("d"), DataType::Int16)),
                plan_over_fractions(None, cast(col("id") * lit(1.5_f64), DataType::Int32)),
                plan_over_fractions(
                    Some(cast(col("id") * lit(1.5_f64), DataType::Int32).eq(lit(2))),
                    col("id"),
                ),
                plan_over_fractions(
                    Some(try_cast(col("d"), DataType::Int64).gt(lit(1))),
                    col("id"),
                ),
            ] {
                assert!(
                    contains_unsupported_functions(&plan, &support)
                        .expect("the support check must not error"),
                    "the {policy} policy must keep this plan local:\n{plan}"
                );
            }

            // The fractional columns themselves, a cast between integers, a
            // cast into a fractional type and a comparison over a fraction
            // still federate: the refusal costs only the casts it is about.
            for plan in [
                plan_over_fractions(None, col("f")),
                plan_over_fractions(None, col("d")),
                plan_over_fractions(None, cast(col("id"), DataType::Int32)),
                plan_over_fractions(None, cast(col("id"), DataType::Float64)),
                plan_over_fractions(None, cast(col("f"), DataType::Float32)),
                plan_over_fractions(Some(col("f").gt(lit(1.5_f64))), col("id")),
            ] {
                assert!(
                    !contains_unsupported_functions(&plan, &support)
                        .expect("the support check must not error"),
                    "the {policy} policy must still federate:\n{plan}"
                );
            }
        }
    }

    /// Regression test for #14482 on the generic-driver routes: the gate an ADBC
    /// driver name or an ODBC profile resolves to must refuse the same cast the
    /// engine's own connector refuses, and an engine that truncates like
    /// `DataFusion`, or one with no gate, keeps the plain policy.
    #[test]
    fn the_engine_gate_refuses_a_fractional_to_integer_cast_where_the_engine_rounds() {
        use datafusion::prelude::cast;
        let rounding = cast(lit(1.5_f64), DataType::Int64);
        let harmless = cast(lit(1_i64), DataType::Int32);
        for engine in [
            "bigquery",
            "duckdb",
            "postgres",
            "postgresql",
            "mysql",
            "snowflake",
            "athena",
        ] {
            let gate = expression_support_for_engine(engine)
                .unwrap_or_else(|| panic!("{engine} rounds the cast, so it needs a gate"));
            assert!(
                !gate(&rounding, None),
                "{engine} rounds {rounding}, so its gate must keep it local"
            );
            assert!(
                gate(&harmless, None),
                "{engine} evaluates {harmless} as DataFusion does, so its gate must let it federate"
            );
        }
        for engine in ["databricks", "flightsql", "unknown"] {
            assert!(
                expression_support_for_engine(engine).is_none(),
                "{engine} has no gate: it truncates like DataFusion, or no policy exists for it"
            );
        }
    }

    /// Regression test for #14753 and #14754: through a generic driver,
    /// `SQLite` reads a date or timestamp literal as the number its year
    /// parses to and cannot parse an interval, so every temporal value stays
    /// local — including the canonical date literal the `SQLite` connector's
    /// own dialect renders faithfully — while the plain comparisons around
    /// them keep federating.
    #[test]
    fn the_sqlite_driver_gate_keeps_every_temporal_value_local() {
        let gate = expression_support_for_engine("sqlite")
            .expect("SQLite reached through a driver needs a gate");
        let timestamp_literal = cast(
            lit("2026-01-30 23:00:00"),
            DataType::Timestamp(TimeUnit::Nanosecond, None),
        );
        let date_literal = cast(lit("2026-01-31"), DataType::Date32);
        let refused = [
            ("a string cast into a timestamp (#14753)", timestamp_literal),
            ("a canonical string cast into a date", date_literal),
            (
                "a timestamp value",
                lit(ScalarValue::TimestampNanosecond(
                    Some(1_769_814_000_000_000_000),
                    None,
                )),
            ),
            ("a date value", lit(ScalarValue::Date32(Some(20_484)))),
            (
                "an interval (#14754)",
                lit(ScalarValue::new_interval_mdn(0, 0, 3_600_000_000_000)),
            ),
            ("a TRY_CAST", try_cast(col("v"), DataType::Int64)),
        ];
        let schema = DFSchema::try_from(Schema::new(vec![
            Field::new("v", DataType::Utf8, true),
            Field::new("n", DataType::Int32, true),
        ]))
        .expect("build the test schema");
        for (what, expr) in refused {
            assert!(
                !gate(&expr, Some(&schema)),
                "{what} must stay local: {expr}"
            );
        }
        for expr in [
            col("v"),
            lit("2026-01-31"),
            lit(1_i64),
            cast(col("n"), DataType::Int64),
        ] {
            assert!(gate(&expr, Some(&schema)), "{expr} must still federate");
        }
    }

    /// The local half of #14482, pinned so the refusal above cannot outlive
    /// the divergence it exists for: `DataFusion` truncates a fractional value
    /// cast into an integer — toward zero for a float, and by integer division
    /// for a decimal — where the engines above round it.
    #[tokio::test]
    async fn datafusion_truncates_a_fractional_value_cast_into_an_integer() {
        let ctx = datafusion::prelude::SessionContext::new();
        let batches = ctx
            .sql(
                "SELECT CAST(1.5 AS INT) AS a, CAST(-1.5 AS INT) AS b, CAST(2.5 AS BIGINT) AS c, \
                 TRY_CAST(2.49 AS SMALLINT) AS d, CAST(CAST(2.49 AS DECIMAL(4, 2)) AS INT) AS e, \
                 CAST(CAST(-2.5 AS DECIMAL(4, 1)) AS INT) AS f",
            )
            .await
            .expect("the casts plan")
            .collect()
            .await
            .expect("the casts run");
        datafusion::assert_batches_eq!(
            [
                "+---+----+---+---+---+----+",
                "| a | b  | c | d | e | f  |",
                "+---+----+---+---+---+----+",
                "| 1 | -1 | 2 | 2 | 2 | -2 |",
                "+---+----+---+---+---+----+",
            ],
            &batches
        );
    }

    /// Regression test for #13887, through the `BigQuery` policy: a plan that
    /// casts a column into a decimal scale past `BIGNUMERIC` stays local, while
    /// a text column cast into a timestamp of any unit, the most common
    /// `BigQuery` query shape, keeps federating as one statement.
    #[test]
    fn only_a_decimal_cast_past_bignumeric_scale_is_kept_from_bigquery() {
        use arrow::datatypes::TimeUnit;
        use datafusion::prelude::cast;
        let support = deny_spice_functions_for_bigquery_table_providers();
        let wide_decimal_and_id = vec![
            Field::new("d", DataType::Decimal256(76, 38), true),
            Field::new("id", DataType::Int64, true),
        ];
        let plan = plan_over(
            wide_decimal_and_id,
            Some(
                cast(col("d"), DataType::Decimal256(76, 42))
                    .gt(lit(ScalarValue::Decimal256(None, 76, 42))),
            ),
            col("id"),
        );
        assert!(
            contains_unsupported_functions(&plan, &support)
                .expect("the support check must not error"),
            "the BigQuery policy must keep this plan local:\n{plan}"
        );
        let text_and_id = || {
            vec![
                Field::new("s", DataType::Utf8, true),
                Field::new("id", DataType::Int64, true),
            ]
        };
        let nanos = DataType::Timestamp(TimeUnit::Nanosecond, None);
        let micros = DataType::Timestamp(TimeUnit::Microsecond, None);
        for plan in [
            plan_projecting(cast(col("s"), nanos.clone())),
            plan_over(
                text_and_id(),
                Some(
                    cast(col("s"), nanos).gt(lit(ScalarValue::TimestampNanosecond(
                        Some(1_768_473_000_390_436_170),
                        None,
                    ))),
                ),
                col("id"),
            ),
            plan_projecting(cast(col("s"), micros.clone())),
            plan_over(
                text_and_id(),
                Some(
                    cast(col("s"), micros).gt(lit(ScalarValue::TimestampMicrosecond(
                        Some(1_768_473_000_390_436),
                        None,
                    ))),
                ),
                col("id"),
            ),
        ] {
            assert!(
                !contains_unsupported_functions(&plan, &support)
                    .expect("the support check must not error"),
                "the BigQuery policy must still federate:\n{plan}"
            );
        }
    }

    /// The backend policies every test of a universal refusal runs over: the
    /// plain one every catalog connector takes and each backend's own, plus the
    /// plain policy with an engine's expression gate added the way the ADBC and
    /// ODBC routes add it, which has to keep the universal refusal rather than
    /// replace it.
    fn every_backend_policy() -> Vec<(&'static str, FunctionSupport)> {
        let mut policies = vec![
            ("plain", function_support()),
            ("DuckDB", deny_spice_functions_for_duckdb_table_providers()),
            (
                "DuckLake",
                deny_spice_functions_for_duckdb_dialect_without_carve_out(),
            ),
            (
                "BigQuery",
                deny_spice_functions_for_bigquery_table_providers(),
            ),
            (
                "PostgreSQL",
                deny_spice_functions_for_postgres_table_providers(),
            ),
            ("SQLite", deny_spice_functions_for_sqlite_table_providers()),
            ("MySQL", deny_spice_functions_for_mysql_table_providers()),
        ];
        for engine in ["duckdb", "postgresql", "mysql"] {
            let gate = expression_support_for_engine(engine).expect("engine has a gate");
            policies.push((
                engine,
                runtime_udfs_api::and_expression_support(function_support(), gate),
            ));
        }
        policies
    }

    fn similar_to(pattern: &str, negated: bool, escape_char: Option<char>) -> Expr {
        Expr::SimilarTo(datafusion::logical_expr::expr::Like::new(
            negated,
            Box::new(col("s")),
            Box::new(lit(pattern)),
            escape_char,
            false,
        ))
    }

    /// Regression: the unparser renders `SIMILAR TO` as `LIKE` with the
    /// pattern unchanged, so `s SIMILAR TO 'cust_[0-9]+'` reached `DuckDB` as
    /// `s LIKE 'cust_[0-9]+'` and counted 0 rows where `DataFusion` counts every
    /// `cust_<digits>`. It stays local on every backend, negated, escaped, as a
    /// filter and as a projection; a plain `LIKE` keeps its pushdown.
    #[test]
    fn similar_to_stays_local_on_every_backend() {
        let refused = [
            similar_to("cust_[0-9]+", false, None),
            similar_to("cust_[0-9]+", true, None),
            similar_to("a!%c", false, Some('!')),
        ];
        for (policy, support) in every_backend_policy() {
            for expr in &refused {
                for plan in [plan_filtering(expr.clone()), plan_projecting(expr.clone())] {
                    assert!(
                        !pushes(&plan, &support),
                        "the {policy} policy must evaluate {expr} locally:\n{plan}"
                    );
                }
            }
            // SQLite keeps every `LIKE` local on purpose (its `LIKE` folds
            // ASCII case; see `sqlite_can_evaluate_expression`), so only the
            // other policies are expected to federate a plain one.
            if policy == "SQLite" {
                continue;
            }
            let like = plan_filtering(col("s").like(lit("cust_%")));
            assert!(
                pushes(&like, &support),
                "the {policy} policy must still federate a plain LIKE"
            );
        }
    }

    /// Regression: `DuckDB` answers `x / 0` and `x % 0` with `NULL`, where
    /// `DataFusion` fails an integer one and answers a float `/` with an
    /// infinity, so a `/` or `%` federates only over a literal divisor that is
    /// neither zero nor `-1`.
    #[test]
    fn duckdb_keeps_a_possibly_zero_divisor_local() {
        for (route, support) in [
            ("duckdb", deny_spice_functions_for_duckdb_table_providers()),
            (
                "ducklake",
                deny_spice_functions_for_duckdb_dialect_without_carve_out(),
            ),
        ] {
            for refused in [
                col("i") / lit(0_i64),
                col("i") % lit(0_i64),
                col("f") / lit(0.0_f64),
                col("f") / lit(-0.0_f64),
                col("f") / lit(f64::NAN),
                col("i") / lit(ScalarValue::Int64(None)),
                col("i") / cast(lit(0_i64), DataType::Int32),
                col("i") / Expr::Negative(Box::new(lit(1_i64))),
                col("i") / lit(-1_i64),
                col("i") / col("g"),
                col("i") % col("g"),
                col("i") / (col("g") - lit(3_i32)),
                (col("i") / col("g")).gt(lit(0_i64)),
            ] {
                assert!(
                    !pushes(&plan_dividing(refused.clone()), &support),
                    "{refused} must stay local on {route}"
                );
            }
            for allowed in [
                col("i") / lit(2_i64),
                col("i") % lit(2_i64),
                col("i") / Expr::Negative(Box::new(lit(2_i64))),
                col("i") / cast(lit(2_i64), DataType::Int32),
                col("f") / lit(2.0_f64),
                col("f") % lit(0.5_f64),
                col("f") / cast(lit(2_i64), DataType::Float64),
                col("i") * col("g"),
            ] {
                assert!(
                    pushes(&plan_dividing(allowed.clone()), &support),
                    "{allowed} must keep its {route} pushdown"
                );
            }
        }
    }

    /// Regression: with no `ESCAPE`, `DataFusion` reads a backslash in a `LIKE`
    /// pattern as an escape and `DuckDB` reads it literally, so `'a%c' LIKE
    /// 'a\%c'` was `false` federated and `true` locally.
    #[test]
    fn duckdb_keeps_a_backslash_like_pattern_local() {
        let with_escape = |pattern: &str, escape_char| {
            Expr::Like(datafusion::logical_expr::expr::Like::new(
                false,
                Box::new(col("s")),
                Box::new(lit(pattern)),
                escape_char,
                false,
            ))
        };
        for (route, support) in [
            ("duckdb", deny_spice_functions_for_duckdb_table_providers()),
            (
                "ducklake",
                deny_spice_functions_for_duckdb_dialect_without_carve_out(),
            ),
        ] {
            for refused in [
                col("s").like(lit("a\\%c")),
                col("s").not_like(lit("a\\_c")),
                col("s").ilike(lit("A\\%C")),
                col("s").like(col("s")),
                col("s").like(lit(ScalarValue::Utf8(None))),
            ] {
                assert!(
                    !pushes(&plan_filtering(refused.clone()), &support),
                    "{refused} must stay local on {route}"
                );
            }
            for allowed in [
                col("s").like(lit("a%c")),
                col("s").ilike(lit("A_C")),
                with_escape("a\\%c", Some('\\')),
                with_escape("a!%c", Some('!')),
            ] {
                assert!(
                    pushes(&plan_filtering(allowed.clone()), &support),
                    "{allowed} must keep its {route} pushdown"
                );
            }
        }
    }

    /// Regression: `DuckDB` counts a negative `substr` start from the end of the
    /// string, so `substr('abcd', -2, 4)` was `'cd'` federated and `'a'` locally.
    /// Only literal positions both engines read alike federate.
    #[test]
    fn duckdb_keeps_a_substr_outside_the_shared_positions_local() {
        use datafusion::functions::unicode::substr;
        let call = |args: Vec<Expr>| substr().call(args);
        for (route, support) in [
            ("duckdb", deny_spice_functions_for_duckdb_table_providers()),
            (
                "ducklake",
                deny_spice_functions_for_duckdb_dialect_without_carve_out(),
            ),
        ] {
            for refused in [
                call(vec![col("s"), lit(-2_i64), lit(4_i64)]),
                call(vec![col("s"), Expr::Negative(Box::new(lit(2_i64)))]),
                call(vec![col("s"), lit(0_i64), lit(2_i64)]),
                call(vec![col("s"), col("start")]),
                call(vec![col("s"), lit(1_i64), col("start")]),
                call(vec![col("s"), lit(1_i64), lit(-1_i64)]),
                call(vec![col("s"), lit(5_000_000_000_i64)]),
                call(vec![col("s"), lit(1_i64), lit(5_000_000_000_i64)]),
                call(vec![col("s"), lit(ScalarValue::Int64(None))]),
            ] {
                assert!(
                    !pushes(&plan_projecting(refused.clone()), &support),
                    "{refused} must stay local on {route}"
                );
            }
            for allowed in [
                call(vec![col("s"), lit(2_i64), lit(2_i64)]),
                call(vec![col("s"), lit(1_i64)]),
                call(vec![col("s"), lit(3_i64), lit(0_i64)]),
            ] {
                assert!(
                    pushes(&plan_projecting(allowed.clone()), &support),
                    "{allowed} must keep its {route} pushdown"
                );
            }
        }
    }

    /// Regression: `DuckDB` has no `to_char` or `to_unixtime`, and its
    /// `cardinality` takes a map, so each failed the query on `DuckDB` where
    /// `DataFusion` answers it; they stay local there. `PostgreSQL`, whose
    /// `cardinality` matches, keeps that pushdown.
    #[test]
    fn duckdb_keeps_functions_it_lacks_local() {
        use datafusion::functions::datetime::{to_char, to_unixtime};
        use datafusion::functions_nested::cardinality::cardinality_udf;
        let fields = || {
            vec![
                Field::new("ts", DataType::Timestamp(TimeUnit::Microsecond, None), true),
                Field::new(
                    "arr",
                    DataType::List(Arc::new(Field::new_list_field(DataType::Int64, true))),
                    true,
                ),
            ]
        };
        let calls = [
            to_char().call(vec![col("ts"), lit("%Y")]),
            to_unixtime().call(vec![col("ts")]),
            cardinality_udf().call(vec![col("arr")]),
        ];
        for (route, support) in [
            ("duckdb", deny_spice_functions_for_duckdb_table_providers()),
            (
                "ducklake",
                deny_spice_functions_for_duckdb_dialect_without_carve_out(),
            ),
        ] {
            for call in &calls {
                assert!(
                    !pushes(&plan_over(fields(), None, call.clone()), &support),
                    "{call} must stay local on {route}"
                );
            }
        }
        assert!(pushes(
            &plan_over(fields(), None, cardinality_udf().call(vec![col("arr")])),
            &deny_spice_functions_for_postgres_table_providers()
        ));
    }
}
