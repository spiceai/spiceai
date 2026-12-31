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

use std::sync::{Arc, LazyLock};

use arrow_schema::{DataType, TimeUnit};
use datafusion::common::tree_node::TreeNode as _;
use datafusion::common::{DFSchema, ScalarValue};
use datafusion::logical_expr::ExprSchemable as _;
use datafusion::logical_expr::expr::{AggregateFunction, ScalarFunction, WindowFunction};
use datafusion::logical_expr::{Cast, Expr, Operator, TryCast};
use datafusion::sql::unparser::Unparser;
use datafusion::sql::unparser::dialect::{Dialect, DuckDBDialect, ScalarFnToSqlHandler};

use runtime_datafusion_udfs::cosine_distance::COSINE_DISTANCE_UDF_NAME;
use runtime_datafusion_udfs::inner_product::INNER_PRODUCT_UDF_NAME;

mod bigquery;
mod duckdb;
mod duckdb_dialect;
mod re2;
mod string_literal;

pub use string_literal::quote_safe_string_literal;

pub use bigquery::SpiceBigQueryDialect;

pub(crate) const BTRIM_NAME: &str = "btrim";
const TO_HEX_NAME: &str = "to_hex";
const CONCAT_NAME: &str = "concat";
const SHA256_NAME: &str = "sha256";
const ENCODE_NAME: &str = "encode";

pub(crate) const REGEXP_LIKE_NAME: &str = "regexp_like";
pub(crate) const REGEXP_MATCH_NAME: &str = "regexp_match";
pub(crate) const REGEXP_INSTR_NAME: &str = "regexp_instr";
pub(crate) const REGEXP_REPLACE_NAME: &str = "regexp_replace";
pub(crate) const REGEXP_COUNT_NAME: &str = "regexp_count";

/// The scalar functions the `DuckDB` unparser dialect rewrites to native
/// `DuckDB` SQL, paired with their handlers.
///
/// This is the single source of truth for both [`new_duckdb_dialect`] (which
/// installs the handlers) and [`duckdb_native_function_names`] (which the
/// federation deny-list consults to decide what can be pushed down). Keeping
/// them derived from one list guarantees the dialect's translation capability
/// and the deny-list carve-out can never drift apart.
fn duckdb_scalar_overrides() -> Vec<(&'static str, ScalarFnToSqlHandler)> {
    vec![
        (
            COSINE_DISTANCE_UDF_NAME,
            Box::new(duckdb::cosine_distance_to_sql) as ScalarFnToSqlHandler,
        ),
        (
            INNER_PRODUCT_UDF_NAME,
            Box::new(duckdb::inner_product_to_sql) as ScalarFnToSqlHandler,
        ),
        (
            "array_distance",
            Box::new(duckdb::array_distance_to_sql) as ScalarFnToSqlHandler,
        ),
        (
            "rand",
            Box::new(duckdb::rand_to_random) as ScalarFnToSqlHandler,
        ),
        (
            // DuckDB dialect: regexp_matches(string, pattern[, options])
            // DataFusion dialect: regexp_like(str, regexp[, flags])
            REGEXP_LIKE_NAME,
            Box::new(duckdb::DuckDBRegexpFunction::Like.to_datafusion_function())
                as ScalarFnToSqlHandler,
        ),
        (
            // DuckDB dialect: regexp_replace(string, pattern, replacement[, options])
            // DataFusion dialect: regexp_replace(str, regexp, replacement[, flags])
            REGEXP_REPLACE_NAME,
            Box::new(duckdb::DuckDBRegexpFunction::Replace.to_datafusion_function())
                as ScalarFnToSqlHandler,
        ),
        (
            // DuckDB dialect: len(regexp_extract_all(string, pattern))
            // DataFusion dialect: regexp_count(str, regexp[, start, flags])
            REGEXP_COUNT_NAME,
            Box::new(duckdb::DuckDBRegexpFunction::Count.to_datafusion_function())
                as ScalarFnToSqlHandler,
        ),
    ]
}

/// The `DataFusion` built-ins the `DuckDB` dialect rewrites to native `DuckDB`
/// SQL, paired with their handlers.
///
/// Separate from [`duckdb_scalar_overrides`], and deliberately absent from
/// [`duckdb_native_function_names`]: that list is the federation deny-list's
/// carve-out, and a built-in federates unless it is denied, so carving one out
/// would do nothing. What a built-in needs is the handler — without one the
/// unparser emits the `DataFusion` call verbatim, and `DuckDB` either rejects
/// the name (`btrim`) or accepts it and answers differently (`to_hex`, whose
/// digits come back upper-case; `concat`, which skips a NULL argument where
/// the kernel returns NULL for the whole call; `sha256`, which returns the
/// digest's hex text where the kernel returns its bytes). The second is the
/// worse of the two: it is a silently different result rather than a query
/// error.
fn duckdb_builtin_scalar_overrides() -> Vec<(&'static str, ScalarFnToSqlHandler)> {
    vec![
        (
            // DuckDB dialect: trim(string[, characters])
            // DataFusion dialect: btrim(str[, trim_str]) — `trim` is only its alias
            BTRIM_NAME,
            Box::new(duckdb::btrim_to_trim) as ScalarFnToSqlHandler,
        ),
        (
            // DuckDB dialect: to_hex(int) — upper-case digits
            // DataFusion dialect: to_hex(int) — lower-case digits
            TO_HEX_NAME,
            Box::new(duckdb::to_hex_to_lowercase_hex) as ScalarFnToSqlHandler,
        ),
        (
            // DuckDB dialect: a || b || … — NULL propagates
            // Spice: `concat` resolves to datafusion-spark's SparkConcat,
            // which returns NULL if any argument is NULL — unlike DuckDB's
            // function of the same name, which skips it
            CONCAT_NAME,
            Box::new(duckdb::concat_to_string_concat) as ScalarFnToSqlHandler,
        ),
        (
            // DuckDB dialect: sha256(x) — the digest's hex text, as VARCHAR
            // DataFusion dialect: sha256(x) — the 32-byte digest, as Binary
            SHA256_NAME,
            Box::new(duckdb::sha256_to_digest_bytes) as ScalarFnToSqlHandler,
        ),
        (
            // DuckDB dialect: encode(string, encoding) — charset to BLOB
            // DataFusion dialect: encode(binary, 'hex'|'base64') — bytes to text
            // The sha256 rewrite yields a BLOB, so encode(unhex(sha256(x)), 'hex')
            // is handed to DuckDB's charset encoder and fails with
            // `No function matches ... encode(BLOB, STRING_LITERAL)`.
            ENCODE_NAME,
            Box::new(duckdb::encode_to_lowercase_hex) as ScalarFnToSqlHandler,
        ),
    ]
}

/// Names of the Spice functions [`new_duckdb_dialect`] rewrites to native
/// `DuckDB` SQL. The `DataFusion` built-ins it also rewrites are not here — see
/// [`duckdb_builtin_scalar_overrides`] for why.
///
/// Any Spice-specific function in this list has a real `DuckDB` equivalent and
/// can therefore be federated (pushed down) to `DuckDB` rather than denied. The
/// federation deny-list derives its `DuckDB` carve-out from this list (see
/// [`crate::function_support::deny_spice_functions_for_duckdb`]), so the dialect
/// and the deny-list stay in sync automatically.
///
/// A name in [`crate::function_support::DUCKDB_DENIED_BUILTINS`] is filtered out
/// rather than trusted not to appear. The dialect carries no handler for a
/// denied name (`the_constructed_duckdb_dialect_renders_no_denied_builtin`
/// asserts it), and a handler whose rendering is unfaithful for some call
/// shapes refuses those shapes per call instead (#13870 is the precedent); the
/// filter is defence in depth, so "has a handler" can never be read as "may be
/// pushed down".
#[must_use]
pub fn duckdb_native_function_names() -> Vec<&'static str> {
    duckdb_scalar_overrides()
        .into_iter()
        .map(|(name, _)| name)
        .filter(|name| !crate::function_support::DUCKDB_DENIED_BUILTINS.contains(name))
        .collect()
}

/// Creates a new instance of the `DuckDB` dialect with support for Spice
/// internal UDFs ([`duckdb_scalar_overrides`]), for the `DataFusion` built-ins
/// `DuckDB` spells differently ([`duckdb_builtin_scalar_overrides`]), and for the
/// ordered aggregates whose `ORDER BY` `DuckDB` takes inside the call
/// ([`duckdb::ordered_aggregate_to_sql`]).
#[must_use]
pub fn new_duckdb_dialect() -> Arc<dyn Dialect> {
    let overrides = duckdb_scalar_overrides()
        .into_iter()
        .chain(duckdb_builtin_scalar_overrides())
        .collect();
    let dialect = duckdb_dialect::SpiceDuckDBDialect::new(
        DuckDBDialect::new().with_custom_scalar_overrides(overrides),
    );

    Arc::new(dialect) as Arc<dyn Dialect>
}

/// One `DuckDB` dialect, built once, for [`duckdb_can_translate`] to ask
/// whether a call renders. It is consulted per scalar call during federation
/// planning, and building the override table each time would be the expensive
/// part of an otherwise trivial check.
static DUCKDB_DIALECT: LazyLock<Arc<dyn Dialect>> = LazyLock::new(new_duckdb_dialect);

/// Whether the `DuckDB` dialect can render this particular call.
///
/// A handler renders a *call*, not a name, and several of the `DuckDB`
/// handlers refuse a call they cannot render faithfully — the regex family
/// refuses the `U` and `R` flags, which `DuckDB` has no equivalent of, and
/// `regexp_count` refuses a start position that is not an integer literal,
/// because the rewrite has to turn it into a `substring` offset. Refusing is
/// right; what was wrong is where the refusal landed. Federation asks for the
/// SQL after it has already decided to federate the plan, so the refusal came
/// back as a planning error and failed a query `DataFusion` can answer on its
/// own (issue #13900).
///
/// The deny-list installs this so the decision is made while it is still a
/// decision: a call the dialect cannot render is not federated, and evaluates
/// locally above the federated scan instead. That costs the pushdown for those
/// plans and returns the right rows, which is the trade the deny-list exists
/// to make.
///
/// The answer comes from running the dialect's own handler rather than from a
/// second table describing it, so the check cannot drift from what the dialect
/// does: whatever [`new_duckdb_dialect`] installs is what is asked. A name the
/// dialect has no handler for renders as `Ok(None)` and is deferred to, which
/// is why an ordinary function is unaffected.
///
/// Running the handler answers whether the call *renders*, which is not the
/// whole question: `concat_to_string_concat` renders every call it is given,
/// and its `||` rendering is faithful only while no operand is binary. A
/// rendering whose correctness turns on an operand's declared type cannot be
/// checked by running it, because the handler sees `&[Expr]` with no schema —
/// so `scope` is consulted for those, and is `None` where the type cannot be
/// proven (see
/// [`datafusion_table_providers::util::supported_functions::ScalarCallSupport`]).
#[must_use]
pub fn duckdb_can_translate(call: &ScalarFunction, scope: Option<&DFSchema>) -> bool {
    if call.func.name() == SUBSTR_NAME && !substr_positions_agree_in_duckdb(&call.args) {
        return false;
    }
    if call.func.name() == CONCAT_NAME
        && !duckdb::concat_arguments_are_renderable(&call.args, scope)
    {
        return false;
    }
    let unparser = Unparser::new(DUCKDB_DIALECT.as_ref());
    DUCKDB_DIALECT
        .scalar_function_to_sql_overrides(&unparser, call.func.name(), &call.args)
        .is_ok()
}

/// Whether this aggregate call can be handed to `DuckDB`.
///
/// `approx_distinct` is refused because `DuckDB` has no function of that name
/// (`approx_count_distinct` is a different `HyperLogLog`). Mapping the two would
/// change the number; evaluating locally matches the unaccelerated engine.
///
/// The clauses the unparser cannot carry are refused for every backend, by
/// `runtime_udfs_api::aggregate_clauses_survive_unparsing`: `IGNORE NULLS`, and an
/// `ORDER BY` the answer depends on. For `DuckDB` that `ORDER BY` still federates
/// where [`duckdb_renders_aggregate_order_by`] says the dialect renders it. A
/// decimal `avg`, which `DuckDB` answers as a `DOUBLE`, is refused by operand type
/// in `crate::function_support::duckdb_can_evaluate_expression` (issue #14492).
#[must_use]
pub fn duckdb_can_translate_aggregate(call: &AggregateFunction) -> bool {
    !call.func.name().eq_ignore_ascii_case("approx_distinct")
}

/// Whether the `DuckDB` dialect renders the argument-list `ORDER BY` of the
/// aggregate of this name: inside the call, for the aggregates
/// [`duckdb::ordered_aggregate_to_sql`] renders (`string_agg`, `array_agg`,
/// `first_value`, `last_value`). Every other aggregate whose value depends on the
/// ordering stays local, so a memory accelerator and a file accelerator agree.
#[must_use]
pub fn duckdb_renders_aggregate_order_by(name: &str) -> bool {
    duckdb::renders_aggregate_order_by(name)
}

/// Whether this window call can be handed to `DuckDB`.
///
/// `approx_distinct` is refused for the same reason as in
/// [`duckdb_can_translate_aggregate`]: `DuckDB` has no function of that name.
/// `IGNORE NULLS`, which the unparser does not render on a window, is refused for
/// every backend by `runtime_udfs_api::window_clauses_survive_unparsing`.
#[must_use]
pub fn duckdb_can_translate_window(call: &WindowFunction) -> bool {
    !call.fun.name().eq_ignore_ascii_case("approx_distinct")
}

/// Whether `DuckDB` evaluates this non-function expression node the way
/// `DataFusion` does. `duckdb::cast_is_renderable` says which casts into text or
/// binary are refused, and why; [`integer_cast_is_renderable`] refuses one from
/// a fractional value into an integer, which `DuckDB` rounds where `DataFusion`
/// truncates; `duckdb::literal_is_renderable` refuses a binary literal,
/// which the unparser spells in a form `DuckDB` reads as text; and
/// [`divides_a_decimal`] refuses a `/` over a decimal, which `DuckDB` answers
/// as a `DOUBLE`; [`divides_by_a_possible_zero`] refuses a `/` or `%` whose
/// divisor could be zero, which `DuckDB` answers as `NULL`; and
/// [`like_escapes_alike_in_duckdb`] refuses a `LIKE` whose pattern could hold a
/// backslash, which `DuckDB` reads literally.
#[must_use]
pub fn duckdb_can_evaluate_expression(expr: &Expr, scope: Option<&DFSchema>) -> bool {
    duckdb::literal_is_renderable(expr)
        && duckdb::cast_is_renderable(expr, scope)
        && integer_cast_is_renderable(expr, scope)
        && string_timestamp_cast_is_renderable(expr, scope)
        && !divides_a_decimal(expr, scope)
        && !divides_by_a_possible_zero(expr)
        && like_escapes_alike_in_duckdb(expr)
}

/// `DataFusion`'s name for `substr`, which is also what `substring(...)` plans to.
const SUBSTR_NAME: &str = "substr";

/// The largest `SUBSTRING` offset and length `DuckDB` accepts; past it the
/// query fails with `Substring offset outside of supported range`.
const DUCKDB_SUBSTRING_MAX: i128 = u32::MAX as i128;

/// Whether `DuckDB` answers this `substr(str, start[, length])` the way
/// `DataFusion` does.
///
/// They agree on a start of 1 or more: both count characters from 1. Below
/// that they part. `DataFusion` reads a start below 1 as a position before the
/// string, so `substr('abcd', -2, 4)` is `'a'` (positions -2..1), while
/// `DuckDB` counts a negative start from the end, so the same call answers
/// `'cd'`. A negative length fails in `DataFusion` and is a backwards count in
/// `DuckDB`. Measured on `DuckDB` v1.4.4. Only literal positions inside that
/// agreement, and inside `DuckDB`'s own range, federate; a column position
/// stays local, because it might be negative in some row.
fn substr_positions_agree_in_duckdb(args: &[Expr]) -> bool {
    let in_range = |position: Option<&Expr>, low: i128| {
        position
            .and_then(literal_value)
            .as_ref()
            .and_then(integer_value)
            .is_some_and(|value| (low..=DUCKDB_SUBSTRING_MAX).contains(&value))
    };
    match args {
        [_, start] => in_range(Some(start), 1),
        [_, start, length] => in_range(Some(start), 1) && in_range(Some(length), 0),
        _ => false,
    }
}

/// Whether `expr` is a `/` or `%` whose divisor might be zero, which `DuckDB`
/// and `MySQL` answer differently from `DataFusion`.
///
/// `DataFusion` fails an integer `x / 0` and `x % 0` with a divide-by-zero
/// error and answers a float `x / 0.0` with an infinity; `DuckDB` and `MySQL`
/// answer `NULL` for all of them, `MySQL`'s `DIV` included. A filter
/// `x / 0 > 1` then keeps no row where the local engine keeps every positive
/// `x`, and `n / (k - 3)` returns rows where `DataFusion` fails the query
/// (measured on `DuckDB` v1.4.4 and `MySQL` 9.7). Whether a divisor is zero is
/// known only for a literal, so a `/` or `%` federates only when its divisor
/// is a non-zero, finite integer or float literal. A signed `-1` is refused
/// too: `i64::MIN / -1` overflows, and the engines need not report it the same
/// way. Truncation agrees, measured: `DuckDB` answers `-7 // 2 = -3` and
/// `-7 % 2 = -1`, and `MySQL` `-7 DIV 2 = -3` and `MOD(-7, 2) = -1`, as
/// `DataFusion` does.
#[must_use]
pub(crate) fn divides_by_a_possible_zero(expr: &Expr) -> bool {
    let Expr::BinaryExpr(binary) = expr else {
        return false;
    };
    if !matches!(binary.op, Operator::Divide | Operator::Modulo) {
        return false;
    }
    let Some(divisor) = literal_value(&binary.right) else {
        return true;
    };
    if let Some(value) = integer_value(&divisor) {
        return value == 0 || value == -1;
    }
    match divisor {
        ScalarValue::Float32(Some(value)) => !value.is_finite() || value == 0.0,
        ScalarValue::Float64(Some(value)) => !value.is_finite() || value == 0.0,
        _ => true,
    }
}

/// Whether `DuckDB` reads this `LIKE` or `ILIKE` pattern the way `DataFusion`
/// does.
///
/// With no `ESCAPE` clause `DataFusion` treats a backslash as the escape
/// character, so `'a%c' LIKE 'a\%c'` is `true`; `DuckDB` has no default escape
/// and reads the backslash literally, answering `false`. A `LIKE` with an
/// explicit `ESCAPE` is unparsed with it and agrees. One without federates
/// only when its pattern is a string literal holding no backslash; any other
/// pattern, a column included, stays local, because it might hold one.
#[must_use]
pub(crate) fn like_escapes_alike_in_duckdb(expr: &Expr) -> bool {
    let Expr::Like(like) = expr else {
        return true;
    };
    if like.escape_char.is_some() {
        return true;
    }
    match literal_value(&like.pattern) {
        Some(
            ScalarValue::Utf8(Some(pattern))
            | ScalarValue::LargeUtf8(Some(pattern))
            | ScalarValue::Utf8View(Some(pattern)),
        ) => !pattern.contains('\\'),
        _ => false,
    }
}

/// The value of `expr` when it is a literal, a negated literal, or a cast of
/// one: the shapes a constant takes after type coercion. The cast is
/// evaluated with `DataFusion`'s own rules, so the value is the one the
/// engine would compute. `None` for anything else.
fn literal_value(expr: &Expr) -> Option<ScalarValue> {
    match expr {
        Expr::Literal(value, _) => Some(value.clone()),
        Expr::Negative(operand) => literal_value(operand)?.arithmetic_negate().ok(),
        Expr::Cast(Cast { expr, field }) => literal_value(expr)?.cast_to(field.data_type()).ok(),
        _ => None,
    }
}

/// A non-null integer scalar's value, widened so every integer type fits.
fn integer_value(value: &ScalarValue) -> Option<i128> {
    match value {
        ScalarValue::Int8(Some(v)) => Some(i128::from(*v)),
        ScalarValue::Int16(Some(v)) => Some(i128::from(*v)),
        ScalarValue::Int32(Some(v)) => Some(i128::from(*v)),
        ScalarValue::Int64(Some(v)) => Some(i128::from(*v)),
        ScalarValue::UInt8(Some(v)) => Some(i128::from(*v)),
        ScalarValue::UInt16(Some(v)) => Some(i128::from(*v)),
        ScalarValue::UInt32(Some(v)) => Some(i128::from(*v)),
        ScalarValue::UInt64(Some(v)) => Some(i128::from(*v)),
        _ => None,
    }
}

/// Whether `expr` is a `/` whose operands are not both known to be
/// non-decimal, which no SQL source divides with `DataFusion`'s precision.
///
/// The `DuckDB` dialect unparses every `DataFusion` `Divide` as `//` so that
/// integer `/` stays integer division (#3155). On a `DECIMAL`, both `//` and
/// `/` answer a `DOUBLE` (~16 significant digits). Federation then casts that
/// double back to a decimal, so digits past the mantissa look exact and are
/// wrong. `SQLite` has no decimal type and computes `/` in `REAL`. `MySQL`
/// rounds the last digit of a decimal quotient where `DataFusion` truncates it,
/// and `PostgreSQL` keeps more digits than `DataFusion`'s scale.
///
/// Either operand being a decimal is enough: `amt / 3` is decimal division
/// after type coercion. An operand whose type cannot be read is refused rather
/// than assumed integral, matching [`integer_cast_is_renderable`]. Integer and
/// floating `/` are not this check's to refuse.
#[must_use]
pub(crate) fn divides_a_decimal(expr: &Expr, scope: Option<&DFSchema>) -> bool {
    let Expr::BinaryExpr(binary) = expr else {
        return false;
    };
    if binary.op != Operator::Divide {
        return false;
    }
    let scope = scope.unwrap_or_else(|| DFSchema::empty_ref());
    [binary.left.as_ref(), binary.right.as_ref()]
        .into_iter()
        .any(|operand| operand_type(operand, scope).is_none_or(|data_type| data_type.is_decimal()))
}

/// Whether `PostgreSQL` evaluates this expression node the way `DataFusion`
/// does. [`integer_cast_is_renderable`] refuses a cast from a fractional value
/// into an integer, which `PostgreSQL` rounds where `DataFusion` truncates;
/// [`string_timestamp_cast_is_renderable`] refuses a string read as a
/// timestamp; [`divides_a_decimal`] refuses a decimal `/`, which `DataFusion`
/// truncates at 4 more digits of scale than the dividend while `PostgreSQL`
/// keeps at least 16 significant digits (`dd / e` is `-6.575402` against
/// `-6.5754026354319180`), and a `/` whose operand types cannot be read;
/// [`window_distinct_is_renderable`] refuses a window function with
/// `DISTINCT`; [`matches_a_regex`] refuses a regular expression match, whose
/// pattern `PostgreSQL` reads differently: `\b` is a backspace there rather than
/// a word boundary, and `.` matches a newline; and
/// [`divides_an_integer_postgres_widens`] refuses `date_part('year', ts) / 4`,
/// whose quotient keeps its fraction there.
#[must_use]
pub fn postgres_can_evaluate_expression(expr: &Expr, scope: Option<&DFSchema>) -> bool {
    integer_cast_is_renderable(expr, scope)
        && string_timestamp_cast_is_renderable(expr, scope)
        && !divides_a_decimal(expr, scope)
        && window_distinct_is_renderable(expr)
        && !matches_a_regex(expr)
        && !divides_an_integer_postgres_widens(expr, scope)
}

/// Whether `expr` is a `/` or `%` over an integer computed with a function whose
/// result is an integer in `DataFusion` and `double precision` or `numeric` in
/// `PostgreSQL`. A column of a grouped or windowed input is named after the call
/// it holds, such as `sum(t.i)`.
fn divides_an_integer_postgres_widens(expr: &Expr, scope: Option<&DFSchema>) -> bool {
    let Expr::BinaryExpr(binary) = expr else {
        return false;
    };
    if !matches!(binary.op, Operator::Divide | Operator::Modulo) {
        return false;
    }
    let scope = scope.unwrap_or_else(|| DFSchema::empty_ref());
    [&binary.left, &binary.right].into_iter().any(|operand| {
        operand_type(operand, scope).is_none_or(|data_type| data_type.is_integer())
            && operand
                .exists(|node| {
                    Ok(match node {
                        Expr::ScalarFunction(call) => {
                            matches!(call.func.name(), "date_part" | "factorial" | "round")
                        }
                        Expr::Column(column) => ["date_part(", "factorial(", "round(", "sum("]
                            .iter()
                            .any(|call| column.name.contains(call)),
                        _ => false,
                    })
                })
                .unwrap_or(true)
    })
}

/// Whether `expr` is one of the operators `~`, `~*`, `!~` and `!~*`.
fn matches_a_regex(expr: &Expr) -> bool {
    matches!(
        expr,
        Expr::BinaryExpr(binary) if matches!(
            binary.op,
            Operator::RegexMatch
                | Operator::RegexIMatch
                | Operator::RegexNotMatch
                | Operator::RegexNotIMatch
        )
    )
}

/// Whether this is anything but a window function with `DISTINCT`, such as
/// `count(DISTINCT x) OVER (PARTITION BY g)`. `DataFusion` evaluates one;
/// `MySQL` refuses it (1235) and `PostgreSQL` fails it with `DISTINCT is not
/// implemented for window functions` (measured on `MySQL` 9.7 and
/// `PostgreSQL` 17).
fn window_distinct_is_renderable(expr: &Expr) -> bool {
    !matches!(expr, Expr::WindowFunction(window) if window.params.distinct)
}

/// Whether `MySQL` evaluates this non-function expression node the way
/// `DataFusion` does. [`integer_cast_is_renderable`] refuses a cast from a
/// fractional value into an integer, which `MySQL` rounds where `DataFusion`
/// truncates; [`string_timestamp_cast_is_renderable`] refuses a string read as
/// a timestamp; [`divides_a_decimal`] refuses a decimal `/`, whose last digit
/// `MySQL` rounds where `DataFusion` truncates (`-1.00 / 6.00` is `-0.166667`
/// against `-0.166666`), and a `/` whose operand types cannot be read, which
/// the unparser writes as `MySQL`'s exact `/` rather than the integer `DIV`
/// it needs if the quotient is an integer; [`divides_by_a_possible_zero`]
/// refuses a `/` or `%` whose divisor could be zero, which `MySQL` answers as
/// `NULL`; [`distinct_is_renderable_in_mysql`] refuses a `DISTINCT`
/// aggregate `MySQL` cannot parse; [`compares_a_decimal_with_a_float`]
/// refuses a comparison of a decimal with a float, which `MySQL` makes in
/// `DOUBLE` where `DataFusion` makes it in decimal;
/// [`holds_a_backslash_string`] refuses a string with a backslash, which
/// `MySQL` reads as an escape; [`is_missing_from_mysql`] refuses syntax it does
/// not have; [`writes_a_value_as_other_text`] refuses a float, a timestamp or a
/// boolean read as text; [`calculates_as_another_type`] refuses bitwise operators,
/// arithmetic on an unsigned integer or a time of day, the difference of two dates
/// or times, and a product with too many digits;
/// [`defaults_to_another_type`] refuses a `lag` whose default is of another type;
/// [`reads_another_type_as_a_number`] refuses `s = 5`; and [`picks_text_by_collation`] refuses `min` and
/// `max` over text.
#[must_use]
pub fn mysql_can_evaluate_expression(expr: &Expr, scope: Option<&DFSchema>) -> bool {
    integer_cast_is_renderable(expr, scope)
        && string_timestamp_cast_is_renderable(expr, scope)
        && !divides_a_decimal(expr, scope)
        && !divides_by_a_possible_zero(expr)
        && distinct_is_renderable_in_mysql(expr)
        && !compares_a_decimal_with_a_float(expr, scope)
        && !holds_a_backslash_string(expr)
        && !is_missing_from_mysql(expr)
        && !writes_a_value_as_other_text(expr, scope)
        && !calculates_as_another_type(expr, scope)
        && !reads_another_type_as_a_number(expr, scope)
        && !picks_text_by_collation(expr, scope)
        && !defaults_to_another_type(expr, scope)
}

/// Whether `expr` is a `lag` or `lead` whose default the type of its value may not hold.
/// `DataFusion` casts the default to the type of the value, and `MySQL` finds a type for
/// both: `lag(s, 1, true)` is `true`, and `1` in `MySQL`.
fn defaults_to_another_type(expr: &Expr, scope: Option<&DFSchema>) -> bool {
    let Expr::WindowFunction(call) = expr else {
        return false;
    };
    let ("lag" | "lead", [value, _, default_value]) =
        (call.fun.name(), call.params.args.as_slice())
    else {
        return false;
    };
    let scope = scope.unwrap_or_else(|| DFSchema::empty_ref());
    match (
        operand_type(value, scope),
        operand_type(default_value, scope),
    ) {
        (Some(value), Some(default)) => {
            !(default.is_null()
                || value == default
                || (is_text(&value) && is_text(&default))
                || holds_each_number_of(&value, &default)
                || literal_value(default_value).is_some_and(|number| holds(&value, &number)))
        }
        _ => true,
    }
}

/// Whether the integer or decimal type `target` holds every value of `source`. A
/// `UInt64` is refused, because it may be a `BIT` column.
fn holds_each_number_of(target: &DataType, source: &DataType) -> bool {
    if [target, source].contains(&&DataType::UInt64) {
        return false;
    }
    if target.is_decimal() {
        return (source.is_signed_integer() || source.is_decimal())
            && decimal_scale(source) <= decimal_scale(target)
            && fits_a_decimal(source, target);
    }
    ((target.is_signed_integer() && source.is_signed_integer())
        || (target.is_unsigned_integer() && source.is_unsigned_integer()))
        && source.primitive_width() <= target.primitive_width()
}

/// Whether the signed integer or decimal type `target` holds the integer `number`.
fn holds(target: &DataType, number: &ScalarValue) -> bool {
    (target.is_signed_integer() || target.is_decimal())
        && number.data_type().is_signed_integer()
        && number.cast_to(target).is_ok()
}

pub(crate) fn is_text(data_type: &DataType) -> bool {
    data_type.is_string()
        || matches!(data_type, DataType::Dictionary(_, value) if value.is_string())
}

/// Whether `expr` turns a value into text that `MySQL` spells differently: `0.0`
/// is `0` there, `true` is `1`, and `2024-03-15T13:45:56.789` is
/// `2024-03-15 13:45:56.789000`. A `UInt64` may be a `BIT` column, whose text is its
/// bytes. A type that cannot be read is refused.
fn writes_a_value_as_other_text(expr: &Expr, scope: Option<&DFSchema>) -> bool {
    let operands = match expr {
        Expr::Cast(Cast { expr, field }) | Expr::TryCast(TryCast { expr, field })
            if is_text(field.data_type()) =>
        {
            vec![expr.as_ref()]
        }
        Expr::BinaryExpr(binary) if binary.op == Operator::StringConcat => {
            vec![binary.left.as_ref(), binary.right.as_ref()]
        }
        _ => return false,
    };
    let scope = scope.unwrap_or_else(|| DFSchema::empty_ref());
    operands.into_iter().any(|operand| {
        operand_type(operand, scope).is_none_or(|data_type| !is_written_alike_in_mysql(&data_type))
    })
}

pub(crate) fn is_written_alike_in_mysql(data_type: &DataType) -> bool {
    is_text(data_type)
        || (data_type.is_integer() && *data_type != DataType::UInt64)
        || data_type.is_decimal()
        || data_type.is_null()
        || *data_type == DataType::Date32
}

/// Whether `expr` is an operator whose result has another type in `MySQL`:
///
/// * a bitwise operator, whose result is unsigned: `-7 >> 1` is `9223372036854775804`,
///   and `(i & 3) - 4` fails, also when a subquery holds the `i & 3`;
/// * a `-` between two dates or times, or a number added to one, which read a date
///   as a number such as `20240315`, or a time of day taken from a `DATE`, which
///   stays a whole day in `DataFusion`;
/// * arithmetic on an unsigned integer, whose result is unsigned too: `u - 100`
///   and `u % 2 - 1` fail for a `u` of 7 or 8. `DataFusion` divides a `BIGINT UNSIGNED` by a signed
///   integer as a decimal, so `u / 2` is `3.5000`;
/// * a span added to a time of day, which passes midnight: `23:59:59` and a second
///   is `24:00:00`;
/// * a product of decimals with more than 30 digits after the point, which `MySQL`
///   rounds to 30, or with more digits than its operands have: `DataFusion` reads both
///   as `DECIMAL(56, 16)` when one is a `DECIMAL(18, 16)` and the other a `DECIMAL(40, 0)`.
fn calculates_as_another_type(expr: &Expr, scope: Option<&DFSchema>) -> bool {
    let Expr::BinaryExpr(binary) = expr else {
        return false;
    };
    let scope = scope.unwrap_or_else(|| DFSchema::empty_ref());
    match binary.op {
        Operator::BitwiseAnd
        | Operator::BitwiseOr
        | Operator::BitwiseXor
        | Operator::BitwiseShiftLeft
        | Operator::BitwiseShiftRight => true,
        Operator::Modulo => [&binary.left, &binary.right].into_iter().any(|operand| {
            operand_type(operand, scope).is_some_and(|data_type| data_type.is_unsigned_integer())
        }),
        Operator::Plus | Operator::Minus | Operator::Multiply | Operator::Divide => {
            let operand_types: Vec<DataType> = [&binary.left, &binary.right]
                .into_iter()
                .filter_map(|operand| operand_type(operand, scope))
                .collect();
            operand_types.iter().any(DataType::is_unsigned_integer)
                || operand_types
                    .iter()
                    .any(|data_type| matches!(data_type, DataType::Time32(_) | DataType::Time64(_)))
                || (operand_types.iter().any(is_a_point_in_time)
                    && !operand_types.iter().any(is_a_span))
                || (operand_types.contains(&DataType::Date32)
                    && ![&binary.left, &binary.right]
                        .into_iter()
                        .any(|operand| is_a_span_of_whole_days(operand)))
                || (binary.op == Operator::Multiply && {
                    let digits = operand_types.iter().map(decimal_scale).sum::<i16>();
                    digits > MYSQL_MAX_DECIMAL_SCALE
                        || operand_type(expr, scope).is_some_and(|product| {
                            product.is_decimal() && decimal_scale(&product) != digits
                        })
                })
        }
        _ => false,
    }
}

const MYSQL_MAX_DECIMAL_SCALE: i16 = 30;

fn decimal_scale(data_type: &DataType) -> i16 {
    match data_type {
        DataType::Decimal128(_, scale) | DataType::Decimal256(_, scale) => i16::from(*scale),
        _ => 0,
    }
}

fn is_a_span(data_type: &DataType) -> bool {
    matches!(data_type, DataType::Interval(_) | DataType::Duration(_))
}

fn is_a_span_of_whole_days(expr: &Expr) -> bool {
    match literal_value(expr) {
        Some(ScalarValue::IntervalMonthDayNano(Some(span))) => span.nanoseconds == 0,
        Some(ScalarValue::IntervalDayTime(Some(span))) => span.milliseconds == 0,
        Some(ScalarValue::IntervalYearMonth(Some(_))) => true,
        _ => false,
    }
}

fn is_a_point_in_time(data_type: &DataType) -> bool {
    data_type.is_temporal() && !is_a_span(data_type)
}

/// Whether `expr` casts text to a number, or between a number and a date or time, or
/// compares text with a number. `MySQL` reads text that is not a number as 0, so
/// `'abc' = 0` holds there, where `DataFusion` fails the query, and a date as a
/// number such as `20240315`, where `DataFusion` counts the days since 1970.
///
/// So is a cast to a type that does not hold every value: `MySQL` answers -1 for the
/// largest `BIGINT UNSIGNED`, and 999 for a larger number as a `DECIMAL(3)`. It also
/// rounds a float to a decimal by its shortest text.
///
/// So is a cast of text to a date, unless it is a constant such as `'2024-03-15'`: `070523`
/// is a date in `MySQL`. A cast to a timestamp of fewer digits rounds in `MySQL`, and
/// goes toward 1970 in `DataFusion`.
fn reads_another_type_as_a_number(expr: &Expr, scope: Option<&DFSchema>) -> bool {
    if let Expr::Cast(Cast { expr, field }) | Expr::TryCast(TryCast { expr, field }) = expr {
        let scope = scope.unwrap_or_else(|| DFSchema::empty_ref());
        let target = field.data_type();
        return operand_type(expr, scope).is_some_and(|data_type| {
            (target.is_numeric() && (is_text(&data_type) || data_type.is_temporal()))
                || (target.is_temporal() && data_type.is_numeric())
                || (data_type.is_unsigned_integer() && target.is_signed_integer())
                || (target.is_decimal() && !fits_a_decimal(&data_type, target))
                || (*target == DataType::Date32 && is_text(&data_type) && !is_a_plain_date(expr))
                || matches!(
                    (&data_type, target),
                    (DataType::Timestamp(from, _), DataType::Timestamp(to, _))
                        if digits_of_a_second(*to) < digits_of_a_second(*from)
                )
        });
    }
    let Some(types) = compared_types(expr, scope) else {
        return false;
    };
    types.iter().any(DataType::is_numeric)
        && types
            .iter()
            .any(|data_type| is_text(data_type) || data_type.is_temporal())
}

/// Whether the decimal type `target` holds every value of `source`, also after rounding.
fn fits_a_decimal(source: &DataType, target: &DataType) -> bool {
    let digits = |data_type: &DataType| match data_type {
        DataType::Decimal128(precision, scale) | DataType::Decimal256(precision, scale) => {
            Some((i16::from(*precision) - i16::from(*scale), i16::from(*scale)))
        }
        DataType::Int8 | DataType::UInt8 => Some((3, 0)),
        DataType::Int16 | DataType::UInt16 => Some((5, 0)),
        DataType::Int32 | DataType::UInt32 => Some((10, 0)),
        DataType::Int64 => Some((19, 0)),
        DataType::UInt64 => Some((20, 0)),
        _ => None,
    };
    match (digits(source), digits(target)) {
        (Some((whole, scale)), Some((target_whole, target_scale))) => {
            whole + i16::from(target_scale < scale) <= target_whole
        }
        _ => source.is_null(),
    }
}

fn digits_of_a_second(unit: TimeUnit) -> u8 {
    match unit {
        TimeUnit::Second => 0,
        TimeUnit::Millisecond => 3,
        TimeUnit::Microsecond => 6,
        TimeUnit::Nanosecond => 9,
    }
}

/// Whether `expr` is a constant text such as `2024-03-15`.
fn is_a_plain_date(expr: &Expr) -> bool {
    let Expr::Literal(value, _) = expr else {
        return false;
    };
    value.try_as_str().flatten().is_some_and(|text| {
        text.len() == 10
            && text.bytes().enumerate().all(|(i, byte)| match i {
                4 | 7 => byte == b'-',
                _ => byte.is_ascii_digit(),
            })
    })
}

/// Whether `expr` is a `min` or `max` of text, which `MySQL` picks by the
/// column's collation: `max` of `Foo` and `éa` is `Foo` there.
fn picks_text_by_collation(expr: &Expr, scope: Option<&DFSchema>) -> bool {
    let (name, args) = match expr {
        Expr::AggregateFunction(call) => (call.func.name(), &call.params.args),
        Expr::WindowFunction(call) => (call.fun.name(), &call.params.args),
        _ => return false,
    };
    let scope = scope.unwrap_or_else(|| DFSchema::empty_ref());
    matches!(name, "min" | "max")
        && args
            .iter()
            .any(|arg| operand_type(arg, scope).is_some_and(|data_type| is_text(&data_type)))
}

/// Whether `expr` is an `ILIKE`, one of the operators `~`, `~*`, `!~` and `!~*`,
/// a `TRY_CAST`, a cast to a type the unparser cannot write or writes as one `MySQL` cannot
/// cast to, such as `SMALLINT`, an interval of months and days, or a `CUBE` or
/// `GROUPING SETS`, none of which `MySQL` runs. `ROLLUP` is refused too: `MySQL` 8.4
/// answers it over no rows with none, where the total is one.
fn is_missing_from_mysql(expr: &Expr) -> bool {
    matches!(expr, Expr::Like(like) if like.case_insensitive)
        || matches!(expr, Expr::TryCast(_) | Expr::GroupingSet(_))
        || matches!(expr, Expr::Cast(cast) if !mysql_casts_to(cast.field.data_type()))
        || matches!(
            expr,
            Expr::Literal(ScalarValue::IntervalMonthDayNano(Some(span)), _)
                if span.nanoseconds % 1_000 != 0
                    || (span.months != 0 && (span.days != 0 || span.nanoseconds != 0))
        )
        || matches_a_regex(expr)
}

/// Whether the unparser writes a cast to `data_type` as one `MySQL` runs.
fn mysql_casts_to(data_type: &DataType) -> bool {
    match data_type {
        DataType::Decimal128(precision, scale) | DataType::Decimal256(precision, scale) => {
            *precision <= 65 && (0..=MYSQL_MAX_DECIMAL_SCALE).contains(&i16::from(*scale))
        }
        DataType::Int8
        | DataType::Int32
        | DataType::Int64
        | DataType::Float32
        | DataType::Float64
        | DataType::Date32
        | DataType::Timestamp(..) => true,
        data_type => is_text(data_type),
    }
}

/// Whether `expr` is a string literal that holds a backslash, or a `LIKE`,
/// `ILIKE` or `SIMILAR TO` whose escape character is a backslash.
///
/// `MySQL` reads a backslash in a string literal as an escape, and the unparser
/// writes the value unchanged, so `MySQL` would read different text: `C:\new`
/// holds a newline, and a backslash before a quote, or at the end of the value,
/// ends the literal somewhere else. Writing `\\` instead is wrong on a server
/// with `NO_BACKSLASH_ESCAPES`, so such a node is evaluated locally.
fn holds_a_backslash_string(expr: &Expr) -> bool {
    match expr {
        Expr::Literal(value, _) => value_holds_a_backslash(value),
        Expr::Like(like) | Expr::SimilarTo(like) => like.escape_char == Some('\\'),
        _ => false,
    }
}

fn value_holds_a_backslash(value: &ScalarValue) -> bool {
    match value {
        ScalarValue::Utf8(Some(s))
        | ScalarValue::LargeUtf8(Some(s))
        | ScalarValue::Utf8View(Some(s)) => s.contains('\\'),
        ScalarValue::Dictionary(_, inner) | ScalarValue::RunEndEncoded(_, _, inner) => {
            value_holds_a_backslash(inner)
        }
        _ if value.data_type().is_nested() => value.to_string().contains('\\'),
        _ => false,
    }
}

/// Whether `expr` is a comparison (`=`, `<`, `IS DISTINCT FROM`, `BETWEEN`,
/// `IN`, …) with a decimal operand and a floating-point one.
///
/// `DataFusion` compares the two as decimals: it casts the float to a decimal
/// wide enough for both, rounding at that scale. `MySQL` compares them as
/// `DOUBLE`, and a float literal it is sent is a `DOUBLE` (`6E-2`), so
/// `disc <= 6E-2 + 1E-2` drops the rows at `0.07` that `DataFusion` keeps.
/// A constant float is folded to the decimal `DataFusion` compares it as before
/// federation (`DecimalComparisonFloatConstant`), so what reaches this check is
/// a float that is not a constant, such as a `DOUBLE` column, or a constant that
/// does not fit the decimal. An operand whose type cannot be read does not
/// refuse the comparison: that is every comparison's operand in such a scope,
/// not a sign of this one.
fn compares_a_decimal_with_a_float(expr: &Expr, scope: Option<&DFSchema>) -> bool {
    compared_types(expr, scope).is_some_and(|types| {
        types.iter().any(DataType::is_decimal) && types.iter().any(DataType::is_floating)
    })
}

/// The types of the operands `expr` compares, without those that cannot be read,
/// or `None` when it is not a comparison.
fn compared_types(expr: &Expr, scope: Option<&DFSchema>) -> Option<Vec<DataType>> {
    let operands: Vec<&Expr> = match expr {
        Expr::BinaryExpr(binary)
            if matches!(
                binary.op,
                Operator::Eq
                    | Operator::NotEq
                    | Operator::Lt
                    | Operator::LtEq
                    | Operator::Gt
                    | Operator::GtEq
                    | Operator::IsDistinctFrom
                    | Operator::IsNotDistinctFrom
            ) =>
        {
            vec![binary.left.as_ref(), binary.right.as_ref()]
        }
        Expr::Between(between) => vec![
            between.expr.as_ref(),
            between.low.as_ref(),
            between.high.as_ref(),
        ],
        Expr::InList(in_list) => std::iter::once(in_list.expr.as_ref())
            .chain(in_list.list.iter())
            .collect(),
        Expr::InSubquery(in_subquery) => vec![in_subquery.expr.as_ref()],
        Expr::SetComparison(comparison) => vec![comparison.expr.as_ref()],
        _ => return None,
    };
    let subquery = match expr {
        Expr::InSubquery(in_subquery) => Some(&in_subquery.subquery),
        Expr::SetComparison(comparison) => Some(&comparison.subquery),
        _ => None,
    };
    let scope = scope.unwrap_or_else(|| DFSchema::empty_ref());
    Some(
        operands
            .into_iter()
            .filter_map(|operand| operand_type(operand, scope))
            .chain(subquery.into_iter().flat_map(|subquery| {
                subquery
                    .subquery
                    .schema()
                    .fields()
                    .iter()
                    .map(|field| field.data_type().clone())
            }))
            .collect(),
    )
}

/// Whether `MySQL` accepts this aggregate's `DISTINCT`.
///
/// It does for `COUNT`, `SUM`, `AVG`, `MIN` and `MAX`. Any other aggregate
/// with `DISTINCT` — `STDDEV_SAMP(DISTINCT x)`, `VAR_POP(DISTINCT x)`,
/// `BIT_XOR(DISTINCT x)` — is a syntax error (1064), so a federated query
/// fails where `DataFusion` answers it (measured on `MySQL` 9.7). A window
/// function takes no `DISTINCT` at all ([`window_distinct_is_renderable`]).
fn distinct_is_renderable_in_mysql(expr: &Expr) -> bool {
    match expr {
        Expr::AggregateFunction(AggregateFunction { func, params }) => {
            !params.distinct || matches!(func.name(), "count" | "sum" | "avg" | "min" | "max")
        }
        _ => window_distinct_is_renderable(expr),
    }
}

/// Whether an engine parses the string this cast reads into the instant
/// `DataFusion` reads out of it.
///
/// `DataFusion` reads an ISO 8601 string's UTC offset (`-07:00`, `Z`) and its
/// nanoseconds, and reads a string without an offset as UTC. The engines this
/// crate unparses a `CAST(s AS Timestamp)` for do not: `DuckDB` is handed
/// `TO_TIMESTAMP(EPOCH(CAST(s AS TIMESTAMP)))`, which drops the offset and
/// truncates to microseconds, `PostgreSQL`'s and `MySQL`'s `TIMESTAMP` ignore
/// the offset (`MySQL` rejects some spellings outright), and `SQLite` reads a
/// string without an offset in the host's time zone. A filter over the cast
/// would then select different rows than the same filter evaluated locally —
/// for a retention or refresh-window filter, live rows deleted or expired rows
/// kept — so it stays local. A string *literal* is folded by `DataFusion` before
/// any pushdown and carries no column's spelling, so it is not refused; an
/// operand whose type cannot be read is, matching [`integer_cast_is_renderable`].
#[must_use]
pub(crate) fn string_timestamp_cast_is_renderable(expr: &Expr, scope: Option<&DFSchema>) -> bool {
    let (Expr::Cast(Cast {
        expr: operand,
        field,
    })
    | Expr::TryCast(TryCast {
        expr: operand,
        field,
    })) = expr
    else {
        return true;
    };
    if !matches!(field.data_type(), DataType::Timestamp(_, _)) {
        return true;
    }
    if let Expr::Literal(..) = operand.as_ref() {
        return true;
    }
    let empty = DFSchema::empty();
    operand_type(operand, scope.unwrap_or(&empty)).is_some_and(|data_type| {
        !(data_type.is_string()
            || data_type.is_null()
            || matches!(&data_type, DataType::Dictionary(_, value) if value.is_string()))
    })
}

/// Whether an engine that rounds a fractional value on its way into an integer
/// evaluates this cast the way `DataFusion` does.
///
/// `DataFusion` truncates toward zero: `CAST(1.5 AS INT)` is `1` and
/// `CAST(-1.5 AS INT)` is `-1`, and a `DECIMAL` is divided by its scale in
/// integer arithmetic (`arrow-cast`'s `cast_decimal_to_integer`), so
/// `CAST(2.49 AS INT)` is `2` too. `DuckDB`, `PostgreSQL` and `MySQL` round to
/// the nearest integer instead — `2`, `-2` and `2` — so a cast pushed to any
/// of them answers a different value than the same cast evaluated locally, and
/// a filter over it selects different rows, with no error anywhere (issue
/// #14482). Measured on `DuckDB` v1.4.4, `PostgreSQL` 18.6 and `MariaDB` 11.8:
/// each answers `2`, `-2`, `3` for `CAST(1.5 AS INT)`, `CAST(-1.5 AS INT)`,
/// `CAST(2.5 AS INT)`. `BigQuery` documents the same rounding (`CAST(1.5 AS
/// INT64)` is `2`) and is refused on that documentation, not on a measurement.
/// A `TRY_CAST` is refused alongside: `DuckDB`'s rounds like its `CAST`, and
/// the engines that have no `TRY_CAST` at all would fail the query rather than
/// answer it.
///
/// The cast therefore stays local when its target is an integer type and its
/// operand is a floating-point or decimal value — or cannot be proven not to
/// be. `scope` is the schema the operand resolves against and is `None` where
/// the type cannot be read; a column whose type will not resolve is refused
/// rather than assumed integral, because assuming wrong is a wrong answer and
/// refusing costs only the pushdown. A table scan's own filter pushdown hands
/// its filters to this check against the scan's *unqualified* schema while
/// the filters name their columns with the table's qualifier, so a plain
/// column that does not resolve as written is looked up by its bare name
/// before it is given up on; an ambiguous bare name still counts as
/// unresolved. A literal carries its own type and needs no scope. A cast from
/// an integer, a boolean or a string is not this
/// check's to refuse: the engines agree on an integral operand, and a
/// fractional *string* fails `DataFusion`'s own cast rather than answering a
/// different row.
#[must_use]
pub(crate) fn integer_cast_is_renderable(expr: &Expr, scope: Option<&DFSchema>) -> bool {
    let (Expr::Cast(Cast {
        expr: operand,
        field,
    })
    | Expr::TryCast(TryCast {
        expr: operand,
        field,
    })) = expr
    else {
        return true;
    };
    if !field.data_type().is_integer() {
        return true;
    }
    let empty = DFSchema::empty();
    match operand_type(operand, scope.unwrap_or(&empty)) {
        Some(data_type) => !(data_type.is_floating() || data_type.is_decimal()),
        // A node whose type will not resolve is treated as fractional, because
        // unprovable and unsafe are the same answer for a check that must not
        // admit a cast it cannot vouch for.
        None => false,
    }
}

/// The type `operand` has in `scope`, or `None` where it cannot be read.
///
/// A plain column that does not resolve as written is retried by its bare
/// name: the scan-level filter pushdown resolves against the scan's own
/// unqualified schema while the filter names `t.n`, and refusing every such
/// cast would cost the pushdown of an integral operand the engines agree on.
/// An ambiguous bare name resolves to nothing, and the resolution error is
/// deliberately not propagated — see the caller.
pub(crate) fn operand_type(operand: &Expr, scope: &DFSchema) -> Option<DataType> {
    if let Ok(data_type) = operand.get_type(scope) {
        return Some(data_type);
    }
    let Expr::Column(column) = operand else {
        return None;
    };
    scope
        .field_with_unqualified_name(column.name())
        .ok()
        .map(|field| field.data_type().clone())
}

/// The widest fractional scale `BigQuery`'s `BIGNUMERIC` holds. A decimal
/// scale past it is rounded away silently rather than refused.
const BIGNUMERIC_MAX_SCALE: i8 = 38;

/// Whether `BigQuery` renders this cast at the precision `DataFusion`
/// evaluates it at.
///
/// It does not for a **decimal scale past `BIGNUMERIC`'s 38** (issue #13887).
/// The dialect renders every wide decimal as `BIGNUMERIC`, whose scale
/// overflow `BigQuery` rounds away silently where an integer overflow it
/// refuses outright. Only `Decimal256` can name such a scale, so the cast
/// stays local.
///
/// A cast from text into a nanosecond timestamp is not refused, although
/// `BigQuery` holds at most six sub-second digits and the dialect strips the
/// rest before parsing (`REGEXP_REPLACE(…, r'(\.\d{6})\d+', r'\1')`). Text
/// carrying seven to nine sub-second digits therefore parses to an earlier
/// instant than the same cast evaluated locally. How many digits a column's
/// strings carry cannot be read from the plan, and `CAST(<text> AS TIMESTAMP)`
/// over a JSON extraction is the most common `BigQuery` query shape, so
/// refusing it would split whole-statement federation for that shape. This is
/// the trade [`Dialect::timestamp_literal_max_subsecond_digits`] makes for
/// timestamp literals.
#[must_use]
pub(crate) fn bigquery_cast_is_renderable(expr: &Expr) -> bool {
    let (Expr::Cast(Cast { field, .. }) | Expr::TryCast(TryCast { field, .. })) = expr else {
        return true;
    };
    match field.data_type() {
        DataType::Decimal256(_, scale) => *scale <= BIGNUMERIC_MAX_SCALE,
        _ => true,
    }
}

/// Names of the functions [`new_bigquery_dialect`] rewrites to native
/// `BigQuery` SQL. The federation deny-list derives its `BigQuery` carve-out
/// from this list; see [`crate::function_support::deny_spice_functions_for_bigquery_table_providers`].
///
/// This, the dialect's handlers and [`bigquery_can_translate`] are all derived
/// from `bigquery::SCALAR_OVERRIDES`, so the three cannot drift: a function
/// cannot be allowed to federate that the dialect has no handler for, and a
/// handler cannot be added without saying which call shapes it can render.
///
/// The dialect also rewrites some `DataFusion` built-ins
/// (`bigquery::BUILTIN_SCALAR_OVERRIDES`, e.g. `regexp_like` →
/// `REGEXP_CONTAINS`). Those are deliberately **not** in this list: a built-in
/// federates unless denied, so a carve-out would do nothing — what it needs is
/// the handler and the per-call check, which [`new_bigquery_dialect`] and
/// [`bigquery_can_translate`] carry.
///
/// The rest stay denied, each for something `BigQuery` cannot be talked out of.
/// `json_get_json` returns the matched node's own bytes, including spacing,
/// where `JSON_QUERY` serializes containers with different whitespace.
/// `json_get`, `json_get_array` and the union helpers carry the crate's JSON
/// union, which has no SQL type to unparse into.
#[must_use]
pub fn bigquery_native_function_names() -> Vec<&'static str> {
    bigquery::SCALAR_OVERRIDES
        .iter()
        .map(|entry| entry.name)
        .collect()
}

/// Whether the `BigQuery` dialect can translate this particular call.
///
/// A name with a handler is not enough on its own: the JSON functions take a
/// variadic path whose elements must be literal, and `regexp_like` needs a
/// constant pattern both regex engines read identically. The deny-list installs
/// this so an untranslatable call is left to evaluate locally instead of being
/// unparsed.
#[must_use]
pub fn bigquery_can_translate(
    call: &ScalarFunction,
    scope: Option<&datafusion::common::DFSchema>,
) -> bool {
    bigquery::can_translate(call, scope)
}

/// Whether the `BigQuery` dialect can translate this particular aggregate call.
///
/// An aggregate call carries its `FILTER`, `ORDER BY` and `DISTINCT`, and the
/// dialect can rewrite some of those shapes and not others. The deny-list
/// installs this so a shape it cannot rewrite faithfully is left to evaluate
/// locally instead of being unparsed into a different answer.
#[must_use]
pub fn bigquery_can_translate_aggregate(call: &AggregateFunction) -> bool {
    bigquery::can_translate_aggregate(call)
}

/// Whether the `BigQuery` dialect can translate this particular window call.
///
/// A `FILTER` on a window call reaches no rewriting at all, so it renders
/// verbatim into SQL `BigQuery` refuses. The deny-list installs this so the window
/// evaluates locally instead.
#[must_use]
pub fn bigquery_can_translate_window(call: &WindowFunction) -> bool {
    bigquery::can_translate_window(call)
}

/// Creates a `BigQuery` dialect that also rewrites the Spice JSON functions
/// [`bigquery_native_function_names`] lists, and the `DataFusion` built-ins
/// `bigquery::BUILTIN_SCALAR_OVERRIDES` lists.
#[must_use]
pub fn new_bigquery_dialect() -> Arc<dyn Dialect> {
    let handlers: Vec<(&str, ScalarFnToSqlHandler)> = bigquery::SCALAR_OVERRIDES
        .iter()
        .chain(bigquery::BUILTIN_SCALAR_OVERRIDES)
        .map(|entry| (entry.name, Box::new(entry.handler) as ScalarFnToSqlHandler))
        .collect();

    Arc::new(SpiceBigQueryDialect::new().with_custom_scalar_overrides(handlers)) as Arc<dyn Dialect>
}

#[cfg(test)]
mod tests {
    use super::{
        bigquery, bigquery_native_function_names, duckdb, duckdb_builtin_scalar_overrides,
        duckdb_can_evaluate_expression, duckdb_can_translate, duckdb_native_function_names,
        integer_cast_is_renderable, mysql_can_evaluate_expression, new_bigquery_dialect,
        new_duckdb_dialect, postgres_can_evaluate_expression, string_timestamp_cast_is_renderable,
    };
    use crate::function_support::bigquery_can_evaluate_expression;
    use arrow_schema::{DataType, Field, Schema, TimeUnit};
    use datafusion::common::DFSchema;
    use datafusion::functions::encoding::expr_fn::encode;
    use datafusion::functions::expr_fn::{concat, upper};
    use datafusion::functions::regex::expr_fn::{regexp_count, regexp_like, regexp_replace};
    use datafusion::logical_expr::expr::ScalarFunction;
    use datafusion::prelude::{Expr, cast, col, lit, try_cast};
    use datafusion::scalar::ScalarValue;
    use datafusion::sql::unparser::Unparser;
    use datafusion::sql::unparser::dialect::{Dialect, PostgreSqlDialect};
    use std::sync::Arc;

    /// A literal is sent with its offset in the text. `PostgreSQL` and `DuckDB` ignore an
    /// offset in a cast to plain `TIMESTAMP`, which moves the instant; `BigQuery` reads one
    /// only as `TIMESTAMP`, and compares a `DATETIME` column only with a text without one.
    /// `PostgreSQL` sources use the built-in dialect.
    #[test]
    fn a_timestamp_literal_is_cast_to_the_type_that_reads_its_offset() {
        let second = |zone: Option<&str>| {
            lit(ScalarValue::TimestampSecond(
                Some(1_757_934_000),
                zone.map(Into::into),
            ))
        };
        let postgres: Arc<dyn Dialect> = Arc::new(PostgreSqlDialect {});
        for (dialect, utc, ahead, naive) in [
            (
                postgres,
                "CAST('2025-09-15T11:00:00+00:00' AS TIMESTAMP WITH TIME ZONE)",
                "CAST('2025-09-15T12:00:00+01:00' AS TIMESTAMP WITH TIME ZONE)",
                "CAST('2025-09-15 11:00:00' AS TIMESTAMP)",
            ),
            (
                new_duckdb_dialect(),
                "CAST('2025-09-15T11:00:00+00:00' AS TIMESTAMP WITH TIME ZONE)",
                "CAST('2025-09-15T12:00:00+01:00' AS TIMESTAMP WITH TIME ZONE)",
                "CAST('2025-09-15 11:00:00' AS TIMESTAMP)",
            ),
            (
                new_bigquery_dialect(),
                "CAST('2025-09-15T11:00:00+00:00' AS TIMESTAMP)",
                "CAST('2025-09-15T12:00:00+01:00' AS TIMESTAMP)",
                "CAST('2025-09-15 11:00:00' AS DATETIME)",
            ),
        ] {
            let unparser = Unparser::new(dialect.as_ref());
            for (zone, text) in [
                (Some("+00:00"), utc),
                (Some("+01:00"), ahead),
                (None, naive),
            ] {
                let sql = unparser.expr_to_sql(&second(zone)).expect("unparse");
                assert_eq!(sql.to_string(), text);
            }
        }
    }

    /// One engine's "does it evaluate this node the way `DataFusion` does"
    /// predicate, named so the engine tables below stay readable.
    type CanEvaluateExpression = fn(&Expr, Option<&DFSchema>) -> bool;

    /// The [`ScalarFunction`] inside a call built by `DataFusion`'s own
    /// `expr_fn` helpers, so these guards run against the real UDFs rather
    /// than a stub that only shares their name.
    fn call_of(expr: Expr) -> ScalarFunction {
        match expr {
            Expr::ScalarFunction(call) => call,
            other => panic!("expected a scalar function call, got {other:?}"),
        }
    }

    /// A scope declaring these columns, for the checks that read an operand's
    /// declared type.
    fn scope_of(columns: &[(&str, DataType)]) -> DFSchema {
        let fields: Vec<Field> = columns
            .iter()
            .map(|(name, data_type)| Field::new(*name, data_type.clone(), true))
            .collect();
        DFSchema::try_from(Schema::new(fields)).expect("a schema of plain columns")
    }

    /// Regression test for #13915: `concat_to_string_concat` renders `||`,
    /// which `DuckDB` types by its operands — `BLOB || BLOB` is a `BLOB`, where
    /// the registered `SparkConcat` always returns a string. A binary operand
    /// therefore has to keep the call local, and the decision needs the scope,
    /// because the type of a column reference is not in the call.
    #[test]
    fn duckdb_declines_a_concat_over_a_binary_column() {
        for binary in [
            DataType::Binary,
            DataType::LargeBinary,
            DataType::BinaryView,
            DataType::FixedSizeBinary(3),
        ] {
            let scope = scope_of(&[("a", binary.clone()), ("s", DataType::Utf8)]);
            assert!(
                !duckdb_can_translate(&call_of(concat(vec![col("a"), col("s")])), Some(&scope)),
                "a concat over a {binary:?} column must stay local"
            );
            // The binary argument is refused wherever it sits, not only first.
            assert!(
                !duckdb_can_translate(&call_of(concat(vec![col("s"), col("a")])), Some(&scope)),
                "a concat whose second argument is {binary:?} must stay local"
            );
        }
    }

    /// A nested `concat` over binary columns is refused at the *outer* call,
    /// because the check searches the whole operand tree rather than reading
    /// the argument's final type.
    ///
    /// That distinction is the whole point: `SparkConcat` reports `Utf8` for
    /// the inner call whatever it was handed, so a check reading only the outer
    /// arguments sees two strings and admits it. `contains_unsupported_functions`
    /// would still have refused the plan — it walks every expression node with
    /// `Expr::apply`, so the inner call is visited in its own right — but that
    /// is the caller's property, not this check's, and this pins both.
    #[test]
    fn duckdb_declines_a_nested_concat_over_a_binary_column() {
        let scope = scope_of(&[("a", DataType::Binary), ("b", DataType::Binary)]);
        let nested = concat(vec![concat(vec![col("a"), col("b")]), lit("z")]);

        assert!(
            !duckdb_can_translate(&call_of(nested.clone()), Some(&scope)),
            "the outer call reaches binary columns through its operand tree"
        );

        // And the inner call on its own, which is what the caller's own walk
        // reaches independently.
        let Expr::ScalarFunction(outer) = &nested else {
            panic!("expected a scalar function call");
        };
        let Some(Expr::ScalarFunction(inner)) = outer.args.first() else {
            panic!("expected the inner call to be a scalar function");
        };
        assert!(
            !duckdb_can_translate(inner, Some(&scope)),
            "the inner concat over binary columns must be refused"
        );
    }

    /// Regression test for the explicit-cast bypass @copilot found on #14333:
    /// `ExprSchemable::get_type` reports a cast's *target*, so
    /// `concat(CAST(bin AS Utf8), 'z')` reads as a string concat. Measured on a
    /// DuckDB-accelerated dataset, that rendering answers
    /// `CAST("a" AS VARCHAR) || 'z'`, which for bytes that are not valid UTF-8
    /// returns the 12-character escaped literal as a row while the same query
    /// evaluated locally raises `Encountered non UTF-8 data`.
    #[test]
    fn duckdb_declines_a_concat_over_a_cast_away_binary_column() {
        let scope = scope_of(&[("a", DataType::Binary), ("s", DataType::Utf8)]);
        for laundered in [
            cast(col("a"), DataType::Utf8),
            cast(col("a"), DataType::Utf8View),
            try_cast(col("a"), DataType::Utf8),
            // A cast of a cast still originates in the binary column.
            cast(cast(col("a"), DataType::Utf8), DataType::LargeUtf8),
        ] {
            assert!(
                !duckdb_can_translate(
                    &call_of(concat(vec![laundered.clone(), lit("z")])),
                    Some(&scope)
                ),
                "a cast does not make {laundered:?} renderable"
            );
        }

        // A cast that has nothing binary under it is untouched.
        assert!(duckdb_can_translate(
            &call_of(concat(vec![cast(col("s"), DataType::LargeUtf8), lit("z")])),
            Some(&scope)
        ));
    }

    /// The refusal is scoped to binary operands: an ordinary string `concat` is
    /// the common case the `||` rewrite exists to keep pushed down (#13849), so
    /// it must still federate.
    #[test]
    fn duckdb_federates_a_concat_over_string_columns() {
        let scope = scope_of(&[
            ("s", DataType::Utf8),
            ("t", DataType::LargeUtf8),
            ("n", DataType::Int64),
        ]);
        for args in [
            vec![col("s"), lit("z")],
            vec![col("s"), col("t")],
            // A non-string, non-binary argument keeps the implicit cast the
            // un-rewritten call already relied on.
            vec![col("s"), col("n")],
            vec![lit("a"), lit("b")],
        ] {
            assert!(
                duckdb_can_translate(&call_of(concat(args.clone())), Some(&scope)),
                "concat({args:?}) has a faithful DuckDB rendering and must federate"
            );
        }
    }

    /// With no scope a column's type cannot be proven, and
    /// `ScalarCallSupport` says a rendering that depends on the type must
    /// refuse rather than assume one — a physical filter is checked with no
    /// scope, so guessing `Utf8` there would push down exactly the call this
    /// issue is about.
    #[test]
    fn duckdb_declines_a_concat_whose_column_type_cannot_be_read() {
        assert!(!duckdb_can_translate(
            &call_of(concat(vec![col("a"), lit("z")])),
            None
        ));
    }

    /// Regression test for #14355: `DuckDB`'s `CAST(BLOB AS VARCHAR)` renders
    /// bytes that are not valid UTF-8 as their escaped form, where
    /// `DataFusion`'s cast raises and its `TRY_CAST` answers NULL, so a text
    /// cast over a binary operand stays local — whichever text type, and
    /// wherever the binary value sits under it.
    #[test]
    fn duckdb_declines_a_text_cast_over_a_binary_operand() {
        let scope = scope_of(&[
            ("a", DataType::Binary),
            ("l", DataType::LargeBinary),
            ("s", DataType::Utf8),
        ]);
        for text in [DataType::Utf8, DataType::LargeUtf8, DataType::Utf8View] {
            for operand in [
                col("a"),
                col("l"),
                // A binary value reached through another node still decides
                // it: `coalesce` answers binary here.
                datafusion::functions::expr_fn::coalesce(vec![col("a"), col("l")]),
                lit(ScalarValue::Binary(Some(vec![0xff]))),
            ] {
                for expr in [
                    cast(operand.clone(), text.clone()),
                    try_cast(operand, text.clone()),
                ] {
                    assert!(
                        !duckdb_can_evaluate_expression(&expr, Some(&scope)),
                        "{expr} must stay local"
                    );
                }
            }
        }
    }

    /// Regression test for #14397: no cast into a binary type has a `DuckDB`
    /// rendering that answers what `DataFusion` does — the unparser renders no
    /// binary type, and a string literal it sends bare is converted under
    /// `DuckDB`'s own escape rules — so every one stays local, whatever its
    /// operand and with or without a scope.
    #[test]
    fn duckdb_declines_a_cast_into_binary() {
        let scope = scope_of(&[
            ("a", DataType::Binary),
            ("s", DataType::Utf8),
            ("n", DataType::Int64),
        ]);
        for binary in [
            DataType::Binary,
            DataType::LargeBinary,
            DataType::BinaryView,
            DataType::FixedSizeBinary(4),
        ] {
            for operand in [col("s"), col("a"), col("n"), lit("\\xFF")] {
                for expr in [
                    cast(operand.clone(), binary.clone()),
                    try_cast(operand, binary.clone()),
                ] {
                    for scope in [Some(&scope), None] {
                        assert!(
                            !duckdb_can_evaluate_expression(&expr, scope),
                            "{expr} must stay local"
                        );
                    }
                }
            }
        }
    }

    /// The complement of the tests above. Casting binary into a number is
    /// unsupported on both engines, so both refuse the query and that shape
    /// federates as before; a text cast of a string or a number is the common
    /// case and federates; and a node that is not a cast has no opinion here.
    #[test]
    fn duckdb_federates_every_other_cast() {
        let scope = scope_of(&[
            ("a", DataType::Binary),
            ("s", DataType::Utf8),
            ("n", DataType::Int64),
        ]);
        for expr in [
            cast(col("a"), DataType::Int64),
            try_cast(col("a"), DataType::Float64),
            cast(col("n"), DataType::Utf8),
            try_cast(col("n"), DataType::Utf8View),
            cast(col("s"), DataType::LargeUtf8),
            cast(col("s"), DataType::Int64),
            col("a"),
            col("a").is_null(),
        ] {
            assert!(
                duckdb_can_evaluate_expression(&expr, Some(&scope)),
                "{expr} has a faithful DuckDB rendering and must federate"
            );
        }
    }

    /// With no scope a column's type cannot be proven, so a text cast of it is
    /// refused rather than assumed to be over a string, and an integer cast of
    /// it is refused rather than assumed to be over an integer; a cast whose
    /// target neither check is about is not theirs to refuse, and a literal
    /// carries its own type.
    #[test]
    fn duckdb_declines_a_cast_whose_operand_type_cannot_be_read() {
        assert!(!duckdb_can_evaluate_expression(
            &cast(col("a"), DataType::Utf8),
            None
        ));
        assert!(!duckdb_can_evaluate_expression(
            &cast(col("a"), DataType::Int64),
            None
        ));
        assert!(duckdb_can_evaluate_expression(
            &cast(col("a"), DataType::Float64),
            None
        ));
        assert!(duckdb_can_evaluate_expression(
            &cast(lit(1_i64), DataType::Utf8),
            None
        ));
        assert!(duckdb_can_evaluate_expression(
            &cast(lit(1_i64), DataType::Int32),
            None
        ));
    }

    /// Regression test for #14482: `DuckDB`, `PostgreSQL` and `MySQL` round a
    /// fractional value cast into an integer where `DataFusion` truncates, so
    /// the cast has to stay local on each of them — `CAST` and `TRY_CAST`, from
    /// every floating-point and decimal operand, into every integer width, and
    /// whether the operand is a column, a literal or a value reached through
    /// another node.
    #[test]
    fn a_fractional_to_integer_cast_stays_local_on_every_engine_that_rounds_it() {
        let scope = scope_of(&[
            ("f", DataType::Float64),
            ("h", DataType::Float32),
            ("d", DataType::Decimal128(10, 2)),
            ("n", DataType::Int64),
        ]);
        let operands = [
            col("f"),
            col("h"),
            col("d"),
            lit(1.5_f64),
            lit(1.5_f32),
            lit(ScalarValue::Decimal128(Some(249), 4, 2)),
            col("n") * lit(1.5_f64),
            datafusion::functions::expr_fn::coalesce(vec![col("f"), col("n")]),
        ];
        let targets = [
            DataType::Int8,
            DataType::Int16,
            DataType::Int32,
            DataType::Int64,
            DataType::UInt8,
            DataType::UInt16,
            DataType::UInt32,
            DataType::UInt64,
        ];
        let engines: [(&str, CanEvaluateExpression); 4] = [
            ("DuckDB", duckdb_can_evaluate_expression),
            ("PostgreSQL", postgres_can_evaluate_expression),
            ("MySQL", mysql_can_evaluate_expression),
            ("BigQuery", bigquery_can_evaluate_expression),
        ];
        for (engine, can_evaluate) in engines {
            for operand in &operands {
                for target in &targets {
                    for expr in [
                        cast(operand.clone(), target.clone()),
                        try_cast(operand.clone(), target.clone()),
                    ] {
                        assert!(
                            !can_evaluate(&expr, Some(&scope)),
                            "{engine} rounds {expr}, so it must stay local"
                        );
                    }
                }
            }
        }
    }

    /// A cast from a string column into a timestamp stays local on every engine
    /// that parses the string differently: `DuckDB` drops the UTC offset and the
    /// nanoseconds, `PostgreSQL` and `MySQL` drop the offset. A timestamp literal
    /// spelled as a cast of a string literal, a cast from a non-string column,
    /// and a cast of a string into anything else still federate, but for one into a
    /// date on `MySQL`; an operand whose type cannot be read is refused.
    #[test]
    fn a_string_to_timestamp_cast_stays_local_where_the_engine_parses_it_differently() {
        use arrow_schema::TimeUnit;
        let scope = scope_of(&[
            ("s", DataType::Utf8),
            ("l", DataType::LargeUtf8),
            ("v", DataType::Utf8View),
            ("t", DataType::Timestamp(TimeUnit::Microsecond, None)),
            ("d", DataType::Date32),
        ]);
        let nanos = DataType::Timestamp(TimeUnit::Nanosecond, None);
        let utc = DataType::Timestamp(TimeUnit::Nanosecond, Some("UTC".into()));
        let engines: [(&str, CanEvaluateExpression); 4] = [
            ("DuckDB", duckdb_can_evaluate_expression),
            ("PostgreSQL", postgres_can_evaluate_expression),
            ("MySQL", mysql_can_evaluate_expression),
            ("gate", string_timestamp_cast_is_renderable),
        ];
        for (engine, can_evaluate) in engines {
            for expr in [
                cast(col("s"), nanos.clone()),
                try_cast(col("l"), nanos.clone()),
                cast(col("v"), utc.clone()),
                cast(col("t.s"), nanos.clone()),
                cast(upper(col("s")), nanos.clone()),
            ] {
                assert!(
                    !can_evaluate(&expr, Some(&scope)),
                    "{engine} parses {expr} differently, so it must stay local"
                );
            }
            assert!(!can_evaluate(&cast(col("s"), nanos.clone()), None));
            for expr in [
                cast(lit("2021-05-02T00:00:00Z"), nanos.clone()),
                cast(col("t"), nanos.clone()),
                cast(col("d"), utc.clone()),
                col("s").gt_eq(lit("2021-05-01")),
            ] {
                assert!(
                    can_evaluate(&expr, Some(&scope)),
                    "{engine} must still be handed {expr}"
                );
            }
            // MySQL reads the text `070523` as a date.
            assert_eq!(
                can_evaluate(&cast(col("s"), DataType::Date32), Some(&scope)),
                engine != "MySQL",
                "{engine}"
            );
        }
    }

    /// The complement: the refusal costs only the casts it is about. A cast
    /// from an integer, a boolean or a string into an integer, and a cast from
    /// a fractional value into anything but an integer, federate as before.
    #[test]
    fn every_other_cast_still_federates_on_the_engines_that_round() {
        let scope = scope_of(&[
            ("f", DataType::Float64),
            ("d", DataType::Decimal128(10, 2)),
            ("n", DataType::Int64),
            ("b", DataType::Boolean),
            ("s", DataType::Utf8),
        ]);
        for expr in [
            cast(col("n"), DataType::Int32),
            try_cast(col("n"), DataType::UInt8),
            cast(col("b"), DataType::Int32),
            cast(col("s"), DataType::Int64),
            cast(lit(7_i32), DataType::Int64),
            cast(col("f"), DataType::Float32),
            cast(col("f"), DataType::Decimal128(10, 2)),
            cast(col("d"), DataType::Float64),
            cast(col("f"), DataType::Utf8),
            col("f"),
            col("f").gt(lit(1.5_f64)),
        ] {
            assert!(
                integer_cast_is_renderable(&expr, Some(&scope)),
                "{expr} answers the same on every engine and must federate"
            );
            assert!(duckdb_can_evaluate_expression(&expr, Some(&scope)));
            assert!(postgres_can_evaluate_expression(&expr, Some(&scope)));
            // MySQL writes the float 0.0 as `0`, reads the text `abc` as 0, rounds a float to a
            // decimal by its text, and has no TRY_CAST.
            assert_eq!(
                mysql_can_evaluate_expression(&expr, Some(&scope)),
                expr != cast(col("f"), DataType::Utf8)
                    && expr != cast(col("s"), DataType::Int64)
                    && expr != cast(col("f"), DataType::Decimal128(10, 2))
                    && !matches!(expr, Expr::TryCast(_)),
                "{expr}"
            );
        }
    }

    /// `MySQL` reads `\` as an escape unless `sql_mode` holds
    /// `NO_BACKSLASH_ESCAPES`. A value with a backslash stays local, and any
    /// other value reads back as itself in both modes.
    #[test]
    fn mysql_string_literals_read_back_in_both_escape_modes() {
        use datafusion::logical_expr::expr::Like;
        use datafusion::sql::sqlparser::dialect::{AnsiDialect, MySqlDialect as MySqlParser};
        use datafusion::sql::unparser::dialect::MySqlDialect;
        use util::sql_string_literal::test_support::{
            DOUBLED_QUOTE_LITERALS, VALUES, read_with_tokenizer,
        };

        let support = crate::function_support::deny_spice_functions_for_mysql_table_providers();
        let scope = DFSchema::try_from(Schema::new(vec![Field::new("c", DataType::Utf8, true)]))
            .expect("schema");
        let unparser = Unparser::new(&MySqlDialect {});
        for (value, literal) in VALUES.into_iter().zip(DOUBLED_QUOTE_LITERALS) {
            let expr = col("c").eq(lit(value));
            if value.contains('\\') {
                assert!(!support.supports(&expr, Some(&scope)), "{value:?}");
                continue;
            }
            assert!(support.supports(&expr, Some(&scope)), "{value:?}");
            assert_eq!(
                unparser.expr_to_sql(&expr).expect("unparse").to_string(),
                format!("(`c` = {literal})")
            );
            assert_eq!(read_with_tokenizer(&MySqlParser {}, literal), value);
            assert_eq!(read_with_tokenizer(&AnsiDialect {}, literal), value);
        }
        let like = Expr::Like(Like::new(
            false,
            Box::new(col("c")),
            Box::new(lit("a")),
            Some('\\'),
            false,
        ));
        assert!(!support.supports(&like, Some(&scope)));
    }

    /// A string with a backslash stays local on `MySQL`, which reads the
    /// backslash as an escape: `C:\new` would hold a newline, and `a\'b` or
    /// `trail\` would end the literal somewhere else. So does a `LIKE` or
    /// `SIMILAR TO` whose escape character is a backslash.
    #[test]
    fn mysql_keeps_a_backslash_string_local() {
        use datafusion::logical_expr::expr::Like;

        let like = |escape_char: Option<char>| {
            Like::new(
                false,
                Box::new(col("s")),
                Box::new(lit("a!%")),
                escape_char,
                false,
            )
        };
        for value in ["a\\'b", "trail\\", "C:\\new", "a\\\\'b", "\\"] {
            for literal in [
                lit(value),
                lit(ScalarValue::LargeUtf8(Some(value.to_string()))),
                lit(ScalarValue::Utf8View(Some(value.to_string()))),
                lit(ScalarValue::Dictionary(
                    Box::new(DataType::Int32),
                    Box::new(ScalarValue::from(value)),
                )),
            ] {
                assert!(!mysql_can_evaluate_expression(&literal, None), "{literal}");
            }
        }
        let nested = ScalarValue::List(ScalarValue::new_list_nullable(
            &[ScalarValue::from("plain"), ScalarValue::from("a\\'b")],
            &DataType::Utf8,
        ));
        let run_end = ScalarValue::RunEndEncoded(
            Arc::new(Field::new("run_ends", DataType::Int32, false)),
            Arc::new(Field::new("values", DataType::Utf8, true)),
            Box::new(ScalarValue::from("trail\\")),
        );
        for expr in [lit(nested), lit(run_end)] {
            assert!(!mysql_can_evaluate_expression(&expr, None), "{expr}");
        }
        for expr in [
            Expr::Like(like(Some('\\'))),
            Expr::SimilarTo(like(Some('\\'))),
        ] {
            assert!(!mysql_can_evaluate_expression(&expr, None), "{expr}");
        }
        for expr in [
            lit("plain"),
            lit("x''y"),
            lit("a\"b"),
            lit(ScalarValue::Utf8(None)),
            Expr::Like(like(None)),
            Expr::Like(like(Some('!'))),
        ] {
            assert!(mysql_can_evaluate_expression(&expr, None), "{expr}");
        }
    }

    /// Decimal `/` stays local on `DuckDB`: the dialect unparses every
    /// `Divide` as `//`, and `DuckDB` answers that as a `DOUBLE`. Integer `/`
    /// and float `/` federate, including a qualified integer column resolved
    /// against the scan's own schema.
    #[test]
    fn duckdb_declines_decimal_division() {
        let scope = scope_of(&[
            ("d", DataType::Decimal128(38, 10)),
            ("n", DataType::Int64),
            ("f", DataType::Float64),
        ]);
        for expr in [
            col("d") / lit(3_i64),
            col("n") / col("d"),
            col("t.d") / lit(3_i64),
        ] {
            assert!(
                !duckdb_can_evaluate_expression(&expr, Some(&scope)),
                "{expr} must stay local"
            );
        }
        for expr in [
            col("n") / lit(2_i64),
            col("t.n") / lit(2_i64),
            col("f") / lit(2.0_f64),
            lit(7_i64) / lit(2_i64),
            col("d") + lit(1_i64),
        ] {
            assert!(
                duckdb_can_evaluate_expression(&expr, Some(&scope)),
                "{expr} must federate"
            );
        }
        assert!(!duckdb_can_evaluate_expression(
            &(col("d") / lit(3_i64)),
            None
        ));
        assert!(duckdb_can_evaluate_expression(
            &(lit(7_i64) / lit(2_i64)),
            None
        ));
    }

    /// The scan's own filter pushdown resolves against the scan's unqualified
    /// schema while its filters name `t.n`: a qualified column is then looked
    /// up by its bare name, so an integral operand still federates and a
    /// fractional one is still refused. A name the scope does not hold, or
    /// holds twice, resolves to nothing and is refused.
    #[test]
    fn a_qualified_column_is_resolved_by_name_against_the_scans_own_schema() {
        let scope = scope_of(&[("n", DataType::Int64), ("f", DataType::Float64)]);
        assert!(integer_cast_is_renderable(
            &cast(col("t.n"), DataType::Int32),
            Some(&scope)
        ));
        assert!(!integer_cast_is_renderable(
            &cast(col("t.f"), DataType::Int32),
            Some(&scope)
        ));
        assert!(!integer_cast_is_renderable(
            &cast(col("t.x"), DataType::Int32),
            Some(&scope)
        ));

        let ambiguous = DFSchema::new_with_metadata(
            vec![
                (
                    Some("a".into()),
                    Arc::new(Field::new("n", DataType::Int64, true)),
                ),
                (
                    Some("b".into()),
                    Arc::new(Field::new("n", DataType::Int64, true)),
                ),
            ],
            std::collections::HashMap::new(),
        )
        .expect("two qualified columns of one name");
        assert!(!integer_cast_is_renderable(
            &cast(col("c.n"), DataType::Int32),
            Some(&ambiguous)
        ));
    }

    /// A literal carries its own type, so an all-literal call still federates
    /// with no scope: the refusal must cost only the calls it is about.
    ///
    /// A binary *literal* is refused on two independent paths, and each is
    /// asserted separately because only one of them is this check's.
    /// `duckdb_can_translate` consults the type guard *before* the unparser,
    /// and a `ScalarValue::Binary` reports `Binary` with or without a scope, so
    /// the guard is what answers `false` here. The other path is the
    /// expression check, which refuses the literal wherever it appears. The
    /// renderer behind both refuses nothing: it spells the literal `X'ff'`,
    /// which `DuckDB` reads as the text `'xff'`, so a rendering that reached
    /// `DuckDB` would be a wrong answer rather than an error, and neither
    /// refusal can be removed on the assumption that the renderer covers it.
    ///
    /// A binary *column* has neither: it renders cleanly as `"a" || 'z'`, and
    /// its type is readable only against a scope. That is why the scope is what
    /// closes #13915 and an inspection of the arguments alone would not have.
    #[test]
    fn duckdb_reads_a_literal_argument_without_a_scope() {
        assert!(duckdb_can_translate(
            &call_of(concat(vec![lit("a"), lit("b")])),
            None
        ));

        let binary_literal = concat(vec![lit("a"), lit(ScalarValue::Binary(Some(vec![0xff])))]);
        assert!(!duckdb_can_translate(
            &call_of(binary_literal.clone()),
            None
        ));
        // The guard, which runs first, is the path that refuses it.
        assert!(
            !duckdb::concat_arguments_are_renderable(&call_of(binary_literal.clone()).args, None),
            "a binary literal reads as binary with no scope, so the type guard refuses it"
        );
        assert!(
            !duckdb_can_evaluate_expression(&lit(ScalarValue::Binary(Some(vec![0xff]))), None),
            "the expression check refuses the binary literal itself, inside a call or not"
        );
        let dialect = new_duckdb_dialect();
        let unparser = Unparser::new(dialect.as_ref());
        let rendered = unparser
            .expr_to_sql(&binary_literal)
            .expect("the renderer spells a binary literal")
            .to_string();
        assert!(
            rendered.contains("X'ff'"),
            "the renderer spells the literal X'ff', which DuckDB reads as text, so both \
             refusals above are what keep it local: {rendered}"
        );
    }

    /// A binary literal never reaches `DuckDB`: the unparser spells it `X'ff'`,
    /// and `DuckDB` reads that as the text `'xff'`, so `b = X'ff'` over a `BLOB`
    /// column matched the row holding the bytes `xff` rather than `0xFF`.
    /// Every byte-array variant the unparser renders that way is refused,
    /// including through a dictionary; a NULL renders as `NULL`, which `DuckDB`
    /// reads correctly, and a string literal is unaffected.
    #[test]
    fn duckdb_declines_a_binary_literal() {
        let byte = vec![0xff];
        for value in [
            ScalarValue::Binary(Some(byte.clone())),
            ScalarValue::Binary(Some(Vec::new())),
            ScalarValue::LargeBinary(Some(byte.clone())),
            ScalarValue::BinaryView(Some(byte.clone())),
            ScalarValue::FixedSizeBinary(1, Some(byte.clone())),
            ScalarValue::Dictionary(
                Box::new(DataType::Int32),
                Box::new(ScalarValue::Binary(Some(byte))),
            ),
        ] {
            let literal = lit(value.clone());
            assert!(
                !duckdb_can_evaluate_expression(&literal, None),
                "{value:?} must stay local"
            );
            // The check is per node; the policy the DuckDB providers install
            // walks the whole filter, so the comparison around it is refused.
            assert!(
                !crate::function_support::deny_spice_functions_for_duckdb_table_providers()
                    .supports(&col("b").eq(literal), None),
                "a comparison against {value:?} must stay local"
            );
        }
        for value in [
            ScalarValue::Binary(None),
            ScalarValue::LargeBinary(None),
            ScalarValue::BinaryView(None),
            ScalarValue::FixedSizeBinary(1, None),
            ScalarValue::Utf8(Some("ff".to_string())),
        ] {
            assert!(
                duckdb_can_evaluate_expression(&lit(value.clone()), None),
                "{value:?} renders as a value DuckDB reads correctly and must federate"
            );
        }
    }

    /// Regression test for #13900: the `U` flag has no `DuckDB` equivalent, so
    /// the dialect's regex handler refuses to render the call. Before this
    /// check the refusal surfaced as a planning error for the whole query;
    /// declining to federate leaves the call for `DataFusion` to evaluate.
    ///
    /// `i` joined the refused set for #14148: the two engines case-fold by
    /// their own Unicode tables, so `regexp_like(s, '\x{1C89}', 'i')` over `ᲊ`
    /// is `true` locally and `false` federated (measured on the bundled
    /// `DuckDB`). `g` stays, measured to agree row for row.
    #[test]
    fn duckdb_declines_every_regexp_flag_but_the_global_replace() {
        for flag in ["U", "R", "gU", "iR", "i", "gi", "m", "s"] {
            assert!(
                !duckdb_can_translate(
                    &call_of(regexp_replace(
                        col("s"),
                        lit("a"),
                        lit("X"),
                        Some(lit(flag)),
                    )),
                    None
                ),
                "regexp_replace with flags `{flag}` has no DuckDB rendering"
            );
            assert!(
                !duckdb_can_translate(
                    &call_of(regexp_like(col("s"), lit("a"), Some(lit(flag)))),
                    None
                ),
                "regexp_like with flags `{flag}` has no DuckDB rendering"
            );
        }

        // The one flag both engines were measured to act on alike keeps
        // federating, and only for the function that takes it.
        assert!(
            duckdb_can_translate(
                &call_of(regexp_replace(col("s"), lit("a"), lit("X"), Some(lit("g")),)),
                None
            ),
            "regexp_replace with flags `g` renders as DuckDB SQL"
        );
        assert!(
            !duckdb_can_translate(
                &call_of(regexp_like(col("s"), lit("a"), Some(lit("g")))),
                None
            ),
            "regexp_like takes no `g`, so the flag has no DuckDB rendering there"
        );

        // No flags argument at all is the common shape and must federate.
        assert!(duckdb_can_translate(
            &call_of(regexp_replace(col("s"), lit("a"), lit("X"), None,)),
            None
        ));
    }

    /// Regression test for #13900: `regexp_count`'s start position becomes a
    /// `substring` offset in the `DuckDB` rewrite, which needs the value at
    /// unparse time. A column cannot supply one, and neither can a start
    /// below 1.
    #[test]
    fn duckdb_declines_a_regexp_count_start_it_cannot_turn_into_an_offset() {
        assert!(
            !duckdb_can_translate(
                &call_of(regexp_count(col("s"), lit("a"), Some(col("start")), None,)),
                None
            ),
            "a column start position has no DuckDB rendering"
        );
        assert!(
            !duckdb_can_translate(
                &call_of(regexp_count(col("s"), lit("a"), Some(lit(0)), None,)),
                None
            ),
            "a start position below 1 has no DuckDB rendering"
        );
        assert!(
            duckdb_can_translate(
                &call_of(regexp_count(col("s"), lit("a"), Some(lit(1)), None,)),
                None
            ),
            "an integer start position renders as a DuckDB substring offset"
        );
        assert!(
            duckdb_can_translate(
                &call_of(regexp_count(
                    col("s"),
                    lit("a"),
                    Some(lit(4_294_967_295_i64)),
                    None,
                )),
                None
            ),
            "the last offset DuckDB's SUBSTRING accepts still renders"
        );
        assert!(
            !duckdb_can_translate(
                &call_of(regexp_count(
                    col("s"),
                    lit("a"),
                    Some(lit(4_294_967_296_i64)),
                    None,
                )),
                None
            ),
            "a start past DuckDB's SUBSTRING range has no rendering and stays local"
        );
    }

    /// `regexp_count` is rendered only for the call shapes `DuckDB` has been
    /// measured to count as the kernel does (#13870): a string-literal pattern
    /// that cannot match the empty string and uses only syntax both engines
    /// read alike, and no flags. Every other shape stays local
    /// rather than answering differently.
    #[test]
    fn duckdb_declines_a_regexp_count_it_cannot_count_faithfully() {
        for (pattern, why) in [
            ("a*", "a pattern that can match the empty string"),
            ("a|\\b", "an alternation with a zero-width branch"),
            ("", "the empty pattern"),
            ("(", "a pattern the kernel cannot compile"),
            (
                "\\d",
                "a Perl class, Unicode-aware in the kernel and ASCII-only in RE2",
            ),
            (
                "\\ba",
                "a word boundary, which the two engines read differently",
            ),
            (
                "[a&&a]",
                "a class intersection, which RE2 reads as a class of `a` and `&`",
            ),
            ("(?x)a b", "the `x` flag, which RE2 rejects"),
            (
                "(a{100}){11}",
                "nested counted repetitions whose product passes RE2's limit of 1000",
            ),
            (
                "a++",
                "a quantifier applied to a quantifier, which RE2 rejects",
            ),
            (
                "a{01}",
                "a counted bound with a leading zero, which RE2 reads literally",
            ),
            (
                "([Kk]|a)",
                "a two-character class of case variants, which RE2 folds across Unicode when it factors an alternation",
            ),
            (
                "(?i)a",
                "case-insensitive matching, whose folding tables differ by Unicode version",
            ),
        ] {
            assert!(
                !duckdb_can_translate(
                    &call_of(regexp_count(col("s"), lit(pattern), None, None)),
                    None
                ),
                "{why} (`{pattern}`) has no faithful DuckDB rendering"
            );
        }
        assert!(
            !duckdb_can_translate(&call_of(regexp_count(col("s"), col("p"), None, None)), None),
            "a pattern read from a column cannot be inspected and stays local"
        );
        for flags in ["i", "m", "s", "c", "gi"] {
            assert!(
                !duckdb_can_translate(
                    &call_of(regexp_count(
                        col("s"),
                        lit("a"),
                        Some(lit(1)),
                        Some(lit(flags)),
                    )),
                    None
                ),
                "flags `{flags}` are refused (case folding differs by Unicode version, the rest RE2 reads differently) and stay local"
            );
        }
        assert!(
            !duckdb_can_translate(
                &call_of(regexp_count(
                    col("s"),
                    lit("a"),
                    Some(lit(1)),
                    Some(col("f")),
                )),
                None
            ),
            "a flags column is not a constant DuckDB accepts and stays local"
        );

        // The shapes that are rendered: the plain call, an anchored pattern
        // (zero-width anchors do not make the match itself empty), and a start.
        for expr in [
            regexp_count(col("s"), lit("a"), None, None),
            regexp_count(col("s"), lit("^a+$"), None, None),
            regexp_count(col("s"), lit("[0-9]{2,}"), Some(lit(3)), None),
        ] {
            assert!(
                duckdb_can_translate(&call_of(expr.clone()), None),
                "{expr:?} has a faithful DuckDB rendering and must federate"
            );
        }
    }

    /// A function the dialect installs no handler for is deferred to, so an
    /// ordinary call keeps federating.
    #[test]
    fn duckdb_defers_on_a_function_the_dialect_does_not_rewrite() {
        assert!(duckdb_can_translate(&call_of(upper(col("s"))), None));
    }

    /// `encode(x, 'hex')` has a faithful `DuckDB` rendering; every other
    /// encoding stays local so `DuckDB`'s charset `encode` is never asked to
    /// hex-encode a `BLOB`.
    #[test]
    fn duckdb_translates_only_a_literal_hex_encode() {
        assert!(
            duckdb_can_translate(&call_of(encode(col("s"), lit("hex"))), None),
            "encode(x, 'hex') renders as lower(hex(x)) and must federate"
        );
        assert!(
            !duckdb_can_translate(&call_of(encode(col("s"), lit("HEX"))), None),
            "DataFusion matches 'hex' case-sensitively; HEX must stay local"
        );
        assert!(
            !duckdb_can_translate(&call_of(encode(col("s"), lit("base64"))), None),
            "encode(x, 'base64') has no DuckDB rendering and must stay local"
        );
        assert!(
            !duckdb_can_translate(&call_of(encode(col("s"), col("s"))), None),
            "a non-literal encoding cannot be inspected and must stay local"
        );
    }

    /// The check must not *admit* a call the unparser cannot render, or the
    /// call still fails the query; and outside the type-dependent exception
    /// below it must not refuse one it can, or the pushdown is lost for
    /// nothing. Asking through `expr_to_sql` reaches the handler by the
    /// unparser's own dispatch rather than by the accessor the check uses.
    ///
    /// `concat` is deliberately not in this list. Its handler renders every
    /// call it is given, including the binary-operand calls whose rendering
    /// answers something else (#13915) — so for `concat` the check is
    /// *stricter* than the unparser by design, and asserting agreement here
    /// would assert the bug back in.
    /// `duckdb_declines_a_concat_over_a_binary_column` pins that direction.
    #[test]
    fn duckdb_can_translate_agrees_with_what_the_unparser_renders() {
        let dialect = new_duckdb_dialect();
        let unparser = Unparser::new(dialect.as_ref());

        for expr in [
            regexp_replace(col("s"), lit("a"), lit("X"), Some(lit("U"))),
            regexp_replace(col("s"), lit("a"), lit("X"), Some(lit("g"))),
            regexp_replace(col("s"), lit("a"), lit("X"), None),
            regexp_like(col("s"), lit("a"), Some(lit("R"))),
            regexp_like(col("s"), lit("a"), None),
            regexp_count(col("s"), lit("a"), Some(col("start")), None),
            regexp_count(col("s"), lit("a"), Some(lit(0)), None),
            regexp_count(col("s"), lit("a"), Some(lit(2)), None),
            regexp_count(col("s"), lit("a*"), None, None),
            regexp_count(col("s"), lit("\\d"), None, None),
            regexp_count(col("s"), col("p"), None, None),
            regexp_count(col("s"), lit("a"), Some(lit(1)), Some(lit("i"))),
            regexp_count(col("s"), lit("a"), Some(lit(1)), Some(lit("m"))),
            upper(col("s")),
            encode(col("s"), lit("hex")),
            encode(col("s"), lit("HEX")),
            encode(col("s"), lit("base64")),
        ] {
            let renders = unparser.expr_to_sql(&expr).is_ok();
            assert_eq!(
                duckdb_can_translate(&call_of(expr.clone()), None),
                renders,
                "the per-call check and the unparser disagree about {expr:?}"
            );
        }
    }

    #[test]
    fn every_carved_out_bigquery_name_is_a_function_the_deny_list_knows() {
        let spice = runtime_udfs_api::spice_function_names();
        for name in bigquery_native_function_names() {
            assert!(
                spice.iter().any(|known| known == name),
                "`{name}` is not registered with the Spice deny-list, so carving it out \
                 of the deny-list does nothing"
            );
        }
    }

    #[test]
    fn no_denied_builtin_is_advertised_as_a_native_duckdb_function() {
        // `duckdb_native_function_names` is what the deny-list reads as its
        // carve-out, so a denied name appearing there would un-deny it and push
        // down a call DuckDB answers differently (#13809). Driven from the
        // deny-list itself rather than a hardcoded name, so denying another
        // built-in cannot skip this check.
        for name in crate::function_support::DUCKDB_DENIED_BUILTINS {
            assert!(
                !duckdb_native_function_names().contains(name),
                "`{name}` is denied for DuckDB and must not be advertised as native"
            );
        }
    }

    #[test]
    fn the_constructed_duckdb_dialect_renders_no_denied_builtin() {
        // Asserted against the dialect `new_duckdb_dialect` actually builds, not
        // against `duckdb_scalar_overrides` alone: the constructor chains
        // `duckdb_builtin_scalar_overrides` too, so checking one list would leave
        // this test green while a handler was restored in the other.
        //
        // `regexp_match` had one, rendering `ARRAY[regexp_extract(s, p, 0)] AS
        // item` — the whole match rather than the capture groups, the empty
        // string rather than NULL, and an `AS item` DuckDB's parser rejects
        // wherever the expression is aliased (#13809).
        let dialect = new_duckdb_dialect();
        let unparser = Unparser::new(dialect.as_ref());
        let args = [col("c0"), col("c1")];

        for name in crate::function_support::DUCKDB_DENIED_BUILTINS {
            assert!(
                matches!(
                    dialect.scalar_function_to_sql_overrides(&unparser, name, &args),
                    Ok(None)
                ),
                "the constructed DuckDB dialect must render no handler for the denied \
                 `{name}`; one here would send DuckDB a call it answers differently"
            );
        }
    }

    /// Regression test for #13887: `BIGNUMERIC` holds 38 fractional digits, and
    /// `BigQuery` rounds a scale past that away silently where it refuses an
    /// integer overflow outright, so a cast into a wider scale stays local.
    /// Only `Decimal256` can name such a scale.
    #[test]
    fn a_decimal_cast_past_bignumeric_scale_stays_local_on_bigquery() {
        let scope = scope_of(&[
            ("d", DataType::Decimal256(76, 38)),
            ("f", DataType::Float64),
        ]);
        for expr in [
            cast(col("d"), DataType::Decimal256(76, 42)),
            try_cast(col("d"), DataType::Decimal256(76, 39)),
            cast(col("f"), DataType::Decimal256(76, 40)),
            cast(lit(1.5_f64), DataType::Decimal256(76, 50)),
        ] {
            assert!(
                !bigquery_can_evaluate_expression(&expr, Some(&scope)),
                "BigQuery rounds the scale of {expr} away, so it must stay local"
            );
        }
    }

    /// The complement: the refusal costs only the casts it is about. A text
    /// cast into a timestamp of any unit federates, as do a decimal scale
    /// `BIGNUMERIC` holds and everything else the policy admitted before.
    #[test]
    fn every_other_cast_still_federates_on_bigquery() {
        let scope = scope_of(&[
            ("s", DataType::Utf8),
            ("us", DataType::Timestamp(TimeUnit::Microsecond, None)),
            ("dt", DataType::Date32),
            ("d", DataType::Decimal256(76, 38)),
            ("n", DataType::Int64),
        ]);
        for expr in [
            cast(col("s"), DataType::Timestamp(TimeUnit::Nanosecond, None)),
            try_cast(
                col("s"),
                DataType::Timestamp(TimeUnit::Nanosecond, Some("UTC".into())),
            ),
            cast(col("s"), DataType::Timestamp(TimeUnit::Microsecond, None)),
            try_cast(col("s"), DataType::Timestamp(TimeUnit::Millisecond, None)),
            cast(col("s"), DataType::Timestamp(TimeUnit::Second, None)),
            cast(col("us"), DataType::Timestamp(TimeUnit::Nanosecond, None)),
            cast(col("dt"), DataType::Timestamp(TimeUnit::Nanosecond, None)),
            cast(col("s"), DataType::Date32),
            cast(col("s"), DataType::Utf8View),
            cast(col("d"), DataType::Decimal256(76, 38)),
            cast(col("d"), DataType::Decimal128(38, 38)),
            cast(col("n"), DataType::Decimal256(76, 2)),
            cast(col("d"), DataType::Float64),
            col("s"),
            col("s").like(lit("u%")),
            col("us").gt(col("us")),
        ] {
            assert!(
                bigquery_can_evaluate_expression(&expr, Some(&scope)),
                "BigQuery renders {expr} faithfully, so it must keep federating"
            );
        }
    }

    /// With no scope a column's type cannot be read. The refusal reads only
    /// the target type, so a cast into a nanosecond timestamp still federates
    /// and a cast past `BIGNUMERIC`'s scale still stays local.
    #[test]
    fn bigquery_decides_a_cast_whose_operand_type_cannot_be_read_by_its_target() {
        let nanos = DataType::Timestamp(TimeUnit::Nanosecond, None);
        assert!(bigquery_can_evaluate_expression(
            &cast(col("a"), nanos.clone()),
            None
        ));
        assert!(bigquery_can_evaluate_expression(
            &cast(lit("2026-01-15T10:30:00.390436170Z"), nanos),
            None
        ));
        assert!(!bigquery_can_evaluate_expression(
            &cast(col("a"), DataType::Decimal256(76, 39)),
            None
        ));
    }

    #[test]
    fn no_builtin_override_is_in_the_deny_list_carve_out() {
        // The carve-out un-denies Spice functions. A DataFusion built-in is
        // never denied by the Spice deny-list, so a built-in appearing in the
        // carve-out means someone put it in the wrong table — and its per-call
        // check may then be skipped by a consumer that only reads one list.
        let carved_out = bigquery_native_function_names();
        for entry in bigquery::BUILTIN_SCALAR_OVERRIDES {
            assert!(
                !carved_out.contains(&entry.name),
                "`{name}` is a DataFusion built-in and must not be in the Spice carve-out",
                name = entry.name
            );
        }

        let carved_out = duckdb_native_function_names();
        for (name, _) in duckdb_builtin_scalar_overrides() {
            assert!(
                !carved_out.contains(&name),
                "`{name}` is a DataFusion built-in and must not be in the Spice carve-out"
            );
        }
    }
}
