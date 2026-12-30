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

//! Which expressions Spark evaluates as Spice does, so they can be sent to it.
//!
//! Many functions have the same name in both and another meaning in Spark, so only
//! the ones `test/spicescript/spark-connect.yaml` compares are sent. The rest are
//! evaluated in Spice, over the rows Spark returns.

use std::sync::Arc;

use arrow::datatypes::{DataType, TimeUnit};
use datafusion::common::{DFSchema, ScalarValue};
use datafusion::logical_expr::expr::{AggregateFunction, Cast, ScalarFunction, WindowFunction};
use datafusion::logical_expr::{Expr, ExprSchemable, Operator, WindowFunctionDefinition};
use runtime_udfs_api::FunctionSupportBuilder;

use crate::function_support::FunctionSupport;

const SCALAR_FUNCTIONS: &[&str] = &[
    "abs",
    "character_length",
    "coalesce",
    // Spice's `concat` is Spark's: NULL when an argument is.
    "concat",
    "date_part",
    "date_trunc",
    "greatest",
    "least",
    "left",
    "lower",
    "nullif",
    "right",
    "substr",
    "upper",
];

/// The parts `date_part` reads the same. Spark counts days of the week from another
/// day, and its seconds have a fraction.
const DATE_PARTS: &[&str] = &[
    "year", "quarter", "month", "week", "day", "doy", "hour", "minute",
];

/// The units `date_trunc` reads the same. Spark answers NULL for the other spellings
/// `DataFusion` takes, such as `qtr`.
const DATE_TRUNC_UNITS: &[&str] = &[
    "year",
    "quarter",
    "month",
    "week",
    "day",
    "hour",
    "minute",
    "second",
    "millisecond",
    "microsecond",
];

const AGGREGATE_FUNCTIONS: &[&str] = &[
    "avg", "count", "grouping", "max", "min", "stddev", "sum", "var",
];

/// The window functions that take no frame in Spark.
pub(super) const UNFRAMED_WINDOW_FUNCTIONS: &[&str] =
    &["dense_rank", "lag", "lead", "ntile", "rank", "row_number"];

pub(super) fn function_support() -> FunctionSupport {
    FunctionSupportBuilder::new()
        .scalar_call(Arc::new(|call: &ScalarFunction, _: Option<&DFSchema>| {
            scalar_call_reads_the_same(call)
        }))
        .aggregate_call(Arc::new(|call: &AggregateFunction| {
            AGGREGATE_FUNCTIONS.contains(&call.func.name())
        }))
        .window_call(Arc::new(|call: &WindowFunction| match &call.fun {
            WindowFunctionDefinition::AggregateUDF(aggregate) => {
                AGGREGATE_FUNCTIONS.contains(&aggregate.name())
            }
            WindowFunctionDefinition::WindowUDF(window) => {
                UNFRAMED_WINDOW_FUNCTIONS.contains(&window.name())
            }
        }))
        .expression(Arc::new(|expr: &Expr, scope: Option<&DFSchema>| {
            expression_reads_the_same(expr, scope.unwrap_or_else(|| DFSchema::empty_ref()))
        }))
        .build()
}

fn scalar_call_reads_the_same(call: &ScalarFunction) -> bool {
    let name = call.func.name();
    let at_least = |arg: &Expr, low: i128| integer_literal(arg).is_some_and(|value| value >= low);
    SCALAR_FUNCTIONS.contains(&name)
        && match (name, call.args.as_slice()) {
            // A position before the first character counts from the end in Spark.
            ("substr", [_, start]) => at_least(start, 1),
            ("substr", [_, start, length]) => at_least(start, 1) && at_least(length, 0),
            // A negative count leaves characters out in Spice, and all of them in Spark.
            ("left" | "right", [_, count]) => at_least(count, 0),
            ("date_part", [part, _]) => is_one_of(part, DATE_PARTS),
            ("date_trunc", [unit, _]) => is_one_of(unit, DATE_TRUNC_UNITS),
            ("substr" | "left" | "right" | "date_part" | "date_trunc", _) => false,
            _ => true,
        }
}

fn expression_reads_the_same(expr: &Expr, scope: &DFSchema) -> bool {
    match expr {
        // Spark rounds the last digit of a decimal quotient, and answers a zero divisor
        // with NULL unless `spark.sql.ansi.enabled` is set.
        Expr::BinaryExpr(binary) if matches!(binary.op, Operator::Divide | Operator::Modulo) => {
            let not_decimal = |operand: &Expr| {
                operand
                    .get_type(scope)
                    .is_ok_and(|data_type| data_type.is_integer() || data_type.is_floating())
            };
            not_decimal(&binary.left)
                && not_decimal(&binary.right)
                && divides_without_error(&binary.right)
        }
        Expr::Cast(cast) => cast_reads_the_same(cast, scope),
        Expr::TryCast(_) => false,
        Expr::Literal(value, _) => holds_whole_microseconds(value),
        Expr::AggregateFunction(call) => {
            !averages_a_decimal(call.func.name(), &call.params.args, scope)
        }
        Expr::WindowFunction(call) => {
            !averages_a_decimal(call.fun.name(), &call.params.args, scope)
        }
        _ => true,
    }
}

/// Spark rounds a decimal average, and keeps at most 38 digits of it.
fn averages_a_decimal(name: &str, args: &[Expr], scope: &DFSchema) -> bool {
    name == "avg"
        && args
            .iter()
            .any(|arg| arg.get_type(scope).map_or(true, |t| t.is_decimal()))
}

/// The casts Spark does as Spice does. Among the others, Spark writes floats, decimals and
/// nested values as text in other forms, reads text with spaces around it as a number, counts
/// timestamps in seconds as numbers, and has no timestamp finer or coarser than a microsecond.
fn cast_reads_the_same(cast: &Cast, scope: &DFSchema) -> bool {
    let Ok(from) = cast.expr.get_type(scope) else {
        return false;
    };
    let to = cast.field.data_type();
    let whole = |scale: i8| scale >= 0;
    match (&from, to) {
        (DataType::Null, _) => true,
        _ if from == *to => true,
        _ if is_string(&from) && is_string(to) => true,
        (_, DataType::Date32) if is_string(&from) => string_literal(&cast.expr).is_some(),
        (_, DataType::Timestamp(TimeUnit::Microsecond | TimeUnit::Nanosecond, _))
            if is_string(&from) =>
        {
            literal(&cast.expr)
                .and_then(|text| text.cast_to(to).ok())
                .is_some_and(|value| holds_whole_microseconds(&value))
        }
        (DataType::Boolean | DataType::Date32, _) if is_string(to) => true,
        (_, _) if from.is_integer() => {
            is_string(to)
                || to.is_integer()
                || to.is_floating()
                || matches!(to, DataType::Decimal128(_, scale) if whole(*scale))
        }
        (DataType::Decimal128(_, from), DataType::Decimal128(_, to)) => whole(*from) && whole(*to),
        (DataType::Float32 | DataType::Decimal128(..), DataType::Float64)
        | (
            DataType::Date32,
            DataType::Timestamp(TimeUnit::Microsecond | TimeUnit::Nanosecond, _),
        )
        | (DataType::Timestamp(..), DataType::Date32)
        | (
            DataType::Timestamp(TimeUnit::Microsecond, _),
            DataType::Timestamp(TimeUnit::Nanosecond, _),
        ) => true,
        _ => false,
    }
}

/// Spark's timestamps end at the microsecond.
fn holds_whole_microseconds(value: &ScalarValue) -> bool {
    !matches!(value, ScalarValue::TimestampNanosecond(Some(ns), _) if ns % 1000 != 0)
}

fn is_string(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
    )
}

/// Whether `divisor` is a literal that is not zero, and not the `-1` that overflows
/// the smallest integer.
fn divides_without_error(divisor: &Expr) -> bool {
    if let Some(value) = integer_literal(divisor) {
        return value != 0 && value != -1;
    }
    match literal(divisor) {
        Some(ScalarValue::Float32(Some(value))) => value.is_finite() && value != 0.0,
        Some(ScalarValue::Float64(Some(value))) => value.is_finite() && value != 0.0,
        _ => false,
    }
}

/// The value of a literal, also under a sign or the cast type coercion adds.
fn literal(expr: &Expr) -> Option<ScalarValue> {
    match expr {
        Expr::Literal(value, _) => Some(value.clone()),
        Expr::Negative(operand) => literal(operand)?.arithmetic_negate().ok(),
        Expr::Cast(cast) => literal(&cast.expr)?.cast_to(cast.field.data_type()).ok(),
        _ => None,
    }
}

fn integer_literal(expr: &Expr) -> Option<i128> {
    let value = literal(expr)?;
    if !value.data_type().is_integer() {
        return None;
    }
    match value.cast_to(&DataType::Decimal128(38, 0)).ok()? {
        ScalarValue::Decimal128(value, ..) => value,
        _ => None,
    }
}

fn is_one_of(name: &Expr, names: &[&str]) -> bool {
    string_literal(name).is_some_and(|name| names.contains(&name.to_ascii_lowercase().as_str()))
}

fn string_literal(expr: &Expr) -> Option<String> {
    literal(expr)?
        .try_as_str()
        .flatten()
        .map(ToString::to_string)
}

#[cfg(test)]
mod tests {
    use arrow::datatypes::{Field, Schema};
    use datafusion::prelude::SessionContext;

    use super::super::expr_to_sql;
    use super::*;

    fn schema() -> DFSchema {
        DFSchema::try_from(Schema::new(vec![
            Field::new("k", DataType::Int32, true),
            Field::new("v", DataType::Int32, true),
            Field::new("s", DataType::Utf8, true),
            Field::new("d", DataType::Decimal128(10, 2), true),
            Field::new("f", DataType::Float64, true),
            Field::new("dt", DataType::Date32, true),
            Field::new(
                "ts",
                DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
                true,
            ),
        ]))
        .expect("a valid schema")
    }

    /// The SQL sent to Spark for `sql`, or `None` when Spice evaluates it.
    fn sent(sql: &str) -> Option<String> {
        let schema = schema();
        let expr = SessionContext::new()
            .parse_sql_expr(sql, &schema)
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
        function_support()
            .supports(&expr, Some(&schema))
            .then(|| expr_to_sql(&expr, schema.inner()).unwrap_or_else(|e| panic!("{sql}: {e}")))
    }

    /// Each answers differently in Spark 4.3, or fails there.
    #[test]
    fn what_spark_reads_differently_stays_in_spice() {
        let wrongly_sent: Vec<_> = [
            "log(f)",
            "strpos(s, 'b')",
            "initcap(s)",
            "regexp_replace(s, 'b', 'X')",
            "ltrim(s, 'a')",
            "rtrim(s, 'b')",
            "substr(s, 0, 2)",
            "substr(s, -1)",
            "substr(s, k)",
            "left(s, -1)",
            "date_part('dow', dt)",
            "date_part('second', dt)",
            "date_trunc('qtr', ts)",
            "date_trunc(s, ts)",
            "k / v",
            "k / 0",
            "k % 0",
            "d / 3",
            "CAST(f AS VARCHAR)",
            "CAST(d AS VARCHAR)",
            "CAST(s AS INT)",
            "CAST(ts AS BIGINT)",
            "CAST(k AS TIMESTAMP)",
            "ts > CAST(1800000000 AS TIMESTAMP)",
            "ts > CAST(1800000000 AS TIMESTAMP(6))",
            "ts < CAST('2024-03-01 12:34:56.123456001' AS TIMESTAMP(9))",
            "ts < TIMESTAMP '2024-03-01 12:34:56.123456001'",
            "CAST(10000000.0 AS VARCHAR)",
            "CAST(k AS DECIMAL(10,-2)) = 0",
            "CAST(f AS DECIMAL(10,2))",
            "ts > CAST(ts AS TIMESTAMP(0))",
            "ts > CAST(ts AS TIMESTAMP(3))",
            "avg(d)",
            "avg(d) OVER (ORDER BY k)",
            "upper(initcap(s)) = 'X'",
        ]
        .into_iter()
        .filter_map(sent)
        .collect();
        assert_eq!(wrongly_sent, Vec::<String>::new());
    }

    #[test]
    fn what_spark_reads_the_same_is_sent() {
        for (sql, expected) in [
            ("k / 2 = 2", "((`k` DIV 2) = 2)"),
            ("f / 30000.0", "(`f` / 3E4)"),
            ("substr(s, 2, 2)", "substr(`s`, 2, 2)"),
            ("date_part('year', dt)", "date_part('year', `dt`)"),
            ("concat(s, 'x')", "concat(`s`, 'x')"),
            ("CAST(k AS VARCHAR)", "CAST(`k` AS STRING)"),
            ("CAST(ts AS DATE)", "CAST(`ts` AS DATE)"),
            (
                "dt = CAST('2024-01-07' AS DATE)",
                "(`dt` = CAST('2024-01-07' AS DATE))",
            ),
            ("date_trunc('Quarter', ts)", "date_trunc('Quarter', `ts`)"),
            ("CAST(k AS DECIMAL(12,2))", "CAST(`k` AS DECIMAL(12,2))"),
            ("CAST(d AS DOUBLE)", "CAST(`d` AS DOUBLE)"),
            (
                "date_trunc('millisecond', ts)",
                "date_trunc('millisecond', `ts`)",
            ),
            ("avg(k)", "avg(`k`)"),
            ("sum(d)", "sum(`d`)"),
        ] {
            let sql_sent = sent(sql).unwrap_or_else(|| panic!("{sql} stayed in Spice"));
            assert_eq!(sql_sent, expected, "{sql}");
        }
    }
}
