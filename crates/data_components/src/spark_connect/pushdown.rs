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

use arrow::array::timezone::Tz;
use arrow::datatypes::{DataType, Field, Schema, TimeUnit};
use chrono::TimeZone;
use datafusion::common::tree_node::TreeNode;
use datafusion::common::{DFSchema, ScalarValue};
use datafusion::logical_expr::col;
use datafusion::logical_expr::expr::{AggregateFunction, Cast, ScalarFunction, WindowFunction};
use datafusion::logical_expr::{
    BinaryExpr, Expr, ExprSchemable, Like, Operator, WindowFrame, WindowFrameBound,
    WindowFrameUnits, WindowFunctionDefinition,
};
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

/// `time_zone` is the one of the Spark session, in which it starts a day and reads a
/// timestamp without a zone. Spice takes both to be in UTC.
pub(super) fn function_support(time_zone: &str) -> FunctionSupport {
    let utc = is_utc(time_zone);
    FunctionSupportBuilder::new()
        .scalar_call(Arc::new(
            move |call: &ScalarFunction, scope: Option<&DFSchema>| {
                let scope = scope.unwrap_or_else(|| DFSchema::empty_ref());
                scalar_call_reads_the_same(call, scope, utc)
            },
        ))
        .aggregate_call(Arc::new(|call: &AggregateFunction| {
            AGGREGATE_FUNCTIONS.contains(&call.func.name())
                // Spark's `grouping` takes one column.
                && (call.func.name() != "grouping" || call.params.args.len() == 1)
        }))
        .window_call(Arc::new(|call: &WindowFunction| match &call.fun {
            // Spark refuses `DISTINCT` and `FILTER` over a window, and has no `GROUPS`.
            WindowFunctionDefinition::AggregateUDF(aggregate) => {
                AGGREGATE_FUNCTIONS.contains(&aggregate.name())
                    && !call.params.distinct
                    && call.params.filter.is_none()
                    && is_frame_spark_takes(&call.params.window_frame)
            }
            WindowFunctionDefinition::WindowUDF(window) => {
                UNFRAMED_WINDOW_FUNCTIONS.contains(&window.name())
                    && !call.params.order_by.is_empty()
            }
        }))
        .expression(Arc::new(move |expr: &Expr, scope: Option<&DFSchema>| {
            expression_reads_the_same(expr, scope.unwrap_or_else(|| DFSchema::empty_ref()), utc)
        }))
        .build()
}

pub(super) fn is_utc(time_zone: &str) -> bool {
    ["UTC", "Etc/UTC", "Z", "+00:00"].contains(&time_zone)
}

fn scalar_call_reads_the_same(call: &ScalarFunction, scope: &DFSchema, utc: bool) -> bool {
    let name = call.func.name();
    let at_least = |arg: &Expr, low: i128| integer_literal(arg).is_some_and(|value| value >= low);
    let first_is = |matches: fn(&DataType) -> bool| {
        call.args
            .first()
            .and_then(|arg| arg.get_type(scope).ok())
            .is_some_and(|t| matches(&t))
    };
    if matches!(
        name,
        "character_length" | "left" | "lower" | "right" | "substr" | "upper"
    ) && !first_is(is_string)
    {
        return false;
    }
    SCALAR_FUNCTIONS.contains(&name)
        && match (name, call.args.as_slice()) {
            // A position before the first character counts from the end in Spark.
            ("substr", [_, start]) => at_least(start, 1),
            ("substr", [_, start, length]) => at_least(start, 1) && at_least(length, 0),
            // A negative count leaves characters out in Spice, and all of them in Spark.
            ("left" | "right", [_, count]) => at_least(count, 0),
            // Spark takes `-0.0` and `0.0` for equal, and `DataFusion`'s `nullif` does not.
            ("nullif", args) => {
                // Spark answers with the type of the first, and Spice with one for both.
                distinct_types(args, scope)
                    .is_some_and(|types| matches!(types.as_slice(), [t] if !t.is_floating()))
            }
            // Spark's `greatest` and `least` take two values or more.
            ("greatest" | "least", [_]) => false,
            ("coalesce" | "greatest" | "least", args) => share_a_type(args, scope, utc),
            ("concat", args) => args.iter().all(|arg| reads_as_text(arg, scope)),
            ("date_part", [part, value]) => {
                is_one_of(part, DATE_PARTS)
                    && matches!(
                        value.get_type(scope),
                        Ok(DataType::Date32 | DataType::Timestamp(..))
                    )
            }
            // Spark answers with an instant, also for a date or a timestamp without a zone.
            ("date_trunc", [unit, value]) => {
                is_one_of(unit, DATE_TRUNC_UNITS)
                    && match value.get_type(scope) {
                        Ok(DataType::Timestamp(_, Some(_))) => true,
                        Ok(DataType::Date32 | DataType::Timestamp(_, None)) => utc,
                        _ => false,
                    }
            }
            ("substr" | "left" | "right" | "date_part" | "date_trunc", _) => false,
            _ => true,
        }
}

fn expression_reads_the_same(expr: &Expr, scope: &DFSchema, utc: bool) -> bool {
    let same = |left: &Expr, right: &Expr| compares_the_same(left, right, scope, utc);
    let same_as_each = |value: &Expr, others: &[&Expr]| {
        others.iter().all(|other| same(value, other)) && agree(others, scope, utc)
    };
    match expr {
        Expr::BinaryExpr(binary @ BinaryExpr { left, op, right }) => match op {
            Operator::Plus
            | Operator::Minus
            | Operator::Multiply
            | Operator::Divide
            | Operator::Modulo => arithmetic_reads_the_same(binary, scope),
            Operator::StringConcat => reads_as_text(left, scope) && reads_as_text(right, scope),
            Operator::And | Operator::Or => true,
            Operator::Eq
            | Operator::NotEq
            | Operator::Lt
            | Operator::LtEq
            | Operator::Gt
            | Operator::GtEq
            | Operator::IsDistinctFrom
            | Operator::IsNotDistinctFrom => same(left, right),
            // Spark shifts an `INT` in 32 bits, and has no `~` between two texts.
            _ => false,
        },
        Expr::InList(list) => same_as_each(&list.expr, &list.list.iter().collect::<Vec<_>>()),
        Expr::Between(between) => same_as_each(&between.expr, &[&between.low, &between.high]),
        Expr::InSubquery(within) => {
            match (
                within.expr.get_type(scope),
                within.subquery.subquery.schema().fields().first(),
            ) {
                (Ok(left), Some(right)) => types_compare_the_same(&left, right.data_type(), utc),
                _ => false,
            }
        }
        Expr::Case(case) => {
            let results: Vec<Expr> = case
                .when_then_expr
                .iter()
                .map(|(_, then)| then.as_ref().clone())
                .chain(case.else_expr.as_deref().cloned())
                .collect();
            case.expr.as_deref().is_none_or(|value| {
                let whens: Vec<&Expr> = case
                    .when_then_expr
                    .iter()
                    .map(|(when, _)| when.as_ref())
                    .collect();
                same_as_each(value, &whens)
            }) && share_a_type(&results, scope, utc)
        }
        Expr::Cast(cast) => cast_reads_the_same(cast, scope, utc),
        Expr::TryCast(_) => false,
        // Spark has no unsigned type. It reads a number beyond a `BIGINT` as a decimal.
        Expr::Literal(value, _) => {
            holds_whole_microseconds(value)
                && !value.data_type().is_unsigned_integer()
                // Written as a number, `inf` and `NaN` name a column.
                && !matches!(value, ScalarValue::Float64(Some(value)) if !value.is_finite())
                && !matches!(
                    value.data_type(),
                    // Spark reads `1.5E0` as a `DOUBLE`.
                    DataType::Interval(_) | DataType::Float16 | DataType::Float32
                )
                || is_interval_spark_takes(value)
        }
        // With `ILIKE` Spark compares lower case, in which one sigma has two forms.
        Expr::Like(like) => !like.case_insensitive && escapes_only_wildcards(like),
        Expr::AggregateFunction(call) => {
            !averages_a_decimal(call.func.name(), &call.params.args, scope)
        }
        Expr::WindowFunction(call) => {
            !averages_a_decimal(call.fun.name(), &call.params.args, scope)
                // The default of `lag` and `lead` becomes a value of the first argument's type.
                && match call.params.args.as_slice() {
                    [value, _, default] => share_a_type(&[value.clone(), default.clone()], scope, utc),
                    _ => true,
                }
        }
        _ => true,
    }
}

/// Whether `LIKE` has a constant pattern that escapes a wildcard or the escape character
/// only. Spark refuses any other escape.
fn escapes_only_wildcards(like: &Like) -> bool {
    let Some(pattern) = literal(&like.pattern) else {
        return false;
    };
    let Some(pattern) = pattern.try_as_str().flatten() else {
        return pattern.is_null();
    };
    let escape = like.escape_char.unwrap_or('\\');
    let mut chars = pattern.chars();
    while let Some(c) = chars.next() {
        if c == escape
            && !chars
                .next()
                .is_some_and(|c| c == escape || "%_".contains(c))
        {
            return false;
        }
    }
    true
}

/// Whether an operand holds a whole number literal that is no `BIGINT`, as a bound parameter
/// can be. The dialect writes each as one, whose wider type can cost a decimal product a digit.
fn holds_a_narrow_literal(binary: &BinaryExpr) -> bool {
    [&binary.left, &binary.right].into_iter().any(|operand| {
        operand
            .exists(|expr| {
                Ok(literal(expr).is_some_and(|value| match value.data_type() {
                    DataType::Int64 => false,
                    DataType::Decimal128(_, scale) | DataType::Decimal256(_, scale) => scale <= 0,
                    data_type => data_type.is_integer(),
                }))
            })
            .unwrap_or(true)
    })
}

/// Spark has no `GROUPS`. The offset of a `RANGE` frame is text until the types of a plan are
/// coerced, and Spark takes a number or an interval.
fn is_frame_spark_takes(frame: &WindowFrame) -> bool {
    let has_an_offset =
        [&frame.start_bound, &frame.end_bound]
            .into_iter()
            .any(|bound| match bound {
                WindowFrameBound::Preceding(offset) | WindowFrameBound::Following(offset) => {
                    !offset.is_null()
                }
                WindowFrameBound::CurrentRow => false,
            });
    match frame.units {
        WindowFrameUnits::Rows => true,
        WindowFrameUnits::Range => !has_an_offset,
        WindowFrameUnits::Groups => false,
    }
}

/// Whether an interval can be written as months, or as days and a time of day. One sign
/// stands for the whole of `INTERVAL '1 02:03:04.005' DAY TO SECOND`.
fn is_interval_spark_takes(value: &ScalarValue) -> bool {
    const DAY: i64 = 86_400_000_000_000;
    matches!(
        value,
        ScalarValue::IntervalMonthDayNano(Some(v))
            if v.days == 0 && v.nanoseconds == 0 && v.months >= 0
                || v.months == 0 && v.nanoseconds == 0
                || v.months == 0
                    && v.days >= 0
                    && (0..DAY).contains(&v.nanoseconds)
                    && v.nanoseconds % 1_000_000 == 0
    )
}

/// Whether both engines give the first type that holds a value of each type the same meaning.
pub(super) fn columns_combine_the_same(
    left: &DataType,
    right: &DataType,
    function_support: &FunctionSupport,
) -> bool {
    let columns = [("l", left), ("r", right)]
        .map(|(name, data_type)| Field::new(name, data_type.clone(), true));
    DFSchema::try_from(Schema::new(columns.to_vec())).is_ok_and(|scope| {
        function_support.supports_expression(&col("l").eq(col("r")), Some(&scope))
    })
}

/// Whether both engines answer the same for `left op right`, or both fail.
fn arithmetic_reads_the_same(binary: &BinaryExpr, scope: &DFSchema) -> bool {
    let BinaryExpr { left, op, right } = binary;
    let (Ok(from), Ok(to), Ok(answer)) = (
        left.get_type(scope),
        right.get_type(scope),
        Expr::BinaryExpr(binary.clone()).get_type(scope),
    ) else {
        return false;
    };
    let divides = matches!(op, Operator::Divide | Operator::Modulo);
    if divides && !divides_without_error(right) || holds_a_narrow_literal(binary) {
        return false;
    }
    match (&from, &to) {
        // Spice counts rows without a sign, and Spark in an `INT`.
        (l, r) if l.is_unsigned_integer() || r.is_unsigned_integer() => false,
        // Spark's `DIV` answers with a `BIGINT`, whatever it divides.
        (l, r) if l.is_integer() && r.is_integer() => {
            *op != Operator::Divide || answer == DataType::Int64
        }
        (DataType::Float64, other) | (other, DataType::Float64) if other.is_numeric() => {
            answer == DataType::Float64
        }
        // Spark divides two `FLOAT`s as `DOUBLE`s, and makes a `DOUBLE` of one and an integer.
        (DataType::Float32, DataType::Float32) => !divides,
        // Spark rounds the last digit of a decimal quotient.
        (l, r) if divides => {
            *op == Operator::Divide
                && r.is_integer()
                && decimal_digits(l).is_some_and(|dividend| divides_exactly(dividend, right))
        }
        (l, r) if l.is_numeric() && r.is_numeric() => {
            keeps_decimal_scale(*op, decimal_digits(l), decimal_digits(r))
        }
        // A day or month later, the clocks may skip or repeat the time.
        (DataType::Timestamp(_, zone), DataType::Interval(_)) => {
            zone.as_deref().is_none_or(is_utc)
                || matches!(
                    literal(right),
                    Some(ScalarValue::IntervalMonthDayNano(Some(value)))
                        if value.months == 0 && value.days == 0
                )
        }
        // With hours in the interval, Spark makes a timestamp of the date.
        (DataType::Date32, DataType::Interval(_)) => matches!(
            literal(right),
            Some(ScalarValue::IntervalMonthDayNano(Some(value))) if value.nanoseconds == 0
        ),
        _ => false,
    }
}

/// Whether a decimal divided by a power of two, five or ten has at most six digits after
/// the point, which both engines keep: Spice adds four to those of the dividend, and Spark
/// keeps six or more.
fn divides_exactly((precision, scale): (i16, i16), divisor: &Expr) -> bool {
    let (Some(divisor), Ok(digits)) = (integer_literal(divisor), u32::try_from(6 - scale)) else {
        return false;
    };
    precision - scale <= 28 && 10_i128.pow(digits.min(4)) % divisor == 0
}

/// Whether both engines give the first type that holds all the values the same meaning.
fn share_a_type(values: &[Expr], scope: &DFSchema, utc: bool) -> bool {
    distinct_types(values, scope).is_some_and(|types| {
        every_pair(&types, |left, right| {
            types_compare_the_same(left, right, utc)
        })
    })
}

/// Whether the values one other is compared with are read alike whichever of their types
/// an engine compares them in. A text among them was compared with that other already.
fn agree(values: &[&Expr], scope: &DFSchema, utc: bool) -> bool {
    distinct_types(values.iter().copied(), scope).is_some_and(|types| {
        every_pair(&types, |left, right| {
            is_string(left) || is_string(right) || types_compare_the_same(left, right, utc)
        })
    })
}

fn distinct_types<'a>(
    values: impl IntoIterator<Item = &'a Expr>,
    scope: &DFSchema,
) -> Option<Vec<DataType>> {
    let mut types = vec![];
    for value in values {
        let data_type = value.get_type(scope).ok()?;
        if !types.contains(&data_type) {
            types.push(data_type);
        }
    }
    Some(types)
}

fn every_pair(types: &[DataType], same: impl Fn(&DataType, &DataType) -> bool) -> bool {
    types
        .iter()
        .enumerate()
        .all(|(i, left)| types[i + 1..].iter().all(|right| same(left, right)))
}

/// Whether both engines bring two values to one type without changing either. A plan is
/// federated before `DataFusion` adds the casts this takes, so Spark chooses its own.
fn compares_the_same(left: &Expr, right: &Expr, scope: &DFSchema, utc: bool) -> bool {
    let (Ok(from), Ok(to)) = (left.get_type(scope), right.get_type(scope)) else {
        return false;
    };
    if from.is_integer() && is_beyond_a_bigint(right) || to.is_integer() && is_beyond_a_bigint(left)
    {
        return false;
    }
    types_compare_the_same(&from, &to, utc)
        || literal_converts(left, &to)
        || literal_converts(right, &from)
}

/// Whether `expr` is a decimal constant no `BIGINT` reaches. Spark answers its comparison
/// with an integer without looking at the integer, also when that is NULL.
fn is_beyond_a_bigint(expr: &Expr) -> bool {
    match literal(expr) {
        Some(ScalarValue::Decimal128(Some(value), _, scale)) => {
            let one = 10_i128.checked_pow(u32::try_from(scale).unwrap_or(0));
            one.is_none_or(|one| {
                let reaches = |bound: i64| i128::from(bound).checked_mul(one);
                reaches(i64::MIN).is_some_and(|low| value < low)
                    || reaches(i64::MAX).is_some_and(|high| value > high)
            })
        }
        Some(ScalarValue::Decimal256(..)) => true,
        _ => false,
    }
}

fn types_compare_the_same(left: &DataType, right: &DataType, utc: bool) -> bool {
    match (left, right) {
        _ if left == right || is_string(left) && is_string(right) => true,
        (DataType::Null, _) | (_, DataType::Null) => true,
        _ if left.is_integer() && right.is_integer() => true,
        // Spice compares a decimal and a float as decimals, and Spark as doubles.
        (DataType::Float64, other) | (other, DataType::Float64) => {
            other.is_integer() || other.is_floating()
        }
        (DataType::Date32, DataType::Timestamp(_, zone))
        | (DataType::Timestamp(_, zone), DataType::Date32) => utc || zone.is_none(),
        // A time skipped or repeated by a change of the clocks has no one instant.
        (DataType::Timestamp(_, a), DataType::Timestamp(_, b)) => utc || a == b,
        _ => match (decimal_digits(left), decimal_digits(right)) {
            (Some((p1, s1)), Some((p2, s2))) => (p1 - s1).max(p2 - s2) + s1.max(s2) <= 38,
            _ => false,
        },
    }
}

/// Whether a literal compared with a value of the type `to` is read as that type by both.
fn literal_converts(expr: &Expr, to: &DataType) -> bool {
    let Some(value) = literal(expr) else {
        return false;
    };
    match (value.data_type(), to) {
        // Every integer up to 2^24 is a `FLOAT`.
        (from, DataType::Float32) if from.is_integer() => {
            integer_literal(expr).is_some_and(|value| value.unsigned_abs() <= 1 << 24)
        }
        (from, DataType::Date32 | DataType::Timestamp(..)) if is_string(&from) => {
            text_reads_the_same(&value, to)
        }
        (DataType::Timestamp(_, None), DataType::Timestamp(_, Some(zone))) => {
            names_one_instant(&value, zone)
        }
        _ => false,
    }
}

/// Whether both engines read a text literal as the same date or timestamp.
fn text_reads_the_same(value: &ScalarValue, to: &DataType) -> bool {
    let Some(text) = value.try_as_str().flatten() else {
        return false;
    };
    match to {
        // Spark reads a date up to the `T`; Spice first converts what follows to UTC.
        DataType::Date32 => is_plain_date(text),
        // Without a zone in the type, Spark leaves out the one in the text.
        DataType::Timestamp(_, zone) => {
            let plain = is_plain_date(text) || is_plain_timestamp(text);
            zone.as_ref().map_or(plain, |zone| {
                if plain {
                    names_one_instant(value, zone)
                } else {
                    !text.contains(['t', 'z']) && chrono::DateTime::parse_from_rfc3339(text).is_ok()
                }
            })
                // Spice compares a text with a timestamp to the nanosecond.
                && value
                    .cast_to(&DataType::Timestamp(TimeUnit::Nanosecond, zone.clone()))
                    .is_ok_and(|value| !value.is_null() && holds_whole_microseconds(&value))
        }
        _ => false,
    }
}

/// Whether a time without a zone is neither skipped nor repeated by a change of the clocks
/// in `zone`. Of a repeated one, Spark takes the first and Spice the second.
fn names_one_instant(value: &ScalarValue, zone: &str) -> bool {
    let (Ok(zone), Ok(ScalarValue::TimestampNanosecond(Some(time), _))) = (
        zone.parse::<Tz>(),
        value.cast_to(&DataType::Timestamp(TimeUnit::Nanosecond, None)),
    ) else {
        return false;
    };
    let time = chrono::DateTime::from_timestamp_nanos(time).naive_utc();
    zone.offset_from_local_datetime(&time).single().is_some()
}

/// Whether Spice reads a value as text, and writes it as Spark does.
fn reads_as_text(expr: &Expr, scope: &DFSchema) -> bool {
    expr.get_type(scope)
        .is_ok_and(|t| t.is_null() || is_string(&t) || t.is_integer())
}

/// Whether Spark keeps every digit of a sum, difference or product after the point. For a
/// decimal result of more than 38 digits it drops them, down to six, and `DataFusion` does not.
/// See `DecimalPrecisionTypeCoercion` and `DecimalType.adjustPrecisionScale` in Spark.
fn keeps_decimal_scale(op: Operator, left: Option<(i16, i16)>, right: Option<(i16, i16)>) -> bool {
    let (Some((p1, s1)), Some((p2, s2))) = (left, right) else {
        return false;
    };
    let (whole, scale) = if op == Operator::Multiply {
        (p1 - s1 + p2 - s2 + 1, s1 + s2)
    } else {
        ((p1 - s1).max(p2 - s2) + 1, s1.max(s2))
    };
    whole + scale <= 38 || (38 - whole).max(scale.min(6)) >= scale
}

/// The precision and scale of the decimal that holds every value of a number type.
fn decimal_digits(data_type: &DataType) -> Option<(i16, i16)> {
    match data_type {
        DataType::Decimal128(precision, scale) if *scale >= 0 => {
            Some((i16::from(*precision), i16::from(*scale)))
        }
        DataType::Int8 | DataType::UInt8 => Some((3, 0)),
        DataType::Int16 | DataType::UInt16 => Some((5, 0)),
        DataType::Int32 | DataType::UInt32 => Some((10, 0)),
        DataType::Int64 | DataType::UInt64 => Some((20, 0)),
        _ => None,
    }
}

/// Whether every value of `from`, rounded, is one of `to`.
fn holds_every_value(to: &DataType, from: &DataType) -> bool {
    if to.is_integer() {
        let bits = |t: &DataType| t.primitive_width().unwrap_or(usize::MAX);
        return if from.is_signed_integer() == to.is_signed_integer() {
            bits(from) <= bits(to)
        } else {
            to.is_signed_integer() && bits(from) < bits(to)
        };
    }
    match (decimal_digits(from), decimal_digits(to)) {
        // Rounding can carry into one more digit, as from 9.95 to 10.0.
        (Some((p1, s1)), Some((p2, s2))) => {
            let signed_bigint = i16::from(*from == DataType::Int64);
            p1 - signed_bigint - s1 + i16::from(s2 < s1) <= p2 - s2
        }
        _ => false,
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
/// timestamps in seconds as numbers, has no timestamp finer or coarser than a microsecond, and
/// starts a day in the time zone of its session.
fn cast_reads_the_same(cast: &Cast, scope: &DFSchema, utc: bool) -> bool {
    let Ok(from) = cast.expr.get_type(scope) else {
        return false;
    };
    let to = cast.field.data_type();
    let fits = || {
        holds_every_value(to, &from)
            || literal(&cast.expr).is_some_and(|value| value.cast_to(to).is_ok())
    };
    match (&from, to) {
        (DataType::Null, _) => true,
        _ if from == *to => true,
        _ if is_string(&from) && is_string(to) => true,
        (
            _,
            DataType::Date32 | DataType::Timestamp(TimeUnit::Microsecond | TimeUnit::Nanosecond, _),
        ) if is_string(&from) => {
            literal(&cast.expr).is_some_and(|text| text_reads_the_same(&text, to))
        }
        (DataType::Boolean | DataType::Date32, _) if is_string(to) => true,
        (_, _) if from.is_integer() => {
            is_string(to)
                || to.is_floating()
                || (to.is_integer() || decimal_digits(to).is_some()) && fits()
        }
        (DataType::Decimal128(..), DataType::Decimal128(..)) => {
            decimal_digits(&from).is_some() && decimal_digits(to).is_some() && fits()
        }
        (DataType::Float32 | DataType::Decimal128(..), DataType::Float64)
        | (DataType::Timestamp(..), DataType::Date32) => true,
        // Between a type with a zone and one without, Spark keeps the time of day in the
        // zone of its session, and Spice the one in UTC.
        (
            DataType::Timestamp(TimeUnit::Microsecond, a),
            DataType::Timestamp(TimeUnit::Nanosecond, b),
        ) => a == b || utc && a.is_some() != b.is_some(),
        _ => false,
    }
}

fn is_plain_date(text: &str) -> bool {
    // As in TPC-DS, `1999-5-01`.
    text.len() <= 10
        && text.find('-') == Some(4)
        && chrono::NaiveDate::parse_from_str(text, "%Y-%m-%d").is_ok()
}

fn is_plain_timestamp(text: &str) -> bool {
    [
        "%Y-%m-%d %H:%M",
        "%Y-%m-%dT%H:%M",
        "%Y-%m-%d %H:%M:%S%.f",
        "%Y-%m-%dT%H:%M:%S%.f",
    ]
    .iter()
    .any(|format| chrono::NaiveDateTime::parse_from_str(text, format).is_ok())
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
    use datafusion::prelude::SessionContext;

    use super::super::expr_to_sql;
    use super::*;

    fn schema() -> DFSchema {
        DFSchema::try_from(Schema::new(vec![
            Field::new("k", DataType::Int32, true),
            Field::new("v", DataType::Int32, true),
            Field::new("s", DataType::Utf8, true),
            Field::new("d", DataType::Decimal128(10, 2), true),
            Field::new("w", DataType::Decimal128(38, 10), true),
            Field::new("f", DataType::Float64, true),
            Field::new("r", DataType::Float32, true),
            Field::new("b", DataType::Int64, true),
            Field::new("m", DataType::Decimal128(18, 10), true),
            Field::new("dt", DataType::Date32, true),
            Field::new(
                "tsn",
                DataType::Timestamp(TimeUnit::Microsecond, None),
                true,
            ),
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
        sent_in("UTC", sql)
    }

    fn sent_in(time_zone: &str, sql: &str) -> Option<String> {
        let schema = schema();
        let expr = SessionContext::new()
            .parse_sql_expr(sql, &schema)
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
        function_support(time_zone)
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
            "w + w",
            "w - w",
            "w * d",
            "dt = CAST('1970-01-01T00:30:00+01:00' AS DATE)",
            "CAST(dt AS TIMESTAMP(6))",
            "CAST(k AS SMALLINT)",
            "CAST(k AS DECIMAL(9,0))",
            "CAST(d AS DECIMAL(9,2))",
            "nullif(f, 0.0)",
            "nullif(k, 0)",
            "avg(d)",
            "avg(d) OVER (ORDER BY k)",
            "upper(initcap(s)) = 'X'",
            "dt = '1970-01-01T00:30:00+01:00'",
            "dt IN ('1970-01-01T00:30:00+01:00')",
            "dt BETWEEN '1970-01-01T00:30:00+01:00' AND '2024-01-07'",
            "dt = s",
            "s = 5",
            "k = s",
            "coalesce(s, k)",
            "concat(s, f)",
            "s || d",
            "CASE WHEN k = 1 THEN s ELSE k END",
            "CASE s WHEN 5 THEN 1 END",
            "r / CAST(10 AS REAL)",
            "r * k",
            "r > 16777217",
            "CAST(d AS DECIMAL(9,1))",
            "tsn = '2024-03-01T12:34:56+01:00'",
            "CAST('2024-03-01T12:34:56+01:00' AS TIMESTAMP) = tsn",
            "dt + INTERVAL '1 hour'",
            "dt - dt",
            "tsn < '2024-03-01 12:34:56.123456001'",
            "d = f",
            "d IN (f)",
            "CASE WHEN k = 1 THEN d ELSE f END",
            "m * CAST(2 AS BIGINT)",
            "m * 2",
            "k + 9223372036854775808",
            "k / 2 < 9223372036854775808",
            "k / 9223372036854775808",
            "k / CAST(2 AS INT)",
            "d / 7",
            "date_part('year', s)",
            "date_trunc('year', s)",
            "upper(k)",
            "coalesce(r, 0)",
            "greatest(d, f)",
            "CASE WHEN k = 1 THEN r ELSE 0 END",
            "b IN (m, f)",
            "b BETWEEN m AND f",
            "d % 2",
            "m / 2",
            "k << 1",
            "b >> 1",
            "k & 1",
            "k | 1",
            "s ~ 'a'",
            "s !~* 'a'",
            "count(DISTINCT v) OVER ()",
            "sum(k) FILTER (WHERE k > 1) OVER ()",
            "tsn + INTERVAL '1 microsecond'",
            "tsn + INTERVAL '1 month 1 day'",
            "tsn + INTERVAL '-1 hour'",
            "tsn + INTERVAL '36 hours'",
            "s ILIKE 'x'",
            "s NOT ILIKE 'x'",
            "s SIMILAR TO 'x'",
            "row_number() OVER ()",
            "lag(k) OVER (PARTITION BY v)",
            "sum(v) OVER (ORDER BY v GROUPS BETWEEN 1 PRECEDING AND CURRENT ROW)",
            r"s LIKE '\a%'",
            r"s LIKE 'a\'",
            "s LIKE s",
            "f < 1e309",
            "greatest(k)",
            "row_number() OVER (ORDER BY k) + k",
            "count(*) OVER (ORDER BY ts RANGE BETWEEN INTERVAL '12 hours' PRECEDING AND CURRENT ROW)",
            "lag(ts, 1, '2024-11-03 01:30:00') OVER (ORDER BY k)",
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
            ("d * (1 - d) = 0", "((`d` * (1L - `d`)) = 0)"),
            ("k * 1000000000 > 0", "((`k` * 1000000000L) > 0)"),
            ("k + -3", "(`k` + -3L)"),
            ("k + 9223372036854775807", "(`k` + 9223372036854775807L)"),
            ("f * 2.5", "(`f` * 2.5E0)"),
            ("d * 2 > 100", "((`d` * 2L) > 100)"),
            ("CAST(b AS DECIMAL(19,0))", "CAST(`b` AS DECIMAL(19,0))"),
            ("CAST(d AS DECIMAL(10,1))", "CAST(`d` AS DECIMAL(10,1))"),
            ("r > 3", "(`r` > 3)"),
            ("d / 2", "(`d` / 2)"),
            ("k * (k % 3)", "(`k` * (`k` % 3L))"),
            ("dt + INTERVAL '1 day'", "(`dt` + INTERVAL '1' DAY)"),
            ("dt - INTERVAL '90 days'", "(`dt` - INTERVAL '90' DAY)"),
            ("dt >= '1999-5-01'", "(`dt` >= '1999-5-01')"),
            ("d IN (1, 2)", "`d` IN (1, 2)"),
            (
                "k * CASE WHEN k = 1 THEN 2 ELSE 1 END",
                "(`k` * CASE WHEN (`k` = 1) THEN 2L ELSE 1L END)",
            ),
            ("k - coalesce(v, 0)", "(`k` - coalesce(`v`, 0L))"),
            ("dt >= '2024-01-07'", "(`dt` >= '2024-01-07')"),
            (
                "dt + INTERVAL '1 month' > dt",
                "((`dt` + INTERVAL '1' MONTH) > `dt`)",
            ),
            (
                "tsn = TIMESTAMP '2024-03-01 12:34:56'",
                "(`tsn` = CAST('2024-03-01 12:34:56' AS TIMESTAMP_NTZ))",
            ),
            ("ts >= dt", "(`ts` >= `dt`)"),
            ("d + d", "(`d` + `d`)"),
            ("CAST(k AS BIGINT)", "CAST(`k` AS BIGINT)"),
            ("CAST(5 AS SMALLINT)", "CAST(5 AS SMALLINT)"),
            ("CAST(d AS DECIMAL(12,4))", "CAST(`d` AS DECIMAL(12,4))"),
            ("nullif(k, v)", "nullif(`k`, `v`)"),
            ("avg(k)", "avg(`k`)"),
            ("sum(d)", "sum(`d`)"),
            ("count(DISTINCT k)", "count(DISTINCT `k`)"),
            (
                "tsn + INTERVAL '1 millisecond'",
                "(`tsn` + INTERVAL '0 0:0:0.001' DAY TO SECOND)",
            ),
            ("s IS DISTINCT FROM 'a'", "(`s` IS DISTINCT FROM 'a')"),
            ("s LIKE 'x%'", "`s` LIKE 'x%'"),
            (
                "sum(k) OVER (ORDER BY k ROWS BETWEEN 1 PRECEDING AND CURRENT ROW)",
                "sum(`k`) OVER (ORDER BY `k` ASC NULLS LAST ROWS BETWEEN 1 PRECEDING AND CURRENT ROW)",
            ),
            (r"s LIKE 'x\%\_\\'", r"`s` LIKE 'x\\%\\_\\\\'"),
        ] {
            let sql_sent = sent(sql).unwrap_or_else(|| panic!("{sql} stayed in Spice"));
            assert_eq!(sql_sent, expected, "{sql}");
        }
    }

    /// What Spice makes of `d > 1.5` before it federates the plan.
    #[test]
    fn a_decimal_compared_with_a_decimal_constant_is_sent() {
        let schema = schema();
        let constant = Expr::Literal(ScalarValue::Decimal128(Some(15), 2, 1), None);
        let expr = datafusion::prelude::col("d").gt(constant);
        assert!(function_support("UTC").supports(&expr, Some(&schema)));
        let sql = expr_to_sql(&expr, schema.inner()).expect("SQL for Spark");
        assert_eq!(sql, "(`d` > 1.5)");
    }

    /// A parameter of a prepared statement is a literal of the type it was declared with.
    #[test]
    fn a_literal_spark_would_read_as_a_wider_type_is_not_sent() {
        let schema = schema();
        let k = || datafusion::prelude::col("k");
        let r = || datafusion::prelude::col("r");
        let sent = |expr: &Expr| function_support("UTC").supports(expr, Some(&schema));
        assert!(!sent(&(k() + datafusion::prelude::lit(1_i32))));
        assert!(!sent(
            &(k() * datafusion::prelude::coalesce(vec![k(), datafusion::prelude::lit(1_i32)]))
        ));
        let whole = Expr::Literal(ScalarValue::Decimal128(Some(1), 1, 0), None);
        assert!(!sent(&(k() + whole)));
        assert!(sent(&(k() + datafusion::prelude::lit(1_i64))));
        assert!(sent(&k().eq(datafusion::prelude::lit(1_i32))));
        let decimal = |value| Expr::Literal(ScalarValue::Decimal128(Some(value), 20, 1), None);
        assert!(!sent(&k().lt(decimal(92_233_720_368_547_758_080))));
        assert!(!sent(&decimal(-92_233_720_368_547_758_090).lt(k())));
        assert!(!sent(&k().lt(decimal(92_233_720_368_547_758_071))));
        assert!(!sent(&k().gt(decimal(-92_233_720_368_547_758_081))));
        assert!(sent(&k().lt(decimal(92_233_720_368_547_758_070))));
        assert!(sent(&k().gt(decimal(-92_233_720_368_547_758_080))));
        assert!(sent(&k().lt(decimal(15))));
        assert!(!sent(&(r() + datafusion::prelude::lit(1.5_f32))));
        assert!(!sent(&r().gt(datafusion::prelude::lit(0.15_f32))));
        assert!(sent(&r().gt(datafusion::prelude::lit(0.15_f64))));
    }

    /// Shapes of TPC-H and TPC-DS, which run in Spark as a whole only if each is sent.
    #[test]
    fn the_predicates_of_the_tpc_queries_are_sent() {
        let kept: Vec<_> = [
            "dt <= DATE '1998-12-01' - INTERVAL '90 days'",
            "dt >= DATE '1994-01-01' AND dt < DATE '1994-01-01' + INTERVAL '1 year'",
            "dt BETWEEN CAST('1998-02-21' AS DATE) AND CAST('1998-02-21' AS DATE) + INTERVAL '30 days'",
            "sum((d - d + d) / 2)",
            "sum(d * (1 - d) * (1 + d))",
            "sum(CASE WHEN s = 'BRAZIL' THEN d * (1 - d) ELSE 0 END)",
            "CASE WHEN s LIKE 'PROMO%' THEN d ELSE 0 END",
            "substr(s, 1, 2) IN ('13', '31')",
            "k IN (1, 2, 3)",
            "k BETWEEN 1200 AND 1200 + 11",
            "k = v - 53",
            "v * 1.2 > f",
            "k - coalesce(v, 0)",
            "dt BETWEEN '1999-5-01' AND CAST('1999-5-01' AS DATE) + INTERVAL '60 days'",
            "coalesce(d, 0) + coalesce(d, 0)",
            "s || ', ' || s",
            "CAST(d AS DECIMAL(15,4)) > 0",
        ]
        .into_iter()
        .filter(|sql| sent(sql).is_none())
        .collect();
        assert_eq!(kept, Vec::<&str>::new());
    }

    /// Spark starts a day, and reads a timestamp without a zone, in the zone of its session.
    #[test]
    fn what_depends_on_the_session_time_zone_is_sent_only_in_utc() {
        for sql in [
            "ts >= dt",
            "ts = tsn",
            "date_trunc('month', dt)",
            "date_trunc('hour', tsn)",
            "CAST(ts AS TIMESTAMP(9))",
        ] {
            assert!(sent_in("Etc/UTC", sql).is_some(), "{sql} stayed in Spice");
            assert_eq!(sent_in("America/Los_Angeles", sql), None, "{sql}");
        }
        // The time a day later may not come in the zone of the column.
        let later = |zone: &str, interval: &str| {
            let schema = DFSchema::try_from(Schema::new(vec![Field::new(
                "t",
                DataType::Timestamp(TimeUnit::Microsecond, Some(zone.into())),
                true,
            )]))
            .expect("a valid schema");
            let sum = SessionContext::new()
                .parse_sql_expr(&format!("t + INTERVAL '{interval}'"), &schema)
                .expect("a valid sum");
            function_support(zone).supports(&sum, Some(&schema))
        };
        assert!(later("UTC", "1 day") && later("America/Los_Angeles", "2 hours"));
        assert!(!later("America/Los_Angeles", "1 day"));
        assert!(!later("America/Los_Angeles", "1 month"));
        // 01:30 comes twice on that day, and 02:30 does not come on the other.
        let schema = DFSchema::try_from(Schema::new(vec![Field::new(
            "t",
            DataType::Timestamp(TimeUnit::Microsecond, Some("America/Los_Angeles".into())),
            true,
        )]))
        .expect("a valid schema");
        for (time, one_instant) in [
            ("2024-11-03 01:30:00", false),
            ("2024-11-03 01:30", false),
            ("2024-11-03 01:30:00 America/Los_Angeles", false),
            ("2024-03-10 02:30:00", false),
            ("2024-11-03 03:30:00", true),
            ("2024-11-03T01:30:00-08:00", true),
            ("2024-11-03t01:30:00-08:00", false),
        ] {
            let text = Expr::Literal(ScalarValue::from(time), None);
            let compared = datafusion::prelude::col("t").eq(text);
            assert_eq!(
                function_support("America/Los_Angeles").supports(&compared, Some(&schema)),
                one_instant,
                "{time}"
            );
        }
        for sql in [
            "date_trunc('month', ts)",
            "ts >= TIMESTAMP '2024-03-01 00:00:00'",
            "tsn >= dt",
        ] {
            assert!(
                sent_in("America/Los_Angeles", sql).is_some(),
                "{sql} stayed in Spice"
            );
        }
    }
}
