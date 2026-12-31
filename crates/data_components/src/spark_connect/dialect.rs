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

//! The SQL dialect of the statements and filters sent to Spark.

use std::sync::Arc;

use arrow::array::timezone::Tz;
use arrow::datatypes::TimeUnit;
use chrono::DateTime;
use datafusion::common::Result;
use datafusion::logical_expr::{Expr, Operator, SortExpr};
use datafusion::sql::sqlparser::ast::{self, BinaryOperator, WindowFrameBound};
use datafusion::sql::unparser::Unparser;
use datafusion::sql::unparser::dialect::{
    CharacterLengthStyle, CustomDialect, CustomDialectBuilder, DateFieldExtractStyle, Dialect,
    DistinctFromStyle, FloatLiteralStyle, IntervalStyle, ScalarFnToSqlHandler,
};

use super::pushdown::UNFRAMED_WINDOW_FUNCTIONS;
use util::sql_string_literal::{BackslashEscapedStrings, QuoteEscape};

/// The dialect of every statement and filter sent to a Spark Connect server.
pub(crate) fn spark_sql_dialect() -> BackslashEscapedStrings<SparkDialect> {
    BackslashEscapedStrings::new(
        SparkDialect {
            inner: CustomDialectBuilder::new()
                .with_interval_style(IntervalStyle::SQLStandard)
                .with_identifier_quote_style('`')
                .with_utf8_cast_dtype(ast::DataType::String(None))
                .with_large_utf8_cast_dtype(ast::DataType::String(None))
                .build(),
        },
        QuoteEscape::Unicode,
    )
}

/// [`CustomDialect`] with Spark's integer division, literals and timestamp types.
pub(crate) struct SparkDialect {
    inner: CustomDialect,
}

/// An integer literal is a `BIGINT` in Spice. Spark reads `2` as an `INT`, and then
/// computes `k * 2`, or `k * CASE WHEN b THEN 2 END`, in 32 bits.
fn arithmetic(left: ast::Expr, op: BinaryOperator, right: ast::Expr) -> ast::Expr {
    ast::Expr::Nested(Box::new(ast::Expr::BinaryOp {
        left: Box::new(bigint_literal(left)),
        op,
        right: Box::new(whole_days(bigint_literal(right))),
    }))
}

/// Spark makes a timestamp of a date to which it adds an `INTERVAL ... DAY TO SECOND`,
/// also when that has no time, and leaves it a date with an `INTERVAL ... DAY`.
fn whole_days(expr: ast::Expr) -> ast::Expr {
    if let ast::Expr::Interval(interval) = &expr
        && interval.leading_field == Some(ast::DateTimeField::Day)
        && interval.last_field == Some(ast::DateTimeField::Second)
        && let ast::Expr::Value(value) = interval.value.as_ref()
        && let ast::Value::SingleQuotedString(text) = &value.value
        && let Some(days) = text.strip_suffix(" 0:0:0.000")
    {
        return ast::Expr::Interval(ast::Interval {
            value: Box::new(ast::Expr::value(ast::Value::SingleQuotedString(
                days.to_string(),
            ))),
            last_field: None,
            ..interval.clone()
        });
    }
    expr
}

fn bigint_literal(expr: ast::Expr) -> ast::Expr {
    match expr {
        ast::Expr::Value(ast::ValueWithSpan {
            value: ast::Value::Number(digits, false),
            span,
        }) if digits
            .trim_start_matches('-')
            .bytes()
            .all(|b| b.is_ascii_digit()) =>
        {
            ast::Expr::Value(ast::ValueWithSpan {
                value: ast::Value::Number(digits, true),
                span,
            })
        }
        ast::Expr::UnaryOp {
            op: ast::UnaryOperator::Minus,
            expr,
        } => ast::Expr::UnaryOp {
            op: ast::UnaryOperator::Minus,
            expr: Box::new(bigint_literal(*expr)),
        },
        ast::Expr::Nested(expr) => ast::Expr::Nested(Box::new(bigint_literal(*expr))),
        ast::Expr::Case {
            case_token,
            end_token,
            operand,
            conditions,
            else_result,
        } => ast::Expr::Case {
            case_token,
            end_token,
            operand,
            conditions: conditions
                .into_iter()
                .map(|when| ast::CaseWhen {
                    condition: when.condition,
                    result: bigint_literal(when.result),
                })
                .collect(),
            else_result: else_result.map(|value| Box::new(bigint_literal(*value))),
        },
        ast::Expr::Function(mut call) if answers_with_an_argument(&call.name) => {
            if let ast::FunctionArguments::List(list) = &mut call.args {
                list.args = std::mem::take(&mut list.args)
                    .into_iter()
                    .map(|arg| match arg {
                        ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Expr(value)) => {
                            ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Expr(bigint_literal(
                                value,
                            )))
                        }
                        other => other,
                    })
                    .collect();
            }
            ast::Expr::Function(call)
        }
        other => other,
    }
}

fn answers_with_an_argument(function: &ast::ObjectName) -> bool {
    let name = function.to_string();
    ["abs", "coalesce", "greatest", "least", "nullif"].contains(&name.as_str())
}

/// Every `Dialect` method is forwarded explicitly, and the lint keeps it that way.
///
/// An unlisted method falls back to the *trait default* rather than
/// [`CustomDialect`]'s rendering, with no error anywhere. Denying
/// `missing_trait_methods` turns that into a compile failure instead.
#[deny(clippy::missing_trait_methods)]
impl Dialect for SparkDialect {
    fn with_custom_scalar_overrides(self, handlers: Vec<(&str, ScalarFnToSqlHandler)>) -> Self {
        Self {
            inner: self.inner.with_custom_scalar_overrides(handlers),
        }
    }

    fn scalar_function_to_sql_overrides(
        &self,
        unparser: &Unparser,
        func_name: &str,
        args: &[Expr],
    ) -> Result<Option<ast::Expr>> {
        self.inner
            .scalar_function_to_sql_overrides(unparser, func_name, args)
    }

    fn aggregate_function_to_sql_overrides(
        &self,
        unparser: &Unparser,
        func_name: &str,
        args: &[Expr],
        distinct: bool,
        filter: Option<&Expr>,
        order_by: &[SortExpr],
    ) -> Result<Option<ast::Expr>> {
        self.inner.aggregate_function_to_sql_overrides(
            unparser, func_name, args, distinct, filter, order_by,
        )
    }

    fn identifier_quote_style(&self, identifier: &str) -> Option<char> {
        self.inner.identifier_quote_style(identifier)
    }

    fn quoted_identifier_escapes(&self) -> &'static [(char, &'static str)] {
        self.inner.quoted_identifier_escapes()
    }

    fn use_array_keyword_for_array_literals(&self) -> bool {
        self.inner.use_array_keyword_for_array_literals()
    }

    fn supports_nulls_first_in_sort(&self) -> bool {
        self.inner.supports_nulls_first_in_sort()
    }

    fn use_timestamp_for_date64(&self) -> bool {
        self.inner.use_timestamp_for_date64()
    }

    fn interval_style(&self) -> IntervalStyle {
        self.inner.interval_style()
    }

    fn float64_ast_dtype(&self) -> ast::DataType {
        self.inner.float64_ast_dtype()
    }

    /// Spark reads `30000.0` as a `DECIMAL` and `3E4` as a `DOUBLE`, the type of
    /// the plan's literal.
    fn float_literal_style(&self) -> FloatLiteralStyle {
        FloatLiteralStyle::Scientific
    }

    fn utf8_cast_dtype(&self) -> ast::DataType {
        self.inner.utf8_cast_dtype()
    }

    fn large_utf8_cast_dtype(&self) -> ast::DataType {
        self.inner.large_utf8_cast_dtype()
    }

    fn date_field_extract_style(&self) -> DateFieldExtractStyle {
        self.inner.date_field_extract_style()
    }

    fn distinct_from_style(&self) -> DistinctFromStyle {
        self.inner.distinct_from_style()
    }

    fn character_length_style(&self) -> CharacterLengthStyle {
        self.inner.character_length_style()
    }

    fn int64_cast_dtype(&self) -> ast::DataType {
        self.inner.int64_cast_dtype()
    }

    fn int8_cast_dtype(&self) -> ast::DataType {
        self.inner.int8_cast_dtype()
    }

    fn int32_cast_dtype(&self) -> ast::DataType {
        self.inner.int32_cast_dtype()
    }

    /// Spark's `TIMESTAMP` is an instant, shown in the time zone of its session. A
    /// timestamp without a zone is a `TIMESTAMP_NTZ`, which every server that speaks
    /// Spark Connect has.
    fn timestamp_cast_dtype(&self, time_unit: &TimeUnit, tz: &Option<Arc<str>>) -> ast::DataType {
        if tz.is_none() {
            return ast::DataType::Custom(
                ast::ObjectName::from(vec![ast::Ident::new("TIMESTAMP_NTZ")]),
                vec![],
            );
        }
        self.inner.timestamp_cast_dtype(time_unit, tz)
    }

    fn timestamp_literal_cast_dtype(
        &self,
        time_unit: &TimeUnit,
        tz: &Option<Arc<str>>,
    ) -> ast::DataType {
        if tz.is_none() {
            return self.timestamp_cast_dtype(time_unit, tz);
        }
        self.inner.timestamp_literal_cast_dtype(time_unit, tz)
    }

    fn decimal_type_to_sql(&self, precision: u64, scale: i64) -> Option<ast::DataType> {
        self.inner.decimal_type_to_sql(precision, scale)
    }

    fn date_difference_to_sql(&self, lhs: ast::Expr, rhs: ast::Expr) -> Option<ast::Expr> {
        self.inner.date_difference_to_sql(lhs, rhs)
    }

    fn date_to_integer_to_sql(&self, date: ast::Expr) -> Option<ast::Expr> {
        self.inner.date_to_integer_to_sql(date)
    }

    fn string_to_timestamp_to_sql(
        &self,
        value: ast::Expr,
        tz: Option<&Arc<str>>,
    ) -> Option<ast::Expr> {
        self.inner.string_to_timestamp_to_sql(value, tz)
    }

    fn string_to_date_to_sql(&self, value: ast::Expr) -> Option<ast::Expr> {
        self.inner.string_to_date_to_sql(value)
    }

    fn supports_recursive_cte(&self) -> bool {
        self.inner.supports_recursive_cte()
    }

    fn supports_distinct_recursive_cte(&self) -> bool {
        self.inner.supports_distinct_recursive_cte()
    }

    /// Spark's `/` never divides as integers, so `7 / 2` answers `3.5`. `div`
    /// truncates toward zero like `DataFusion`'s integer `/`.
    fn integer_division_to_sql(&self, lhs: ast::Expr, rhs: ast::Expr) -> Option<ast::Expr> {
        Some(ast::Expr::Nested(Box::new(ast::Expr::BinaryOp {
            left: Box::new(lhs),
            op: BinaryOperator::MyIntegerDivide,
            right: Box::new(rhs),
        })))
    }

    fn string_concat_to_sql(&self, lhs: ast::Expr, rhs: ast::Expr) -> Option<ast::Expr> {
        self.inner.string_concat_to_sql(lhs, rhs)
    }

    fn binary_operator_to_sql(
        &self,
        op: Operator,
    ) -> Option<fn(ast::Expr, ast::Expr) -> ast::Expr> {
        match op {
            Operator::Plus => Some(|l, r| arithmetic(l, BinaryOperator::Plus, r)),
            Operator::Minus => Some(|l, r| arithmetic(l, BinaryOperator::Minus, r)),
            Operator::Multiply => Some(|l, r| arithmetic(l, BinaryOperator::Multiply, r)),
            Operator::Modulo => Some(|l, r| arithmetic(l, BinaryOperator::Modulo, r)),
            _ => self.inner.binary_operator_to_sql(op),
        }
    }

    fn is_datafusion(&self) -> bool {
        self.inner.is_datafusion()
    }

    fn array_function_is_equivalent(&self, func_name: &str, args: &[Expr]) -> bool {
        self.inner.array_function_is_equivalent(func_name, args)
    }

    fn supports_any_over_nested_arrays(&self) -> bool {
        self.inner.supports_any_over_nested_arrays()
    }

    fn requires_explicit_comparison_coercion(&self) -> bool {
        self.inner.requires_explicit_comparison_coercion()
    }

    fn timestamp_literal_max_subsecond_digits(&self) -> Option<usize> {
        self.inner.timestamp_literal_max_subsecond_digits()
    }

    fn timestamp_at_time_zone_to_sql(&self, input: ast::Expr, tz: &str) -> Option<ast::Expr> {
        self.inner.timestamp_at_time_zone_to_sql(input, tz)
    }

    fn timestamp_at_time_zone_to_sql_with_input_type(
        &self,
        input: ast::Expr,
        input_type: Option<&datafusion::arrow::datatypes::DataType>,
        tz: &str,
    ) -> Option<ast::Expr> {
        self.inner
            .timestamp_at_time_zone_to_sql_with_input_type(input, input_type, tz)
    }

    fn date32_cast_dtype(&self) -> ast::DataType {
        self.inner.date32_cast_dtype()
    }

    fn supports_column_alias_in_table_alias(&self) -> bool {
        self.inner.supports_column_alias_in_table_alias()
    }

    fn derived_table_evaluates_volatile_outputs_once(&self) -> bool {
        self.inner.derived_table_evaluates_volatile_outputs_once()
    }

    fn identifier_max_length(&self) -> Option<usize> {
        self.inner.identifier_max_length()
    }

    fn requires_derived_table_alias(&self) -> bool {
        self.inner.requires_derived_table_alias()
    }

    fn division_operator(&self) -> BinaryOperator {
        self.inner.division_operator()
    }

    fn higher_order_function_to_sql_overrides(
        &self,
        unparser: &Unparser,
        func_name: &str,
        args: &[Expr],
    ) -> Result<Option<ast::Expr>> {
        self.inner
            .higher_order_function_to_sql_overrides(unparser, func_name, args)
    }

    /// Spark refuses the frame the plan gives a function that takes none.
    fn window_func_support_window_frame(
        &self,
        func_name: &str,
        start_bound: &WindowFrameBound,
        end_bound: &WindowFrameBound,
    ) -> bool {
        !UNFRAMED_WINDOW_FUNCTIONS.contains(&func_name)
            && self
                .inner
                .window_func_support_window_frame(func_name, start_bound, end_bound)
    }

    fn union_distinct_set_quantifier(&self) -> ast::SetQuantifier {
        self.inner.union_distinct_set_quantifier()
    }

    fn full_qualified_col(&self) -> bool {
        self.inner.full_qualified_col()
    }

    fn unnest_as_table_factor(&self) -> bool {
        self.inner.unnest_as_table_factor()
    }

    fn unnest_as_lateral_flatten(&self) -> bool {
        self.inner.unnest_as_lateral_flatten()
    }

    fn col_alias_overrides(&self, alias: &str) -> Result<Option<String>> {
        self.inner.col_alias_overrides(alias)
    }

    fn supports_qualify(&self) -> bool {
        self.inner.supports_qualify()
    }

    fn timestamp_with_tz_to_string(&self, dt: DateTime<Tz>, unit: TimeUnit) -> String {
        self.inner.timestamp_with_tz_to_string(dt, unit)
    }

    fn supports_empty_select_list(&self) -> bool {
        self.inner.supports_empty_select_list()
    }

    fn string_literal_to_sql(&self, s: &str) -> Option<ast::Expr> {
        self.inner.string_literal_to_sql(s)
    }

    fn group_by_matches_select_subexpressions(&self) -> bool {
        self.inner.group_by_matches_select_subexpressions()
    }

    fn range_window_default_nulls_first(&self, asc: bool) -> Option<bool> {
        self.inner.range_window_default_nulls_first(asc)
    }
}
