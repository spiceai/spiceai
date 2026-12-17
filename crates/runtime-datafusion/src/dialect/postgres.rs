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

use std::sync::Arc;

use chrono::{DateTime, FixedOffset, Utc};
use datafusion::arrow::array::timezone::Tz;
use datafusion::arrow::compute::kernels::cast_utils::string_to_datetime;
use datafusion::arrow::datatypes::{DataType, TimeUnit};
use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion::common::{DFSchema, Result};
use datafusion::logical_expr::{Cast, Expr, Operator, SortExpr, TryCast};
use datafusion::sql::sqlparser::ast::{self, BinaryOperator, WindowFrameBound};
use datafusion::sql::unparser::Unparser;
use datafusion::sql::unparser::dialect::{
    CharacterLengthStyle, DateFieldExtractStyle, Dialect, DistinctFromStyle, FloatLiteralStyle,
    IntervalStyle, PostgreSqlDialect, ScalarFnToSqlHandler,
};
use util::timezone;

use super::operand_type;

/// [`PostgreSqlDialect`], with a tz-aware timestamp literal cast to
/// `TIMESTAMP WITH TIME ZONE` instead of `TIMESTAMP`, and a timezone-aware column
/// cast to UTC kept as an instant instead of turned into a wall-clock time.
///
/// Every other [`Dialect`] method is forwarded explicitly to the inner dialect:
/// inheriting a trait default here would silently unparse `PostgreSQL` SQL as if it
/// were the generic dialect.
pub struct SpicePostgreSqlDialect {
    inner: PostgreSqlDialect,
}

impl Default for SpicePostgreSqlDialect {
    fn default() -> Self {
        Self::new()
    }
}

impl SpicePostgreSqlDialect {
    #[must_use]
    pub fn new() -> Self {
        Self {
            inner: PostgreSqlDialect {},
        }
    }
}

/// Every `Dialect` method is forwarded explicitly, and the lint keeps it that way.
///
/// An unlisted method falls back to the *trait default*, which is the generic
/// rendering rather than `PostgreSQL`'s — so a method added upstream would silently
/// revert `PostgreSQL` to generic SQL, with no error anywhere. Denying
/// `missing_trait_methods` turns that into a compile failure instead.
#[deny(clippy::missing_trait_methods)]
impl Dialect for SpicePostgreSqlDialect {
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

    fn float_literal_style(&self) -> FloatLiteralStyle {
        self.inner.float_literal_style()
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

    fn timestamp_cast_dtype(&self, time_unit: &TimeUnit, tz: &Option<Arc<str>>) -> ast::DataType {
        self.inner.timestamp_cast_dtype(time_unit, tz)
    }

    /// A tz-aware literal is written with its offset (`'2026-12-10T17:00:00+00:00'`), so it
    /// has to be cast to `TIMESTAMP WITH TIME ZONE`. The inherited rendering casts it to
    /// `TIMESTAMP`: PostgreSQL then drops the offset, and a comparison with a `timestamptz`
    /// column reads the bound in the session `TimeZone`, so on a server in `Asia/Seoul` the
    /// bound moves nine hours and the scan returns the wrong rows. A tz-naive literal keeps
    /// `TIMESTAMP`, so a `timestamp without time zone` column compares as before.
    ///
    /// A literal in a zone other than UTC keeps `TIMESTAMP` too, which drops the offset and
    /// leaves the wall-clock time in that zone. `PostgreSQL` gives a `timestamptz` column
    /// cast to the zone the same form (`ts AT TIME ZONE 'Asia/Seoul'`), and
    /// [`reads_other_zones_as_datafusion`] lets it be compared with nothing else.
    fn timestamp_literal_cast_dtype(
        &self,
        time_unit: &TimeUnit,
        tz: &Option<Arc<str>>,
    ) -> ast::DataType {
        match tz {
            Some(zone) if !timezone::is_utc(zone) => {
                self.inner.timestamp_literal_cast_dtype(time_unit, tz)
            }
            _ => self.inner.timestamp_cast_dtype(time_unit, tz),
        }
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

    /// `TIMESTAMPTZ '2026-12-10T17:00:00Z'` is planned as a cast of the text to
    /// `Timestamp(_, None)` while `datafusion.execution.time_zone` is unset, and a
    /// federated plan is unparsed before that cast is folded. The inherited rendering is
    /// `CAST('...Z' AS TIMESTAMP)`: PostgreSQL drops the offset, and a comparison with a
    /// `timestamptz` column then reads the bound in the session `TimeZone`. Arrow reads
    /// the same text as the instant it names, so text that carries an offset or a zone name
    /// is written as that instant in UTC and cast to `TIMESTAMP WITH TIME ZONE`, which
    /// PostgreSQL reads the same way whatever the session `TimeZone` is. Text that names no
    /// zone keeps `TIMESTAMP`. Text Arrow cannot read is left for PostgreSQL to read as a
    /// `TIMESTAMP WITH TIME ZONE`, so an offset in it is not dropped.
    fn string_to_timestamp_to_sql(
        &self,
        value: ast::Expr,
        tz: Option<&Arc<str>>,
    ) -> Option<ast::Expr> {
        if tz.is_none()
            && let Some(text) = string_literal(&value)
            && !is_zone_less(text)
        {
            let text = instant_named_by(text).map_or(value, |instant| {
                ast::Expr::value(ast::Value::SingleQuotedString(instant.to_rfc3339()))
            });
            return Some(ast::Expr::Cast {
                kind: ast::CastKind::Cast,
                expr: Box::new(text),
                data_type: ast::DataType::Timestamp(None, ast::TimezoneInfo::WithTimeZone),
                array: false,
                format: None,
            });
        }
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

    fn integer_division_to_sql(&self, lhs: ast::Expr, rhs: ast::Expr) -> Option<ast::Expr> {
        self.inner.integer_division_to_sql(lhs, rhs)
    }

    fn string_concat_to_sql(&self, lhs: ast::Expr, rhs: ast::Expr) -> Option<ast::Expr> {
        self.inner.string_concat_to_sql(lhs, rhs)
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

    /// `CAST(col AS Timestamp(_, Some("UTC")))` keeps a timezone-aware column's instant.
    /// The inherited rendering, `col AT TIME ZONE 'UTC'`, turns a `timestamptz` into the
    /// zone-less UTC wall-clock `timestamp` instead. Compared with a `timestamptz` bound,
    /// as the refresh-window filter does, `PostgreSQL` reads that wall-clock time back in
    /// the session `TimeZone`, so on a server in `Asia/Seoul` the window moves nine hours.
    /// A bare column whose type resolves to timezone-aware is therefore written
    /// `CAST(col AS TIMESTAMP WITH TIME ZONE)`, which keeps its instant whatever the
    /// session `TimeZone` is.
    ///
    /// `PostgreSQL` reads that instant in the session `TimeZone` where it needs a
    /// wall-clock time: in a comparison with a zone-less bound, and in `date_trunc` or
    /// `extract`. Those follow UTC because the connection pool sets every session's
    /// `TimeZone` to UTC.
    ///
    /// Everything else keeps `AT TIME ZONE`. A zone-less column has to be read in the
    /// zone, which is what `AT TIME ZONE` does to a `timestamp`. A nested cast or a zoned
    /// literal resolves to a timezone-aware type whatever SQL was written for it. A zone
    /// other than UTC changes what `date_trunc` and `extract` see, and `AT TIME ZONE`
    /// keeps that.
    ///
    /// Text that names an instant is planned as zone-less but written as a `timestamptz`
    /// ([`Self::string_to_timestamp_to_sql`]), which `AT TIME ZONE` would convert the other
    /// way. It is turned back into the zone-less UTC time the plan holds first.
    fn timestamp_at_time_zone_to_sql_with_input_type(
        &self,
        input: ast::Expr,
        input_type: Option<&DataType>,
        tz: &str,
    ) -> Option<ast::Expr> {
        let column = matches!(
            input,
            ast::Expr::Identifier(_) | ast::Expr::CompoundIdentifier(_)
        );
        if column
            && timezone::is_utc(tz)
            && matches!(input_type, Some(DataType::Timestamp(_, Some(_))))
        {
            return Some(ast::Expr::Cast {
                kind: ast::CastKind::Cast,
                expr: Box::new(input),
                data_type: ast::DataType::Timestamp(None, ast::TimezoneInfo::WithTimeZone),
                array: false,
                format: None,
            });
        }
        let input = if matches!(input_type, Some(DataType::Timestamp(_, None)))
            && matches!(
                &input,
                ast::Expr::Cast {
                    data_type: ast::DataType::Timestamp(_, ast::TimezoneInfo::WithTimeZone),
                    ..
                }
            ) {
            self.inner.timestamp_at_time_zone_to_sql(input, "UTC")?
        } else {
            input
        };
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

    fn window_func_support_window_frame(
        &self,
        func_name: &str,
        start_bound: &WindowFrameBound,
        end_bound: &WindowFrameBound,
    ) -> bool {
        self.inner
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

/// The text of a single-quoted string literal.
fn string_literal(expr: &ast::Expr) -> Option<&str> {
    match expr {
        ast::Expr::Value(value) => match &value.value {
            ast::Value::SingleQuotedString(text) => Some(text.as_str()),
            _ => None,
        },
        _ => None,
    }
}

/// The instant timestamp text names by itself, with an offset (`Z`, `+09:00`) or a zone
/// name (`America/New_York`). `None` when the text leaves the zone out, or when Arrow
/// cannot read it: text without a zone names a different instant in each zone it is read
/// in.
fn instant_named_by(text: &str) -> Option<DateTime<Utc>> {
    let in_utc = string_to_datetime(&Utc, text).ok()?;
    let an_hour_east = string_to_datetime(&FixedOffset::east_opt(3600)?, text).ok()?;
    (in_utc == an_hour_east).then_some(in_utc)
}

/// Whether Arrow reads `text` as a timestamp that names no zone.
fn is_zone_less(text: &str) -> bool {
    string_to_datetime(&Utc, text).is_ok() && instant_named_by(text).is_none()
}

/// What `PostgreSQL` holds for an expression `DataFusion` reads as a timestamp.
#[derive(Debug, Clone, PartialEq, Eq)]
enum TimestampForm {
    /// The zone-less value the plan holds.
    ZoneLess,
    /// A `timestamptz`.
    Instant,
    /// A zone-less `timestamp` with the wall-clock time in this zone, where `DataFusion`
    /// holds an instant.
    WallClock(Arc<str>),
}

/// The form `expr` takes in the SQL [`SpicePostgreSqlDialect`] writes, or `None` when it
/// is not a timestamp or its form cannot be told from the expression. A column in a zone
/// other than UTC is the second kind: the query below it decides which form it has.
fn timestamp_form(expr: &Expr, scope: &DFSchema) -> Option<TimestampForm> {
    match expr {
        Expr::Alias(alias) => return timestamp_form(&alias.expr, scope),
        Expr::Literal(value, _) => {
            if let Some(text) = value.try_as_str().flatten() {
                return is_zone_less(text).then_some(TimestampForm::ZoneLess);
            }
            if let DataType::Timestamp(_, Some(zone)) = value.data_type()
                && !timezone::is_utc(&zone)
            {
                return Some(TimestampForm::WallClock(zone));
            }
        }
        Expr::Cast(Cast { expr, field }) => {
            if let DataType::Timestamp(_, Some(zone)) = field.data_type()
                && !timezone::is_utc(zone)
            {
                // `AT TIME ZONE` turns a `timestamptz` into a wall-clock time, and reads a
                // `timestamp` as one.
                return match timestamp_form(expr, scope)? {
                    TimestampForm::Instant => Some(TimestampForm::WallClock(Arc::clone(zone))),
                    TimestampForm::ZoneLess => Some(TimestampForm::Instant),
                    TimestampForm::WallClock(_) => None,
                };
            }
        }
        Expr::ScalarFunction(function) if function.name() == "date_trunc" => {
            let form = function
                .args
                .get(1)
                .and_then(|arg| timestamp_form(arg, scope));
            if matches!(form, Some(TimestampForm::WallClock(_))) {
                return form;
            }
        }
        Expr::BinaryExpr(binary) if matches!(binary.op, Operator::Plus | Operator::Minus) => {
            let is_interval = |operand: &Expr| {
                matches!(operand_type(operand, scope), Some(DataType::Interval(_)))
            };
            let timestamp = if is_interval(&binary.right) {
                Some(&binary.left)
            } else if is_interval(&binary.left) && binary.op == Operator::Plus {
                Some(&binary.right)
            } else {
                None
            };
            let form = timestamp.and_then(|operand| timestamp_form(operand, scope));
            if matches!(form, Some(TimestampForm::WallClock(_))) {
                return form;
            }
        }
        _ => {}
    }
    match operand_type(expr, scope)? {
        DataType::Timestamp(_, None) => Some(TimestampForm::ZoneLess),
        DataType::Timestamp(_, Some(zone)) if timezone::is_utc(&zone) => {
            Some(TimestampForm::Instant)
        }
        _ => None,
    }
}

/// Whether `PostgreSQL` reads this node's operands in a zone other than UTC the way
/// `DataFusion` does. A node with no such operand always passes.
///
/// `DataFusion` holds `ts AT TIME ZONE 'Asia/Seoul'` as an instant that remembers its
/// zone. `PostgreSQL` has no such type: it turns a `timestamptz` into a zone-less
/// wall-clock time in Seoul, and a `timestamp` into a `timestamptz` that forgets the zone.
///
/// - A wall-clock time is what `date_trunc`, `date_part` and a cast to `DATE` read. It
///   compares correctly with a wall-clock time in the same zone, and with a zone-less
///   value, which `DataFusion` reads in that zone. Against an instant it is off by the
///   zone's offset. The hour a zone repeats when daylight saving ends is the exception:
///   its two passes have the same wall-clock times.
/// - A `timestamptz` compares correctly with another one, and those functions would read
///   it in the session's zone instead.
///
/// `min`, `max`, `count` and a `NULL` test do not look at the zone. Any other use stays
/// local, as does one whose operand has a form [`timestamp_form`] cannot tell.
///
/// Text and a `DATE` cast to another zone stay local too. `DataFusion` reads them as a
/// wall-clock time in that zone, and `PostgreSQL` takes either for a `timestamptz` under
/// `AT TIME ZONE`, which converts it the other way.
pub(super) fn reads_other_zones_as_datafusion(expr: &Expr, scope: Option<&DFSchema>) -> bool {
    let empty = DFSchema::empty();
    let scope = scope.unwrap_or(&empty);
    let in_another_zone = |operand: &Expr| {
        matches!(
            operand_type(operand, scope),
            Some(DataType::Timestamp(_, Some(zone))) if !timezone::is_utc(&zone)
        )
    };
    if let Expr::Cast(Cast {
        expr: operand,
        field,
    })
    | Expr::TryCast(TryCast {
        expr: operand,
        field,
    }) = expr
        && matches!(field.data_type(), DataType::Timestamp(_, Some(zone)) if !timezone::is_utc(zone))
        && !matches!(
            operand_type(operand, scope),
            Some(DataType::Timestamp(_, _))
        )
    {
        return false;
    }
    let mut found = false;
    let visited = expr.apply_children(|operand| {
        found |= in_another_zone(operand);
        Ok(TreeNodeRecursion::Continue)
    });
    if visited.is_ok() && !found {
        return true;
    }

    let is_wall_clock = |operand: &Expr| {
        matches!(
            timestamp_form(operand, scope),
            Some(TimestampForm::WallClock(_))
        )
    };
    match expr {
        Expr::Alias(_) | Expr::IsNull(_) | Expr::IsNotNull(_) => true,
        Expr::Cast(Cast { expr, field }) => {
            field.data_type() == &DataType::Date32 && is_wall_clock(expr)
        }
        Expr::ScalarFunction(function) => {
            matches!(function.name(), "date_trunc" | "date_part")
                && function
                    .args
                    .iter()
                    .filter(|arg| in_another_zone(arg))
                    .all(is_wall_clock)
        }
        Expr::AggregateFunction(aggregate) => {
            matches!(aggregate.func.name(), "min" | "max" | "count")
                && !aggregate.params.distinct
                && aggregate.params.order_by.is_empty()
                && aggregate
                    .params
                    .args
                    .iter()
                    .all(|arg| timestamp_form(arg, scope).is_some())
        }
        Expr::BinaryExpr(binary) => match binary.op {
            Operator::Eq
            | Operator::NotEq
            | Operator::Lt
            | Operator::LtEq
            | Operator::Gt
            | Operator::GtEq
            | Operator::IsDistinctFrom
            | Operator::IsNotDistinctFrom => {
                compare_alike([binary.left.as_ref(), binary.right.as_ref()], scope)
            }
            Operator::Plus | Operator::Minus => is_wall_clock(expr),
            _ => false,
        },
        Expr::Between(between) => compare_alike(
            [
                between.expr.as_ref(),
                between.low.as_ref(),
                between.high.as_ref(),
            ],
            scope,
        ),
        Expr::InList(list) => {
            compare_alike(std::iter::once(list.expr.as_ref()).chain(&list.list), scope)
        }
        _ => false,
    }
}

/// Whether `PostgreSQL` compares these operands, at least one of them in a zone other than
/// UTC, as `DataFusion` does: all instants, or wall-clock times in one zone and zone-less
/// values.
fn compare_alike<'a>(operands: impl IntoIterator<Item = &'a Expr>, scope: &DFSchema) -> bool {
    let Some(forms) = operands
        .into_iter()
        .map(|operand| timestamp_form(operand, scope))
        .collect::<Option<Vec<_>>>()
    else {
        return false;
    };
    if forms.iter().all(|form| *form == TimestampForm::Instant) {
        return true;
    }
    let mut zones = forms.iter().filter_map(|form| match form {
        TimestampForm::WallClock(zone) => Some(zone),
        _ => None,
    });
    let Some(first) = zones.next() else {
        return false;
    };
    zones.all(|zone| zone == first) && forms.iter().all(|form| *form != TimestampForm::Instant)
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::datatypes::{Field, Schema};
    use datafusion::common::{DFSchema, ScalarValue};
    use datafusion::functions::expr_fn::date_trunc;
    use datafusion::logical_expr::{cast, col, lit};

    const INSTANT_NANOS: i64 = 1_765_386_000_000_000_000; // 2025-12-10T17:00:00Z

    fn unparse(expr: &Expr) -> String {
        Unparser::new(&SpicePostgreSqlDialect::new())
            .expr_to_sql(expr)
            .expect("expression unparses")
            .to_string()
    }

    fn unparse_inherited(expr: &Expr) -> String {
        Unparser::new(&PostgreSqlDialect {})
            .expr_to_sql(expr)
            .expect("expression unparses")
            .to_string()
    }

    /// Unparses with a schema in which `ts` is a `timestamptz` column and `nts` a
    /// `timestamp` one, as the `PostgreSQL` connector reads them.
    fn unparse_with_columns(expr: &Expr) -> String {
        Unparser::new(&SpicePostgreSqlDialect::new())
            .with_schema(Arc::new(event_columns()))
            .expr_to_sql(expr)
            .expect("expression unparses")
            .to_string()
    }

    fn event_columns() -> DFSchema {
        DFSchema::try_from(Schema::new(vec![
            Field::new(
                "ts",
                DataType::Timestamp(TimeUnit::Nanosecond, Some(Arc::from("UTC"))),
                false,
            ),
            Field::new(
                "nts",
                DataType::Timestamp(TimeUnit::Nanosecond, None),
                false,
            ),
        ]))
        .expect("schema builds")
    }

    fn instant(tz: Option<&str>) -> Expr {
        lit(ScalarValue::TimestampNanosecond(
            Some(INSTANT_NANOS),
            tz.map(Arc::from),
        ))
    }

    /// The fallback / filter-pushdown shape: a `timestamptz` column against a folded
    /// `now()` or a `TIMESTAMPTZ` literal. The bound has to stay an instant.
    #[test]
    fn a_tz_aware_literal_is_cast_to_timestamp_with_time_zone() {
        let sql = unparse(&col("ts").lt(instant(Some("UTC"))));
        assert_eq!(
            sql,
            "(\"ts\" < CAST('2025-12-10T17:00:00+00:00' AS TIMESTAMP WITH TIME ZONE))"
        );
        // The inherited rendering drops the zone, which is the bug this dialect fixes.
        assert_eq!(
            unparse_inherited(&col("ts").lt(instant(Some("UTC")))),
            "(\"ts\" < CAST('2025-12-10T17:00:00+00:00' AS TIMESTAMP))"
        );
    }

    /// A bound in another zone has the form `PostgreSQL` gives the column cast to that zone:
    /// `AT TIME ZONE` makes it a wall-clock `timestamp`, and `CAST('...+09:00' AS TIMESTAMP)`
    /// drops the offset from the bound's own wall-clock time.
    #[test]
    fn a_non_utc_literal_is_a_wall_clock_time_like_the_column() {
        let seoul = DataType::Timestamp(TimeUnit::Nanosecond, Some(Arc::from("Asia/Seoul")));
        let filter = cast(col("ts"), seoul).gt(instant(Some("Asia/Seoul")));
        assert_eq!(
            unparse_with_columns(&filter),
            "(\"ts\" AT TIME ZONE 'Asia/Seoul' > CAST('2025-12-11T02:00:00+09:00' AS TIMESTAMP))"
        );
    }

    /// A `timestamp without time zone` column compares against a naive literal, which
    /// keeps `TIMESTAMP`.
    #[test]
    fn a_naive_literal_stays_timestamp() {
        let expr = col("ts").lt(instant(None));
        assert_eq!(
            unparse(&expr),
            "(\"ts\" < CAST('2025-12-10 17:00:00' AS TIMESTAMP))"
        );
        assert_eq!(unparse(&expr), unparse_inherited(&expr));
    }

    /// The refresh-window filter casts the column to the bound's zone. On a `timestamptz`
    /// column the cast keeps the instant, so both sides are instants and the session
    /// `TimeZone` moves neither. On a `timestamp` column, `AT TIME ZONE 'UTC'` reads the
    /// wall-clock value as UTC, which makes it an instant too.
    #[test]
    fn the_refresh_window_filter_compares_instants() {
        let window = |column: &str| {
            cast(
                col(column),
                DataType::Timestamp(TimeUnit::Nanosecond, Some(Arc::from("UTC"))),
            )
            .gt(instant(Some("UTC")))
        };
        assert_eq!(
            unparse_with_columns(&window("ts")),
            "(CAST(\"ts\" AS TIMESTAMP WITH TIME ZONE) > CAST('2025-12-10T17:00:00+00:00' AS TIMESTAMP WITH TIME ZONE))"
        );
        assert_eq!(
            unparse_with_columns(&window("nts")),
            "(\"nts\" AT TIME ZONE 'UTC' > CAST('2025-12-10T17:00:00+00:00' AS TIMESTAMP WITH TIME ZONE))"
        );
        // Without a schema the column's type is unknown, so the inherited rendering stays.
        assert_eq!(
            unparse(&window("ts")),
            "(\"ts\" AT TIME ZONE 'UTC' > CAST('2025-12-10T17:00:00+00:00' AS TIMESTAMP WITH TIME ZONE))"
        );
        // A zone other than UTC keeps `AT TIME ZONE`, which date functions read.
        let seoul = cast(
            col("ts"),
            DataType::Timestamp(TimeUnit::Nanosecond, Some(Arc::from("Asia/Seoul"))),
        );
        assert_eq!(
            unparse_with_columns(&seoul),
            "\"ts\" AT TIME ZONE 'Asia/Seoul'"
        );
    }

    /// Everything other than a tz-aware literal renders exactly as `PostgreSqlDialect`.
    #[test]
    fn other_expressions_render_as_postgres() {
        let exprs = [
            col("a").eq(lit("it's")),
            col("b").gt(lit(1.5_f64)),
            cast(col("c"), DataType::Int8),
            cast(col("d"), DataType::Timestamp(TimeUnit::Microsecond, None)),
            cast(
                col("e"),
                DataType::Timestamp(TimeUnit::Microsecond, Some(Arc::from("UTC"))),
            ),
            col("f").is_null(),
        ];
        for expr in exprs {
            assert_eq!(unparse(&expr), unparse_inherited(&expr), "{expr}");
        }
    }

    /// The federated shape: `TIMESTAMPTZ '...Z'` arrives as a cast of the text to a
    /// zone-less timestamp, and still has to reach PostgreSQL as the instant it names.
    #[test]
    fn text_naming_a_zone_cast_to_a_timestamp_is_an_instant() {
        let naive = DataType::Timestamp(TimeUnit::Nanosecond, None);
        for (text, instant) in [
            ("2026-12-11T09:00:00Z", "2026-12-11T09:00:00+00:00"),
            (
                "2026-12-11 09:00:00.123456+09:00",
                "2026-12-11T00:00:00.123456+00:00",
            ),
            ("2026-12-11T09:00:00-0800", "2026-12-11T17:00:00+00:00"),
            ("2026-12-11T09:00:00+09", "2026-12-11T00:00:00+00:00"),
            (
                "2026-12-11 09:00:00 America/New_York",
                "2026-12-11T14:00:00+00:00",
            ),
            // Arrow needs the seconds. PostgreSQL does not, and reads the offset.
            ("2026-12-11T09:00-0800", "2026-12-11T09:00-0800"),
        ] {
            assert_eq!(
                unparse(&col("ts").lt(cast(lit(text), naive.clone()))),
                format!("(\"ts\" < CAST('{instant}' AS TIMESTAMP WITH TIME ZONE))"),
                "{text}"
            );
        }
        // The inherited rendering drops the offset.
        assert_eq!(
            unparse_inherited(&col("ts").lt(cast(lit("2026-12-11T09:00:00Z"), naive.clone()))),
            "(\"ts\" < CAST('2026-12-11T09:00:00Z' AS TIMESTAMP))"
        );
        // The plan holds zone-less 09:00 here, and reads it as 09:00 in Seoul.
        let seoul = DataType::Timestamp(TimeUnit::Nanosecond, Some(Arc::from("Asia/Seoul")));
        assert_eq!(
            unparse(&cast(cast(lit("2026-12-11T09:00:00Z"), naive), seoul)),
            "CAST('2026-12-11T09:00:00+00:00' AS TIMESTAMP WITH TIME ZONE) AT TIME ZONE 'UTC' AT TIME ZONE 'Asia/Seoul'"
        );
    }

    /// Text without an offset is a wall-clock time and keeps `TIMESTAMP`, so a
    /// `timestamp without time zone` column compares as before. A bare date is not
    /// mistaken for a time with an offset.
    /// Which uses of a timestamp in another zone reach `PostgreSQL`. The integration test
    /// `timestamptz_filters_match_postgres_on_a_non_utc_server` checks rows against
    /// `PostgreSQL`'s own.
    #[test]
    fn another_zone_is_pushed_down_only_where_postgres_reads_it_alike() {
        let zoned = |zone: &str| DataType::Timestamp(TimeUnit::Nanosecond, Some(Arc::from(zone)));
        let seoul = |expr: Expr| cast(expr, zoned("Asia/Seoul"));
        let naive = || {
            cast(
                lit("2026-12-13 09:00:00"),
                DataType::Timestamp(TimeUnit::Nanosecond, None),
            )
        };
        let day = |expr: Expr| date_trunc(lit("day"), expr);
        let scope = event_columns();
        let pushed_down = |expr: &Expr| {
            !expr
                .exists(|node| Ok(!reads_other_zones_as_datafusion(node, Some(&scope))))
                .expect("expression is walked")
        };

        for expr in [
            // No other zone in sight.
            col("ts").lt(col("nts")),
            day(cast(col("ts"), zoned("UTC"))).eq(naive()),
            // A `timestamptz` column is a wall-clock time in the zone.
            seoul(col("ts")).lt(naive()),
            seoul(col("ts")).lt(seoul(col("ts"))),
            day(seoul(col("ts"))).eq(naive()),
            cast(seoul(col("ts")), DataType::Date32).eq(lit("2026-12-13")),
            seoul(col("ts")).is_not_null(),
            // A zone-less column, and a zone-less literal, are instants.
            seoul(col("nts")).lt(col("ts")),
            col("ts").lt(seoul(naive())),
        ] {
            assert!(pushed_down(&expr), "stays local: {expr}");
        }
        for expr in [
            // A wall-clock time against an instant, or against another zone's.
            seoul(col("ts")).lt(col("ts")),
            seoul(col("ts")).lt(seoul(col("nts"))),
            seoul(col("ts")).lt(cast(col("ts"), zoned("America/New_York"))),
            // An instant that forgot its zone, where the zone is what matters.
            seoul(col("nts")).lt(naive()),
            day(seoul(col("nts"))).eq(naive()),
            cast(seoul(col("nts")), DataType::Date32).eq(lit("2026-12-13")),
            // Casts that leave the zone.
            cast(
                seoul(col("ts")),
                DataType::Timestamp(TimeUnit::Nanosecond, None),
            )
            .lt(naive()),
            cast(seoul(col("ts")), zoned("America/New_York")).is_not_null(),
            // `PostgreSQL` takes these for a `timestamptz` under `AT TIME ZONE`.
            seoul(lit("2026-12-13 09:00:00")).is_not_null(),
            seoul(cast(lit("2026-12-13"), DataType::Date32)).is_not_null(),
        ] {
            assert!(!pushed_down(&expr), "pushed down: {expr}");
        }
    }

    #[test]
    fn text_without_an_offset_stays_timestamp() {
        let naive = DataType::Timestamp(TimeUnit::Nanosecond, None);
        for text in ["2026-12-11T09:00:00", "2026-12-11 09:00:00.5", "2026-12-11"] {
            assert_eq!(
                unparse(&col("nts").lt(cast(lit(text), naive.clone()))),
                format!("(\"nts\" < CAST('{text}' AS TIMESTAMP))"),
            );
        }
    }
}
