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

use chrono::{DateTime, Datelike, FixedOffset, LocalResult, NaiveDateTime, TimeZone, Utc};
use datafusion::arrow::array::timezone::Tz;
use datafusion::arrow::compute::kernels::cast_utils::string_to_datetime;
use datafusion::arrow::datatypes::{DataType, TimeUnit};
use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion::common::{DFSchema, Result, ScalarValue};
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
    /// cast to the zone the same form (`ts AT TIME ZONE 'Asia/Seoul'`). See
    /// [`reads_other_zones_as_datafusion`].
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
            // A year past 9999 gets a sign in RFC 3339, which PostgreSQL cannot read.
            let text = instant_named_by(text)
                .filter(|instant| (1..=9999).contains(&instant.year()))
                .map_or(value, |instant| {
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
    ///
    /// A cast to UTC is therefore always written as a `timestamptz`. A zone-less column is
    /// read in UTC with `AT TIME ZONE`, which is what that does to a `timestamp`. Anything
    /// else of a known type is written `CAST(... AS TIMESTAMP WITH TIME ZONE)`, which keeps
    /// the instant of a `timestamptz` whatever the session `TimeZone` is.
    ///
    /// `PostgreSQL` uses the session `TimeZone` where it needs a wall-clock time from that
    /// instant (a comparison with a zone-less bound, `date_trunc`, `extract`) and where a
    /// computed zone-less value, text or a `DATE` is cast. Those follow UTC because the
    /// connection pool sets every session's `TimeZone` to UTC.
    ///
    /// A zone other than UTC keeps `AT TIME ZONE`. See [`reads_other_zones_as_datafusion`].
    fn timestamp_at_time_zone_to_sql_with_input_type(
        &self,
        input: ast::Expr,
        input_type: Option<&DataType>,
        tz: &str,
    ) -> Option<ast::Expr> {
        let is_column = matches!(
            input,
            ast::Expr::Identifier(_) | ast::Expr::CompoundIdentifier(_)
        );
        let keeps_instant = timezone::is_utc(tz)
            && match input_type {
                None => false,
                Some(DataType::Timestamp(_, None)) => !is_column,
                Some(data_type) => other_zone(data_type).is_none(),
            };
        if keeps_instant {
            return Some(ast::Expr::Cast {
                kind: ast::CastKind::Cast,
                expr: Box::new(input),
                data_type: ast::DataType::Timestamp(None, ast::TimezoneInfo::WithTimeZone),
                array: false,
                format: None,
            });
        }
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

/// The zone of a timestamp type in a zone other than UTC.
fn other_zone(data_type: &DataType) -> Option<&Arc<str>> {
    match data_type {
        DataType::Timestamp(_, Some(zone)) if !timezone::is_utc(zone) => Some(zone),
        _ => None,
    }
}

/// Whether `PostgreSQL` reads this node's timestamps in a zone other than UTC the way
/// `DataFusion` does. A node with no such timestamp always passes.
///
/// `DataFusion` holds `ts AT TIME ZONE 'Asia/Seoul'` as an instant that remembers its
/// zone. `PostgreSQL` has no such type: it turns a `timestamptz` into a zone-less
/// wall-clock time in Seoul. Every value of such a type that is pushed down is that
/// wall-clock time, so a column, a join key or a `UNION` arm of one zone always has one
/// form. Two things keep it so:
///
/// - Only a UTC column is cast to another zone. `PostgreSQL` would turn a zone-less column,
///   text or a `DATE` into a `timestamptz`, the opposite of a wall-clock time.
/// - The zone has an `Area/City` name. `PostgreSQL` reads `'+09:00'` as nine hours *west*
///   of UTC, and `CET` as an abbreviation that has no daylight saving.
///
/// A wall-clock time then serves only what does not need the instant: the calendar fields
/// and whole days it names, its `DATE`, a row count, a `NULL` test, and a comparison with a
/// literal that the zone has once. Anything else stays local, such as an interval added
/// across a daylight-saving change, `epoch`, or two values from the hour a zone repeats
/// when daylight saving ends.
pub(super) fn reads_other_zones_as_datafusion(expr: &Expr, scope: Option<&DFSchema>) -> bool {
    let empty = DFSchema::empty();
    let scope = scope.unwrap_or(&empty);
    let in_another_zone = |operand: &Expr| {
        operand_type(operand, scope).is_some_and(|data_type| other_zone(&data_type).is_some())
    };

    if let Expr::Cast(Cast { field, .. }) | Expr::TryCast(TryCast { field, .. }) = expr
        && let Some(zone) = other_zone(field.data_type())
    {
        return zone.contains('/')
            && matches!(
                expr,
                Expr::Cast(Cast { expr: column, .. }) if matches!(column.as_ref(), Expr::Column(_))
                    && matches!(
                        operand_type(column, scope),
                        Some(DataType::Timestamp(_, Some(zone))) if timezone::is_utc(&zone)
                    )
            );
    }

    // The keys of a `USING` join, and the rows `INTERSECT` and `EXCEPT` match, arrive as two
    // separate columns. A wall-clock time equals only one of the same zone.
    if let Expr::Column(column) = expr
        && let Some(data_type) = operand_type(expr, scope)
        && let Some(zone) = other_zone(&data_type)
    {
        return !scope.iter().any(|(relation, field)| {
            (relation.is_none() || relation != column.relation.as_ref())
                && matches!(field.data_type(), DataType::Timestamp(_, _))
                && other_zone(field.data_type()) != Some(zone)
        });
    }

    let subquery = match expr {
        Expr::InSubquery(in_subquery) => Some(&in_subquery.subquery),
        Expr::SetComparison(comparison) => Some(&comparison.subquery),
        _ => None,
    };
    let mut found = subquery.is_some_and(|subquery| {
        let fields = subquery.subquery.schema().fields();
        fields
            .iter()
            .any(|field| other_zone(field.data_type()).is_some())
    });
    let visited = expr.apply_children(|operand| {
        found |= in_another_zone(operand);
        Ok(TreeNodeRecursion::Continue)
    });
    if visited.is_ok() && !found {
        return true;
    }

    match expr {
        Expr::Alias(_) | Expr::IsNull(_) | Expr::IsNotNull(_) => true,
        Expr::Cast(Cast { field, .. }) => field.data_type() == &DataType::Date32,
        Expr::ScalarFunction(function) => {
            let Some(Expr::Literal(unit, _)) = function.args.first() else {
                return false;
            };
            let unit = unit
                .try_as_str()
                .flatten()
                .unwrap_or_default()
                .to_ascii_lowercase();
            match function.name() {
                "date_trunc" => {
                    matches!(unit.as_str(), "day" | "week" | "month" | "quarter" | "year")
                }
                "date_part" => matches!(
                    unit.as_str(),
                    "minute"
                        | "hour"
                        | "day"
                        | "dow"
                        | "isodow"
                        | "doy"
                        | "week"
                        | "month"
                        | "quarter"
                        | "year"
                        | "isoyear"
                ),
                _ => false,
            }
        }
        Expr::AggregateFunction(aggregate) => {
            aggregate.func.name() == "count" && !aggregate.params.distinct
        }
        Expr::BinaryExpr(binary) => {
            matches!(
                binary.op,
                Operator::Eq
                    | Operator::NotEq
                    | Operator::Lt
                    | Operator::LtEq
                    | Operator::Gt
                    | Operator::GtEq
                    | Operator::IsDistinctFrom
                    | Operator::IsNotDistinctFrom
            ) && (is_bounded_by(&binary.left, [binary.right.as_ref()], scope)
                || is_bounded_by(&binary.right, [binary.left.as_ref()], scope))
        }
        Expr::Between(between) => is_bounded_by(
            &between.expr,
            [between.low.as_ref(), between.high.as_ref()],
            scope,
        ),
        Expr::InList(list) => is_bounded_by(&list.expr, &list.list, scope),
        _ => false,
    }
}

/// Whether `value` is a timestamp in a zone other than UTC and every bound is a literal
/// wall-clock time which that zone has exactly once. `DataFusion` compares the instants and
/// `PostgreSQL` the wall-clock times, and outside a repeated hour both give one order.
fn is_bounded_by<'a>(
    value: &Expr,
    bounds: impl IntoIterator<Item = &'a Expr>,
    scope: &DFSchema,
) -> bool {
    if matches!(value, Expr::Literal(..)) {
        return false;
    }
    let Some(data_type) = operand_type(value, scope) else {
        return false;
    };
    let Some(zone) = other_zone(&data_type) else {
        return false;
    };
    let Ok(tz) = zone.parse::<Tz>() else {
        return false;
    };
    bounds.into_iter().all(|bound| {
        literal_wall_clock(bound, zone, tz)
            .is_some_and(|time| matches!(tz.from_local_datetime(&time), LocalResult::Single(_)))
    })
}

/// The wall-clock time in `zone` that a literal gives: one in that zone, or one that names
/// no zone, which `DataFusion` reads in it.
fn literal_wall_clock(bound: &Expr, zone: &Arc<str>, tz: Tz) -> Option<NaiveDateTime> {
    let (value, is_cast) = match bound {
        Expr::Literal(value, _) => (value, false),
        Expr::Cast(Cast { expr, field })
            if matches!(field.data_type(), DataType::Timestamp(_, None)) =>
        {
            let Expr::Literal(value, _) = expr.as_ref() else {
                return None;
            };
            (value, true)
        }
        _ => return None,
    };
    if let Some(text) = value.try_as_str().flatten() {
        return is_zone_less(text)
            .then(|| string_to_datetime(&Utc, text).ok())
            .flatten()
            .map(|time| time.naive_utc());
    }
    let of_zone = match value.data_type() {
        DataType::Timestamp(_, None) => None,
        DataType::Timestamp(_, Some(of_zone)) if !is_cast && of_zone == *zone => Some(of_zone),
        _ => return None,
    };
    let ScalarValue::TimestampMicrosecond(Some(micros), _) = value
        .cast_to(&DataType::Timestamp(TimeUnit::Microsecond, of_zone.clone()))
        .ok()?
    else {
        return None;
    };
    let time = DateTime::from_timestamp_micros(micros)?;
    Some(match of_zone {
        Some(_) => time.with_timezone(&tz).naive_local(),
        None => time.naive_utc(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::datatypes::{Field, Schema};
    use datafusion::functions::expr_fn::{date_part, date_trunc};
    use datafusion::functions_aggregate::expr_fn::{count, count_distinct, max};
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
            // In UTC this is the year 10000.
            ("9999-12-31T23:59:59-05:00", "9999-12-31T23:59:59-05:00"),
        ] {
            assert_eq!(
                unparse(&col("ts").lt(cast(lit(text), naive.clone()))),
                format!("(\"ts\" < CAST('{instant}' AS TIMESTAMP WITH TIME ZONE))"),
                "{text}"
            );
        }
        // The inherited rendering drops the offset.
        assert_eq!(
            unparse_inherited(&col("ts").lt(cast(lit("2026-12-11T09:00:00Z"), naive))),
            "(\"ts\" < CAST('2026-12-11T09:00:00Z' AS TIMESTAMP))"
        );
    }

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
        let part = |field: &str, expr: Expr| date_part(lit(field), expr);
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
            // The wall-clock time `PostgreSQL` gives a `timestamptz` column.
            seoul(col("ts")).lt(naive()),
            seoul(col("ts")).between(naive(), lit("2026-12-14T00:00:00")),
            day(seoul(col("ts"))).eq(naive()),
            part("hour", seoul(col("ts"))).lt(lit(9)),
            cast(seoul(col("ts")), DataType::Date32).eq(lit("2026-12-13")),
            count(seoul(col("ts"))),
            seoul(col("ts")).is_not_null(),
            cast(col("ts"), zoned("America/New_York")).lt(naive()),
        ] {
            assert!(pushed_down(&expr), "stays local: {expr}");
        }
        for expr in [
            // `PostgreSQL` makes a `timestamptz` of these.
            seoul(col("nts")).is_not_null(),
            seoul(naive()).is_not_null(),
            seoul(cast(
                lit("2026-12-13T09:00:00Z"),
                DataType::Timestamp(TimeUnit::Nanosecond, None),
            ))
            .is_not_null(),
            seoul(lit("2026-12-13 09:00:00")).is_not_null(),
            seoul(cast(lit("2026-12-13"), DataType::Date32)).is_not_null(),
            // Not a bare column, so its form depends on the SQL written for it.
            seoul(cast(col("ts"), zoned("UTC"))).is_not_null(),
            cast(seoul(col("ts")), zoned("America/New_York")).is_not_null(),
            // Zones `PostgreSQL` reads as another one.
            cast(col("ts"), zoned("+09:00")).is_not_null(),
            cast(col("ts"), zoned("CET")).is_not_null(),
            // The instant matters.
            seoul(col("ts")).lt(col("ts")),
            seoul(col("ts")).lt(seoul(col("ts"))),
            seoul(col("ts")).lt(lit("2026-12-13T09:00:00Z")),
            part("epoch", seoul(col("ts"))).lt(lit(9)),
            date_trunc(lit("hour"), seoul(col("ts"))).eq(naive()),
            max(seoul(col("ts"))),
            count_distinct(seoul(col("ts"))),
            cast(
                seoul(col("ts")),
                DataType::Timestamp(TimeUnit::Nanosecond, None),
            )
            .lt(naive()),
            (seoul(col("ts")) + lit(ScalarValue::new_interval_dt(1, 0))).lt(naive()),
            // New York has 01:30 twice on the day daylight saving ends.
            cast(col("ts"), zoned("America/New_York")).lt(lit("2026-11-01T01:30:00")),
        ] {
            assert!(!pushed_down(&expr), "pushed down: {expr}");
        }
    }

    /// A join key in another zone stays local when the other side holds another type.
    #[test]
    fn a_join_key_in_another_zone_needs_the_same_zone_on_both_sides() {
        let side = |name: &str, zone: Option<&str>| {
            DFSchema::try_from_qualified_schema(
                name,
                &Schema::new(vec![Field::new(
                    "x",
                    DataType::Timestamp(TimeUnit::Nanosecond, zone.map(Arc::from)),
                    false,
                )]),
            )
            .expect("schema builds")
        };
        let seoul = || side("a", Some("Asia/Seoul"));
        for (right, expected) in [
            (Some("Asia/Seoul"), true),
            (Some("America/New_York"), false),
            (Some("UTC"), false),
            (None, false),
        ] {
            let scope = seoul().join(&side("b", right)).expect("schemas join");
            assert_eq!(
                reads_other_zones_as_datafusion(&col("a.x"), Some(&scope)),
                expected,
                "{right:?}"
            );
        }
        assert!(reads_other_zones_as_datafusion(&col("a.x"), Some(&seoul())));
    }

    /// Text without an offset is a wall-clock time and keeps `TIMESTAMP`, so a
    /// `timestamp without time zone` column compares as before. A bare date is not
    /// mistaken for a time with an offset.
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
