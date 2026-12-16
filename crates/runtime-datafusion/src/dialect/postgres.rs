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

use chrono::DateTime;
use datafusion::arrow::array::timezone::Tz;
use datafusion::arrow::datatypes::{DataType, TimeUnit};
use datafusion::common::Result;
use datafusion::logical_expr::{Expr, SortExpr};
use datafusion::sql::sqlparser::ast::{self, BinaryOperator, WindowFrameBound};
use datafusion::sql::unparser::Unparser;
use datafusion::sql::unparser::dialect::{
    CharacterLengthStyle, DateFieldExtractStyle, Dialect, DistinctFromStyle, FloatLiteralStyle,
    IntervalStyle, PostgreSqlDialect, ScalarFnToSqlHandler,
};
use util::timezone;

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
    fn timestamp_literal_cast_dtype(
        &self,
        time_unit: &TimeUnit,
        tz: &Option<Arc<str>>,
    ) -> ast::DataType {
        self.inner.timestamp_cast_dtype(time_unit, tz)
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
    /// the same text as the instant it names, so text that carries an explicit offset is
    /// cast to `TIMESTAMP WITH TIME ZONE`, which PostgreSQL also reads as that instant
    /// whatever the session `TimeZone` is. Text without an offset keeps `TIMESTAMP`.
    fn string_to_timestamp_to_sql(
        &self,
        value: ast::Expr,
        tz: Option<&Arc<str>>,
    ) -> Option<ast::Expr> {
        if tz.is_none() && string_literal(&value).is_some_and(names_an_instant) {
            return Some(ast::Expr::Cast {
                kind: ast::CastKind::Cast,
                expr: Box::new(value),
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

/// Whether timestamp text names an instant: a date and a time of day followed by `Z`
/// or a numeric UTC offset (`+09`, `+0900`, `+09:00`). A bare date such as
/// `2026-12-11` ends in what looks like an offset, which is why the time is required.
fn names_an_instant(text: &str) -> bool {
    let text = text.trim();
    let Some(
        &[
            y1,
            y2,
            y3,
            y4,
            b'-',
            mo1,
            mo2,
            b'-',
            d1,
            d2,
            b'T' | b't' | b' ',
            h1,
            h2,
            b':',
            mi1,
            mi2,
        ],
    ) = text
        .as_bytes()
        .get(..16)
        .and_then(|head| <&[u8; 16]>::try_from(head).ok())
    else {
        return false;
    };
    if ![y1, y2, y3, y4, mo1, mo2, d1, d2, h1, h2, mi1, mi2]
        .iter()
        .all(u8::is_ascii_digit)
    {
        return false;
    }
    let mut rest = text.get(16..).unwrap_or_default();
    if let Some(seconds) = rest.strip_prefix(':') {
        let digits = seconds.bytes().take_while(u8::is_ascii_digit).count();
        if digits != 2 {
            return false;
        }
        rest = seconds.get(2..).unwrap_or_default();
        if let Some(fraction) = rest.strip_prefix('.') {
            let digits = fraction.bytes().take_while(u8::is_ascii_digit).count();
            if digits == 0 {
                return false;
            }
            rest = fraction.get(digits..).unwrap_or_default();
        }
    }
    match rest.trim_start().as_bytes() {
        [b'Z' | b'z'] => true,
        [b'+' | b'-', offset @ ..] => match offset {
            [h1, h2] => h1.is_ascii_digit() && h2.is_ascii_digit(),
            [h1, h2, m1, m2] | [h1, h2, b':', m1, m2] => {
                [h1, h2, m1, m2].iter().all(|b| b.is_ascii_digit())
            }
            _ => false,
        },
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::datatypes::{Field, Schema};
    use datafusion::common::{DFSchema, ScalarValue};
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
        let schema = DFSchema::try_from(Schema::new(vec![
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
        .expect("schema builds");
        Unparser::new(&SpicePostgreSqlDialect::new())
            .with_schema(Arc::new(schema))
            .expr_to_sql(expr)
            .expect("expression unparses")
            .to_string()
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

    /// A non-UTC zone keeps its offset in the text, and the cast reads the offset.
    #[test]
    fn a_non_utc_literal_keeps_its_offset() {
        let sql = unparse(&col("ts").gt(instant(Some("Asia/Seoul"))));
        assert_eq!(
            sql,
            "(\"ts\" > CAST('2025-12-11T02:00:00+09:00' AS TIMESTAMP WITH TIME ZONE))"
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
    /// zone-less timestamp, and still has to reach PostgreSQL as an instant.
    #[test]
    fn text_with_an_offset_cast_to_a_timestamp_is_an_instant() {
        let naive = DataType::Timestamp(TimeUnit::Nanosecond, None);
        for text in [
            "2026-12-11T09:00:00Z",
            "2026-12-11 09:00:00.123456+09:00",
            "2026-12-11T09:00-0800",
            "2026-12-11T09:00:00+09",
        ] {
            assert_eq!(
                unparse(&col("ts").lt(cast(lit(text), naive.clone()))),
                format!("(\"ts\" < CAST('{text}' AS TIMESTAMP WITH TIME ZONE))"),
            );
        }
        // The inherited rendering drops the offset.
        assert_eq!(
            unparse_inherited(&col("ts").lt(cast(lit("2026-12-11T09:00:00Z"), naive))),
            "(\"ts\" < CAST('2026-12-11T09:00:00Z' AS TIMESTAMP))"
        );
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
