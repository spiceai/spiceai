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
use datafusion::logical_expr::{Expr, Operator, SortExpr};
use datafusion::sql::sqlparser::ast::{self, BinaryOperator, TimezoneInfo, WindowFrameBound};
use datafusion::sql::unparser::Unparser;
use datafusion::sql::unparser::dialect::{
    CharacterLengthStyle, DateFieldExtractStyle, Dialect, DistinctFromStyle, FloatLiteralStyle,
    IntervalStyle, PostgreSqlDialect, ScalarFnToSqlHandler,
};

/// [`PostgreSqlDialect`] with timestamp rendering `PostgreSQL` can use an index for.
///
/// Append refresh compares a `timestamptz` column with a zoned bound by casting
/// the column to `Timestamp(ns, tz)`. The stock dialect writes that cast as
/// `column AT TIME ZONE 'UTC'`. On `PostgreSQL`, `timestamptz AT TIME ZONE`
/// returns `timestamp without time zone`, so a B-tree index on the column cannot
/// serve the predicate and every refresh scans the table.
///
/// A timezone-aware input is already an instant. This dialect leaves that input
/// unchanged and casts a zoned literal to `TIMESTAMP WITH TIME ZONE`, with the
/// offset kept in the literal, so the comparison stays an instant comparison
/// whatever the session `TimeZone` is. A zone-less input still uses
/// `AT TIME ZONE`, which is what turns a wall-clock `timestamp` into an instant.
///
/// Every other [`Dialect`] method is forwarded to [`PostgreSqlDialect`].
/// Inheriting a trait default would silently unparse `PostgreSQL` SQL as the
/// generic dialect.
pub struct SpicePostgreSqlDialect {
    inner: PostgreSqlDialect,
}

impl SpicePostgreSqlDialect {
    #[must_use]
    pub fn new() -> Self {
        Self {
            inner: PostgreSqlDialect {},
        }
    }
}

impl Default for SpicePostgreSqlDialect {
    fn default() -> Self {
        Self::new()
    }
}

/// The dialect `PostgreSQL` federation installs.
#[must_use]
pub fn new_postgres_dialect() -> Arc<dyn Dialect> {
    Arc::new(SpicePostgreSqlDialect::new())
}

/// Every `Dialect` method is forwarded explicitly, and the lint keeps it that way.
///
/// An unlisted method falls back to the trait default, which is the generic
/// rendering rather than `PostgreSQL`'s. Denying `missing_trait_methods` turns a
/// method added upstream into a compile failure.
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

    /// A zoned literal is written with its offset (`…+00:00`). Casting that
    /// string to `TIMESTAMP` drops the offset and reads the wall clock in the
    /// session `TimeZone`. `TIMESTAMP WITH TIME ZONE` keeps the instant.
    fn timestamp_literal_cast_dtype(
        &self,
        time_unit: &TimeUnit,
        tz: &Option<Arc<str>>,
    ) -> ast::DataType {
        if tz.is_some() {
            ast::DataType::Timestamp(None, TimezoneInfo::WithTimeZone)
        } else {
            self.inner.timestamp_literal_cast_dtype(time_unit, tz)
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

    fn integer_division_to_sql(&self, lhs: ast::Expr, rhs: ast::Expr) -> Option<ast::Expr> {
        self.inner.integer_division_to_sql(lhs, rhs)
    }

    fn string_concat_to_sql(&self, lhs: ast::Expr, rhs: ast::Expr) -> Option<ast::Expr> {
        self.inner.string_concat_to_sql(lhs, rhs)
    }

    fn requires_explicit_comparison_coercion(&self) -> bool {
        self.inner.requires_explicit_comparison_coercion()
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

    fn binary_operator_to_sql(
        &self,
        op: Operator,
    ) -> Option<fn(ast::Expr, ast::Expr) -> ast::Expr> {
        self.inner.binary_operator_to_sql(op)
    }

    fn timestamp_literal_max_subsecond_digits(&self) -> Option<usize> {
        self.inner.timestamp_literal_max_subsecond_digits()
    }

    fn timestamp_at_time_zone_to_sql(&self, input: ast::Expr, tz: &str) -> Option<ast::Expr> {
        self.inner.timestamp_at_time_zone_to_sql(input, tz)
    }

    /// `CAST(expr AS Timestamp(_, Some(tz)))` on a timezone-aware input only
    /// restates the zone. `PostgreSQL` `timestamptz AT TIME ZONE` does not: it
    /// yields a zone-less timestamp, and the column disappears from the index
    /// condition. The input already denotes the instant, so it is left as written.
    ///
    /// A zone-less input, or an input whose type is unknown, keeps
    /// `AT TIME ZONE`. That is the conversion that makes a wall-clock timestamp
    /// an instant.
    fn timestamp_at_time_zone_to_sql_with_input_type(
        &self,
        input: ast::Expr,
        input_type: Option<&DataType>,
        tz: &str,
    ) -> Option<ast::Expr> {
        match input_type {
            Some(DataType::Timestamp(_, Some(_))) => Some(input),
            _ => self
                .inner
                .timestamp_at_time_zone_to_sql_with_input_type(input, input_type, tz),
        }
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

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow_schema::{DataType, Field, Schema, TimeUnit};
    use datafusion::common::DFSchema;
    use datafusion::logical_expr::{Operator, col};
    use datafusion::sql::unparser::Unparser;
    use datafusion::sql::unparser::dialect::{Dialect, PostgreSqlDialect};
    use util::timestamp_filter::{TimestampFilterConvert, data_type_to_timestamp_format};

    use super::SpicePostgreSqlDialect;

    /// 2021-05-03 00:00:00 UTC, the bound the timestamp-filter tests use.
    const BOUND_NANOS: i128 = 1_620_000_000_000_000_000;

    fn append_filter(column: &str, data_type: &DataType) -> datafusion::logical_expr::Expr {
        let format = data_type_to_timestamp_format(data_type, None).expect("timestamp format");
        TimestampFilterConvert::new(column.to_string(), format, None, None)
            .convert(BOUND_NANOS, Operator::Gt)
    }

    fn unparse_expr(
        dialect: &dyn Dialect,
        schema: &DFSchema,
        filter: &datafusion::logical_expr::Expr,
    ) -> String {
        Unparser::new(dialect)
            .with_schema(Arc::new(schema.clone()))
            .expr_to_sql(filter)
            .expect("unparse append filter")
            .to_string()
    }

    fn unparse(
        dialect: &dyn Dialect,
        schema: &DFSchema,
        column: &str,
        data_type: &DataType,
    ) -> String {
        unparse_expr(dialect, schema, &append_filter(column, data_type))
    }

    fn schema_of(column: &str, data_type: DataType) -> DFSchema {
        DFSchema::try_from(Schema::new(vec![Field::new(column, data_type, false)])).expect("schema")
    }

    /// The append-refresh predicate `PostgreSQL` receives for a `timestamptz`
    /// column. The column stays bare, so a B-tree index on it can serve the
    /// comparison, and the bound is a `timestamptz` literal with an explicit
    /// offset, so the session `TimeZone` cannot move it.
    #[test]
    fn append_timestamptz_filter_compares_the_bare_column_to_an_instant() {
        let data_type = DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()));
        let schema = schema_of("ts", data_type.clone());
        let sql = unparse(&SpicePostgreSqlDialect::new(), &schema, "ts", &data_type);

        assert_eq!(
            sql,
            "(\"ts\" > CAST('2021-05-03T00:00:00+00:00' AS TIMESTAMP WITH TIME ZONE))"
        );
        assert!(
            !sql.contains("AT TIME ZONE"),
            "wrapping the column hides it from a timestamptz index: {sql}"
        );
    }

    /// The stock dialect still wraps the column, which is what keeps a
    /// `timestamptz` index from serving the predicate. The bound is already a
    /// `TIMESTAMP WITH TIME ZONE` on this dialect.
    #[test]
    fn stock_postgres_dialect_wraps_a_timestamptz_column() {
        let data_type = DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()));
        let schema = schema_of("ts", data_type.clone());
        let sql = unparse(&PostgreSqlDialect {}, &schema, "ts", &data_type);
        assert_eq!(
            sql,
            "(\"ts\" AT TIME ZONE 'UTC' > CAST('2021-05-03T00:00:00+00:00' AS TIMESTAMP WITH TIME ZONE))"
        );
    }

    /// The append filter that also reads rows whose time is NULL, the form
    /// `time > mark OR time IS NULL`. The comparison stays on the bare
    /// `timestamptz` column, so the index can serve both arms.
    #[test]
    fn append_timestamptz_filter_or_null_keeps_the_bare_column() {
        let data_type = DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()));
        let schema = schema_of("ts", data_type.clone());
        let filter = append_filter("ts", &data_type).or(col("ts").is_null());
        let sql = unparse_expr(&SpicePostgreSqlDialect::new(), &schema, &filter);

        assert_eq!(
            sql,
            "((\"ts\" > CAST('2021-05-03T00:00:00+00:00' AS TIMESTAMP WITH TIME ZONE)) OR \"ts\" IS NULL)"
        );
        assert!(
            !sql.contains("AT TIME ZONE"),
            "wrapping the column hides it from a timestamptz index: {sql}"
        );
    }

    /// A `timestamp` without time zone stays a zone-less comparison. The bound
    /// is not given a zone, and the column is not wrapped in `AT TIME ZONE`.
    #[test]
    fn zone_less_timestamp_filter_stays_zone_less() {
        let data_type = DataType::Timestamp(TimeUnit::Microsecond, None);
        let schema = schema_of("ts", data_type.clone());
        let sql = unparse(&SpicePostgreSqlDialect::new(), &schema, "ts", &data_type);
        assert_eq!(
            sql,
            "(CAST(\"ts\" AS TIMESTAMP) > CAST('2021-05-03 00:00:00' AS TIMESTAMP))"
        );
    }
}
