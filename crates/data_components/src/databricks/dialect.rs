/*
Copyright 2026 The Spice.ai OSS Authors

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

//! Databricks SQL dialect for `DataFusion` unparser.
//!
//! This dialect configures the `DataFusion` unparser to generate Databricks/Spark SQL-compatible
//! syntax, including function translations like `array_has` -> `array_contains`.

use datafusion::common::tree_node::TreeNode;
use datafusion::error::DataFusionError;
use datafusion::logical_expr::utils::is_volatile_over;
use datafusion::prelude::Expr;
use datafusion::scalar::ScalarValue;
use datafusion::sql::sqlparser::ast::{
    self, Function, FunctionArg, FunctionArgExpr, Ident, ObjectName,
};
use datafusion::sql::unparser::Unparser;
use datafusion::sql::unparser::dialect::{Dialect, IntervalStyle};
use util::sql_string_literal::{QuoteEscape, backslash_escaped_string_literal};

/// Databricks SQL dialect for Spark SQL compatibility.
///
/// This dialect generates Databricks/Spark SQL-compatible SQL, including:
/// - Backtick identifier quoting
/// - MySQL-style intervals
/// - Function translations (e.g., `array_has` -> `array_contains`)
#[derive(Debug, Default)]
pub struct DatabricksDialect {}

impl DatabricksDialect {
    #[must_use]
    pub fn new() -> Self {
        Self {}
    }
}

impl Dialect for DatabricksDialect {
    /// Databricks uses backticks for identifier quoting.
    fn identifier_quote_style(&self, _identifier: &str) -> Option<char> {
        Some('`')
    }

    /// Databricks uses MySQL-style intervals.
    fn interval_style(&self) -> IntervalStyle {
        IntervalStyle::MySQL
    }

    /// Databricks/Spark SQL uses STRING for UTF8 strings.
    fn utf8_cast_dtype(&self) -> ast::DataType {
        ast::DataType::String(None)
    }

    /// Databricks/Spark SQL uses STRING for large UTF8 strings.
    fn large_utf8_cast_dtype(&self) -> ast::DataType {
        ast::DataType::String(None)
    }

    /// Databricks/Spark SQL reads `\` as an escape character in a string literal.
    fn string_literal_to_sql(&self, s: &str) -> Option<ast::Expr> {
        Some(backslash_escaped_string_literal(s, QuoteEscape::Unicode))
    }

    /// Measured with Spark 4.0.1, over integers, floats, text and nested arrays with NULLs.
    /// Spark sorts a NULL last, leaves it out of `array_agg`, and keeps both `0.0` and `-0.0`
    /// in `array_distinct`. Measure a function before adding it.
    fn array_function_is_equivalent(&self, func_name: &str, _args: &[Expr]) -> bool {
        matches!(func_name, "array_eq_any" | "coalesce")
    }

    fn supports_any_over_nested_arrays(&self) -> bool {
        true
    }

    /// Override scalar functions to translate `DataFusion` functions to Spark SQL equivalents.
    fn scalar_function_to_sql_overrides(
        &self,
        unparser: &Unparser<'_>,
        func_name: &str,
        args: &[Expr],
    ) -> datafusion::error::Result<Option<ast::Expr>> {
        match func_name {
            "array_has" | "list_has" => array_has_to_array_contains(unparser, args),
            "array_eq_any" => array_eq_any_to_sql(unparser, args).map(Some),
            "strpos" => function_call(unparser, "instr", args).map(Some),
            _ => Ok(None),
        }
    }
}

/// Converts `DataFusion`'s `array_has(array, element)` to Spark SQL's `array_contains(array, element)`.
///
/// Both functions have the same argument order, so this is a simple name translation.
fn array_has_to_array_contains(
    unparser: &Unparser<'_>,
    args: &[Expr],
) -> datafusion::error::Result<Option<ast::Expr>> {
    if args.len() != 2 {
        return Err(DataFusionError::Plan(format!(
            "array_has requires exactly 2 arguments, got {}",
            args.len()
        )));
    }

    if let Expr::Literal(literal, _) = &args[0] {
        match literal {
            ScalarValue::List(..) | ScalarValue::LargeList(..) | ScalarValue::FixedSizeList(..) => {
            }
            _ => {
                return Err(DataFusionError::Plan(
                    "array_has first argument must be an array literal or column".to_string(),
                ));
            }
        }
    }

    function_call(unparser, "array_contains", args).map(Some)
}

/// `element = ANY(array)` in Spark SQL, which has the operator only over a subquery.
///
/// `array_contains` has the same NULL rule, except that a NULL element makes it NULL over an
/// empty array too, where `= ANY` is false. `size(array) <> 0` covers that case; for a NULL
/// array it is true or NULL, by the server's settings, and both leave the result NULL.
fn array_eq_any_to_sql(
    unparser: &Unparser<'_>,
    args: &[Expr],
) -> datafusion::error::Result<ast::Expr> {
    let [array, element] = args else {
        return Err(DataFusionError::Plan(format!(
            "= ANY over an array requires exactly 2 arguments, got {}",
            args.len()
        )));
    };

    // The federation looks for the start of these texts to run the plan in Spice.
    if array
        .exists(|e| Ok(matches!(e, Expr::Literal(value, _) if value.data_type().is_nested())))?
    {
        return Err(DataFusionError::NotImplemented(
            "= ANY or <> ALL over an array that is written as a literal, which Spark SQL does not have"
                .to_string(),
        ));
    }

    let contains = function_call(unparser, "array_contains", args)?;
    if matches!(element, Expr::Literal(value, _) if !value.is_null()) {
        return Ok(contains);
    }
    if is_volatile_over(array, &[])? {
        return Err(DataFusionError::NotImplemented(
            "= ANY or <> ALL over an array that is volatile, which the SQL for Databricks would read more than once"
                .to_string(),
        ));
    }

    let not_empty = ast::Expr::BinaryOp {
        left: Box::new(function_call(
            unparser,
            "size",
            std::slice::from_ref(array),
        )?),
        op: ast::BinaryOperator::NotEq,
        right: Box::new(ast::Expr::value(ast::Value::Number("0".to_string(), false))),
    };
    Ok(ast::Expr::Nested(Box::new(ast::Expr::BinaryOp {
        left: Box::new(not_empty),
        op: ast::BinaryOperator::And,
        right: Box::new(contains),
    })))
}

/// A call of the Spark SQL function `name` with `args` in the order given.
fn function_call(
    unparser: &Unparser<'_>,
    name: &str,
    args: &[Expr],
) -> datafusion::error::Result<ast::Expr> {
    let ast_args: Vec<FunctionArg> = args
        .iter()
        .map(|arg| {
            Ok(FunctionArg::Unnamed(FunctionArgExpr::Expr(
                unparser.expr_to_sql(arg)?,
            )))
        })
        .collect::<datafusion::error::Result<Vec<_>>>()?;

    Ok(ast::Expr::Function(Function {
        name: ObjectName(vec![ast::ObjectNamePart::Identifier(Ident::new(name))]),
        args: ast::FunctionArguments::List(ast::FunctionArgumentList {
            duplicate_treatment: None,
            args: ast_args,
            clauses: vec![],
        }),
        filter: None,
        null_treatment: None,
        over: None,
        within_group: vec![],
        parameters: ast::FunctionArguments::None,
        uses_odbc_syntax: false,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::common::TableReference;
    use datafusion::common::{Column, Spans};
    use datafusion::functions_nested::array_has::array_has_udf;
    use datafusion::functions_nested::make_array::make_array_udf;
    use datafusion::logical_expr::expr::ScalarFunction;
    use datafusion::prelude::lit;
    use datafusion::scalar::ScalarValue;
    use datafusion::sql::unparser::Unparser;

    fn create_dialect() -> DatabricksDialect {
        DatabricksDialect::new()
    }

    /// Spark's `TIMESTAMP` holds an instant, and its grammar has no `TIMESTAMP WITH TIME ZONE`.
    #[test]
    fn a_timestamp_literal_with_a_zone_is_cast_to_timestamp() {
        let dialect = create_dialect();
        let unparser = Unparser::new(&dialect);
        for (value, text) in [
            (
                ScalarValue::TimestampSecond(Some(1_757_934_000), Some("+00:00".into())),
                "CAST('2025-09-15T11:00:00+00:00' AS TIMESTAMP)",
            ),
            (
                ScalarValue::TimestampMillisecond(Some(1_757_934_000_123), Some("+01:00".into())),
                "CAST('2025-09-15T12:00:00.123+01:00' AS TIMESTAMP)",
            ),
        ] {
            let sql = unparser
                .expr_to_sql(&Expr::Literal(value, None))
                .expect("unparse")
                .to_string();
            assert_eq!(sql, text);
        }
    }

    #[test]
    fn string_literals_read_back_as_their_value() {
        use util::sql_string_literal::test_support::{
            UNICODE_QUOTE_LITERALS, assert_string_literals, read_spark,
        };

        let dialect = create_dialect();
        let unparser = Unparser::new(&dialect);
        assert_string_literals(
            |expr| unparser.expr_to_sql(expr).expect("unparse").to_string(),
            "`c`",
            UNICODE_QUOTE_LITERALS,
            read_spark,
        );
    }

    #[test]
    fn test_identifier_quote_style() {
        let dialect = create_dialect();
        assert_eq!(dialect.identifier_quote_style("test"), Some('`'));
        assert_eq!(dialect.identifier_quote_style("column_name"), Some('`'));
    }

    #[test]
    fn test_dialect_strings_overrides() -> datafusion::common::Result<()> {
        let dialect = create_dialect();
        let unparser = Unparser::new(&dialect);

        // utf8_cast_dtype: STRING instead of VARCHAR
        let expr = datafusion::logical_expr::cast(
            datafusion::prelude::col("a"),
            datafusion::arrow::datatypes::DataType::Utf8,
        );
        let actual = format!("{}", unparser.expr_to_sql(&expr)?);
        assert_eq!(actual, "CAST(`a` AS STRING)");

        // large_utf8_cast_dtype: STRING instead of TEXT
        let expr = datafusion::logical_expr::cast(
            datafusion::prelude::col("a"),
            datafusion::arrow::datatypes::DataType::LargeUtf8,
        );
        let actual = format!("{}", unparser.expr_to_sql(&expr)?);
        assert_eq!(actual, "CAST(`a` AS STRING)");

        Ok(())
    }

    #[test]
    fn test_interval_style() {
        let dialect = create_dialect();
        assert!(matches!(dialect.interval_style(), IntervalStyle::MySQL));
    }

    #[test]
    fn test_array_has_to_array_contains() {
        let dialect = create_dialect();
        let unparser = Unparser::new(&dialect);

        // Create array_has(make_array(1, 2, 3), 2)
        let array_expr = Expr::ScalarFunction(ScalarFunction::new_udf(
            make_array_udf(),
            vec![lit(1), lit(2), lit(3)],
        ));
        let element_expr = lit(2);

        let args = vec![array_expr, element_expr];

        let result = array_has_to_array_contains(&unparser, &args)
            .expect("should execute successfully")
            .expect("should return expression");

        let result_str = result.to_string();
        assert!(
            result_str.contains("array_contains"),
            "Expected 'array_contains' in result, got: {result_str}"
        );
    }

    #[test]
    fn test_array_has_with_column() {
        let dialect = create_dialect();
        let unparser = Unparser::new(&dialect);

        // Create array_has(column, value)
        let column_expr = Expr::Column(Column {
            relation: Some(TableReference::from("my_table")),
            name: "my_array".to_string(),
            spans: Spans::new(),
        });
        let element_expr = lit("search_value");

        let args = vec![column_expr, element_expr];

        let result = array_has_to_array_contains(&unparser, &args)
            .expect("should execute successfully")
            .expect("should return expression");

        let result_str = result.to_string();
        assert!(
            result_str.contains("array_contains"),
            "Expected 'array_contains' in result, got: {result_str}"
        );
        assert!(
            result_str.contains("my_array"),
            "Expected 'my_array' in result, got: {result_str}"
        );
    }

    #[test]
    fn test_list_has_alias() {
        let dialect = create_dialect();
        let unparser = Unparser::new(&dialect);

        let array_expr = Expr::ScalarFunction(ScalarFunction::new_udf(
            make_array_udf(),
            vec![lit(1), lit(2), lit(3)],
        ));
        let element_expr = lit(2);
        let args = vec![array_expr, element_expr];

        // Verify list_has also maps to array_contains via scalar_function_to_sql_overrides
        let result = dialect
            .scalar_function_to_sql_overrides(&unparser, "list_has", &args)
            .expect("should execute successfully")
            .expect("should return expression");

        let result_str = result.to_string();
        assert!(
            result_str.contains("array_contains"),
            "Expected 'array_contains' in result for list_has, got: {result_str}"
        );
    }

    /// The oracle for the NULL cases is the PostgreSQL manual, "9.25.3. ANY/SOME (array)", and
    /// the Spark SQL reference of `array_contains` and `size`.
    #[test]
    fn eq_any_keeps_the_sql_null_rule() {
        use datafusion::arrow::datatypes::DataType;
        use datafusion::functions_nested::expr_fn::array_eq_any;
        use datafusion::prelude::{coalesce, col, random, when};

        let dialect = create_dialect();
        let unparser = Unparser::new(&dialect);
        let sql = |expr: &Expr| unparser.expr_to_sql(expr).map(|sql| sql.to_string());

        assert_eq!(
            sql(&array_eq_any(col("tags"), lit("a"))).expect("literal element"),
            "array_contains(`tags`, 'a')"
        );
        assert_eq!(
            sql(&!array_eq_any(col("tags"), col("tag"))).expect("nullable element"),
            "NOT (size(`tags`) <> 0 AND array_contains(`tags`, `tag`))"
        );

        // `[1, NULL]` is a syntax error in Spark SQL.
        let literal = ScalarValue::List(ScalarValue::new_list_nullable(
            &[ScalarValue::Int64(Some(1)), ScalarValue::Int64(None)],
            &DataType::Int64,
        ));
        let volatile = when(random().lt(lit(0.5)), col("tags"))
            .end()
            .expect("a volatile array of a column");
        for (array, reason) in [
            (lit(literal.clone()), "literal"),
            (coalesce(vec![col("tags"), lit(literal)]), "literal"),
            (volatile, "more than once"),
        ] {
            let err = sql(&array_eq_any(array, col("x"))).expect_err(reason);
            assert!(
                matches!(&err, DataFusionError::NotImplemented(message)
                    if message.starts_with("= ANY or <> ALL over an array") && message.contains(reason)),
                "{reason}: {err}"
            );
        }
    }

    #[test]
    fn test_unknown_function_returns_none() {
        let dialect = create_dialect();
        let unparser = Unparser::new(&dialect);

        let args = vec![lit(1)];

        let result = dialect
            .scalar_function_to_sql_overrides(&unparser, "unknown_function", &args)
            .expect("should execute successfully");

        assert!(
            result.is_none(),
            "Expected None for unknown function, got: {result:?}"
        );
    }

    #[test]
    fn test_array_has_wrong_arg_count() {
        let dialect = create_dialect();
        let unparser = Unparser::new(&dialect);

        // Only one argument - should fail on the argument count, before the first argument (a
        // non-array literal, which has its own error) is inspected.
        let args = vec![lit(1)];

        let err = array_has_to_array_contains(&unparser, &args)
            .expect_err("Expected error for wrong argument count");
        assert!(
            matches!(
                &err,
                DataFusionError::Plan(message)
                    if message == "array_has requires exactly 2 arguments, got 1"
            ),
            "a one-argument array_has must be rejected for its argument count, got: {err:?}"
        );
    }

    #[test]
    fn test_array_has_literal_non_array_errors() {
        let dialect = create_dialect();
        let unparser = Unparser::new(&dialect);

        let args = vec![lit(1), lit(2)];

        let result = array_has_to_array_contains(&unparser, &args);
        assert!(
            result
                .expect_err("expected error for non-array literal")
                .to_string()
                .contains("first argument must be an array literal or column")
        );
    }

    #[test]
    fn test_array_has_with_null_element() {
        let dialect = create_dialect();
        let unparser = Unparser::new(&dialect);

        let column_expr = Expr::Column(Column {
            relation: Some(TableReference::from("my_table")),
            name: "my_array".to_string(),
            spans: Spans::new(),
        });
        let null_expr = Expr::Literal(ScalarValue::Null, None);

        let args = vec![column_expr, null_expr];

        let result = array_has_to_array_contains(&unparser, &args)
            .expect("should execute successfully")
            .expect("should return expression");

        let result_str = result.to_string();
        assert!(result_str.contains("array_contains"));
        assert!(result_str.contains("NULL"));
    }

    #[test]
    fn test_array_has_identifier_quoting() {
        let dialect = create_dialect();
        let unparser = Unparser::new(&dialect);

        let column_expr = Expr::Column(Column {
            relation: Some(TableReference::from("my-db")),
            name: "array col".to_string(),
            spans: Spans::new(),
        });
        let element_expr = lit(2);
        let args = vec![column_expr, element_expr];

        let result = array_has_to_array_contains(&unparser, &args)
            .expect("should execute successfully")
            .expect("should return expression");

        let result_str = result.to_string();
        assert!(result_str.contains("array_contains"));
        assert!(
            result_str.contains("`array col`"),
            "Expected backtick quoting, got: {result_str}"
        );
    }

    #[test]
    fn strpos_is_sent_as_instr() {
        let dialect = create_dialect();
        let expr = datafusion::prelude::strpos(datafusion::prelude::col("a"), lit("x"));
        let sql = Unparser::new(&dialect)
            .expr_to_sql(&expr)
            .expect("unparse")
            .to_string();
        assert_eq!(sql, "instr(`a`, 'x')");
    }

    #[test]
    fn test_scalar_function_override_integration() {
        let dialect = create_dialect();
        let unparser = Unparser::new(&dialect);

        // Create an array_has scalar function expression
        let array_has_expr = Expr::ScalarFunction(ScalarFunction::new_udf(
            array_has_udf(),
            vec![
                Expr::ScalarFunction(ScalarFunction::new_udf(
                    make_array_udf(),
                    vec![lit(1), lit(2), lit(3)],
                )),
                lit(2),
            ],
        ));

        // Convert to SQL using the unparser with our dialect
        let sql_str = unparser
            .expr_to_sql(&array_has_expr)
            .expect("to convert expr to sql")
            .to_string();
        assert_eq!(
            sql_str, "array_contains([1, 2, 3], 2)",
            "Expected full SQL string match"
        );
    }
}
