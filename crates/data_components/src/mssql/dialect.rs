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

//! MSSQL (T-SQL) dialect for `DataFusion` unparser.

use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::common::{ScalarValue, TableReference, plan_err};
use datafusion::error::Result;
use datafusion::prelude::{Expr, lit};
use datafusion::sql::sqlparser::ast::{self, ExactNumberInfo, Ident, ObjectName};
use datafusion::sql::sqlparser::tokenizer::Span;
use datafusion::sql::unparser::Unparser;
use datafusion::sql::unparser::dialect::Dialect;

/// Microsoft SQL Server dialect for T-SQL compatibility.
///
/// - Quotes every identifier with `"`.
/// - For SQL that holds casts or functions: uses `FLOAT` for Float64 instead of the default
///   `DOUBLE`, and remaps `substr` to T-SQL's `SUBSTRING`.
#[derive(Debug, Default)]
pub struct MsSqlDialect {}

impl MsSqlDialect {
    #[must_use]
    pub fn new() -> Self {
        Self {}
    }
}

impl Dialect for MsSqlDialect {
    /// Every identifier is quoted: an unquoted `user` or `order` is a T-SQL keyword or function.
    fn identifier_quote_style(&self, _: &str) -> Option<char> {
        Some('"')
    }

    /// Not measured for SQL Server, so answered conservatively: the trait default
    /// (`true`) lets the unparser read a volatile projection output through a derived
    /// table, and an engine that expands the derived table and evaluates the
    /// expression again for the predicate — as `SQLite` and `MySQL` do — returns rows the
    /// predicate excluded. Refusing that shape costs the pushdown and never a row;
    /// flip this once a run against SQL Server shows the value is fixed.
    fn derived_table_evaluates_volatile_outputs_once(&self) -> bool {
        false
    }

    fn float64_ast_dtype(&self) -> ast::DataType {
        ast::DataType::Float(ExactNumberInfo::None)
    }

    fn scalar_function_to_sql_overrides(
        &self,
        unparser: &Unparser,
        func_name: &str,
        args: &[Expr],
    ) -> Result<Option<ast::Expr>> {
        match func_name {
            "substr" => substr_to_substring(unparser, args),
            _ => Ok(None),
        }
    }
}

/// Writes `filter` as a T-SQL condition.
///
/// T-SQL has no boolean literal. The optimizer leaves one in a filter it has already pushed to the
/// scan when it simplifies it, such as `'s' = 's'` from a constant column of a `UNION ALL` branch.
pub(crate) fn filter_to_sql(filter: &Expr) -> Result<String> {
    let filter = filter
        .clone()
        .transform_up(|expr| {
            Ok(match expr {
                Expr::Literal(ScalarValue::Boolean(value), _) => {
                    let right = match value {
                        Some(true) => ScalarValue::Int32(Some(1)),
                        Some(false) => ScalarValue::Int32(Some(0)),
                        None => ScalarValue::Int32(None),
                    };
                    Transformed::yes(lit(1).eq(lit(right)))
                }
                expr => Transformed::no(expr),
            })
        })?
        .data;
    Ok(Unparser::new(&MsSqlDialect::new())
        .expr_to_sql(&filter)?
        .to_string())
}

/// Quotes `name` as a T-SQL identifier. tiberius logs in as an ODBC client, so SQL Server sets
/// `QUOTED_IDENTIFIER ON`.
pub(crate) fn quote_identifier(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

/// Quotes each part of `table` as a T-SQL identifier.
pub(crate) fn quote_table_reference(table: &TableReference) -> String {
    match table {
        TableReference::Bare { table } => quote_identifier(table),
        TableReference::Partial { schema, table } => {
            format!("{}.{}", quote_identifier(schema), quote_identifier(table))
        }
        TableReference::Full {
            catalog,
            schema,
            table,
        } => format!(
            "{}.{}.{}",
            quote_identifier(catalog),
            quote_identifier(schema),
            quote_identifier(table)
        ),
    }
}

/// Converts `DataFusion`'s `substr(str, start[, len])` to T-SQL's `SUBSTRING(str, start, len)`.
///
/// T-SQL `SUBSTRING` requires 3 arguments on SQL Server 2022 and earlier; the
/// `length` parameter became optional only in SQL Server 2025+. For broad
/// compatibility, the 2-argument form is translated to
/// `SUBSTRING(str, start, 2147483647)` using SQL Server's `INT` maximum.
/// `SUBSTRING` clamps internally so the result is the rest of the string.
///
/// **Why not `LEN(str)`?** `LEN()` strips trailing spaces, which would silently
/// truncate results for strings ending in blanks — violating data correctness.
fn substr_to_substring(unparser: &Unparser, args: &[Expr]) -> Result<Option<ast::Expr>> {
    let mut sql_args: Vec<ast::FunctionArg> = args
        .iter()
        .map(|arg| {
            Ok(ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Expr(
                unparser.expr_to_sql(arg)?,
            )))
        })
        .collect::<Result<Vec<_>>>()?;

    match sql_args.len() {
        2 => {
            // Append SQL Server INT max as the length so SUBSTRING returns the
            // rest of the string. This is safe across all SQL Server versions.
            sql_args.push(ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Expr(
                ast::Expr::Value(ast::Value::Number("2147483647".to_string(), false).into()),
            )));
        }
        3 => {} // already has all three arguments
        n => {
            return plan_err!("substr expects 2 or 3 arguments, got {n}");
        }
    }

    Ok(Some(ast::Expr::Function(ast::Function {
        name: ObjectName::from(vec![Ident {
            value: "SUBSTRING".to_string(),
            quote_style: None,
            span: Span::empty(),
        }]),
        args: ast::FunctionArguments::List(ast::FunctionArgumentList {
            duplicate_treatment: None,
            args: sql_args,
            clauses: vec![],
        }),
        filter: None,
        null_treatment: None,
        over: None,
        within_group: vec![],
        parameters: ast::FunctionArguments::None,
        uses_odbc_syntax: false,
    })))
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::prelude::{col, lit};
    use datafusion::sql::unparser::Unparser;

    fn create_dialect() -> MsSqlDialect {
        MsSqlDialect::new()
    }

    #[test]
    fn every_identifier_is_quoted() -> Result<()> {
        let dialect = create_dialect();
        let unparser = Unparser::new(&dialect);
        let sql = unparser
            .expr_to_sql(&col("user").eq(lit("dbo")).and(col("a\"b").gt(lit(1))))?
            .to_string();
        assert_eq!(sql, r#"(("user" = 'dbo') AND ("a""b" > 1))"#);
        assert_eq!(
            quote_table_reference(&TableReference::partial("dbo", "order")),
            r#""dbo"."order""#
        );
        assert_eq!(quote_table_reference(&TableReference::bare("t")), r#""t""#);
        assert_eq!(
            quote_table_reference(&TableReference::full("db", "dbo", "t")),
            r#""db"."dbo"."t""#
        );
        assert_eq!(quote_identifier("my col"), r#""my col""#);
        assert_eq!(quote_identifier("a\"b"), r#""a""b""#);
        Ok(())
    }

    #[test]
    fn a_boolean_literal_is_written_as_a_condition() -> Result<()> {
        let null = || lit(ScalarValue::Boolean(None));
        for (filter, sql) in [
            (lit(true), "(1 = 1)"),
            (lit(false), "(1 = 0)"),
            (null(), "(1 = NULL)"),
            (
                col("a").gt(lit(2)).or(lit(false)),
                r#"(("a" > 2) OR (1 = 0))"#,
            ),
            (Expr::Not(Box::new(null())), "NOT (1 = NULL)"),
        ] {
            assert_eq!(filter_to_sql(&filter)?, sql);
        }
        Ok(())
    }

    /// Pinned so a trait default cannot quietly re-enable the scope: SQL Server has
    /// not been measured to fix a volatile value inside a derived table, and the
    /// unparser refuses the shape on a dialect that answers `false` here.
    #[test]
    fn test_derived_table_is_not_trusted_to_fix_a_volatile_value() {
        assert!(
            !create_dialect().derived_table_evaluates_volatile_outputs_once(),
            "MsSqlDialect must opt out until SQL Server is measured to evaluate the value once"
        );
    }

    #[test]
    fn test_float64_cast() -> Result<()> {
        let dialect = create_dialect();
        let unparser = Unparser::new(&dialect);

        let expr = datafusion::logical_expr::cast(
            col("a"),
            datafusion::arrow::datatypes::DataType::Float64,
        );
        let sql = unparser.expr_to_sql(&expr)?.to_string();
        assert_eq!(sql, r#"CAST("a" AS FLOAT)"#);
        Ok(())
    }

    #[test]
    fn test_substr_to_substring() -> Result<()> {
        let dialect = create_dialect();
        let unparser = Unparser::new(&dialect);

        let args = vec![col("name"), lit(1i64), lit(3i64)];
        let result = dialect
            .scalar_function_to_sql_overrides(&unparser, "substr", &args)?
            .expect("should return Some for substr");

        let sql = result.to_string();
        assert_eq!(sql, r#"SUBSTRING("name", 1, 3)"#);
        Ok(())
    }

    #[test]
    fn test_substr_two_args_appends_max_length() -> Result<()> {
        let dialect = create_dialect();
        let unparser = Unparser::new(&dialect);

        let args = vec![col("name"), lit(2i64)];
        let result = dialect
            .scalar_function_to_sql_overrides(&unparser, "substr", &args)?
            .expect("should return Some for substr");

        let sql = result.to_string();
        assert_eq!(sql, r#"SUBSTRING("name", 2, 2147483647)"#);
        Ok(())
    }

    #[test]
    fn test_unknown_function_returns_none() -> Result<()> {
        let dialect = create_dialect();
        let unparser = Unparser::new(&dialect);

        let args = vec![col("a")];
        let result = dialect.scalar_function_to_sql_overrides(&unparser, "some_other_fn", &args)?;

        assert!(result.is_none());
        Ok(())
    }
}
