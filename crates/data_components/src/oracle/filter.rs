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

//! Which filters Oracle evaluates to the same rows as `DataFusion`.

use arrow::datatypes::{DataType, Schema};
use datafusion::{
    common::ScalarValue,
    logical_expr::{Operator, TableProviderFilterPushDown},
    prelude::Expr,
    sql::unparser::Unparser,
};

use crate::oracle::execution_plan::OracleExecPlan;

/// Only a comparison of columns and literals is pushed. Anything computed stays in `DataFusion`:
/// Oracle has no integer division (`3 / 2` is 1.5), reads `''` as NULL, and lacks or names
/// differently many of the operators, functions and types that `DataFusion` writes.
pub(super) fn classify_filter(filter: &Expr, schema: &Schema) -> TableProviderFilterPushDown {
    let Expr::BinaryExpr(comparison) = filter else {
        return TableProviderFilterPushDown::Unsupported;
    };
    if matches!(
        comparison.op,
        Operator::Eq | Operator::Lt | Operator::LtEq | Operator::Gt | Operator::GtEq
    ) && is_pushable_operand(&comparison.left, schema)
        && is_pushable_operand(&comparison.right, schema)
        && has_oracle_sql(filter)
    {
        TableProviderFilterPushDown::Exact
    } else {
        TableProviderFilterPushDown::Unsupported
    }
}

/// `scan` writes the filter with this dialect.
fn has_oracle_sql(filter: &Expr) -> bool {
    Unparser::new(&OracleExecPlan::dialect())
        .expr_to_sql(filter)
        .is_ok()
}

fn is_pushable_operand(expr: &Expr, schema: &Schema) -> bool {
    match expr {
        Expr::Column(_) => is_comparable_column(expr, schema),
        // `DataFusion` compares a number with a fractional literal as `DOUBLE`.
        Expr::Cast(cast) => {
            *cast.field.data_type() == DataType::Float64
                && column_type(&cast.expr, schema).is_some_and(DataType::is_numeric)
        }
        Expr::Literal(value, _) => is_pushable_literal(value),
        _ => false,
    }
}

fn column_type<'a>(expr: &Expr, schema: &'a Schema) -> Option<&'a DataType> {
    let Expr::Column(column) = expr else {
        return None;
    };
    schema
        .field_with_name(column.name())
        .ok()
        .map(arrow::datatypes::Field::data_type)
}

/// Oracle cannot compare LOBs (`ORA-22848`).
fn is_comparable_column(expr: &Expr, schema: &Schema) -> bool {
    column_type(expr, schema)
        .is_some_and(|t| !matches!(t, DataType::LargeUtf8 | DataType::LargeBinary))
}

/// A literal Oracle reads as the same value. Date and time literals are not among them
/// (<https://github.com/spiceai/spiceai/issues/6325>).
fn is_pushable_literal(value: &ScalarValue) -> bool {
    match value {
        ScalarValue::Utf8(Some(text))
        | ScalarValue::LargeUtf8(Some(text))
        | ScalarValue::Utf8View(Some(text)) => !text.is_empty(),
        ScalarValue::Int8(Some(_))
        | ScalarValue::Int16(Some(_))
        | ScalarValue::Int32(Some(_))
        | ScalarValue::Int64(Some(_))
        | ScalarValue::UInt8(Some(_))
        | ScalarValue::UInt16(Some(_))
        | ScalarValue::UInt32(Some(_))
        | ScalarValue::UInt64(Some(_))
        | ScalarValue::Decimal128(Some(_), _, _) => true,
        ScalarValue::Float32(Some(value)) => is_number(f64::from(*value)),
        ScalarValue::Float64(Some(value)) => is_number(*value),
        _ => false,
    }
}

/// A float is written without an exponent, and Oracle reads that as a `NUMBER`, which keeps 38
/// digits.
fn is_number(value: f64) -> bool {
    let digits = value.abs().to_string().replace('.', "");
    digits.len() <= 38 && digits.bytes().all(|b| b.is_ascii_digit())
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::datatypes::{Field, TimeUnit};
    use datafusion::{
        logical_expr::cast,
        prelude::{col, lit},
    };

    fn is_pushed(filter: &Expr) -> bool {
        let schema = Schema::new(vec![
            Field::new("n", DataType::Int64, true),
            Field::new("d", DataType::Decimal128(38, 20), true),
            Field::new("f", DataType::Float64, true),
            Field::new("s", DataType::Utf8, true),
            Field::new("s2", DataType::Utf8, true),
            Field::new("clob", DataType::LargeUtf8, true),
            Field::new("dt", DataType::Timestamp(TimeUnit::Second, None), true),
            Field::new("dt2", DataType::Timestamp(TimeUnit::Second, None), true),
        ]);
        classify_filter(filter, &schema) == TableProviderFilterPushDown::Exact
    }

    #[test]
    fn comparisons_of_columns_and_literals_are_pushed() {
        for filter in [
            col("n").eq(lit(3_i64)),
            lit(3_i64).lt(col("n")),
            col("d").gt_eq(lit(ScalarValue::Decimal128(Some(5), 3, 2))),
            cast(col("d"), DataType::Float64).gt(lit(2.8)),
            col("f").lt_eq(lit(0.1)),
            col("s").eq(lit("a")),
            col("s").lt(col("s2")),
            col("dt").gt(col("dt2")),
        ] {
            assert!(is_pushed(&filter), "{filter}");
        }
    }

    #[test]
    fn a_filter_oracle_reads_differently_stays_in_datafusion() {
        for filter in [
            // 3 / 2 is 1 here and 1.5 in Oracle.
            (col("n") / lit(2_i64)).eq(lit(1_i64)),
            (col("n") % lit(2_i64)).eq(lit(1_i64)),
            // Oracle reads '' as NULL, so this would match nothing.
            col("s").gt(lit("")),
            col("clob").eq(lit("a")),
            cast(col("n"), DataType::Utf8).eq(lit("3")),
            cast(col("s"), DataType::Float64).eq(lit(3.0)),
            col("n").eq(lit(ScalarValue::Int64(None))),
            col("dt").gt(lit(ScalarValue::TimestampSecond(Some(0), None))),
            col("f").lt(lit(1e300)),
            col("f").gt(lit(1e-300)),
            col("f").eq(lit(f64::NAN)),
            col("f").lt(lit(f64::INFINITY)),
            col("n").not_eq(lit(3_i64)),
            col("n").eq(lit(3_i64)).or(col("n").eq(lit(4_i64))),
        ] {
            assert!(!is_pushed(&filter), "{filter}");
        }
    }

    /// Oracle has no `= ANY` over an array, so a filter with one inside is not promised.
    #[test]
    fn a_filter_without_oracle_sql_is_not_pushed() {
        use crate::sql_expr::test_plans;
        use datafusion::logical_expr::when;

        let schema = test_plans::schema();
        assert_eq!(
            classify_filter(&test_plans::plain(), &schema),
            TableProviderFilterPushDown::Exact
        );
        let nested = when(test_plans::eq_any(), lit(1_i64))
            .otherwise(lit(0_i64))
            .expect("case")
            .eq(lit(1_i64));
        assert_eq!(
            classify_filter(&nested, &schema),
            TableProviderFilterPushDown::Unsupported
        );
    }
}
