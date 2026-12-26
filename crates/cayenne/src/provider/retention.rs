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

//! Time-based retention filter builder for Cayenne tables.
//!
//! The implementation is based on the shared timestamp filter converter,
//! ensuring correct type handling for retention filters across
//! supported time column types.

use arrow_schema::SchemaRef;
use datafusion::logical_expr::utils::{
    conjunction, disjunction, split_binary_owned, split_conjunction_owned,
};
use datafusion::logical_expr::{BinaryExpr, Expr, Operator, binary_expr, lit};
use datafusion_common::ScalarValue;
use snafu::prelude::*;
use util::timestamp_filter::{
    TimestampFormat, convert_timestamp_expr, data_type_to_timestamp_format, date_comparison,
};

/// Errors from [`TimeRetentionFilterBuilder`] construction.
#[derive(Debug, Snafu)]
pub enum Error {
    /// The specified time column was not found in the table schema.
    #[snafu(display("Time column '{time_column}' not found in schema"))]
    ColumnNotFound {
        /// Name of the missing column.
        time_column: String,
    },

    /// The time column's data type is not supported for retention filtering.
    #[snafu(display(
        "Unsupported data type '{data_type}' for time-based retention on column '{time_column}'. Expected Timestamp, Date, string (ISO 8601), or a number column with a unix `time_format` (`unix_seconds`, `unix_millis`, `unix_nanos`)"
    ))]
    UnsupportedDataType {
        /// Name of the column with the unsupported type.
        time_column: String,
        /// The unsupported Arrow data type.
        data_type: arrow_schema::DataType,
    },

    /// The retention filter expression could not be parsed.
    #[snafu(display("Failed to parse retention filter expression: {detail}"))]
    ExpressionParse {
        /// Description of the parse failure.
        detail: String,
    },
}

/// Result type for [`TimeRetentionFilterBuilder`] operations.
pub type Result<T, E = Error> = std::result::Result<T, E>;

impl From<Error> for datafusion_common::DataFusionError {
    fn from(error: Error) -> Self {
        Self::External(Box::new(error))
    }
}

/// Configuration for constructing time-based retention filter.
///
/// It holds nothing of the time column's type: each filter is written for the
/// schema it is asked for, so a table whose time column is widened while it
/// is open keeps its rows by a filter of the type the column has.
#[derive(Debug, Clone)]
pub struct TimeRetentionFilterBuilder {
    /// Retention period in seconds.
    retention_seconds: u64,
    /// Name of the time column used for retention filtering.
    column_name: String,
    /// The divisor from nanoseconds to the unit of a time column that holds
    /// unix-epoch numbers.
    unix_timestamp_scale: Option<u128>,
    /// The time the cutoff is counted back from, in place of the clock.
    #[cfg(test)]
    now_nanos: Option<i64>,
    /// The filter [`Self::keep_filter`] answers with, in place of the one it
    /// builds.
    #[cfg(test)]
    keep: Option<Expr>,
}

impl TimeRetentionFilterBuilder {
    /// Create a new builder from schema and configuration.
    ///
    /// # Errors
    ///
    /// Returns an error if the column is not found in the schema or its data
    /// type is not supported for retention filtering.
    pub fn try_new(
        time_column: impl Into<String>,
        retention_seconds: u64,
        schema: &SchemaRef,
    ) -> Result<Self> {
        Self::try_new_with_unix_scale(time_column, retention_seconds, schema, None)
    }

    /// Like [`Self::try_new`], and also accepts an integer or float time column
    /// holding unix-epoch values. `unix_timestamp_scale` is the divisor from
    /// nanoseconds to the column's unit (`1` for nanoseconds).
    ///
    /// # Errors
    ///
    /// Returns an error if the column is not found in the schema or its data
    /// type is not supported for retention filtering.
    pub fn try_new_with_unix_scale(
        time_column: impl Into<String>,
        retention_seconds: u64,
        schema: &SchemaRef,
        unix_timestamp_scale: Option<u128>,
    ) -> Result<Self> {
        let builder = Self {
            retention_seconds,
            column_name: time_column.into(),
            unix_timestamp_scale,
            #[cfg(test)]
            now_nanos: None,
            #[cfg(test)]
            keep: None,
        };
        builder.time_format(schema)?;
        Ok(builder)
    }

    /// The type of the time column in `schema`, and the format a filter on it
    /// is written for.
    fn time_format<'a>(
        &self,
        schema: &'a arrow_schema::Schema,
    ) -> Result<(&'a arrow_schema::DataType, TimestampFormat)> {
        let field = schema
            .column_with_name(&self.column_name)
            .map(|(_idx, f)| f)
            .context(ColumnNotFoundSnafu {
                time_column: &self.column_name,
            })?;
        let time_format =
            data_type_to_timestamp_format(field.data_type(), self.unix_timestamp_scale)
                .with_context(|| UnsupportedDataTypeSnafu {
                    time_column: &self.column_name,
                    data_type: field.data_type().clone(),
                })?;
        Ok((field.data_type(), time_format))
    }

    /// Counts the cutoff back from `now_nanos`, not from the clock, so a test
    /// can write a row at the cutoff.
    #[cfg(test)]
    #[must_use]
    pub(crate) fn at(mut self, now_nanos: i64) -> Self {
        self.now_nanos = Some(now_nanos);
        self
    }

    /// Answers [`Self::keep_filter`] with `keep`, so a test can give a table
    /// a filter that cannot be evaluated.
    #[cfg(test)]
    #[must_use]
    pub(crate) fn answering(mut self, keep: Expr) -> Self {
        self.keep = Some(keep);
        self
    }

    /// Returns the name of the time column used for retention filtering.
    #[must_use]
    pub fn column_name(&self) -> &str {
        &self.column_name
    }

    /// Build a **keep** filter: `col >= cutoff OR col IS NULL` (rows to retain at
    /// scan time).
    ///
    /// The `OR col IS NULL` disjunct keeps NULL-timestamp rows VISIBLE, matching
    /// the delete side, which never removes them: the per-row delete predicate
    /// `col < cutoff` is NULL (not matched) for a NULL timestamp, and the
    /// whole-file drop predicate `max(col) < threshold` is false when the file's
    /// max is NULL/absent. Without the disjunct, `NULL >= cutoff` is NULL under
    /// three-valued logic, so the read path would permanently hide rows retention
    /// never reclaims — violating the documented contract that NULL-timestamp rows
    /// are retained (`crates/runtime/src/accelerated_table/retention.rs`).
    ///
    /// A `Date32` or `Date64` column is compared with a date of its own type
    /// ([`date_comparison`]), so the filter casts nothing: it has an answer
    /// for a date no nanosecond timestamp holds, and the statistics of a file
    /// are compared as they are stored.
    ///
    /// The filter is written for the type the time column has in `schema`, the
    /// stored schema the caller plans with.
    ///
    /// # Errors
    ///
    /// Returns an error if `schema` has no time column or one of a type that
    /// is not supported for retention filtering.
    pub fn keep_filter(&self, schema: &arrow_schema::Schema) -> Result<Expr> {
        #[cfg(test)]
        if let Some(keep) = &self.keep {
            return Ok(keep.clone());
        }
        let (time_type, time_format) = self.time_format(schema)?;
        let cutoff_nanos = self.cutoff_nanos();
        Ok(
            date_comparison(&self.column_name, time_type, cutoff_nanos, Operator::GtEq)
                .unwrap_or_else(|| {
                    convert_timestamp_expr(
                        cutoff_nanos,
                        &self.column_name,
                        &time_format,
                        Operator::GtEq,
                    )
                })
                .or(datafusion::logical_expr::ident(&self.column_name).is_null()),
        )
    }

    /// Compute the cutoff timestamp in nanoseconds: `now() - retention_seconds`,
    /// negative when the retention period reaches before 1970.
    fn cutoff_nanos(&self) -> i128 {
        let now_nanos = chrono::Utc::now().timestamp_nanos_opt().unwrap_or(i64::MAX);
        #[cfg(test)]
        let now_nanos = self.now_nanos.unwrap_or(now_nanos);
        let retention_nanos = i128::from(self.retention_seconds).saturating_mul(1_000_000_000);
        i128::from(now_nanos).saturating_sub(retention_nanos)
    }
}

/// The filter that holds for the rows `filter` is not TRUE for.
///
/// It is `filter IS NOT TRUE`, written without that test where `filter` is
/// built of comparisons, null tests, `AND` and `OR`: a delete's scan evaluates
/// those itself and skips the files and chunks whose statistics rule them out,
/// while it reads every row to evaluate `IS NOT TRUE`. A part of `filter` of
/// another kind stays `<part> IS NOT TRUE`.
///
/// Each step is an identity of three-valued logic:
/// - `(a OR b) IS NOT TRUE` is `(a IS NOT TRUE) AND (b IS NOT TRUE)`, and
///   `(a AND b) IS NOT TRUE` is `(a IS NOT TRUE) OR (b IS NOT TRUE)`.
/// - `(x IS NULL) IS NOT TRUE` is `x IS NOT NULL`, and the reverse.
/// - A comparison is NULL where an operand is, and elsewhere the opposite of
///   the reverse comparison: `(x >= y) IS NOT TRUE` is
///   `x < y OR x IS NULL OR y IS NULL`.
/// - Where a conjunct is `x IS NOT NULL`, `x IS NULL` holds for no row the
///   conjunction holds for, so the other conjuncts lose it from their
///   disjunctions.
///
/// The filter a scan keeps rows by, `time >= cutoff OR time IS NULL`, gives
/// `time < cutoff AND time IS NOT NULL`.
pub(crate) fn not_true(filter: Expr) -> Expr {
    let conjuncts = split_conjunction_owned(not_true_of(filter));
    let never_null: Vec<Expr> = conjuncts
        .iter()
        .filter_map(|conjunct| match conjunct {
            Expr::IsNotNull(operand) => Some(operand.as_ref().clone()),
            _ => None,
        })
        .collect();
    let conjuncts = conjuncts.into_iter().map(|conjunct| {
        let disjuncts = split_binary_owned(conjunct, Operator::Or)
            .into_iter()
            .filter(|disjunct| {
                !matches!(disjunct, Expr::IsNull(operand) if never_null.contains(operand))
            });
        disjunction(disjuncts).unwrap_or_else(|| lit(false))
    });
    conjunction(conjuncts).unwrap_or_else(|| lit(true))
}

/// [`not_true`] before a null test beside its opposite is dropped.
fn not_true_of(filter: Expr) -> Expr {
    match filter {
        Expr::BinaryExpr(BinaryExpr {
            left,
            op: Operator::Or,
            right,
        }) => not_true_of(*left).and(not_true_of(*right)),
        Expr::BinaryExpr(BinaryExpr {
            left,
            op: Operator::And,
            right,
        }) => not_true_of(*left).or(not_true_of(*right)),
        Expr::BinaryExpr(BinaryExpr { left, op, right }) => match reverse_comparison(op) {
            Some(reverse) => [*left.clone(), *right.clone()]
                .into_iter()
                // A literal that is not NULL is never NULL; any other operand
                // may be, a NULL literal included.
                .filter(|operand| !matches!(operand, Expr::Literal(value, _) if !value.is_null()))
                .fold(binary_expr(*left, reverse, *right), |not_true, operand| {
                    not_true.or(operand.is_null())
                }),
            None => Expr::IsNotTrue(Box::new(binary_expr(*left, op, *right))),
        },
        Expr::IsNull(operand) => Expr::IsNotNull(operand),
        Expr::IsNotNull(operand) => Expr::IsNull(operand),
        other => Expr::IsNotTrue(Box::new(other)),
    }
}

/// The comparison that holds for exactly the operands `op` does not hold for,
/// none of them NULL. `None` for an operator that is not one of the six
/// comparisons.
fn reverse_comparison(op: Operator) -> Option<Operator> {
    match op {
        Operator::Eq => Some(Operator::NotEq),
        Operator::NotEq => Some(Operator::Eq),
        Operator::Lt => Some(Operator::GtEq),
        Operator::LtEq => Some(Operator::Gt),
        Operator::Gt => Some(Operator::LtEq),
        Operator::GtEq => Some(Operator::Lt),
        _ => None,
    }
}

/// Comparison operators valid for retention filter expressions.
const RETENTION_COMPARISON_OPS: [Operator; 4] =
    [Operator::Lt, Operator::LtEq, Operator::Gt, Operator::GtEq];

/// Extract column name and threshold from a simplified retention filter expression.
///
/// Expects the expression to be a binary comparison of the form
/// `column {<,<=,>,>=} literal` (after simplification). Returns
/// `(column_name, operator, threshold_scalar)` on success.
///
/// # Errors
///
/// Returns an error if:
/// - The expression is not a binary comparison.
/// - The left side is not a column reference.
/// - The right side is not a scalar literal.
/// - The operator is not a supported comparison (`<`, `<=`, `>`, `>=`).
pub(crate) fn extract_retention_column_and_threshold(
    expr: &Expr,
) -> Result<(String, Operator, ScalarValue)> {
    let Expr::BinaryExpr(BinaryExpr { left, op, right }) = expr else {
        return Err(Error::ExpressionParse {
            detail: format!("Expected a binary expression for retention filter, got: {expr}"),
        });
    };

    if !RETENTION_COMPARISON_OPS.contains(op) {
        return Err(Error::ExpressionParse {
            detail: format!(
                "Unsupported operator '{op}' in retention filter. Expected one of: <, <=, >, >="
            ),
        });
    }

    let col_name = match left.as_ref() {
        Expr::Column(c) => c.name.clone(),
        other => {
            return Err(Error::ExpressionParse {
                detail: format!(
                    "Expected column reference on left side of retention filter, got: {other}"
                ),
            });
        }
    };

    let threshold = match right.as_ref() {
        Expr::Literal(scalar, _) => scalar.clone(),
        other => {
            return Err(Error::ExpressionParse {
                detail: format!(
                    "Expected scalar literal on right side of retention filter, got: {other}"
                ),
            });
        }
    };

    Ok((col_name, *op, threshold))
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::datatypes::{DataType, Field, Schema, TimeUnit};
    use datafusion::logical_expr::col;
    use std::sync::Arc;

    #[test]
    fn test_keep_filter_timestamp_utc() {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "event_time",
            DataType::Timestamp(TimeUnit::Nanosecond, Some("UTC".into())),
            false,
        )]));

        let builder = TimeRetentionFilterBuilder::try_new("event_time", 60, &schema)
            .expect("should create builder for Timestamp(ns, UTC)");
        let filter = builder.keep_filter(&schema).expect("keep filter");

        let filter_str = format!("{filter}");
        assert!(
            filter_str.contains("event_time"),
            "filter should reference event_time: {filter_str}"
        );
        assert!(
            filter_str.contains("IS NULL"),
            "keep filter must retain NULL-timestamp rows via an `IS NULL` disjunct: {filter_str}"
        );
    }

    /// [`not_true`] holds for exactly the rows `IS NOT TRUE` holds for, which
    /// `DataFusion` evaluates here for both: for the filter a scan keeps rows by,
    /// on each kind of time column a retention period accepts, over a time
    /// before the cutoff, one after it and none; and for filters of other
    /// shapes, with a NULL on either side of a comparison.
    #[tokio::test]
    async fn not_true_holds_for_the_rows_is_not_true_holds_for() {
        use arrow::array::{
            Array, BooleanArray, Float64Array, Int64Array, StringArray, TimestampMicrosecondArray,
        };
        use arrow::record_batch::RecordBatch;
        use datafusion::prelude::SessionContext;
        use datafusion_common::tree_node::TreeNode;

        // 2000-01-01, 2100-01-01 and no time.
        let (old, future) = (946_684_800_i64, 4_102_444_800_i64);
        let schema = Arc::new(Schema::new(vec![
            Field::new(
                "ts",
                DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
                true,
            ),
            Field::new("secs", DataType::Int64, true),
            Field::new("fraction", DataType::Float64, true),
            Field::new("text", DataType::Utf8, true),
            Field::new("n", DataType::Int64, true),
        ]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(
                    TimestampMicrosecondArray::from(vec![
                        Some(old * 1_000_000),
                        Some(future * 1_000_000),
                        None,
                        Some(old * 1_000_000),
                    ])
                    .with_timezone("UTC"),
                ),
                Arc::new(Int64Array::from(vec![Some(old), Some(future), None, None])),
                Arc::new(Float64Array::from(vec![
                    Some(0.5),
                    Some(f64::NAN),
                    None,
                    Some(4_102_444_800.5),
                ])),
                Arc::new(StringArray::from(vec![
                    Some("2000-01-01T00:00:00Z"),
                    Some("2100-01-01T00:00:00Z"),
                    None,
                    Some("2100-01-01T00:00:00Z"),
                ])),
                Arc::new(Int64Array::from(vec![Some(1), None, Some(3), Some(4)])),
            ],
        )
        .expect("batch");

        let seconds = Some(1_000_000_000);
        let keep = |column: &str, scale| {
            let builder =
                TimeRetentionFilterBuilder::try_new_with_unix_scale(column, 3600, &schema, scale)
                    .expect("builder");
            util::expr::simplify_expr(builder.keep_filter(&schema).expect("keep filter"), &schema)
                .expect("simplified")
        };
        let kept_by_time = [
            keep("ts", None),
            keep("secs", seconds),
            keep("fraction", seconds),
            keep("text", None),
        ];
        for filter in &kept_by_time {
            assert!(
                !not_true(filter.clone())
                    .exists(|part| Ok(matches!(part, Expr::IsNotTrue(_))))
                    .expect("walked"),
                "a scan evaluates every part of {}",
                not_true(filter.clone())
            );
        }
        let Expr::BinaryExpr(BinaryExpr {
            left: after_cutoff, ..
        }) = &kept_by_time[0]
        else {
            panic!("the filter is a disjunction: {}", kept_by_time[0]);
        };
        let Expr::BinaryExpr(BinaryExpr { right: cutoff, .. }) = after_cutoff.as_ref() else {
            panic!("the filter compares the time: {after_cutoff}");
        };
        assert_eq!(
            not_true(kept_by_time[0].clone()),
            col("ts")
                .lt(cutoff.as_ref().clone())
                .and(col("ts").is_not_null())
        );

        let null = || lit(ScalarValue::Int64(None));
        let other_shapes = [
            col("n").eq(lit(1_i64)),
            col("n").not_eq(lit(1_i64)).and(col("ts").is_not_null()),
            col("n").gt(null()),
            null().lt_eq(col("n")),
            col("n").lt(lit(3_i64)).or(col("text").is_null()),
            col("n")
                .lt(lit(3_i64))
                .or(col("text").is_null())
                .and(Expr::Not(Box::new(col("n").eq(lit(1_i64))))),
            col("n").is_null(),
            col("n").is_not_null().or(col("n").eq(lit(1_i64))),
            col("n").gt_eq(col("secs")),
            col("n").is_null().or(col("n").is_null()),
            col("fraction").gt_eq(lit(1.0_f64)),
            lit(true),
            lit(ScalarValue::Boolean(None)),
        ];

        let ctx = SessionContext::new();
        for filter in kept_by_time.iter().chain(&other_shapes) {
            let batches = ctx
                .read_batch(batch.clone())
                .expect("frame")
                .select(vec![
                    not_true(filter.clone()).alias("rewritten"),
                    Expr::IsNotTrue(Box::new(filter.clone())).alias("is_not_true"),
                ])
                .expect("select")
                .collect()
                .await
                .expect("evaluated");
            let column = |index: usize| -> Vec<Option<bool>> {
                batches
                    .iter()
                    .flat_map(|batch| {
                        batch
                            .column(index)
                            .as_any()
                            .downcast_ref::<BooleanArray>()
                            .expect("boolean")
                            .iter()
                            .collect::<Vec<_>>()
                    })
                    .collect()
            };
            assert_eq!(column(0).len(), 4, "{filter}");
            assert_eq!(
                column(0),
                column(1),
                "{} for {filter}",
                not_true(filter.clone())
            );
        }
        // The filter a scan keeps rows by hides the old row only, and not the
        // row with no time.
        let batches = ctx
            .read_batch(batch.clone())
            .expect("frame")
            .select(vec![not_true(kept_by_time[0].clone())])
            .expect("select")
            .collect()
            .await
            .expect("evaluated");
        let hidden: Vec<Option<bool>> = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<BooleanArray>()
            .expect("boolean")
            .iter()
            .collect();
        assert_eq!(hidden, [Some(true), Some(false), Some(false), Some(true)]);
    }

    /// The keep filter of a date column compares the column with a date and
    /// casts nothing. The cutoff is 2020-01-01T09:00:00Z: a `Date32` is kept
    /// from 2020-01-02 on, day 18263 from 1970, and a `Date64` from the
    /// millisecond of the cutoff on.
    #[test]
    fn keep_filter_of_a_date_column_compares_it_with_a_date() {
        const CUTOFF_SECONDS: i64 = 1_577_836_800 + 9 * 3600;
        for (time, cutoff) in [
            (DataType::Date32, ScalarValue::Date32(Some(18_263))),
            (
                DataType::Date64,
                ScalarValue::Date64(Some(CUTOFF_SECONDS * 1000)),
            ),
        ] {
            let schema = Arc::new(Schema::new(vec![Field::new("t", time.clone(), true)]));
            let builder = TimeRetentionFilterBuilder::try_new("t", 3600, &schema)
                .expect("a date is a time column")
                .at((CUTOFF_SECONDS + 3600) * 1_000_000_000);
            assert_eq!(
                builder.keep_filter(&schema).expect("keep filter"),
                col("t")
                    .gt_eq(Expr::Literal(cutoff, None))
                    .or(col("t").is_null()),
                "{time}"
            );
        }
    }

    #[test]
    fn test_keep_filter_timestamp_naive() {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "event_time",
            DataType::Timestamp(TimeUnit::Nanosecond, None),
            false,
        )]));

        let builder = TimeRetentionFilterBuilder::try_new("event_time", 60, &schema)
            .expect("should create builder for Timestamp(ns, None)");
        let filter = builder.keep_filter(&schema).expect("keep filter");
        let filter_str = format!("{filter}");
        assert!(
            filter_str.contains("event_time"),
            "filter should reference event_time: {filter_str}"
        );
    }

    #[test]
    fn test_unsupported_column_type() {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "epoch_secs",
            DataType::Int64,
            false,
        )]));

        let err = TimeRetentionFilterBuilder::try_new("epoch_secs", 60, &schema)
            .expect_err("Int64 without unix scale should be unsupported");
        assert!(
            matches!(err, Error::UnsupportedDataType { .. }),
            "expected UnsupportedDataType, got: {err}"
        );
    }

    #[test]
    fn test_missing_column() {
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));

        let err = TimeRetentionFilterBuilder::try_new("nonexistent", 60, &schema)
            .expect_err("missing column should error");
        assert!(
            matches!(err, Error::ColumnNotFound { .. }),
            "expected ColumnNotFound, got: {err}"
        );
    }

    #[test]
    fn test_extract_retention_column_and_threshold_lt() {
        let expr = col("event_time").lt(Expr::Literal(
            ScalarValue::TimestampNanosecond(Some(1_000_000), None),
            None,
        ));
        let (col_name, op, threshold) =
            extract_retention_column_and_threshold(&expr).expect("should parse col < literal");
        assert_eq!(col_name, "event_time");
        assert_eq!(op, Operator::Lt);
        assert_eq!(
            threshold,
            ScalarValue::TimestampNanosecond(Some(1_000_000), None)
        );
    }

    #[test]
    fn test_extract_retention_column_and_threshold_gte() {
        let expr = col("ts").gt_eq(Expr::Literal(ScalarValue::Int64(Some(42)), None));
        let (col_name, op, _threshold) =
            extract_retention_column_and_threshold(&expr).expect("should parse col >= literal");
        assert_eq!(col_name, "ts");
        assert_eq!(op, Operator::GtEq);
    }

    #[test]
    fn test_extract_retention_rejects_unsupported_operator() {
        // Equality is not a valid retention comparison operator
        let expr = col("event_time").eq(Expr::Literal(ScalarValue::Int64(Some(42)), None));
        let err =
            extract_retention_column_and_threshold(&expr).expect_err("equality should be rejected");
        assert!(
            matches!(err, Error::ExpressionParse { .. }),
            "expected ExpressionParse, got: {err}"
        );

        // AND is not a comparison operator
        let expr = Expr::BinaryExpr(BinaryExpr {
            left: Box::new(col("a")),
            op: Operator::And,
            right: Box::new(Expr::Literal(ScalarValue::Boolean(Some(true)), None)),
        });
        let err =
            extract_retention_column_and_threshold(&expr).expect_err("AND should be rejected");
        assert!(
            matches!(err, Error::ExpressionParse { .. }),
            "expected ExpressionParse for AND, got: {err}"
        );
    }

    #[test]
    fn test_column_name_accessor() {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "event_time",
            DataType::Timestamp(TimeUnit::Nanosecond, Some("UTC".into())),
            false,
        )]));
        let builder = TimeRetentionFilterBuilder::try_new("event_time", 60, &schema)
            .expect("should create builder");
        assert_eq!(builder.column_name(), "event_time");
    }

    /// Roundtrip: build a filter via [`TimeRetentionFilterBuilder`],
    /// simplify it (as the runtime does), then parse it back with
    /// [`extract_retention_column_and_threshold`].
    #[test]
    fn test_roundtrip_build_simplify_parse() {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "event_time",
            DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
            false,
        )]));

        let builder = TimeRetentionFilterBuilder::try_new("event_time", 3600, &schema)
            .expect("should create builder");

        // 1. Build the DELETE filter (`col < cutoff`) — this is what
        //    `extract_retention_column_and_threshold` actually parses on the write
        //    path. (The READ `keep_filter` is now `col >= cutoff OR col IS NULL`, a
        //    top-level OR the single-comparison parser intentionally rejects; its
        //    NULL-retention shape is covered by `test_keep_filter_timestamp_utc`
        //    and the end-to-end `retention_test`.)
        let (_, time_format) = builder.time_format(&schema).expect("time format");
        let filter = convert_timestamp_expr(
            builder.cutoff_nanos(),
            builder.column_name(),
            &time_format,
            Operator::Lt,
        );

        // 2. Simplify — mirrors what the runtime does before calling delete_from
        let simplified =
            util::expr::simplify_expr(filter, &schema).expect("simplification should succeed");

        // 3. Parse the simplified expression back
        let (col_name, op, threshold) = extract_retention_column_and_threshold(&simplified)
            .expect("should parse simplified delete filter");

        assert_eq!(
            col_name, "event_time",
            "column name should survive roundtrip"
        );
        assert_eq!(op, Operator::Lt, "delete filter uses <");

        // The threshold must be a concrete timestamp scalar (now() evaluated away)
        assert!(
            matches!(threshold, ScalarValue::TimestampMicrosecond(Some(_), _)),
            "threshold should be a resolved TimestampMicrosecond, got: {threshold}"
        );
    }
}
