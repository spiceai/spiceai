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

//! Proves from a data file's recorded statistics that a delete matches every row
//! the file holds, so a delete that takes such files out of the snapshot whole
//! need not read them. Time retention expires a file this way once its last row
//! is past the cutoff.

use crate::metadata::RecordedFileStatistics;
use crate::provider::retention::extract_retention_column_and_threshold;
use arrow::datatypes::{DataType, SchemaRef};
use datafusion_common::stats::Precision;
use datafusion_common::{ScalarValue, Statistics};
use datafusion_expr::{Expr, Operator};

/// A delete's filter of the form `column < bound` or `column <= bound`, which
/// matches every row of a file that holds no NULL in the column and whose
/// maximum satisfies it.
pub(super) struct UpperBoundFilter {
    /// The column's index in `schema`.
    column: usize,
    inclusive: bool,
    /// A non-NULL value of the column's own type.
    bound: ScalarValue,
    schema: SchemaRef,
    /// [`crate::stats::schema_identity`] of `schema`.
    schema_identity: u64,
}

impl UpperBoundFilter {
    /// `filters`, already coerced to `schema`'s types, as an upper bound on one
    /// column. `None` for any other filter, whose files are all read: one with
    /// several conjuncts, one that compares an expression over the column (a
    /// cast), and one on a column whose recorded bounds may not order as the
    /// comparison does (a string's may be truncated, a float's leave out NaN).
    pub(super) fn try_new(filters: &[Expr], schema: &SchemaRef) -> Option<Self> {
        let [filter] = filters else {
            return None;
        };
        let (name, op, bound) = extract_retention_column_and_threshold(filter).ok()?;
        let inclusive = match op {
            Operator::Lt => false,
            Operator::LtEq => true,
            _ => return None,
        };
        let (column, field) = schema.column_with_name(&name)?;
        // The types must be equal, a timestamp's unit and time zone included:
        // the values then compare as their integers, as the row filter does.
        if bound.is_null()
            || !orders_as_integers(field.data_type())
            || bound.data_type() != *field.data_type()
        {
            return None;
        }
        Some(Self {
            column,
            inclusive,
            bound,
            schema: SchemaRef::clone(schema),
            schema_identity: crate::stats::schema_identity(schema)?,
        })
    }

    /// How many rows the file `recorded` describes holds, when the filter
    /// matches every one of them, whatever deletes the file has. `None` when
    /// the statistics do not prove that.
    pub(super) fn rows_if_all_match(&self, recorded: &RecordedFileStatistics) -> Option<u64> {
        // Bounds laid out as another schema decode by the wrong types.
        if recorded.schema != self.schema_identity {
            return None;
        }
        let statistics = crate::stats::statistics_from_persisted_blob(
            &recorded.blob,
            &self.schema,
            recorded.rows,
        )?;
        self.rows_if_all_match_statistics(&statistics)
    }

    fn rows_if_all_match_statistics(&self, statistics: &Statistics) -> Option<u64> {
        let column = statistics.column_statistics.get(self.column)?;
        let (Precision::Exact(rows), Precision::Exact(0), Precision::Exact(max)) =
            (&statistics.num_rows, &column.null_count, &column.max_value)
        else {
            return None;
        };
        if max.is_null() || max.data_type() != self.bound.data_type() {
            return None;
        }
        let expired = if self.inclusive {
            *max <= self.bound
        } else {
            *max < self.bound
        };
        (expired && *rows > 0)
            .then(|| u64::try_from(*rows).ok())
            .flatten()
    }
}

/// Whether values of `data_type` compare as the integers they are stored as, so
/// that a file's recorded maximum is its true maximum under SQL's comparison.
fn orders_as_integers(data_type: &DataType) -> bool {
    data_type.is_integer()
        || matches!(
            data_type,
            DataType::Timestamp(_, _) | DataType::Date32 | DataType::Date64
        )
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::datatypes::{Field, Schema, TimeUnit};
    use datafusion_common::ColumnStatistics;
    use datafusion_expr::{col, lit};
    use std::sync::Arc;

    fn micros(value: i64) -> ScalarValue {
        ScalarValue::TimestampMicrosecond(Some(value), Some("UTC".into()))
    }

    fn schema() -> SchemaRef {
        Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new(
                "ts",
                DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
                true,
            ),
            Field::new("name", DataType::Utf8, true),
            Field::new("score", DataType::Float64, true),
        ]))
    }

    fn before(bound: ScalarValue) -> Expr {
        col("ts").lt(lit(bound))
    }

    fn file(
        rows: Precision<usize>,
        nulls: Precision<usize>,
        max: Precision<ScalarValue>,
    ) -> Statistics {
        let mut columns = vec![ColumnStatistics::new_unknown(); 4];
        columns[1].null_count = nulls;
        columns[1].max_value = max;
        Statistics {
            num_rows: rows,
            total_byte_size: Precision::Absent,
            column_statistics: columns,
        }
    }

    /// Only exact statistics with no NULL and a maximum the filter admits prove
    /// a file: each case but the first and the inclusive one lacks one of these.
    #[test]
    fn a_file_is_proven_only_by_exact_statistics() {
        use Precision::{Absent, Exact, Inexact};
        let strict = UpperBoundFilter::try_new(&[before(micros(100))], &schema()).expect("bound");
        let inclusive = UpperBoundFilter::try_new(&[col("ts").lt_eq(lit(micros(100)))], &schema())
            .expect("bound");
        let proven = file(Exact(7), Exact(0), Exact(micros(99)));
        assert_eq!(strict.rows_if_all_match_statistics(&proven), Some(7));
        let at_bound = file(Exact(7), Exact(0), Exact(micros(100)));
        assert_eq!(strict.rows_if_all_match_statistics(&at_bound), None);
        assert_eq!(inclusive.rows_if_all_match_statistics(&at_bound), Some(7));
        for (case, statistics) in [
            ("a NULL", file(Exact(7), Exact(1), Exact(micros(99)))),
            ("unknown NULLs", file(Exact(7), Absent, Exact(micros(99)))),
            (
                "inexact NULLs",
                file(Exact(7), Inexact(0), Exact(micros(99))),
            ),
            ("no maximum", file(Exact(7), Exact(0), Absent)),
            (
                "inexact maximum",
                file(Exact(7), Exact(0), Inexact(micros(99))),
            ),
            (
                "a NULL maximum",
                file(
                    Exact(7),
                    Exact(0),
                    Exact(ScalarValue::TimestampMicrosecond(None, Some("UTC".into()))),
                ),
            ),
            (
                "a maximum of another unit",
                file(
                    Exact(7),
                    Exact(0),
                    Exact(ScalarValue::TimestampSecond(Some(1), Some("UTC".into()))),
                ),
            ),
            (
                "inexact rows",
                file(Inexact(7), Exact(0), Exact(micros(99))),
            ),
            ("no rows", file(Exact(0), Exact(0), Exact(micros(99)))),
        ] {
            assert_eq!(
                inclusive.rows_if_all_match_statistics(&statistics),
                None,
                "{case}"
            );
        }
    }

    /// Every other filter shape reads its files.
    #[test]
    fn only_an_upper_bound_of_the_columns_own_type_is_used() {
        let bound = || before(micros(100));
        let nanos = ScalarValue::TimestampNanosecond(Some(100), Some("UTC".into()));
        let no_zone = ScalarValue::TimestampMicrosecond(Some(100), None);
        for filters in [
            vec![],
            vec![bound(), bound()],
            vec![bound().and(col("id").lt(lit(5_i64)))],
            vec![bound().or(col("id").lt(lit(5_i64)))],
            vec![col("ts").gt(lit(micros(100)))],
            vec![col("ts").eq(lit(micros(100)))],
            vec![lit(micros(100)).lt(col("ts"))],
            vec![before(ScalarValue::TimestampMicrosecond(
                None,
                Some("UTC".into()),
            ))],
            vec![before(nanos)],
            vec![before(no_zone)],
            vec![col("name").lt(lit("m"))],
            vec![col("score").lt(lit(1.0_f64))],
            vec![col("missing").lt(lit(5_i64))],
        ] {
            assert!(
                UpperBoundFilter::try_new(&filters, &schema()).is_none(),
                "{filters:?}"
            );
        }
        assert!(UpperBoundFilter::try_new(&[bound()], &schema()).is_some());
    }

    /// Statistics recorded under another schema prove nothing.
    #[test]
    fn statistics_of_another_schema_prove_nothing() {
        let schema = schema();
        let filter = UpperBoundFilter::try_new(&[before(micros(100))], &schema).expect("bound");
        let blob = crate::stats::statistics_to_persisted_blob(
            &file(
                Precision::Exact(7),
                Precision::Exact(0),
                Precision::Exact(micros(99)),
            ),
            &schema,
        )
        .expect("blob");
        let mut recorded = RecordedFileStatistics {
            rows: 7,
            blob: blob.into(),
            schema: crate::stats::schema_identity(&schema).expect("identity"),
            dictionary_columns: None,
        };
        assert_eq!(filter.rows_if_all_match(&recorded), Some(7));
        recorded.schema ^= 1;
        assert_eq!(filter.rows_if_all_match(&recorded), None);
    }
}
