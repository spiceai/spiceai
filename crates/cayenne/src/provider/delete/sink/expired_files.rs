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

//! Decides from a data file's recorded statistics whether an upper-bound delete
//! matches every row the file holds (so a delete that takes the file out of the
//! snapshot whole need not read it) or matches no row at all (so live files need
//! not be read either). Time retention skips both expired and live files this
//! way, reading only files that straddle the cutoff or lack exact statistics.

use crate::metadata::RecordedFileStatistics;
use crate::provider::retention::extract_retention_column_and_threshold;
use arrow::datatypes::{DataType, SchemaRef};
use datafusion_common::stats::Precision;
use datafusion_common::{ScalarValue, Statistics};
use datafusion_expr::{Expr, Operator};

/// What a file's recorded statistics prove about an upper-bound delete.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum FileMatch {
    /// Every row matches (`null_count == 0` and `max` satisfies the bound),
    /// with the file's exact row count.
    All(u64),
    /// No row matches (`min` is at or beyond the cutoff, or every row is NULL).
    /// Sound even when the file holds NULLs because `NULL < bound` is NULL.
    None,
    /// The recorded statistics do not decide the file: read it.
    Unknown,
}

/// A delete's filter of the form `column < bound` or `column <= bound`, which
/// matches every row of a file that holds no NULL in the column and whose
/// maximum satisfies it, and matches no row of a file whose minimum is outside
/// it (or whose values are all NULL).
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

    /// Classifies the file `recorded` describes using its persisted statistics,
    /// whatever earlier deletes the file has.
    pub(super) fn classify(&self, recorded: &RecordedFileStatistics) -> FileMatch {
        // Bounds laid out as another schema decode by the wrong types.
        if recorded.schema != self.schema_identity {
            return FileMatch::Unknown;
        }
        let Some(statistics) = crate::stats::statistics_from_persisted_blob(
            &recorded.blob,
            &self.schema,
            recorded.rows,
        ) else {
            return FileMatch::Unknown;
        };
        self.classify_statistics(&statistics)
    }

    fn classify_statistics(&self, statistics: &Statistics) -> FileMatch {
        let Some(column) = statistics.column_statistics.get(self.column) else {
            return FileMatch::Unknown;
        };
        // Every row is NULL: `col < bound` / `col <= bound` is NULL (not TRUE)
        // for every row, so no row matches.
        if let (Precision::Exact(rows), Precision::Exact(nulls)) =
            (&statistics.num_rows, &column.null_count)
            && *rows > 0
            && *nulls == *rows
        {
            return FileMatch::None;
        }
        // Every non-NULL value is at or beyond the cutoff, and NULLs never
        // satisfy `<` / `<=`, so no row matches regardless of `null_count`.
        if let Precision::Exact(min) = &column.min_value
            && !min.is_null()
            && min.data_type() == self.bound.data_type()
        {
            let live = if self.inclusive {
                *min > self.bound
            } else {
                *min >= self.bound
            };
            if live {
                return FileMatch::None;
            }
        }
        let (Precision::Exact(rows), Precision::Exact(0), Precision::Exact(max)) =
            (&statistics.num_rows, &column.null_count, &column.max_value)
        else {
            return FileMatch::Unknown;
        };
        if max.is_null() || max.data_type() != self.bound.data_type() {
            return FileMatch::Unknown;
        }
        let expired = if self.inclusive {
            *max <= self.bound
        } else {
            *max < self.bound
        };
        if expired
            && *rows > 0
            && let Ok(rows) = u64::try_from(*rows)
        {
            return FileMatch::All(rows);
        }
        FileMatch::Unknown
    }
}

/// Whether values of `data_type` compare as the integers they are stored as, so
/// that a file's recorded bounds match SQL's comparison.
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

    fn file_with_bounds(
        rows: Precision<usize>,
        nulls: Precision<usize>,
        min: Precision<ScalarValue>,
        max: Precision<ScalarValue>,
    ) -> Statistics {
        let mut columns = vec![ColumnStatistics::new_unknown(); 4];
        columns[1].null_count = nulls;
        columns[1].min_value = min;
        columns[1].max_value = max;
        Statistics {
            num_rows: rows,
            total_byte_size: Precision::Absent,
            column_statistics: columns,
        }
    }

    fn file(
        rows: Precision<usize>,
        nulls: Precision<usize>,
        max: Precision<ScalarValue>,
    ) -> Statistics {
        file_with_bounds(rows, nulls, Precision::Absent, max)
    }

    /// Only exact statistics with no NULL and a maximum the filter admits prove
    /// a file fully matched: each case but the first and the inclusive one lacks
    /// one of these.
    #[test]
    fn a_file_is_proven_only_by_exact_statistics() {
        use Precision::{Absent, Exact, Inexact};
        let strict = UpperBoundFilter::try_new(&[before(micros(100))], &schema()).expect("bound");
        let inclusive = UpperBoundFilter::try_new(&[col("ts").lt_eq(lit(micros(100)))], &schema())
            .expect("bound");
        let proven = file(Exact(7), Exact(0), Exact(micros(99)));
        assert_eq!(strict.classify_statistics(&proven), FileMatch::All(7));
        let at_bound = file(Exact(7), Exact(0), Exact(micros(100)));
        assert_eq!(strict.classify_statistics(&at_bound), FileMatch::Unknown);
        assert_eq!(inclusive.classify_statistics(&at_bound), FileMatch::All(7));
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
                inclusive.classify_statistics(&statistics),
                FileMatch::Unknown,
                "{case}"
            );
        }
    }

    /// Exact minimum at or beyond the bound (or all-NULL rows) proves no row
    /// matches, even when NULLs are present or `null_count` is unknown.
    #[test]
    fn a_live_file_is_skipped_by_exact_minimum_or_all_nulls() {
        use Precision::{Absent, Exact, Inexact};
        let strict = UpperBoundFilter::try_new(&[before(micros(100))], &schema()).expect("bound");
        let inclusive = UpperBoundFilter::try_new(&[col("ts").lt_eq(lit(micros(100)))], &schema())
            .expect("bound");

        let at_bound = file_with_bounds(Exact(7), Exact(0), Exact(micros(100)), Exact(micros(200)));
        assert_eq!(strict.classify_statistics(&at_bound), FileMatch::None);
        assert_eq!(inclusive.classify_statistics(&at_bound), FileMatch::Unknown);

        let strictly_above =
            file_with_bounds(Exact(7), Exact(0), Exact(micros(101)), Exact(micros(200)));
        assert_eq!(strict.classify_statistics(&strictly_above), FileMatch::None);
        assert_eq!(
            inclusive.classify_statistics(&strictly_above),
            FileMatch::None
        );

        let live_with_nulls =
            file_with_bounds(Exact(7), Exact(3), Exact(micros(100)), Exact(micros(200)));
        assert_eq!(
            strict.classify_statistics(&live_with_nulls),
            FileMatch::None
        );

        let live_unknown_nulls =
            file_with_bounds(Exact(7), Absent, Exact(micros(101)), Exact(micros(200)));
        assert_eq!(
            inclusive.classify_statistics(&live_unknown_nulls),
            FileMatch::None
        );

        let all_nulls = file_with_bounds(Exact(7), Exact(7), Absent, Absent);
        assert_eq!(strict.classify_statistics(&all_nulls), FileMatch::None);
        assert_eq!(inclusive.classify_statistics(&all_nulls), FileMatch::None);

        for (case, statistics) in [
            (
                "straddling cutoff",
                file_with_bounds(Exact(7), Exact(0), Exact(micros(99)), Exact(micros(200))),
            ),
            (
                "inexact minimum",
                file_with_bounds(Exact(7), Exact(0), Inexact(micros(150)), Exact(micros(200))),
            ),
            (
                "a NULL minimum",
                file_with_bounds(
                    Exact(7),
                    Exact(0),
                    Exact(ScalarValue::TimestampMicrosecond(None, Some("UTC".into()))),
                    Exact(micros(200)),
                ),
            ),
            (
                "minimum of another unit",
                file_with_bounds(
                    Exact(7),
                    Exact(0),
                    Exact(ScalarValue::TimestampSecond(
                        Some(1_000),
                        Some("UTC".into()),
                    )),
                    Exact(micros(200)),
                ),
            ),
            (
                "empty file",
                file_with_bounds(Exact(0), Exact(0), Absent, Absent),
            ),
        ] {
            assert_eq!(
                strict.classify_statistics(&statistics),
                FileMatch::Unknown,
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
            &file_with_bounds(
                Precision::Exact(7),
                Precision::Exact(0),
                Precision::Exact(micros(10)),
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
        assert_eq!(filter.classify(&recorded), FileMatch::All(7));
        recorded.schema ^= 1;
        assert_eq!(filter.classify(&recorded), FileMatch::Unknown);
    }
}
