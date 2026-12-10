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

//! Primary-key filter expression construction helpers.
//!
//! This module provides functions to build `Expr` filter trees that encode a
//! set of primary key values to delete:
//!
//! - **Single PK**: `pk_col IN (v1, v2, ...)` via [`build_pk_in_list`].
//! - **Composite PK**: Balanced OR tree of AND-equality conjunctions via
//!   [`build_composite_pk_filter`].
//!
//! These are the canonical shapes recognised by the fast-path extractor in
//! Cayenne's `pk_filter_extract` module.

use std::sync::Arc;

use arrow::array::{Array, RecordBatch};
use arrow::datatypes::{DataType, SchemaRef};
use datafusion::common::{Column, ScalarValue};
use datafusion::logical_expr::{Expr, lit};
use snafu::prelude::*;

/// The column expression for a primary-key column named `name`, taken as written.
/// `col(name)` would parse it as SQL and lowercase `Id` to `id`, which the table lacks.
#[must_use]
pub fn key_column(name: &str) -> Expr {
    Expr::Column(Column::from_name(name))
}

/// Build `pk_col IN (v1, v2, ...)` from a list of `ScalarValue` literals.
///
/// Returns `None` if `values` is empty.
#[must_use]
pub fn build_pk_in_list(pk_name: &str, values: Vec<ScalarValue>) -> Option<Expr> {
    if values.is_empty() {
        return None;
    }
    let literals: Vec<Expr> = values.into_iter().map(|v| Expr::Literal(v, None)).collect();
    Some(key_column(pk_name).in_list(literals, false))
}

/// Build a balanced OR tree of AND-equality conjunctions for composite PKs.
///
/// Each entry in `rows` is a list of `(column_name, value)` pairs — one per
/// PK column, in declaration order. The result is:
///
/// ```text
/// (pk1 = a AND pk2 = b) OR (pk1 = c AND pk2 = d) OR ...
/// ```
///
/// Returns `None` if `rows` is empty or any row is empty.
#[must_use]
pub fn build_composite_pk_filter(rows: &[Vec<(&str, ScalarValue)>]) -> Option<Expr> {
    let mut row_conditions: Vec<Expr> = Vec::with_capacity(rows.len());
    for row in rows {
        let eq_exprs: Vec<Expr> = row
            .iter()
            .map(|(col_name, val)| key_column(col_name).eq(Expr::Literal(val.clone(), None)))
            .collect();
        // Return None if any row produces no equalities (empty row).
        row_conditions.push(balanced_binary(eq_exprs, Expr::and)?);
    }
    balanced_binary(row_conditions, Expr::or)
}

/// Build a balanced binary tree of expressions to avoid deep nesting.
///
/// Instead of creating a right-associative chain like `OP(a, OP(b, OP(c, d)))`
/// which has O(n) depth and risks stack overflow when cloned, this creates a
/// balanced tree with O(log n) depth.
pub fn balanced_binary(mut conditions: Vec<Expr>, op: fn(Expr, Expr) -> Expr) -> Option<Expr> {
    match conditions.len() {
        0 => None,
        1 => conditions.into_iter().next(),
        _ => {
            let mid = conditions.len() / 2;
            let right_exprs = conditions.split_off(mid);

            match (
                balanced_binary(conditions, op),
                balanced_binary(right_exprs, op),
            ) {
                (Some(l), Some(r)) => Some(op(l, r)),
                (Some(s), None) | (None, Some(s)) => Some(s),
                (None, None) => None,
            }
        }
    }
}

#[derive(Debug, Snafu)]
pub enum Error {
    #[snafu(display(
        "Expected schema to have field '{field_name}', but it did not. Spice found the schema: {schema} Is the primary key configuration correct?"
    ))]
    FieldNotFound {
        field_name: String,
        schema: SchemaRef,
    },

    #[snafu(display(
        "Primary key column '{field_name}' has type {data_type}, which Spice cannot yet match changes on. Use a key of integer, decimal, string, binary, boolean, date, time or timestamp columns."
    ))]
    PrimaryKeyTypeNotYetSupported {
        field_name: String,
        data_type: String,
    },

    #[snafu(display("Primary key column '{field_name}' has NULL value at row {row}"))]
    PrimaryKeyNullValue { field_name: String, row: usize },

    #[snafu(display("Failed to read primary key column '{field_name}' at row {row}: {source}"))]
    ReadPrimaryKeyValue {
        field_name: String,
        row: usize,
        source: datafusion::error::DataFusionError,
    },
}

pub type Result<T, E = Error> = std::result::Result<T, E>;

/// Whether a primary-key column of `data_type` can be matched with an equality
/// literal: SQL `=` and the accelerator's key encoding agree on every value.
///
/// Floating-point types are excluded: `0.0 = -0.0` in SQL, but the two encode
/// to different keys, and `NaN` never equals itself.
#[must_use]
pub fn is_supported_primary_key_type(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Boolean
            | DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::UInt8
            | DataType::UInt16
            | DataType::UInt32
            | DataType::UInt64
            | DataType::Decimal128(_, _)
            | DataType::Decimal256(_, _)
            | DataType::Utf8
            | DataType::LargeUtf8
            | DataType::Utf8View
            | DataType::Binary
            | DataType::LargeBinary
            | DataType::BinaryView
            | DataType::FixedSizeBinary(_)
            | DataType::Date32
            | DataType::Date64
            | DataType::Time32(_)
            | DataType::Time64(_)
            | DataType::Timestamp(_, _)
    )
}

/// Extract the scalar value of a primary key column at a given row.
///
/// Returns the `lit(value)` expression for the cell, typed as the column is.
/// Supports the types [`is_supported_primary_key_type`] accepts.
pub fn pk_value_at_row(data: &RecordBatch, row: usize, key: &str) -> Result<Expr> {
    let data_schema = data.schema();
    let (primary_key_idx, field) =
        data_schema
            .column_with_name(key)
            .ok_or_else(|| Error::FieldNotFound {
                field_name: key.to_string(),
                schema: Arc::clone(&data_schema),
            })?;

    ensure!(
        is_supported_primary_key_type(field.data_type()),
        PrimaryKeyTypeNotYetSupportedSnafu {
            field_name: key.to_string(),
            data_type: field.data_type().to_string(),
        }
    );
    let key_col = data.column(primary_key_idx);
    ensure!(
        !key_col.is_null(row),
        PrimaryKeyNullValueSnafu {
            field_name: key.to_string(),
            row
        }
    );
    let value = ScalarValue::try_from_array(key_col, row).context(ReadPrimaryKeyValueSnafu {
        field_name: key.to_string(),
        row,
    })?;
    Ok(lit(value))
}

/// Builds an IN list expression for single-column primary key deletes.
///
/// Instead of `id = 1 OR id = 2 OR id = 3 ...` (deeply nested tree),
/// creates `id IN (1, 2, 3, ...)` which is a flat structure with O(1) depth.
pub fn build_pk_in_list_from_batch(
    row_indices: &[usize],
    primary_key: &str,
    data: &RecordBatch,
) -> Result<Expr> {
    let values: Vec<Expr> = row_indices
        .iter()
        .map(|&row| pk_value_at_row(data, row, primary_key))
        .collect::<Result<Vec<_>>>()?;

    Ok(key_column(primary_key).in_list(values, false))
}

/// Builds equality expressions for composite primary key deletes at a given row.
///
/// For each primary key column, produces `col(pk) = literal_value`.
pub fn get_delete_where_expr_from_batch(
    data: &RecordBatch,
    row: usize,
    primary_keys: Vec<String>,
) -> Result<Vec<Expr>> {
    let mut delete_where_exprs: Vec<Expr> = Vec::with_capacity(primary_keys.len());

    for primary_key in primary_keys {
        let expr_val = pk_value_at_row(data, row, &primary_key)?;
        delete_where_exprs.push(key_column(&primary_key).eq(expr_val));
    }

    Ok(delete_where_exprs)
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{
        ArrayRef, Date32Array, Float64Array, Int64Array, StringArray, TimestampMicrosecondArray,
    };
    use arrow::datatypes::{Field, Schema, TimeUnit};
    use std::sync::Arc;

    fn make_int64_batch(values: &[i64]) -> RecordBatch {
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        let arr: ArrayRef = Arc::new(Int64Array::from(values.to_vec()));
        RecordBatch::try_new(schema, vec![arr]).expect("batch")
    }

    fn make_utf8_batch(values: &[&str]) -> RecordBatch {
        let schema = Arc::new(Schema::new(vec![Field::new("name", DataType::Utf8, false)]));
        let arr: ArrayRef = Arc::new(StringArray::from(values.to_vec()));
        RecordBatch::try_new(schema, vec![arr]).expect("batch")
    }

    fn make_composite_batch(pks: &[i64], sks: &[&str]) -> RecordBatch {
        let schema = Arc::new(Schema::new(vec![
            Field::new("pk", DataType::Int64, false),
            Field::new("sk", DataType::Utf8, false),
        ]));
        let pk_arr: ArrayRef = Arc::new(Int64Array::from(pks.to_vec()));
        let sk_arr: ArrayRef = Arc::new(StringArray::from(sks.to_vec()));
        RecordBatch::try_new(schema, vec![pk_arr, sk_arr]).expect("batch")
    }

    #[test]
    fn test_pk_value_at_row_int64() {
        let batch = make_int64_batch(&[10, 20, 30]);
        let expr = pk_value_at_row(&batch, 1, "id").expect("ok");
        assert_eq!(expr, lit(20_i64));
    }

    #[test]
    fn test_pk_value_at_row_utf8() {
        let batch = make_utf8_batch(&["alice", "bob"]);
        let expr = pk_value_at_row(&batch, 0, "name").expect("ok");
        assert_eq!(expr, lit("alice"));
    }

    #[test]
    fn test_pk_value_at_row_date32() {
        let schema = Arc::new(Schema::new(vec![Field::new("at", DataType::Date32, false)]));
        let arr: ArrayRef = Arc::new(Date32Array::from(vec![19_875, 19_876]));
        let batch = RecordBatch::try_new(schema, vec![arr]).expect("batch");
        let expr = pk_value_at_row(&batch, 1, "at").expect("a date key reads");
        assert_eq!(expr, lit(ScalarValue::Date32(Some(19_876))));
    }

    #[test]
    fn test_pk_value_at_row_timestamp_keeps_time_zone() {
        let data_type = DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()));
        let schema = Arc::new(Schema::new(vec![Field::new("ts", data_type, false)]));
        let arr: ArrayRef =
            Arc::new(TimestampMicrosecondArray::from(vec![1_000_000]).with_timezone("UTC"));
        let batch = RecordBatch::try_new(schema, vec![arr]).expect("batch");
        let expr = pk_value_at_row(&batch, 0, "ts").expect("a timestamp key reads");
        assert_eq!(
            expr,
            lit(ScalarValue::TimestampMicrosecond(
                Some(1_000_000),
                Some("UTC".into())
            ))
        );
    }

    #[test]
    fn test_pk_value_at_row_null_rejected() {
        let schema = Arc::new(Schema::new(vec![Field::new("at", DataType::Date32, true)]));
        let arr: ArrayRef = Arc::new(Date32Array::from(vec![Some(1), None]));
        let batch = RecordBatch::try_new(schema, vec![arr]).expect("batch");
        let err = pk_value_at_row(&batch, 1, "at").expect_err("a NULL key is refused");
        assert!(
            matches!(err, Error::PrimaryKeyNullValue { ref field_name, row: 1 } if field_name == "at"),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn test_pk_value_at_row_float_rejected() {
        let schema = Arc::new(Schema::new(vec![Field::new("x", DataType::Float64, false)]));
        let arr: ArrayRef = Arc::new(Float64Array::from(vec![-0.0]));
        let batch = RecordBatch::try_new(schema, vec![arr]).expect("batch");
        let err = pk_value_at_row(&batch, 0, "x").expect_err("a float key is refused");
        assert_eq!(
            err.to_string(),
            "Primary key column 'x' has type Float64, which Spice cannot yet match changes on. Use a key of integer, decimal, string, binary, boolean, date, time or timestamp columns."
        );
    }

    #[test]
    fn test_pk_value_at_row_missing_column() {
        let batch = make_int64_batch(&[1]);
        let err = pk_value_at_row(&batch, 0, "missing").expect_err("should fail");
        assert!(matches!(err, Error::FieldNotFound { .. }));
    }

    #[test]
    fn test_build_pk_in_list_from_batch_int64() {
        let batch = make_int64_batch(&[10, 20, 30]);
        let expr = build_pk_in_list_from_batch(&[0, 1, 2], "id", &batch).expect("ok");
        let Expr::InList(in_list) = &expr else {
            panic!("expected InList, got {expr:?}");
        };
        assert_eq!(in_list.list.len(), 3);
        assert!(!in_list.negated);
    }

    #[test]
    fn test_build_pk_in_list_from_batch_utf8() {
        let batch = make_utf8_batch(&["alice", "bob", "carol"]);
        let expr = build_pk_in_list_from_batch(&[0, 2], "name", &batch).expect("ok");
        let Expr::InList(in_list) = &expr else {
            panic!("expected InList, got {expr:?}");
        };
        assert_eq!(in_list.list.len(), 2);
    }

    #[test]
    fn test_get_delete_where_expr_from_batch_composite() {
        let batch = make_composite_batch(&[1, 2], &["a", "b"]);
        let exprs =
            get_delete_where_expr_from_batch(&batch, 0, vec!["pk".to_string(), "sk".to_string()])
                .expect("ok");
        assert_eq!(exprs.len(), 2);
        // Each should be an equality expression
        for expr in &exprs {
            assert!(matches!(expr, Expr::BinaryExpr(_)));
        }
    }

    /// The delete filter must name the key column exactly as the table does; a
    /// lowercased `id` fails with "No field named id" and the delete is lost.
    #[test]
    fn test_key_columns_keep_uppercase_names() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("Sid", DataType::Int64, false),
            Field::new("Id", DataType::Int64, false),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int64Array::from(vec![2])) as ArrayRef,
                Arc::new(Int64Array::from(vec![1])) as ArrayRef,
            ],
        )
        .expect("batch");

        let expr = build_pk_in_list_from_batch(&[0], "Id", &batch).expect("in list");
        let Expr::InList(in_list) = &expr else {
            panic!("expected InList, got {expr:?}");
        };
        assert_eq!(*in_list.expr, Expr::Column(Column::from_name("Id")));

        let exprs =
            get_delete_where_expr_from_batch(&batch, 0, vec!["Sid".to_string(), "Id".to_string()])
                .expect("composite");
        let columns: Vec<Expr> = exprs
            .iter()
            .map(|expr| {
                let Expr::BinaryExpr(binary) = expr else {
                    panic!("expected BinaryExpr, got {expr:?}");
                };
                (*binary.left).clone()
            })
            .collect();
        assert_eq!(
            columns,
            vec![
                Expr::Column(Column::from_name("Sid")),
                Expr::Column(Column::from_name("Id")),
            ]
        );

        let filter = build_composite_pk_filter(&[vec![
            ("Sid", ScalarValue::Int64(Some(2))),
            ("Id", ScalarValue::Int64(Some(1))),
        ]])
        .expect("composite filter");
        assert_eq!(
            filter,
            Expr::Column(Column::from_name("Sid"))
                .eq(lit(2_i64))
                .and(Expr::Column(Column::from_name("Id")).eq(lit(1_i64)))
        );
    }
}
