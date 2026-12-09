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

//! Preserve a retained scan's decimal type only for values it can represent exactly.

use std::{fmt, sync::Arc};

use arrow::compute::{CastOptions, cast_with_options, kernels::cmp::distinct};
use arrow::record_batch::RecordBatch;
use arrow_schema::{DataType, Schema};
use datafusion_common::{DataFusionError, Result};
use datafusion_expr::ColumnarValue;
use datafusion_physical_expr::PhysicalExpr;
use snafu::Snafu;

#[derive(Debug, Snafu)]
#[snafu(display(
    "Failed to read column '{column}' of table '{table}' during query execution: a {captured} decimal cannot be represented exactly as {planned}. Prepare a new read against the current schema. See: https://spiceai.org/docs/components/data-accelerators/cayenne"
))]
struct InexactDecimal {
    table: String,
    column: String,
    captured: DataType,
    planned: DataType,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub(super) struct ExactDecimalCast {
    child: [Arc<dyn PhysicalExpr>; 1],
    target: DataType,
    table: String,
    column: String,
}

impl ExactDecimalCast {
    pub(super) fn new(
        child: Arc<dyn PhysicalExpr>,
        target: DataType,
        table: String,
        column: String,
    ) -> Self {
        Self {
            child: [child],
            target,
            table,
            column,
        }
    }

    fn inexact(&self, captured: &DataType) -> DataFusionError {
        DataFusionError::External(Box::new(InexactDecimal {
            table: self.table.clone(),
            column: self.column.clone(),
            captured: captured.clone(),
            planned: self.target.clone(),
        }))
    }
}

impl fmt::Display for ExactDecimalCast {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "exact_decimal_cast({} AS {})",
            self.child[0], self.target
        )
    }
}

impl PhysicalExpr for ExactDecimalCast {
    fn data_type(&self, _schema: &Schema) -> Result<DataType> {
        Ok(self.target.clone())
    }

    fn nullable(&self, schema: &Schema) -> Result<bool> {
        self.child[0].nullable(schema)
    }

    fn evaluate(&self, batch: &RecordBatch) -> Result<ColumnarValue> {
        let input = self.child[0]
            .evaluate(batch)?
            .into_array(batch.num_rows())?;
        // A decimal downscale rounds even in strict mode. Compare at the original
        // type so that sign, scale and NULLs all survive the conversion.
        let options = CastOptions {
            safe: false,
            ..CastOptions::default()
        };
        let cast = |array: &arrow::array::ArrayRef, target: &DataType| {
            cast_with_options(array.as_ref(), target, &options).map_err(|error| match error {
                // Arrow includes row values in cast and precision errors.
                arrow_schema::ArrowError::CastError(_)
                | arrow_schema::ArrowError::InvalidArgumentError(_) => {
                    self.inexact(input.data_type())
                }
                other => DataFusionError::from(other),
            })
        };
        let result = cast(&input, &self.target)?;
        let restored = cast(&result, input.data_type())?;
        if distinct(&input, &restored)?.true_count() != 0 {
            return Err(self.inexact(input.data_type()));
        }
        Ok(ColumnarValue::Array(result))
    }

    fn children(&self) -> Vec<&Arc<dyn PhysicalExpr>> {
        vec![&self.child[0]]
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn PhysicalExpr>>,
    ) -> Result<Arc<dyn PhysicalExpr>> {
        let [child] = children.try_into().map_err(|_: Vec<_>| {
            DataFusionError::Internal("exact_decimal_cast requires one child expression".to_owned())
        })?;
        Ok(Arc::new(Self::new(
            child,
            self.target.clone(),
            self.table.clone(),
            self.column.clone(),
        )))
    }

    fn fmt_sql(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{self}")
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{ArrayRef, Decimal128Array};
    use arrow_schema::Field;
    use datafusion_physical_expr::expressions::Column;

    #[test]
    fn retained_decimal_preserves_values_across_physical_widths() {
        use arrow::array::{Decimal32Array, Decimal64Array, Decimal256Array};
        use arrow::datatypes::i256;

        // All captured arrays contain -12.3400 and NULL; the independently
        // constructed retained arrays encode -12.34 and NULL at scale two.
        let narrow: ArrayRef = Arc::new(
            Decimal32Array::from(vec![Some(-1_234), None])
                .with_precision_and_scale(6, 2)
                .expect("retained decimal32"),
        );
        let cases: [(ArrayRef, ArrayRef); 4] = [
            (
                Arc::new(
                    Decimal32Array::from(vec![Some(-123_400), None])
                        .with_precision_and_scale(8, 4)
                        .expect("captured decimal32"),
                ),
                Arc::clone(&narrow),
            ),
            (
                Arc::new(
                    Decimal64Array::from(vec![Some(-123_400), None])
                        .with_precision_and_scale(16, 4)
                        .expect("captured decimal64"),
                ),
                narrow,
            ),
            (
                Arc::new(
                    Decimal128Array::from(vec![Some(-123_400), None])
                        .with_precision_and_scale(32, 4)
                        .expect("captured decimal128"),
                ),
                Arc::new(
                    Decimal64Array::from(vec![Some(-1_234), None])
                        .with_precision_and_scale(16, 2)
                        .expect("retained decimal64"),
                ),
            ),
            (
                Arc::new(
                    Decimal256Array::from(vec![Some(i256::from_i128(-123_400)), None])
                        .with_precision_and_scale(64, 4)
                        .expect("captured decimal256"),
                ),
                Arc::new(
                    Decimal128Array::from(vec![Some(-1_234), None])
                        .with_precision_and_scale(32, 2)
                        .expect("retained decimal128"),
                ),
            ),
        ];
        for (input, expected) in cases {
            let schema = Arc::new(Schema::new(vec![Field::new(
                "amount",
                input.data_type().clone(),
                true,
            )]));
            let batch = RecordBatch::try_new(schema, vec![input]).expect("captured decimal batch");
            let expression = ExactDecimalCast::new(
                Arc::new(Column::new("amount", 0)),
                expected.data_type().clone(),
                "prices".to_owned(),
                "amount".to_owned(),
            );
            let output = expression
                .evaluate(&batch)
                .expect("exact cross-width conversion")
                .into_array(batch.num_rows())
                .expect("retained decimal array");
            assert_eq!(output.data_type(), expected.data_type());
            assert_eq!(output.as_ref(), expected.as_ref());
        }
    }

    #[test]
    fn retained_decimal_requires_exact_positive_negative_and_null_values() {
        let captured = DataType::Decimal128(14, 4);
        let target = DataType::Decimal128(10, 2);
        let schema = Arc::new(Schema::new(vec![Field::new(
            "amount",
            captured.clone(),
            true,
        )]));
        let expression = ExactDecimalCast::new(
            Arc::new(Column::new("amount", 0)),
            target.clone(),
            "prices".to_owned(),
            "amount".to_owned(),
        );
        let evaluate = |values: Vec<Option<i128>>| {
            let values: ArrayRef = Arc::new(
                Decimal128Array::from(values)
                    .with_precision_and_scale(14, 4)
                    .expect("captured decimals"),
            );
            let batch =
                RecordBatch::try_new(Arc::clone(&schema), vec![values]).expect("decimal batch");
            expression.evaluate(&batch)?.into_array(batch.num_rows())
        };
        for (values, expected) in [
            (
                vec![Some(1_234_500), None, Some(-6_789_000), Some(0)],
                vec![Some(12_345), None, Some(-67_890), Some(0)],
            ),
            (vec![], vec![]),
            (vec![None], vec![None]),
        ] {
            let output = evaluate(values).expect("exact decimals");
            assert_eq!(output.data_type(), &target);
            let output = output
                .as_any()
                .downcast_ref::<Decimal128Array>()
                .expect("old decimal type");
            assert_eq!(output.iter().collect::<Vec<_>>(), expected);
        }
        for value in [1_234_567, -1_234_567, 1_000_000_000_000] {
            let error = evaluate(vec![None, Some(100), Some(value)])
                .expect_err("old scale or precision cannot represent value");
            let DataFusionError::External(error) = error else {
                panic!("expected execution refusal: {error}")
            };
            let error = error
                .downcast_ref::<InexactDecimal>()
                .expect("typed inexact decimal");
            assert_eq!(
                error.to_string(),
                "Failed to read column 'amount' of table 'prices' during query execution: a Decimal128(14, 4) decimal cannot be represented exactly as Decimal128(10, 2). Prepare a new read against the current schema. See: https://spiceai.org/docs/components/data-accelerators/cayenne"
            );
        }
    }
}
