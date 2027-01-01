// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2024-2026 The Spice.ai OSS Authors

//! Checks that a filter on a cast still skips the zones it rules out.

mod tests {
    use std::sync::Arc;

    use datafusion::arrow::array::{ArrayRef, Int64Array, RecordBatch};
    use datafusion::arrow::compute::cast;
    use datafusion::arrow::datatypes::{DataType, Field, Schema, TimeUnit};
    use datafusion_common::ScalarValue;
    use datafusion_expr::Operator;
    use datafusion_physical_expr::PhysicalExpr;
    use datafusion_physical_plan::expressions as df_expr;
    use rstest::rstest;
    use vortex::VortexSessionDefault;
    use vortex::arrow::ArrowSessionExt;
    use vortex::buffer::ByteBufferMut;
    use vortex::file::{OpenOptionsSessionExt, WriteOptionsSessionExt};
    use vortex::mask::Mask;
    use vortex::session::VortexSession;

    use crate::convert::exprs::{DefaultExpressionConvertor, ExpressionConvertor};

    const ZONE: usize = 8192;
    const TS_NS: DataType = DataType::Timestamp(TimeUnit::Nanosecond, None);
    const TS_US: DataType = DataType::Timestamp(TimeUnit::Microsecond, None);
    const TS_MS: DataType = DataType::Timestamp(TimeUnit::Millisecond, None);
    const TS_S: DataType = DataType::Timestamp(TimeUnit::Second, None);

    /// `CAST(c AS target)` compared with a value that only the last zone lies above, or only
    /// the first lies below, has to skip the other three of four zones.
    #[rstest]
    #[case::date_to_seconds(DataType::Date32, TS_S)]
    #[case::date_to_milliseconds(DataType::Date32, TS_MS)]
    #[case::date_to_microseconds(DataType::Date32, TS_US)]
    #[case::date_to_nanoseconds(DataType::Date32, TS_NS)]
    #[case::date_to_int(DataType::Date32, DataType::Int32)]
    #[case::timestamp_to_bigint(TS_US, DataType::Int64)]
    #[case::int_to_bigint(DataType::Int32, DataType::Int64)]
    #[case::int_to_double(DataType::Int32, DataType::Float64)]
    #[case::int_to_decimal(DataType::Int32, DataType::Decimal128(20, 0))]
    #[case::bigint_to_decimal(DataType::Int64, DataType::Decimal128(38, 2))]
    #[case::decimal_to_wider_decimal(DataType::Decimal128(15, 2), DataType::Decimal128(20, 4))]
    #[tokio::test]
    async fn a_filter_on_a_cast_skips_the_zones_it_rules_out(
        #[case] source: DataType,
        #[case] target: DataType,
        #[values(Operator::Gt, Operator::Lt)] operator: Operator,
    ) -> anyhow::Result<()> {
        let rows = 4 * ZONE;
        let half = i64::try_from(rows / 2)?;
        let numbers = Arc::new(Int64Array::from_iter_values(-half..half)) as ArrayRef;
        // Dates have no cast from `Int64`.
        let column = match &source {
            DataType::Date32 => cast(&cast(&numbers, &DataType::Int32)?, &source)?,
            DataType::Timestamp(..) => {
                let spread = Int64Array::from_iter_values((-half..half).map(|n| n * 1000));
                cast(&spread, &source)?
            }
            _ => cast(&numbers, &source)?,
        };
        let (limit_row, expected) = if operator == Operator::Gt {
            (3 * ZONE + 100, [0, 0, 0, ZONE])
        } else {
            (ZONE - 100, [ZONE, 0, 0, 0])
        };
        let limit = ScalarValue::try_from_array(&cast(&column, &target)?, limit_row)?;
        let schema = Arc::new(Schema::new(vec![Field::new("c", source, true)]));
        let filter = Arc::new(df_expr::BinaryExpr::new(
            Arc::new(df_expr::CastExpr::new(
                Arc::new(df_expr::Column::new("c", 0)),
                target,
                None,
            )),
            operator,
            df_expr::lit(limit),
        )) as Arc<dyn PhysicalExpr>;
        let convertor = DefaultExpressionConvertor::default();
        assert!(
            convertor.can_be_pushed_down(&filter, &schema),
            "the filter is pushed down"
        );

        let session = VortexSession::default();
        let batch = RecordBatch::try_new(Arc::clone(&schema), vec![column])?;
        let table = session.arrow().from_arrow_record_batch(batch, &schema)?;
        let mut bytes = ByteBufferMut::empty();
        session
            .write_options()
            .write(&mut bytes, table.to_array_stream())
            .await?;
        let file = session.open_options().open_buffer(bytes.freeze())?;
        let reader = file.layout_reader()?;
        let predicate = convertor
            .convert_predicate(filter.as_ref(), &schema)?
            .bind(reader.dtype())?;
        let kept = reader
            .pruning_evaluation(&(0..rows as u64), &predicate, Mask::new_true(rows))?
            .await?;
        let zones: Vec<_> = (0..4)
            .map(|zone| kept.slice(zone * ZONE..(zone + 1) * ZONE).true_count())
            .collect();
        assert_eq!(zones, expected, "rows left to read in each zone");
        Ok(())
    }
}
