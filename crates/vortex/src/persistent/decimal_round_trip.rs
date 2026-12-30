// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2024-2026 The Spice.ai OSS Authors

//! Decimal columns written to a Vortex file and read back through the scan, whole and
//! with filters the scan evaluates.
//!
//! A file stores a decimal in the narrowest integer that holds its values, and a read
//! brings it back to Arrow's 16 bytes. The expected rows are the source Arrow arrays, and
//! for a filter the rows Arrow's own compute kernels keep of them; none come from Vortex.

use std::sync::Arc;

use datafusion::arrow::array::{
    Array as _, ArrayRef, BooleanArray, Decimal128Array, Int64Array, RecordBatch, Scalar,
};
use datafusion::arrow::compute::kernels::cmp::{eq, gt_eq, lt, lt_eq};
use datafusion::arrow::compute::{
    and, concat_batches, filter_record_batch, is_null, sort_to_indices, take_record_batch,
};
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::datasource::MemTable;
use futures::TryStreamExt as _;
use object_store::ObjectStoreExt as _;
use rstest::rstest;
use vortex::VortexSessionDefault;
use vortex::array::MaskFuture;
use vortex::array::arrays::decimal::DecimalArrayExt as _;
use vortex::array::arrays::{Decimal, WidenArray};
use vortex::arrow::ArrowSessionExt;
use vortex::dtype::{DecimalType, PType};
use vortex::encodings::decimal_byte_parts::{DecimalByteParts, DecimalBytePartsArraySlotsExt};
use vortex::expr::{get_item, root};
use vortex::file::{OpenOptionsSessionExt, VortexFile, WriteOptionsSessionExt};
use vortex::io::VortexWrite;
use vortex::io::object_store::ObjectStoreWrite;
use vortex::session::VortexSession;

use self::Stored::{Parts, Plain};
use super::tests::physical_plan_display;
use crate::common_tests::TestSessionContext;

/// The batches of the source: more rows than one data block or one batch of a read, and
/// one batch without rows.
const BATCH_ROWS: &[usize] = &[8_192, 0, 10_000, 2_308];

/// Which rows of a column are null.
#[derive(Clone, Copy, PartialEq)]
enum Nulls {
    /// None, and the column is `NOT NULL`.
    Never,
    Some,
    Most,
    All,
}

/// How a file stores the values of a decimal column.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Stored {
    /// As decimals of this width, which is the one their precision selects.
    Plain(DecimalType),
    /// As decimal byte parts over this integer, which can be narrower.
    Parts(PType),
}

/// A `DECIMAL(precision, scale)` column holding values from `low` to `high`, both included.
struct Column {
    name: &'static str,
    precision: u8,
    scale: i8,
    low: i128,
    high: i128,
    nulls: Nulls,
    /// The number of different values, when it is to be stored as a dictionary.
    distinct: Option<usize>,
    /// How a file stores its values, where the test depends on it.
    stored: Option<Stored>,
}

const fn column(
    name: &'static str,
    (precision, scale): (u8, i8),
    (low, high): (i128, i128),
    nulls: Nulls,
    stored: Option<Stored>,
) -> Column {
    Column {
        name,
        precision,
        scale,
        low,
        high,
        nulls,
        distinct: None,
        stored,
    }
}

/// The largest value of `digits` digits.
const fn nines(digits: u32) -> i128 {
    10_i128.pow(digits) - 1
}

const COLUMNS: &[Column] = &[
    // The extremes of a precision, for each width a precision selects.
    column(
        "p2",
        (2, 1),
        (-nines(2), nines(2)),
        Nulls::Some,
        Some(Plain(DecimalType::I8)),
    ),
    column(
        "p4",
        (4, 2),
        (-nines(4), nines(4)),
        Nulls::Some,
        Some(Plain(DecimalType::I16)),
    ),
    column(
        "p9",
        (9, 2),
        (-nines(9), nines(9)),
        Nulls::Some,
        Some(Plain(DecimalType::I32)),
    ),
    column(
        "p18",
        (18, 2),
        (-nines(18), nines(18)),
        Nulls::Some,
        Some(Parts(PType::I64)),
    ),
    column("p38", (38, 2), (-nines(38), nines(38)), Nulls::Some, None),
    // Values narrower than their precision needs. `_full` columns reach the extremes of the
    // stored integer, which are past the digits a decimal of that width may have.
    column(
        "money_i8",
        (15, 2),
        (-99, 99),
        Nulls::Some,
        Some(Parts(PType::I8)),
    ),
    column(
        "money_i8_full",
        (15, 2),
        (-128, 127),
        Nulls::Some,
        Some(Parts(PType::I8)),
    ),
    column(
        "money_i16",
        (15, 2),
        (-nines(4), nines(4)),
        Nulls::Some,
        Some(Parts(PType::I16)),
    ),
    column(
        "money_i16_full",
        (15, 2),
        (-32_768, 32_767),
        Nulls::Some,
        Some(Parts(PType::I16)),
    ),
    column(
        "money_i32",
        (15, 2),
        (-nines(9), nines(9)),
        Nulls::Some,
        Some(Parts(PType::I32)),
    ),
    column(
        "money_i32_full",
        (15, 2),
        (-2_147_483_648, 2_147_483_647),
        Nulls::Some,
        Some(Parts(PType::I32)),
    ),
    column(
        "money_i64",
        (15, 2),
        (-nines(15), nines(15)),
        Nulls::Some,
        Some(Parts(PType::I64)),
    ),
    column(
        "money_not_null",
        (15, 2),
        (-nines(9), nines(9)),
        Nulls::Never,
        Some(Parts(PType::I32)),
    ),
    column(
        "money_mostly_null",
        (15, 2),
        (-nines(4), nines(4)),
        Nulls::Most,
        None,
    ),
    column("money_all_null", (15, 2), (0, 0), Nulls::All, None),
    Column {
        distinct: Some(50),
        ..column(
            "money_dictionary",
            (15, 2),
            (-nines(9), nines(9)),
            Nulls::Some,
            Some(Parts(PType::I32)),
        )
    },
];

impl Column {
    fn field(&self) -> Field {
        Field::new(
            self.name,
            DataType::Decimal128(self.precision, self.scale),
            self.nulls != Nulls::Never,
        )
    }

    /// The unscaled value of `row`: both extremes and zero in every hundred rows or so, and a
    /// spread of the values between them.
    fn value(&self, row: usize) -> Option<i128> {
        let null = match self.nulls {
            Nulls::Never => false,
            Nulls::Some => row % 7 == 3,
            Nulls::Most => row % 100 >= 3,
            Nulls::All => true,
        };
        if null {
            return None;
        }
        let row = self.distinct.map_or(row, |distinct| row % distinct);
        Some(match row % 100 {
            0 => self.low,
            1 => self.high,
            2 => 0,
            _ => {
                // An odd multiplier near 2^128 spreads neighbouring rows over the range.
                let spread = u128::try_from(row)
                    .expect("row fits in u128")
                    .wrapping_mul(0x9e37_79b9_7f4a_7c15_f39c_c060_5ced_c835);
                let values = self.high.abs_diff(self.low) + 1;
                self.low.wrapping_add_unsigned((spread >> 1) % values)
            }
        })
    }
}

fn source_schema() -> SchemaRef {
    let mut fields = vec![Field::new("id", DataType::Int64, false)];
    fields.extend(COLUMNS.iter().map(Column::field));
    Arc::new(Schema::new(fields))
}

fn source_batches() -> anyhow::Result<Vec<RecordBatch>> {
    let mut start = 0;
    BATCH_ROWS
        .iter()
        .map(|&rows| {
            let range = start..start + rows;
            start += rows;
            let ids = Int64Array::from_iter_values(range.clone().map(|row| row as i64));
            let mut arrays: Vec<ArrayRef> = vec![Arc::new(ids)];
            for column in COLUMNS {
                let values: Decimal128Array = range.clone().map(|row| column.value(row)).collect();
                arrays.push(Arc::new(
                    values.with_precision_and_scale(column.precision, column.scale)?,
                ));
            }
            Ok(RecordBatch::try_new(source_schema(), arrays)?)
        })
        .collect()
}

/// Declares the Vortex table `name` over `/name/` with the source's columns.
async fn create_table(ctx: &TestSessionContext, name: &str) -> anyhow::Result<()> {
    let columns = COLUMNS
        .iter()
        .map(|column| {
            let not_null = if column.nulls == Nulls::Never {
                " NOT NULL"
            } else {
                ""
            };
            format!(
                ", {} DECIMAL({}, {}){not_null}",
                column.name, column.precision, column.scale
            )
        })
        .collect::<String>();
    ctx.session
        .sql(&format!(
            "CREATE EXTERNAL TABLE {name} (id BIGINT NOT NULL{columns}) STORED AS vortex \
             LOCATION '/{name}/'"
        ))
        .await?
        .collect()
        .await?;
    Ok(())
}

/// Writes the source to the Vortex table `v` through the sink, and returns it as one batch.
async fn write_source(ctx: &TestSessionContext) -> anyhow::Result<RecordBatch> {
    let batches = source_batches()?;
    let source = concat_batches(&source_schema(), &batches)?;
    create_table(ctx, "v").await?;
    ctx.session.register_table(
        "m",
        Arc::new(MemTable::try_new(source_schema(), vec![batches])?),
    )?;
    ctx.session
        .sql("INSERT INTO v SELECT * FROM m")
        .await?
        .collect()
        .await?;
    Ok(source)
}

/// The rows `sql` returns, as one batch in `id` order.
async fn read(ctx: &TestSessionContext, sql: &str) -> anyhow::Result<RecordBatch> {
    let query = ctx.session.sql(sql).await?;
    let schema = Arc::new(query.schema().as_arrow().clone());
    let rows = concat_batches(&schema, &query.collect().await?)?;
    let order = sort_to_indices(rows.column_by_name("id").expect("an id column"), None, None)?;
    Ok(take_record_batch(&rows, &order)?)
}

/// Asserts that `actual` has the columns, row count, values and nulls of `expected`, naming
/// the first column and row that differ.
fn assert_same_rows(actual: &RecordBatch, expected: &RecordBatch, context: &str) {
    assert_eq!(
        actual.schema().fields(),
        expected.schema().fields(),
        "{context}"
    );
    assert_eq!(
        actual.num_rows(),
        expected.num_rows(),
        "{context}: row count"
    );
    for (index, field) in expected.schema().fields().iter().enumerate() {
        let (actual, expected) = (actual.column(index), expected.column(index));
        if actual != expected {
            let row = (0..expected.len())
                .find(|&row| actual.slice(row, 1) != expected.slice(row, 1))
                .expect("two different columns differ in a row");
            panic!(
                "{context}: column {} differs first in row {row}: read {:?}, wrote {:?}",
                field.name(),
                actual.slice(row, 1),
                expected.slice(row, 1),
            );
        }
    }
}

/// Opens every file of the table `v`.
async fn files(ctx: &TestSessionContext) -> anyhow::Result<Vec<VortexFile>> {
    let session = VortexSession::default();
    let mut files = Vec::new();
    let listed: Vec<_> = ctx.store.list(Some(&"v".into())).try_collect().await?;
    for object in listed {
        let bytes = ctx.store.get(&object.location).await?.bytes().await?;
        files.push(session.open_options().open_buffer(bytes)?);
    }
    Ok(files)
}

/// The ways in which `file` stores the values of `column`, each once per run of it.
async fn stored(file: &VortexFile, column: &str) -> anyhow::Result<Vec<Stored>> {
    let reader = file.layout_reader()?;
    let rows = file.row_count();
    let projection = get_item(column, root()).bind(reader.dtype())?;
    let read = reader
        .projection_evaluation(
            &(0..rows),
            &projection,
            MaskFuture::new_true(usize::try_from(rows)?),
        )?
        .await?;
    let mut stored: Vec<_> = read
        .depth_first_traversal()
        .filter_map(|array| {
            if let Some(parts) = array.as_opt::<DecimalByteParts>() {
                let integers = WidenArray::to_stored_integer(parts.msp());
                return Some(Parts(integers.dtype().as_ptype()));
            }
            Some(Plain(array.as_opt::<Decimal>()?.values_type()))
        })
        .collect();
    stored.dedup();
    Ok(stored)
}

#[rstest]
#[tokio::test]
async fn decimal_columns_read_back_what_was_written(
    #[values(false, true)] projection_pushdown: bool,
) -> anyhow::Result<()> {
    let ctx = TestSessionContext::new(projection_pushdown);
    let source = write_source(&ctx).await?;
    assert_eq!(source.num_rows(), BATCH_ROWS.iter().sum::<usize>());

    // The columns have to be stored in the widths they are here to cover.
    let files = files(&ctx).await?;
    assert!(!files.is_empty(), "the write produced a file");
    for file in &files {
        for column in COLUMNS {
            if let Some(expected) = column.stored {
                assert_eq!(
                    stored(file, column.name).await?,
                    vec![expected],
                    "how the file stores {}",
                    column.name
                );
            }
        }
        let has_dictionary = file
            .footer()
            .layout()
            .depth_first_traversal()
            .any(|node| node.is_ok_and(|node| node.encoding_id().as_ref() == "vortex.dict"));
        assert!(has_dictionary, "money_dictionary is stored as a dictionary");
    }

    let rows = read(&ctx, "SELECT * FROM v").await?;
    assert_same_rows(&rows, &source, "SELECT * FROM v");
    Ok(())
}

/// A filter on one column, as SQL and as the Arrow kernels that decide it. Values are
/// unscaled, of a `DECIMAL(15, 2)`.
#[derive(Clone, Copy, Debug)]
enum Filter {
    Eq(i128),
    Lt(i128),
    Between(i128, i128),
    IsNull,
}

impl Filter {
    fn sql(self, column: &str) -> String {
        let literal = |value: i128| {
            let sign = if value < 0 { "-" } else { "" };
            let digits = value.unsigned_abs();
            format!(
                "CAST('{sign}{}.{:02}' AS DECIMAL(15, 2))",
                digits / 100,
                digits % 100
            )
        };
        match self {
            Self::Eq(value) => format!("{column} = {}", literal(value)),
            Self::Lt(value) => format!("{column} < {}", literal(value)),
            Self::Between(low, high) => {
                format!("{column} BETWEEN {} AND {}", literal(low), literal(high))
            }
            Self::IsNull => format!("{column} IS NULL"),
        }
    }

    fn keep(self, values: &ArrayRef) -> anyhow::Result<BooleanArray> {
        let scalar = |value: i128| -> anyhow::Result<Scalar<Decimal128Array>> {
            Ok(Scalar::new(
                Decimal128Array::from(vec![value]).with_precision_and_scale(15, 2)?,
            ))
        };
        Ok(match self {
            Self::Eq(value) => eq(values, &scalar(value)?)?,
            Self::Lt(value) => lt(values, &scalar(value)?)?,
            Self::Between(low, high) => and(
                &gt_eq(values, &scalar(low)?)?,
                &lt_eq(values, &scalar(high)?)?,
            )?,
            Self::IsNull => is_null(values)?,
        })
    }
}

#[rstest]
#[tokio::test]
async fn filters_on_narrow_decimals_keep_the_rows_arrow_keeps(
    #[values(false, true)] projection_pushdown: bool,
) -> anyhow::Result<()> {
    let ctx = TestSessionContext::new(projection_pushdown);
    let source = write_source(&ctx).await?;

    for column in COLUMNS.iter().filter(|column| column.precision == 15) {
        let filters = [
            Filter::Eq(column.high),
            Filter::Eq(column.low),
            // `1.00` has three digits, one more than a decimal stored in 8 bits may have.
            Filter::Eq(100),
            // Past what 32 bits hold.
            Filter::Eq(10_i128.pow(12)),
            Filter::Lt(column.high),
            Filter::Lt(column.low),
            Filter::Lt(100),
            Filter::Lt(10_i128.pow(12)),
            Filter::Between(column.low / 2, column.high / 2),
            Filter::Between(-100, 100),
            Filter::Between(column.high, column.high.max(10_i128.pow(12))),
            Filter::IsNull,
        ];
        let projection = [0, source.schema().index_of(column.name)?];
        let mut kept = 0;
        for filter in filters {
            let sql = format!(
                "SELECT id, {} FROM v WHERE {}",
                column.name,
                filter.sql(column.name)
            );
            let keep = filter.keep(source.column(projection[1]))?;
            let expected = filter_record_batch(&source.project(&projection)?, &keep)?;
            kept += expected.num_rows();

            let plan = physical_plan_display(&ctx.session, &sql).await?;
            // `IS NULL` on a `NOT NULL` column needs no scan.
            if !(column.nulls == Nulls::Never && matches!(filter, Filter::IsNull)) {
                assert!(
                    plan.contains("predicate:") && !plan.contains("FilterExec"),
                    "the scan alone answers {sql}:\n{plan}"
                );
            }
            assert_same_rows(&read(&ctx, &sql).await?, &expected, &sql);
        }
        assert!(kept > 0, "a filter on {} keeps rows", column.name);
        if column.name == "money_i8" {
            assert_eq!(
                Filter::Eq(100)
                    .keep(source.column(projection[1]))?
                    .true_count(),
                0,
                "no value of money_i8 has three digits"
            );
        }
    }
    Ok(())
}

/// A file without rows reads back as no rows with every column's type.
#[tokio::test]
async fn a_file_without_rows_keeps_its_decimal_columns() -> anyhow::Result<()> {
    let ctx = TestSessionContext::default();
    let session = VortexSession::default();
    let schema = source_schema();
    let array = session
        .arrow()
        .from_arrow_record_batch(RecordBatch::new_empty(Arc::clone(&schema)), &schema)?;
    let mut writer =
        ObjectStoreWrite::new(Arc::clone(&ctx.store), &"empty/part.vortex".into()).await?;
    let summary = session
        .write_options()
        .write(&mut writer, array.to_array_stream())
        .await?;
    writer.shutdown().await?;
    assert_eq!(summary.row_count(), 0);

    create_table(&ctx, "empty").await?;
    for sql in [
        "SELECT * FROM empty",
        "SELECT * FROM empty WHERE money_i8 = CAST('1.00' AS DECIMAL(15, 2))",
    ] {
        assert_same_rows(
            &read(&ctx, sql).await?,
            &RecordBatch::new_empty(Arc::clone(&schema)),
            sql,
        );
    }
    Ok(())
}
