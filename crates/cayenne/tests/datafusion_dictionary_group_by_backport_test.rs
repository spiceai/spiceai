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

//! Guards for the dictionary `GROUP BY` backports the `DataFusion` fork carries
//! (apache/datafusion#23187, #24418, #25238, #25185 and #25652, and the single
//! dictionary group values of apache/datafusion#27272; see
//! `docs/dev/fork_patches.md`).
//!
//! Without them a dictionary group key falls back to row-format grouping, which
//! gives the same rows more slowly, so the first test pins the path itself: a
//! dictionary key must take the column-wise group values. The second requires
//! that grouping on dictionaries answers as grouping on their values does, over
//! batches whose dictionaries differ, repeat a value under two keys, and hold
//! NULL keys and NULL values.
//!
//! A single dictionary key takes group values of its own, which intern each
//! batch's dictionary values rather than its rows. Without them it takes the
//! column-wise group values, which give the same groups at more CPU per row and
//! hold a hash per row of the largest batch, so the third test pins the path by
//! that memory, and the fourth the group numbering, NULLs and partial emission
//! the column-wise group values have.

use std::sync::Arc;

use arrow::array::{
    Array, ArrayRef, DictionaryArray, Int64Array, RecordBatch, StringArray, StringViewArray,
    UInt32Array,
};
use arrow::datatypes::{DataType, Field, Schema, SchemaRef, UInt32Type};
use arrow::util::display::array_value_to_string;
use datafusion::datasource::MemTable;
use datafusion::logical_expr::EmitTo;
use datafusion::physical_plan::aggregates::group_values::multi_group_by::{
    GroupValuesColumn, supported_schema,
};
use datafusion::physical_plan::aggregates::group_values::{GroupValues, new_group_values};
use datafusion::physical_plan::aggregates::order::GroupOrdering;
use datafusion::prelude::{SessionConfig, SessionContext};

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

fn dictionary_type() -> DataType {
    DataType::Dictionary(Box::new(DataType::UInt32), Box::new(DataType::Utf8))
}

/// A dictionary key, alone or beside other keys, takes the column-wise group
/// values rather than the row-format fallback.
#[test]
fn a_dictionary_group_key_takes_the_column_wise_group_values() {
    for fields in [
        vec![Field::new("d", dictionary_type(), true)],
        vec![
            Field::new("d", dictionary_type(), true),
            Field::new("n", DataType::Int64, true),
        ],
        vec![
            Field::new("n", DataType::Int64, true),
            Field::new(
                "d",
                DataType::Dictionary(Box::new(DataType::UInt16), Box::new(DataType::Utf8)),
                true,
            ),
        ],
    ] {
        let schema = Schema::new(fields);
        assert!(
            supported_schema(&schema),
            "a dictionary group key must take the column-wise group values: {schema:?}"
        );
    }
}

/// One batch: `keys` into `values`, beside `n` and `x`.
fn batch(
    schema: &SchemaRef,
    keys: &[Option<u32>],
    values: &[Option<&str>],
    n: &[i64],
) -> TestResult<RecordBatch> {
    let values: ArrayRef = Arc::new(StringArray::from(values.to_vec()));
    let d = DictionaryArray::<UInt32Type>::try_new(UInt32Array::from(keys.to_vec()), values)?;
    let x: Vec<i64> = (0..keys.len())
        .map(|row| i64::try_from(row).map(|row| row * 7 % 11))
        .collect::<Result<_, _>>()?;
    Ok(RecordBatch::try_new(
        Arc::clone(schema),
        vec![
            Arc::new(d),
            Arc::new(Int64Array::from(n.to_vec())),
            Arc::new(Int64Array::from(x)),
        ],
    )?)
}

/// Every row rendered as `a|b|…`, sorted.
async fn sorted_rows(ctx: &SessionContext, sql: &str) -> TestResult<Vec<String>> {
    let mut rows = Vec::new();
    for batch in ctx.sql(sql).await?.collect().await? {
        for row in 0..batch.num_rows() {
            let mut rendered = Vec::with_capacity(batch.num_columns());
            for column in batch.columns() {
                rendered.push(if column.is_null(row) {
                    "NULL".to_string()
                } else {
                    array_value_to_string(column, row)?
                });
            }
            rows.push(rendered.join("|"));
        }
    }
    rows.sort_unstable();
    Ok(rows)
}

/// Grouping on dictionary keys gives the groups grouping on their values gives:
/// a value under two keys of one dictionary, or in two batches' dictionaries, is
/// one group, and a NULL key and a key to a NULL value are the one NULL group.
#[tokio::test(flavor = "multi_thread")]
async fn grouping_on_dictionaries_answers_as_grouping_on_their_values() -> TestResult {
    let schema = Arc::new(Schema::new(vec![
        Field::new("d", dictionary_type(), true),
        Field::new("n", DataType::Int64, true),
        Field::new("x", DataType::Int64, true),
    ]));
    let batches = [
        // "a" under keys 0 and 2, a NULL value under key 3, and NULL keys.
        batch(
            &schema,
            &[Some(0), Some(1), Some(2), Some(3), None, Some(0), Some(2)],
            &[Some("a"), Some("b"), Some("a"), None],
            &[1, 1, 1, 2, 2, 1, 2],
        )?,
        // Another dictionary over some of the same values, in another order.
        batch(
            &schema,
            &[Some(0), Some(1), Some(1), None, Some(2)],
            &[Some("b"), Some("a"), Some("c")],
            &[1, 1, 2, 2, 1],
        )?,
        // A dictionary none of whose values the rows use but one.
        batch(
            &schema,
            &[Some(3), Some(3), Some(3)],
            &[Some("x"), Some("y"), Some("z"), Some("a")],
            &[2, 2, 1],
        )?,
    ];
    let as_strings = |batch: &RecordBatch| -> TestResult<RecordBatch> {
        let strings = arrow::compute::cast(batch.column(0), &DataType::Utf8)?;
        Ok(RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("d", DataType::Utf8, true),
                Field::new("n", DataType::Int64, true),
                Field::new("x", DataType::Int64, true),
            ])),
            vec![
                strings,
                Arc::clone(batch.column(1)),
                Arc::clone(batch.column(2)),
            ],
        )?)
    };
    let strings: Vec<RecordBatch> = batches.iter().map(as_strings).collect::<TestResult<_>>()?;

    // Several partitions, so partial aggregates are merged by a final one.
    let ctx = SessionContext::new_with_config(SessionConfig::new().with_target_partitions(4));
    let partitions: Vec<Vec<RecordBatch>> = batches.iter().map(|b| vec![b.clone()]).collect();
    ctx.register_table(
        "t",
        Arc::new(MemTable::try_new(Arc::clone(&schema), partitions)?),
    )?;
    let oracle_schema = strings[0].schema();
    let oracle_partitions: Vec<Vec<RecordBatch>> =
        strings.iter().map(|b| vec![b.clone()]).collect();
    ctx.register_table(
        "oracle",
        Arc::new(MemTable::try_new(oracle_schema, oracle_partitions)?),
    )?;

    for query in [
        "SELECT d, count(*), min(x), max(x), sum(n) FROM {t} GROUP BY d",
        "SELECT d, n, count(*), max(x) FROM {t} GROUP BY d, n",
        "SELECT n, d, count(*) FROM {t} GROUP BY n, d",
    ] {
        let got = sorted_rows(&ctx, &query.replace("{t}", "t")).await?;
        let expected = sorted_rows(&ctx, &query.replace("{t}", "oracle")).await?;
        assert_eq!(got, expected, "{query}");
    }
    // The groups are those of the values, NULL once: a, b, c, NULL.
    assert_eq!(
        sorted_rows(&ctx, "SELECT d, count(*) FROM t GROUP BY d").await?,
        vec!["NULL|3", "a|9", "b|2", "c|1"]
    );
    Ok(())
}

/// A single dictionary key of view strings, as Cayenne returns a string column
/// its files store as dictionaries.
fn view_dictionary(keys: &[Option<u32>], values: &[Option<&str>]) -> TestResult<ArrayRef> {
    let values: ArrayRef = Arc::new(StringViewArray::from(values.to_vec()));
    Ok(Arc::new(DictionaryArray::<UInt32Type>::try_new(
        UInt32Array::from(keys.to_vec()),
        values,
    )?))
}

fn view_dictionary_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![Field::new(
        "d",
        DataType::Dictionary(Box::new(DataType::UInt32), Box::new(DataType::Utf8View)),
        true,
    )]))
}

/// `array` (a dictionary) as its values, one per row.
fn strings(array: &ArrayRef) -> TestResult<Vec<Option<String>>> {
    let plain = arrow::compute::cast(array, &DataType::Utf8)?;
    let plain = plain
        .as_any()
        .downcast_ref::<StringArray>()
        .ok_or("strings")?;
    Ok(plain
        .iter()
        .map(|value| value.map(str::to_string))
        .collect())
}

/// The group values of a single dictionary key intern each batch's dictionary
/// values, so they hold memory for the distinct values. The column-wise group
/// values, which a single dictionary key takes without them, hold a hash for
/// every row of the batch, and the same batch makes them hold more than a byte
/// per row.
#[test]
fn a_single_dictionary_group_key_holds_memory_for_its_values_not_its_rows() -> TestResult {
    const ROWS: usize = 65_536;
    let values = [
        Some("checkout"),
        Some("cart"),
        Some("payments"),
        Some("auth"),
    ];
    let keys: Vec<Option<u32>> = (0..ROWS)
        .map(|row| Some(u32::try_from(row % values.len()).expect("fits")))
        .collect();
    let batch = view_dictionary(&keys, &values)?;
    let schema = view_dictionary_schema();

    let mut single = new_group_values(Arc::clone(&schema), &GroupOrdering::None)?;
    let mut groups = Vec::new();
    single.intern(std::slice::from_ref(&batch), &mut groups)?;
    assert_eq!(single.len(), values.len());
    assert_eq!(&groups[..5], &[0, 1, 2, 3, 0]);

    let mut column_wise = GroupValuesColumn::<false>::try_new(Arc::clone(&schema))?;
    let mut column_groups = Vec::new();
    column_wise.intern(std::slice::from_ref(&batch), &mut column_groups)?;
    assert_eq!(column_groups, groups, "both number the groups alike");
    assert!(
        column_wise.size() > ROWS,
        "precondition: the column-wise group values hold memory per row: {} bytes",
        column_wise.size()
    );
    assert!(
        single.size() < ROWS,
        "a single dictionary key must take group values that hold memory for its values, not its {ROWS} rows: {} bytes (the column-wise group values hold {})",
        single.size(),
        column_wise.size()
    );
    Ok(())
}

/// The group values of a single dictionary key number new groups in the order
/// of their first rows, whatever the order of the dictionary's values, across
/// batches with different dictionaries; a NULL key and a key to a NULL value are
/// one group; and they emit a dictionary of the key's type, all groups or the
/// first `n`, renumbering the groups they keep.
#[test]
fn a_single_dictionary_group_key_numbers_groups_by_their_first_rows() -> TestResult {
    let schema = view_dictionary_schema();
    let mut group_values = new_group_values(Arc::clone(&schema), &GroupOrdering::None)?;
    let mut groups = Vec::new();

    // Rows: "b", "c", NULL key, "b", "a", NULL value, "c".
    let first = view_dictionary(
        &[Some(2), Some(0), None, Some(2), Some(1), Some(3), Some(0)],
        &[Some("c"), Some("a"), Some("b"), None],
    )?;
    group_values.intern(&[first], &mut groups)?;
    assert_eq!(groups, vec![0, 1, 2, 0, 3, 2, 1]);
    assert_eq!(group_values.len(), 4);

    // Another dictionary: "d" is new, "a" and NULL are not.
    let second = view_dictionary(
        &[Some(1), Some(0), None, Some(2)],
        &[Some("a"), Some("d"), None],
    )?;
    group_values.intern(&[second], &mut groups)?;
    assert_eq!(groups, vec![4, 3, 2, 2]);

    let emitted = group_values.emit(EmitTo::First(2))?;
    assert_eq!(emitted.len(), 1);
    assert_eq!(emitted[0].data_type(), schema.field(0).data_type());
    assert_eq!(
        strings(&emitted[0])?,
        vec![Some("b".to_string()), Some("c".to_string())]
    );
    // The groups kept are renumbered from zero: NULL, "a", "d".
    let third = view_dictionary(
        &[Some(0), Some(1), None, Some(2)],
        &[Some("d"), Some("a"), Some("e")],
    )?;
    group_values.intern(&[third], &mut groups)?;
    assert_eq!(groups, vec![2, 1, 0, 3]);
    let emitted = group_values.emit(EmitTo::All)?;
    assert_eq!(emitted[0].data_type(), schema.field(0).data_type());
    assert_eq!(
        strings(&emitted[0])?,
        vec![
            None,
            Some("a".to_string()),
            Some("d".to_string()),
            Some("e".to_string())
        ]
    );
    assert!(group_values.is_empty());
    Ok(())
}
