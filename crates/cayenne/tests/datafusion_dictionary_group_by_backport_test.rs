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
//! (apache/datafusion#23187, #24418, #25238, #25185 and #25652; see
//! `docs/dev/fork_patches.md`).
//!
//! Without them a dictionary group key falls back to row-format grouping, which
//! gives the same rows more slowly, so the first test pins the path itself: a
//! dictionary key must take the column-wise group values. The second requires
//! that grouping on dictionaries answers as grouping on their values does, over
//! batches whose dictionaries differ, repeat a value under two keys, and hold
//! NULL keys and NULL values.

use std::sync::Arc;

use arrow::array::{
    Array, ArrayRef, DictionaryArray, Int64Array, RecordBatch, StringArray, UInt32Array,
};
use arrow::datatypes::{DataType, Field, Schema, SchemaRef, UInt32Type};
use arrow::util::display::array_value_to_string;
use datafusion::datasource::MemTable;
use datafusion::physical_plan::aggregates::group_values::multi_group_by::supported_schema;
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
    ctx.register_table("t", Arc::new(MemTable::try_new(Arc::clone(&schema), partitions)?))?;
    let oracle_schema = strings[0].schema();
    let oracle_partitions: Vec<Vec<RecordBatch>> = strings.iter().map(|b| vec![b.clone()]).collect();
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
