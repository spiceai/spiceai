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
//!
//! A key of dictionaries and integer-like primitives packs into one integer
//! (spiceai/datafusion#325); the fifth test pins that path
//! and its group numbering, NULLs and partial emission. The sixth pins, for both
//! of these group values, that batches over one dictionary share the table from
//! its values to their groups. The next guards the fork's fix to the column-wise group values'
//! partial emission.
//!
//! The fork keeps a column's statistics through a cast that packs it into a
//! dictionary (spiceai/datafusion#325); the last test
//! requires that they stay exact only where the dictionary's keys index every
//! value, so a `COUNT` over a cast that runs out of keys fails rather than being
//! answered from them.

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
use datafusion::physical_plan::aggregates::group_values::{
    GroupValues, new_group_values, packs_group_keys,
};
use datafusion::physical_plan::aggregates::order::GroupClustering;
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

    let mut single = new_group_values(Arc::clone(&schema), &GroupClustering::None)?;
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
    let mut group_values = new_group_values(Arc::clone(&schema), &GroupClustering::None)?;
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

fn view_dictionary_and_status_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        view_dictionary_schema().field(0).clone(),
        Field::new("s", DataType::Int64, true),
    ]))
}

/// A `GROUP BY` of two or more columns, dictionaries or integer-like
/// primitives with at least one dictionary, packs each row's key into one
/// integer: it finds a row's group by comparing integers, looking at each
/// dictionary value once per batch. Without that path the column-wise group
/// values take these keys and give the same groups at more CPU per row, so the
/// first assertion pins the path; the rest pin what the packed group values
/// promise: groups numbered by their first rows across batches with different
/// dictionaries, one value under two keys one group, a NULL key and a key to a
/// NULL value one group, partial emission renumbering the groups kept, and the
/// emitted columns in the schema's types.
#[test]
fn dictionary_and_integer_group_keys_pack_into_one_integer() -> TestResult {
    let dictionary = view_dictionary_schema().field(0).data_type().clone();
    for (fields, packs) in [
        (vec![dictionary.clone(), DataType::Int64], true),
        (vec![DataType::Int64, dictionary.clone()], true),
        (vec![dictionary.clone(), dictionary.clone()], true),
        (
            vec![dictionary.clone(), DataType::Int32, DataType::Int16],
            true,
        ),
        (vec![DataType::Int64, DataType::Int64], false),
        (vec![dictionary.clone()], false),
        (vec![dictionary.clone(), DataType::Utf8], false),
        (vec![dictionary, DataType::Float64], false),
    ] {
        let schema = Schema::new(
            fields
                .iter()
                .enumerate()
                .map(|(i, data_type)| Field::new(format!("c{i}"), data_type.clone(), true))
                .collect::<Vec<_>>(),
        );
        assert_eq!(
            packs_group_keys(&schema, &GroupClustering::None),
            packs,
            "{fields:?}"
        );
    }

    let schema = view_dictionary_and_status_schema();
    let mut group_values = new_group_values(Arc::clone(&schema), &GroupClustering::None)?;
    let mut groups = Vec::new();
    // Rows: (b, 200), (a, 200), (NULL key, 404), (b again under another key,
    // 200), (NULL value, 404), (a, NULL).
    let first: Vec<ArrayRef> = vec![
        view_dictionary(
            &[Some(2), Some(0), None, Some(3), Some(1), Some(0)],
            &[Some("a"), None, Some("b"), Some("b")],
        )?,
        Arc::new(Int64Array::from(vec![
            Some(200),
            Some(200),
            Some(404),
            Some(200),
            Some(404),
            None,
        ])),
    ];
    group_values.intern(&first, &mut groups)?;
    assert_eq!(groups, vec![0, 1, 2, 0, 2, 3]);

    // Another dictionary: (c, 200) is new.
    let second: Vec<ArrayRef> = vec![
        view_dictionary(&[Some(1), Some(0), None], &[Some("c"), Some("a")])?,
        Arc::new(Int64Array::from(vec![Some(200), Some(200), Some(404)])),
    ];
    group_values.intern(&second, &mut groups)?;
    assert_eq!(groups, vec![1, 4, 2]);

    let emitted = group_values.emit(EmitTo::First(2))?;
    assert_eq!(emitted[0].data_type(), schema.field(0).data_type());
    assert_eq!(emitted[1].data_type(), schema.field(1).data_type());
    assert_eq!(
        strings(&emitted[0])?,
        vec![Some("b".to_string()), Some("a".to_string())]
    );
    assert_eq!(
        emitted[1].as_ref(),
        &Int64Array::from(vec![200, 200]) as &dyn Array
    );
    // The groups kept are renumbered from zero: (NULL, 404), (a, NULL), (c, 200).
    let third: Vec<ArrayRef> = vec![
        view_dictionary(&[Some(0), None, Some(1)], &[Some("c"), Some("a")])?,
        Arc::new(Int64Array::from(vec![Some(200), Some(404), None])),
    ];
    group_values.intern(&third, &mut groups)?;
    assert_eq!(groups, vec![2, 0, 1]);
    let emitted = group_values.emit(EmitTo::All)?;
    assert_eq!(
        strings(&emitted[0])?,
        vec![None, Some("a".to_string()), Some("c".to_string())]
    );
    assert_eq!(
        emitted[1].as_ref(),
        &Int64Array::from(vec![Some(404), None, Some(200)]) as &dyn Array
    );
    assert!(group_values.is_empty());
    Ok(())
}

/// Batches that share one dictionary share one table from its values to their groups,
/// which is not built again for each batch.
///
/// The memory shows it. A first batch of one row makes a small table of the values it
/// used, and a long batch over the same dictionary keeps that table, where one over a
/// copy of the dictionary makes a table with an entry for every value.
#[test]
fn batches_that_share_a_dictionary_share_the_groups_of_its_values() -> TestResult {
    const VALUES: usize = 4096;
    const ROWS: usize = 8192;
    let names: Vec<String> = (0..VALUES).map(|value| format!("value {value}")).collect();
    let names: Vec<Option<&str>> = names.iter().map(|name| Some(name.as_str())).collect();
    let dictionary: ArrayRef = Arc::new(StringViewArray::from(names.clone()));
    let copy: ArrayRef = Arc::new(StringViewArray::from(names));
    let rows = |rows: usize, values: &ArrayRef, columns: usize| -> TestResult<Vec<ArrayRef>> {
        let keys = UInt32Array::from(vec![7; rows]);
        let d = DictionaryArray::<UInt32Type>::try_new(keys, Arc::clone(values))?;
        let mut batch: Vec<ArrayRef> = vec![Arc::new(d)];
        if columns == 2 {
            batch.push(Arc::new(Int64Array::from(vec![200; rows])));
        }
        Ok(batch)
    };

    for schema in [
        view_dictionary_schema(),
        view_dictionary_and_status_schema(),
    ] {
        let columns = schema.fields().len();
        let size_after = |second: &ArrayRef| -> TestResult<usize> {
            let mut group_values = new_group_values(Arc::clone(&schema), &GroupClustering::None)?;
            let mut groups = Vec::new();
            group_values.intern(&rows(1, &dictionary, columns)?, &mut groups)?;
            assert_eq!(groups, vec![0]);
            group_values.intern(&rows(ROWS, second, columns)?, &mut groups)?;
            assert_eq!(groups, vec![0; ROWS]);
            assert_eq!(group_values.len(), 1);
            Ok(group_values.size())
        };
        let shared = size_after(&dictionary)?;
        let copied = size_after(&copy)?;
        assert!(
            shared + VALUES <= copied,
            "{schema:?}: {shared} bytes after two batches over one dictionary, {copied} after \
             batches over two equal ones"
        );
    }
    Ok(())
}

/// After the column-wise group values emit their first groups, every group they
/// keep stays findable, also groups whose keys share a hash: hashing skips
/// NULLs, so keys of nullable columns with the same non-NULL values in the same
/// order, such as (1, NULL, 2) and (1, 2, NULL), do. Without the fork's fix a
/// kept group could drop out of the hash table, and a later row of it started a
/// second group of the same key.
#[test]
fn kept_groups_stay_findable_after_emitting_the_first_groups() -> TestResult {
    let schema = Arc::new(Schema::new(vec![
        Field::new("a", DataType::Int64, true),
        Field::new("b", DataType::Int64, true),
        Field::new("c", DataType::Int64, true),
    ]));
    // Every key of {NULL, 1, 2}³ appears in each batch, in a seeded order.
    let mut state = 0x9E37_79B9_7F4A_7C15_u64;
    let mut next = move |n: usize| {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        usize::try_from(state % u64::try_from(n).expect("fits")).expect("fits")
    };
    let value = |code: usize| (code > 0).then(|| i64::try_from(code).expect("fits"));
    for round in 0..20 {
        let mut group_values = new_group_values(Arc::clone(&schema), &GroupClustering::None)?;
        // Each kept group's key, by group index.
        let mut kept: Vec<[Option<i64>; 3]> = Vec::new();
        for step in 0..6 {
            let mut keys: Vec<[Option<i64>; 3]> = (0..27)
                .map(|code| [value(code % 3), value(code / 3 % 3), value(code / 9)])
                .collect();
            for i in (1..keys.len()).rev() {
                keys.swap(i, next(i + 1));
            }
            let cols: Vec<ArrayRef> = (0..3)
                .map(|column| {
                    Arc::new(Int64Array::from(
                        keys.iter().map(|key| key[column]).collect::<Vec<_>>(),
                    )) as ArrayRef
                })
                .collect();
            let mut groups = Vec::new();
            group_values.intern(&cols, &mut groups)?;
            for (key, &group) in keys.iter().zip(&groups) {
                match kept.iter().position(|k| k == key) {
                    Some(index) => assert_eq!(
                        group, index,
                        "round {round} step {step}: the kept group {key:?} must keep its index"
                    ),
                    None => assert!(group >= kept.len(), "round {round} step {step}"),
                }
            }
            let mut new: Vec<(usize, [Option<i64>; 3])> = keys
                .iter()
                .zip(&groups)
                .filter(|(_, group)| **group >= kept.len())
                .map(|(key, group)| (*group, *key))
                .collect();
            new.sort_unstable();
            new.dedup();
            kept.extend(new.into_iter().map(|(_, key)| key));
            assert_eq!(group_values.len(), kept.len(), "round {round} step {step}");
            let n = 1 + next(kept.len() - 1);
            group_values.emit(EmitTo::First(n))?;
            kept.drain(..n);
        }
    }
    Ok(())
}

/// A cast that packs a column into a dictionary fails on a batch with more
/// distinct values than its keys index, and a `COUNT` over the cast fails too:
/// the fork keeps the cast's statistics exact only where its keys index every
/// value, so the optimizer answers the `COUNT` from them there and runs the cast
/// elsewhere, rather than answering a query that must fail.
#[tokio::test(flavor = "multi_thread")]
async fn a_count_over_a_dictionary_cast_that_runs_out_of_keys_fails() -> TestResult {
    let schema = Arc::new(Schema::new(vec![Field::new("s", DataType::Utf8, false)]));
    let values: StringArray = (0..129).map(|value| Some(format!("v{value}"))).collect();
    let batch = RecordBatch::try_new(Arc::clone(&schema), vec![Arc::new(values)])?;
    // One partition, so the scan returns the 129 values in one batch.
    let ctx = SessionContext::new_with_config(SessionConfig::new().with_target_partitions(1));
    ctx.register_table("t", Arc::new(MemTable::try_new(schema, vec![vec![batch]])?))?;

    // `Int8` keys index 128 values.
    for sql in [
        "SELECT COUNT(d) FROM (SELECT arrow_cast(s, 'Dictionary(Int8, Utf8)') AS d FROM t)",
        "SELECT COUNT(u) FROM \
         (SELECT arrow_cast(arrow_cast(s, 'Dictionary(Int8, Utf8)'), 'Utf8') AS u FROM t)",
    ] {
        match ctx.sql(sql).await?.collect().await {
            Ok(batches) => {
                return Err(format!(
                    "{sql} answered {batches:?}, but Int8 keys index 128 of the 129 values"
                )
                .into());
            }
            Err(error) => assert!(
                error
                    .to_string()
                    .contains("Dictionary key bigger than the key type"),
                "{sql}: {error}"
            ),
        }
    }

    // `UInt8` keys index 256 values: the count is answered from the statistics.
    let sql = "SELECT COUNT(d) FROM (SELECT arrow_cast(s, 'Dictionary(UInt8, Utf8)') AS d FROM t)";
    let plan = ctx.sql(sql).await?.create_physical_plan().await?;
    assert_eq!(
        datafusion::physical_plan::displayable(plan.as_ref())
            .indent(true)
            .to_string(),
        "ProjectionExec: expr=[129 as count(d)]\n  PlaceholderRowExec\n"
    );
    assert_eq!(sorted_rows(&ctx, sql).await?, vec!["129".to_string()]);
    Ok(())
}
