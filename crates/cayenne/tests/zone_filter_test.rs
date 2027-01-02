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

//! Tables whose data files hold zone filters (`cayenne_bloom_filter`): lookups,
//! deletes, upserts, refreshes, compactions and index builds each open those files,
//! and leave the rows a plain map of them holds.

#![expect(clippy::expect_used, reason = "a test helper fails its test")]

use super::common;
use super::common::lookup_index::{
    TableSpec, counters, file_mode_config, int64_column, open_table, poll_until, query,
};

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use arrow::array::{AsArray as _, Int64Array, StringArray, UInt64Array};
use arrow::datatypes::{DataType, Field, Schema, SchemaRef, UInt64Type};
use arrow::record_batch::RecordBatch;
use cayenne::CayenneTableProvider;
use cayenne::lookup_index::IndexPersistence;
use cayenne::metadata::{DeletionMode, VortexConfig};
use datafusion::datasource::TableProvider;
use datafusion::datasource::memory::MemorySourceConfig;
use datafusion::execution::runtime_env::RuntimeEnv;
use datafusion::functions::math::expr_fn::abs;
use datafusion::logical_expr::dml::InsertOp;
use datafusion::logical_expr::{col, lit};
use datafusion::physical_plan::collect;
use datafusion::prelude::{Expr, SessionConfig, SessionContext};
use vortex::VortexSessionDefault as _;
use vortex::buffer::ByteBuffer;
use vortex::file::OpenOptionsSessionExt as _;
use vortex_session::VortexSession;

const TABLE: &str = "traced";
/// Over seven zones, so that a write split into a few files still fills zones of each.
const WRITE_ROWS: i64 = 60_000;

fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("trace_id", DataType::Utf8, false),
        Field::new("hash", DataType::UInt64, true),
        Field::new("n", DataType::Int64, false),
    ]))
}

/// A number with no order between neighbouring keys, distinct for each.
fn mix(key: i64) -> u64 {
    key.cast_unsigned()
        .wrapping_add(1)
        .wrapping_mul(0x9e37_79b9_7f4a_7c15)
}

fn trace_id(key: i64) -> String {
    format!("{:032x}", mix(key))
}

fn hash(key: i64) -> Option<u64> {
    (key % 7 != 0).then(|| mix(key).rotate_left(17))
}

/// A row of each of `keys`, holding `n = key + version`.
fn rows(keys: impl IntoIterator<Item = i64>, version: i64) -> RecordBatch {
    let keys: Vec<i64> = keys.into_iter().collect();
    RecordBatch::try_new(
        schema(),
        vec![
            Arc::new(StringArray::from_iter_values(
                keys.iter().map(|&key| trace_id(key)),
            )),
            Arc::new(keys.iter().map(|&key| hash(key)).collect::<UInt64Array>()),
            Arc::new(Int64Array::from_iter_values(
                keys.iter().map(|&key| key + version),
            )),
        ],
    )
    .expect("batch")
}

/// Writes `batches` in one write of one partition, so that its files are as large as they
/// can be whatever the number of CPU cores.
async fn write(table: &Arc<CayenneTableProvider>, batches: Vec<RecordBatch>, op: InsertOp) {
    let config = SessionConfig::new().with_target_partitions(1);
    let ctx = SessionContext::new_with_config(config);
    let input = MemorySourceConfig::try_new_exec(&[batches], schema(), None).expect("input");
    let plan = table
        .insert_into(&ctx.state(), input, op)
        .await
        .expect("plan the write");
    collect(plan, ctx.task_ctx()).await.expect("write");
}

/// Deletes the rows of `filter`, and returns how many the delete says it deleted.
async fn delete(table: &Arc<CayenneTableProvider>, filter: Expr) -> u64 {
    let ctx = SessionContext::new();
    let plan = table
        .delete_from(&ctx.state(), vec![filter])
        .await
        .expect("plan the delete");
    let deleted = collect(plan, ctx.task_ctx()).await.expect("delete");
    deleted[0].column(0).as_primitive::<UInt64Type>().value(0)
}

async fn numbers(table: &Arc<CayenneTableProvider>, filter: &str) -> Vec<i64> {
    let sql = format!("SELECT n FROM {TABLE} WHERE {filter} ORDER BY n");
    int64_column(&query(table, TABLE, &sql).await)
}

/// The table holds exactly the rows of `model` (`n` by key), and a lookup of a key, or
/// of its hash, returns its row alone, or none for a key it does not hold.
async fn holds(table: &Arc<CayenneTableProvider>, model: &BTreeMap<i64, i64>, step: &str) {
    let mut all: Vec<i64> = model.values().copied().collect();
    all.sort_unstable();
    assert!(numbers(table, "true").await == all, "{step}: every row");
    for key in (0..4 * WRITE_ROWS).step_by(6_661) {
        let row: Vec<i64> = model.get(&key).copied().into_iter().collect();
        let found = numbers(table, &format!("trace_id = '{}'", trace_id(key))).await;
        assert_eq!(found, row, "{step}: the trace id of {key}");
        if let Some(hash) = hash(key) {
            let found = numbers(table, &format!("hash = {hash}")).await;
            assert_eq!(found, row, "{step}: the hash of {key}");
        }
    }
    let keys = [3, WRITE_ROWS + 5, 9 * WRITE_ROWS];
    let list = keys.map(|key| format!("'{}'", trace_id(key))).join(", ");
    let mut rows: Vec<i64> = keys
        .iter()
        .filter_map(|key| model.get(key))
        .copied()
        .collect();
    rows.sort_unstable();
    let found = numbers(table, &format!("trace_id IN ({list})")).await;
    assert_eq!(found, rows, "{step}: an IN list");
}

/// How many of the table's stored data files hold filters.
async fn files_with_filters(fixture: &common::TestFixture, table: &CayenneTableProvider) -> usize {
    let session = VortexSession::default();
    let files = fixture
        .data_store
        .list_files(&table.metadata().path)
        .await
        .expect("list the files");
    let mut holding = 0;
    for file in files.iter().filter(|file| file.is_data_file()) {
        let bytes = fixture.data_store.read(&file.path).await.expect("read");
        let file = session
            .open_options()
            .open_buffer(ByteBuffer::from(bytes.to_vec()))
            .expect("open");
        let filtered = cayenne_bloom_filter::filtered_columns(file.footer()).expect("filters");
        holding += usize::from(!filtered.is_empty());
    }
    holding
}

/// Every way a keyed table reads its own files back, in each deletion mode: to resolve
/// the keys a refresh repeats, to replace the rows an upsert supersedes, to delete by a
/// filter, and to compact.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_keyed_table_of_unordered_ids_keeps_its_rows() {
    for mode in [
        DeletionMode::Key,
        DeletionMode::Position,
        DeletionMode::Auto,
    ] {
        let fixture = common::TestFixture::new(common::BackendType::Sqlite)
            .await
            .expect("fixture");
        let config = VortexConfig {
            deletion_mode: mode,
            ..file_mode_config()
        };
        let spec = TableSpec::new(TABLE, schema(), &[])
            .config(config)
            .upsert_key("trace_id");
        let table = open_table(&fixture, Arc::new(RuntimeEnv::default()), spec).await;
        let mut model = BTreeMap::new();
        let mut put = |keys: Vec<i64>, version: i64| {
            model.extend(keys.iter().map(|&key| (key, key + version)));
            (rows(keys, version), model.clone())
        };

        let (first, _) = put((0..WRITE_ROWS).collect(), 0);
        let (repeats, expected) = put((0..WRITE_ROWS).step_by(3).collect(), 1_000_000);
        write(&table, vec![first, repeats], InsertOp::Overwrite).await;
        holds(&table, &expected, &format!("{mode:?} refresh")).await;

        let (fresh, _) = put((WRITE_ROWS..2 * WRITE_ROWS).collect(), 0);
        write(&table, vec![fresh], InsertOp::Append).await;
        let changed = (WRITE_ROWS / 2..5 * WRITE_ROWS / 2).step_by(2).collect();
        let (changed, mut expected) = put(changed, 2_000_000);
        write(&table, vec![changed], InsertOp::Append).await;
        holds(&table, &expected, &format!("{mode:?} upsert")).await;
        assert!(
            files_with_filters(&fixture, &table).await > 0,
            "{mode:?}: the files hold filters"
        );

        let deleted = WRITE_ROWS + 5;
        delete(&table, col("trace_id").eq(lit(trace_id(deleted)))).await;
        expected.remove(&deleted);
        let deleted = 2 * 6_661;
        delete(&table, col("hash").eq(lit(hash(deleted).expect("a hash")))).await;
        expected.remove(&deleted);
        holds(&table, &expected, &format!("{mode:?} delete")).await;

        table.force_full_compaction().await.expect("compact");
        holds(&table, &expected, &format!("{mode:?} compaction")).await;
    }
}

/// A trace of many rows is found by its id in files as they are appended, where a string
/// column whose values repeat has a writer of its own, and as they are compacted.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_id_that_many_rows_share_has_filters() {
    // At most 2,048 ids to a file: a scan then returns the column as a dictionary.
    const TRACE_ROWS: i64 = 30;
    let fixture = common::TestFixture::new(common::BackendType::Sqlite)
        .await
        .expect("fixture");
    let spec = TableSpec::new(TABLE, schema(), &[]);
    let table = open_table(&fixture, Arc::new(RuntimeEnv::default()), spec).await;
    for part in 0..2 {
        let keys = part * WRITE_ROWS..(part + 1) * WRITE_ROWS;
        let batch = RecordBatch::try_new(
            schema(),
            vec![
                Arc::new(StringArray::from_iter_values(
                    keys.clone().map(|key| trace_id(key / TRACE_ROWS)),
                )),
                Arc::new(UInt64Array::new_null(keys.clone().count())),
                Arc::new(Int64Array::from_iter_values(keys)),
            ],
        )
        .expect("batch");
        write(&table, vec![batch], InsertOp::Append).await;
    }
    let traces = 2 * WRITE_ROWS / TRACE_ROWS;
    for step in ["append", "compaction"] {
        assert!(
            files_with_filters(&fixture, &table).await > 0,
            "{step}: the files hold filters"
        );
        for trace in (0..traces).step_by(499).chain([traces - 1]) {
            let rows: Vec<i64> = (trace * TRACE_ROWS..(trace + 1) * TRACE_ROWS).collect();
            let found = numbers(&table, &format!("trace_id = '{}'", trace_id(trace))).await;
            assert_eq!(found, rows, "{step}: trace {trace}");
        }
        assert_eq!(
            numbers(&table, &format!("trace_id = '{}'", trace_id(traces))).await,
            Vec::<i64>::new(),
            "{step}: an absent trace"
        );
        let by_trace = format!("SELECT count(*) AS c FROM {TABLE} GROUP BY trace_id");
        assert_eq!(
            int64_column(&query(&table, TABLE, &by_trace).await),
            vec![TRACE_ROWS; usize::try_from(traces).expect("traces")],
            "{step}: the rows of each trace"
        );
        if step == "append" {
            assert!(table.force_full_compaction().await.expect("compact"));
            common::reclaim_delayed_deletes(&fixture, &table).await;
        }
    }
}

/// A delete that leaves out zones between the rows it looks for deletes those rows and no
/// others, also after an earlier delete in the same file, and when `DataFusion` evaluates
/// a part of its filter.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_delete_of_ids_in_distant_zones_deletes_their_rows_alone() {
    let fixture = common::TestFixture::new(common::BackendType::Sqlite)
        .await
        .expect("fixture");
    let spec = TableSpec::new(TABLE, schema(), &[]);
    let table = open_table(&fixture, Arc::new(RuntimeEnv::default()), spec).await;
    write(&table, vec![rows(0..WRITE_ROWS, 0)], InsertOp::Append).await;
    assert!(files_with_filters(&fixture, &table).await > 0);
    let mut model: BTreeMap<i64, i64> = (0..WRITE_ROWS).map(|key| (key, key)).collect();
    let ids = |keys: &[i64]| {
        let ids = keys.iter().map(|&key| lit(trace_id(key))).collect();
        col("trace_id").in_list(ids, false)
    };
    let steps = [
        ("one id", ids(&[8_195]), vec![8_195]),
        (
            "a deleted id and another",
            ids(&[8_195, 32_771]),
            vec![32_771],
        ),
        (
            "ids and a function",
            ids(&[16_400, 40_001, 57_002]).and(abs(col("n")).gt_eq(lit(40_001_i64))),
            vec![40_001, 57_002],
        ),
        ("an absent id", ids(&[WRITE_ROWS + 1]), vec![]),
    ];
    for (step, filter, keys) in steps {
        assert_eq!(delete(&table, filter).await, keys.len() as u64, "{step}");
        for key in keys {
            model.remove(&key);
        }
        holds(&table, &model, step).await;
    }
}

/// An append-only table: a lookup leaves out the zones without its value, a delete finds
/// its rows, a compaction writes filters again, and a reopened table builds its lookup
/// index from the files.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_append_only_table_of_unordered_ids_keeps_its_rows() {
    let fixture = common::TestFixture::new(common::BackendType::Sqlite)
        .await
        .expect("fixture");
    let env = Arc::new(RuntimeEnv::default());
    let open = |indexes| {
        let spec = TableSpec::new(TABLE, schema(), indexes).persistence(IndexPersistence::Disabled);
        open_table(&fixture, Arc::clone(&env), spec)
    };
    let table = open(&[]).await;
    let mut model = BTreeMap::new();
    for part in 0..3 {
        let keys = part * WRITE_ROWS..(part + 1) * WRITE_ROWS;
        model.extend(keys.clone().map(|key| (key, key)));
        write(&table, vec![rows(keys, 0)], InsertOp::Append).await;
    }
    holds(&table, &model, "append").await;
    let deleted = WRITE_ROWS + 5;
    delete(&table, col("trace_id").eq(lit(trace_id(deleted)))).await;
    model.remove(&deleted);
    holds(&table, &model, "delete").await;
    assert!(files_with_filters(&fixture, &table).await > 0, "appends");

    assert!(table.force_full_compaction().await.expect("compact"));
    common::reclaim_delayed_deletes(&fixture, &table).await;
    holds(&table, &model, "compaction").await;
    assert!(files_with_filters(&fixture, &table).await > 0, "compaction");
    drop(table);

    let table = open(&[&["trace_id"]]).await;
    table.init_scan_view_cache();
    poll_until(
        Duration::from_secs(30),
        Duration::from_millis(20),
        async || {
            let found = numbers(&table, &format!("trace_id = '{}'", trace_id(77))).await;
            assert_eq!(found, [77]);
            let now = counters(&table);
            if now.builds_published == 0 {
                Err(now)
            } else {
                Ok(())
            }
        },
        |now| format!("the index was not built from the files: {now:?}"),
    )
    .await;
    holds(&table, &model, "indexed").await;
}
