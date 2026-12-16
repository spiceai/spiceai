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

//! A position delete on a table in the object-native location takes each data
//! file it leaves no row in out of the current snapshot, in the commit that
//! records the delete, instead of writing a deletion vector that hides every
//! row of the file. A file it leaves rows in gets a vector as before. A scan
//! planned before the delete still reads the removed file, which stays in the
//! store until the retired-file retention passes.

#![allow(clippy::expect_used)]

use crate::common::{self, BackendType, TestFixture};

use arrow::array::{Int64Array, RecordBatch};
use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use cayenne::metadata::{CreateTableOptions, VortexConfig};
use cayenne::{CayenneTableProvider, MetadataCatalog};
use datafusion::datasource::TableProvider;
use datafusion::logical_expr::{col, lit};
use datafusion::prelude::SessionContext;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

type TestResult = Result<(), Box<dyn std::error::Error>>;

const TABLE: &str = "events";

fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("bucket", DataType::Int64, false),
        Field::new("ts", DataType::Int64, false),
    ]))
}

fn options(fixture: &TestFixture, partition_column: Option<&str>) -> CreateTableOptions {
    CreateTableOptions {
        table_name: TABLE.to_string(),
        schema: schema(),
        primary_key: Vec::new(),
        on_conflict: None,
        base_path: fixture.data_store.base_path(TABLE),
        partition_column: partition_column.map(str::to_string),
        vortex_config: VortexConfig {
            inline_max_rows: 0,
            inline_max_bytes: 0,
            // Each insert stays its own file.
            compaction_trigger_files: 1_000,
            compaction_background_interval_ms: 0,
            ..VortexConfig::default()
        },
    }
}

/// Rows `ids` of `bucket`, each with `ts` from `ts_of`.
fn rows(
    ids: std::ops::RangeInclusive<i64>,
    bucket: i64,
    ts_of: impl Fn(i64) -> i64,
) -> RecordBatch {
    let ids: Vec<i64> = ids.collect();
    RecordBatch::try_new(
        schema(),
        vec![
            Arc::new(Int64Array::from(ids.clone())),
            Arc::new(Int64Array::from(vec![bucket; ids.len()])),
            Arc::new(Int64Array::from(
                ids.iter().map(|&id| ts_of(id)).collect::<Vec<_>>(),
            )),
        ],
    )
    .expect("batch")
}

/// The data files the table's current snapshot names, by file name.
async fn current_files(table: &CayenneTableProvider) -> BTreeSet<String> {
    let table_id = &table.metadata().table_id;
    table
        .catalog()
        .get_snapshot_files(table_id, &table.current_snapshot_id())
        .await
        .expect("manifest")
        .into_iter()
        .map(|file| file_name(&file.file_path))
        .collect()
}

/// How many positions the table's deletion vectors delete, by the name of the
/// data file each is for.
async fn vectors(table: &CayenneTableProvider) -> BTreeMap<String, i64> {
    let mut deleted = BTreeMap::new();
    for file in table
        .catalog()
        .get_table_delete_files(&table.metadata().table_id)
        .await
        .expect("delete files")
    {
        let source = file
            .source_data_file_path
            .expect("a position vector names its data file");
        *deleted.entry(file_name(&source)).or_default() += file.delete_count;
    }
    deleted
}

fn file_name(path: &str) -> String {
    path.rsplit('/').next().unwrap_or_default().to_string()
}

/// Insert `batch` as one write, returning the files it added to the current snapshot.
async fn insert(table: &CayenneTableProvider, batch: RecordBatch) -> BTreeSet<String> {
    let before = current_files(table).await;
    common::insert_batch(table, batch).await.expect("insert");
    table
        .flush_pending_maintenance()
        .await
        .expect("maintenance");
    current_files(table)
        .await
        .difference(&before)
        .cloned()
        .collect()
}

/// The table's ids, checked against its `count(*)`, which a table with no
/// primary key answers from its files' statistics.
async fn ids(ctx: &SessionContext) -> Vec<i64> {
    let ids = ids_of(
        &ctx.sql(&format!("SELECT id FROM {TABLE} ORDER BY id"))
            .await
            .expect("plan")
            .collect()
            .await
            .expect("scan"),
    );
    let counted = ctx
        .sql(&format!("SELECT count(*) FROM {TABLE}"))
        .await
        .expect("plan")
        .collect()
        .await
        .expect("count");
    let counted = counted[0]
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .expect("count column")
        .value(0);
    assert_eq!(usize::try_from(counted).ok(), Some(ids.len()), "count(*)");
    ids
}

fn ids_of(batches: &[RecordBatch]) -> Vec<i64> {
    let mut ids: Vec<i64> = batches
        .iter()
        .flat_map(|batch| {
            batch
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("id column")
                .values()
                .to_vec()
        })
        .collect();
    ids.sort_unstable();
    ids
}

async fn delete(ctx: &SessionContext, predicate: &str) -> u64 {
    let batches = ctx
        .sql(&format!("DELETE FROM {TABLE} WHERE {predicate}"))
        .await
        .expect("plan")
        .collect()
        .await
        .expect("delete");
    batches
        .iter()
        .map(|batch| {
            batch
                .column(0)
                .as_any()
                .downcast_ref::<arrow::array::UInt64Array>()
                .expect("count column")
                .value(0)
        })
        .sum()
}

async fn create(
    fixture: &TestFixture,
    ctx: &SessionContext,
    options: CreateTableOptions,
    retention: Option<datafusion::logical_expr::Expr>,
) -> Arc<CayenneTableProvider> {
    let catalog = Arc::clone(&fixture.catalog) as Arc<dyn MetadataCatalog>;
    let table = Arc::new(
        fixture
            .data_store
            .create_with(
                catalog,
                ctx.runtime_env(),
                options,
                |builder| match retention {
                    Some(filter) => builder.with_retention_filters(vec![filter]),
                    None => builder,
                },
            )
            .await
            .expect("create"),
    );
    ctx.register_table(TABLE, Arc::clone(&table) as Arc<dyn TableProvider>)
        .expect("register");
    table
}

#[test]
fn a_delete_takes_the_files_it_empties_out_of_an_unpartitioned_table() -> Result<(), String> {
    common::run_with_backend_blocking(BackendType::ObjectNative, |fixture| {
        deletes_take_emptied_files_out(fixture, None)
    })
}

#[test]
fn a_delete_takes_the_files_it_empties_out_of_a_partitioned_table() -> Result<(), String> {
    common::run_with_backend_blocking(BackendType::ObjectNative, |fixture| {
        deletes_take_emptied_files_out(fixture, Some("bucket"))
    })
}

/// Three files: all expired, half expired, fresh. A retention-shaped delete
/// takes the expired file out and writes a vector for the half-expired one; a
/// later delete that removes the rest of that file takes it out with its
/// vector. The rows are exact throughout and after a reopen.
async fn deletes_take_emptied_files_out(
    fixture: TestFixture,
    partition_column: Option<&'static str>,
) -> TestResult {
    let ctx = SessionContext::new();
    let table = create(&fixture, &ctx, options(&fixture, partition_column), None).await;
    let expired = insert(&table, rows(1..=100, 1, |_| 10)).await;
    let half = insert(&table, rows(101..=200, 2, |id| id)).await;
    let fresh = insert(&table, rows(201..=300, 3, |_| 1_000)).await;
    assert_eq!(
        (expired.len(), half.len(), fresh.len()),
        (1, 1, 1),
        "each insert is one file"
    );

    assert_eq!(delete(&ctx, "ts < 150").await, 149, "deleted rows");
    assert_eq!(
        current_files(&table).await,
        half.union(&fresh).cloned().collect(),
        "the expired file left the snapshot"
    );
    assert_eq!(
        vectors(&table).await,
        half.iter().map(|file| (file.clone(), 49)).collect(),
        "only the half-expired file has a vector"
    );
    assert_eq!(ids(&ctx).await, (150..=300).collect::<Vec<_>>());

    assert_eq!(delete(&ctx, "id <= 200").await, 51, "deleted rows");
    assert_eq!(
        current_files(&table).await,
        fresh,
        "the emptied file left the snapshot with its vector"
    );
    assert_eq!(vectors(&table).await, BTreeMap::new(), "no vector is left");
    assert_eq!(ids(&ctx).await, (201..=300).collect::<Vec<_>>());

    // Reopen from the catalog alone.
    drop(table);
    let ctx = SessionContext::new();
    let table = Arc::new(
        fixture
            .data_store
            .open(
                Arc::clone(&fixture.catalog) as Arc<dyn MetadataCatalog>,
                ctx.runtime_env(),
                TABLE,
            )
            .await?,
    );
    ctx.register_table(TABLE, Arc::clone(&table) as Arc<dyn TableProvider>)?;
    assert_eq!(current_files(&table).await, fresh, "files after the reopen");
    assert_eq!(ids(&ctx).await, (201..=300).collect::<Vec<_>>());
    Ok(())
}

/// One delete that empties a file, leaves rows in another and matches rows
/// held inline takes the first file out, writes a vector for the second and
/// rewrites the inline rows, in one commit. The rows are exact, and after a
/// reopen.
#[test]
fn a_delete_takes_a_file_out_and_rewrites_inline_rows_together() -> Result<(), String> {
    common::run_with_backend_blocking(BackendType::ObjectNative, |fixture| async move {
        let ctx = SessionContext::new();
        let mut inlined = options(&fixture, None);
        inlined.vortex_config.inline_max_rows = 10;
        inlined.vortex_config.inline_max_bytes = 1 << 20;
        let table = create(&fixture, &ctx, inlined, None).await;
        let expired = insert(&table, rows(1..=100, 1, |_| 10)).await;
        let half = insert(&table, rows(101..=200, 2, |id| id)).await;
        assert_eq!(
            (expired.len(), half.len()),
            (1, 1),
            "each insert is one file"
        );
        assert_eq!(
            insert(
                &table,
                rows(301..=304, 4, |id| if id <= 302 { 10 } else { 1_000 })
            )
            .await,
            BTreeSet::new(),
            "the small write is held inline"
        );

        assert_eq!(delete(&ctx, "ts < 150").await, 151, "deleted rows");
        assert_eq!(
            current_files(&table).await,
            half,
            "the expired file left the snapshot"
        );
        assert_eq!(
            vectors(&table).await,
            half.iter().map(|file| (file.clone(), 49)).collect(),
            "only the half-expired file has a vector"
        );
        let expected: Vec<i64> = (150..=200).chain(303..=304).collect();
        assert_eq!(ids(&ctx).await, expected);

        drop(table);
        let ctx = SessionContext::new();
        let table = Arc::new(
            fixture
                .data_store
                .open(
                    Arc::clone(&fixture.catalog) as Arc<dyn MetadataCatalog>,
                    ctx.runtime_env(),
                    TABLE,
                )
                .await?,
        );
        ctx.register_table(TABLE, Arc::clone(&table) as Arc<dyn TableProvider>)?;
        assert_eq!(current_files(&table).await, half, "files after the reopen");
        assert_eq!(ids(&ctx).await, expected);
        Ok(())
    })
}

/// The table's `retention_sql` deletes through the same sink: a write whose
/// rows have all expired leaves no file and no vector.
#[test]
fn retention_takes_an_expired_file_out() -> Result<(), String> {
    common::run_with_backend_blocking(BackendType::ObjectNative, |fixture| async move {
        let expired = || col("ts").lt(lit(150_i64));
        let ctx = SessionContext::new();
        let table = create(
            &fixture,
            &ctx,
            options(&fixture, Some("bucket")),
            Some(expired()),
        )
        .await;
        assert_eq!(
            insert(&table, rows(1..=100, 1, |_| 10)).await,
            BTreeSet::new(),
            "the expired write left the snapshot"
        );
        assert_eq!(
            ids(&ctx).await,
            Vec::<i64>::new(),
            "a snapshot with no file"
        );

        // Reopen from the catalog alone, with no file in the snapshot.
        drop(table);
        let ctx = SessionContext::new();
        let table = Arc::new(
            fixture
                .data_store
                .open_with(
                    Arc::clone(&fixture.catalog) as Arc<dyn MetadataCatalog>,
                    ctx.runtime_env(),
                    TABLE,
                    |builder| builder.with_retention_filters(vec![expired()]),
                )
                .await?,
        );
        ctx.register_table(TABLE, Arc::clone(&table) as Arc<dyn TableProvider>)?;
        assert_eq!(
            ids(&ctx).await,
            Vec::<i64>::new(),
            "a reopened snapshot with no file"
        );
        let half = insert(&table, rows(101..=200, 2, |id| id)).await;
        assert_eq!(half.len(), 1, "the half-expired write stays");
        assert_eq!(
            vectors(&table).await,
            half.iter().map(|file| (file.clone(), 49)).collect(),
            "only the half-expired file has a vector"
        );
        assert_eq!(ids(&ctx).await, (150..=200).collect::<Vec<_>>());
        Ok(())
    })
}

/// A scan planned before a delete that takes a file out still reads the file;
/// a scan planned after it does not, also once the file is gone from the store.
#[test]
fn a_scan_planned_before_the_delete_reads_the_removed_file() -> Result<(), String> {
    common::run_with_backend_blocking(BackendType::ObjectNative, |fixture| async move {
        let ctx = SessionContext::new();
        let table = create(&fixture, &ctx, options(&fixture, None), None).await;
        insert(&table, rows(1..=100, 1, |_| 10)).await;
        let fresh = insert(&table, rows(201..=300, 3, |_| 1_000)).await;

        let planned = ctx
            .sql(&format!("SELECT id FROM {TABLE}"))
            .await?
            .create_physical_plan()
            .await?;
        assert_eq!(delete(&ctx, "ts < 150").await, 100, "deleted rows");
        assert_eq!(current_files(&table).await, fresh);
        let before: Vec<i64> = (1..=100).chain(201..=300).collect();
        assert_eq!(
            ids_of(&datafusion::physical_plan::collect(planned, ctx.task_ctx()).await?),
            before,
            "the earlier scan reads the rows it was planned over"
        );
        assert_eq!(ids(&ctx).await, (201..=300).collect::<Vec<_>>());

        common::reclaim_delayed_deletes(&fixture, &table).await;
        assert_eq!(ids(&ctx).await, (201..=300).collect::<Vec<_>>());
        Ok(())
    })
}
